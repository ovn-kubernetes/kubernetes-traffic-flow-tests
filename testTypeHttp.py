# SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
# SPDX-License-Identifier: Apache-2.0

import time

from dataclasses import dataclass
from typing import Optional

from ktoolbox import common
from ktoolbox import host

import task
import tftbase

from task import ClientTask
from task import ServerTask
from task import TaskOperation
from testSettings import TestSettings
from testType import TestTypeHandler
from tftbase import BaseOutput
from tftbase import ConnectionMode
from tftbase import FlowTestOutput
from tftbase import TestType

logger = common.ExtendedLogger("tft." + __name__)

_INTERNET_DEFAULT_SERVER_STRING = "The document has moved"


@dataclass(frozen=True)
class TestTypeHandlerHttp(TestTypeHandler):
    def __init__(self) -> None:
        super().__init__(TestType.HTTP)

    def _create_server_client(self, ts: TestSettings) -> tuple[ServerTask, ClientTask]:
        s = HttpServer(ts=ts)
        c = HttpClient(ts=ts, server=s)
        return (s, c)


TestTypeHandler.register_test_type(TestTypeHandlerHttp())


class HttpServer(task.ServerTask):
    def cmd_line_args(self, *, for_template: bool = False) -> list[str]:
        family = self.ts.ip_family if for_template else self.ts.active_ip_family
        bind_address = "0.0.0.0" if family == tftbase.IpFamily.IPV4 else "::"
        return [
            "python3",
            "-m",
            "http.server",
            "--bind",
            bind_address,
            "-d",
            "/etc/kubernetes-traffic-flow-tests",
            f"{self.port}",
        ]

    def _create_setup_operation_get_cancel_action_cmd(self) -> str:
        return "killall python3"

    def _get_server_listen_protocol(self) -> Optional[str]:
        return "tcp"


class HttpClient(task.ClientTask):
    def _create_task_operation(self) -> TaskOperation:
        external_url = tftbase.get_tft_external_url()
        use_internet = (
            self.connection_mode == ConnectionMode.EXTERNAL_IP
            and external_url is not None
        )

        timeout = int(self.get_duration() * 1.5)

        # DNS targets may resolve to both families regardless of test metadata.
        family_flag = (
            "-6" if self.ts.active_ip_family == tftbase.IpFamily.IPV6 else "-4"
        )
        if use_internet:
            cmd = f"curl {family_flag} -s -m {timeout} {external_url}"
            expected_string = (
                tftbase.get_tft_external_server_string()
                or _INTERNET_DEFAULT_SERVER_STRING
            )

            def _check_success_internet(r: host.Result) -> bool:
                return expected_string in r.out

        else:
            server_ip = self.get_target_ip()
            target_port = self.get_target_port()
            if tftbase.IpFamily.is_ipv6(server_ip):
                server_ip = f"[{server_ip}]"
            cmd = f"curl {family_flag} --fail -s --connect-timeout {timeout} http://{server_ip}:{target_port}/data"

            def _check_success_podman(r: host.Result) -> bool:
                return r.success and r.match(
                    out="kubernetes-traffic-flow-tests\n",
                    err="",
                )

        expects_blocked = self.ts.test_case_id.info.expects_blocked

        def _thread_action() -> BaseOutput:
            self.ts.clmo_barrier.wait()

            if use_internet:
                _check_success = _check_success_internet
            else:
                _check_success = _check_success_podman

            if expects_blocked:
                sleep_time = 0.2
                end_timestamp = time.monotonic() + self.get_duration() - sleep_time
                while True:
                    r = self.run_oc_exec(cmd, may_fail=expects_blocked)
                    if not _check_success(r):
                        break
                    if time.monotonic() >= end_timestamp:
                        break
                    time.sleep(sleep_time)
            else:
                r = self.run_oc_exec(cmd, may_fail=expects_blocked)

            self.ts.event_client_finished.set()

            success = _check_success(r)

            if success:
                msg = ""
            elif use_internet:
                if expected_string not in r.out:
                    msg = f'Output of "{cmd}" does not contain expected string {repr(expected_string)}: {r.debug_msg()[:100]}'
                else:
                    msg = f'Output of "{cmd}" failed: {r.debug_msg()[:100]}'
            else:
                msg = f'Output of "{cmd}" failed: {r.debug_msg()[:100]}'

            if not success and not expects_blocked:
                logger.debug(
                    f"HTTP failure context: "
                    f"client_pod={self.pod_name}, "
                    f"server_pod={self.server.pod_name}, "
                    f"server_port={self.server.port}, "
                    f"node={self.node_name}, "
                    f"exit_code={r.returncode}, "
                    f"error={r.err.strip()!r}"
                )

            # For deny tests, curl failing to connect is the expected outcome.
            test_metadata = self.ts.get_test_metadata(
                client_pod_name=self.pod_name,
                server_pod_name=self.server.pod_name,
            )
            if test_metadata.expects_blocked:
                if success:
                    success = False
                    msg = "Traffic was not blocked as expected"
                else:
                    success = True
                    msg = "Traffic was blocked as expected"

            return FlowTestOutput(
                success=success,
                msg=msg,
                tft_metadata=self.ts.get_test_metadata(
                    client_pod_name=self.pod_name,
                    server_pod_name=self.server.pod_name,
                ),
                command=cmd,
                result={
                    "result": common.dataclass_to_dict(r),
                },
                bitrate_gbps=tftbase.Bitrate.NA,
            )

        return TaskOperation(
            log_name=self.log_name,
            thread_action=_thread_action,
        )

    def _aggregate_output_log_success(
        self,
        result: tftbase.AggregatableOutput,
    ) -> None:
        assert isinstance(result, FlowTestOutput)
        if result.tft_metadata.expects_blocked:
            logger.info("Traffic was blocked as expected, no HTTP results to log")
            return
        logger.info("HTTP request succeeded")
