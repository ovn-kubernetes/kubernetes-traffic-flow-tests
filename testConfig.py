# SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
# SPDX-License-Identifier: Apache-2.0

import abc
import dataclasses
import datetime
import ipaddress
import json
import logging
import os
import pathlib
import shlex
import threading
import typing
import yaml

from collections.abc import Generator
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from typing import Optional
from typing import TypeVar

from ktoolbox import common
from ktoolbox import host
from ktoolbox import netdev
from ktoolbox.common import StructParseBase
from ktoolbox.common import StructParseBaseNamed
from ktoolbox.common import StructParseParseContext
from ktoolbox.common import strict_dataclass
from ktoolbox.k8sClient import K8sClient

from pluginbase import Plugin
from testType import TestTypeHandler
from tftbase import ClusterMode
from tftbase import IpFamily
from tftbase import PodType
from tftbase import TestCaseType
from tftbase import TestType
from tftbase import UdnNetworkMode
from tftbase import UdnNetworkTopology
from tftbase import UdnNetworkTransport

logger = common.ExtendedLogger("tft." + __name__)


def validate_runtime_class_name(value: str) -> bool:
    """Return whether value is a valid Kubernetes DNS subdomain name."""
    return (
        common.validate_dns_name(value)
        and value == value.lower()
        and not value.endswith(".")
    )


T1 = TypeVar("T1")


def _check_plugin_name(
    pctx: StructParseParseContext, name: str, is_plain_name: bool
) -> Plugin:
    import pluginbase

    try:
        return pluginbase.get_by_name(name)
    except ValueError:
        raise pctx.value_error(
            f"unknown plugin {repr(name)} (valid: {[p.PLUGIN_NAME for p in pluginbase.get_all()]}",
            key=None if is_plain_name else "name",
        ) from None


def _construct_test_cases(
    pctx: StructParseParseContext,
) -> tuple[TestCaseType, ...]:
    arg = pctx.arg
    if arg is None or (isinstance(arg, str) and arg == ""):
        # By default, all test case are run.
        arg = "*"
    try:
        lst = common.enum_convert_list(TestCaseType, arg)
    except Exception:
        raise pctx.value_error("value is not a valid list of test cases") from None
    return tuple(lst)


# Host-network validation requires valid host interface names for both nodes.
def _construct_host_network_interfaces(
    pctx: StructParseParseContext,
) -> dict[str, str]:
    with pctx.with_strdict() as varg:
        interfaces = {}
        for role in ("client", "server"):
            ifname = common.structparse_pop_str(varg.for_key(role), allow_empty=False)
            try:
                netdev.validate_ifname(ifname)
            except ValueError as e:
                raise pctx.value_error(str(e), key=role) from e
            interfaces[role] = ifname
    return interfaces


def _construct_capabilities_pod(
    pctx: StructParseParseContext,
) -> Mapping[str, tuple[str, ...]]:
    arg = pctx.arg
    # Expected format: {"add": ["NET_ADMIN", "SYS_TIME"]}
    if not isinstance(arg, dict):
        raise pctx.value_error(
            f'expects a dict with "add" key containing a list of capabilities but got {repr(arg)}'
        )
    if set(arg) - {"add"}:
        raise pctx.value_error(
            f'expects only "add" key but got extra keys {set(arg) - {"add"}}'
        )
    if "add" not in arg:
        raise pctx.value_error(
            f'expects a dict with "add" key containing a list of capabilities but got {repr(arg)}'
        )
    if not isinstance(arg["add"], (list, tuple)):
        raise pctx.value_error(
            f'expects "add" key to contain a list of capabilities but got {repr(arg["add"])}'
        )
    if not all(isinstance(s, str) and s for s in arg["add"]):
        raise pctx.value_error(
            f'expects "add" to contain only non-empty strings but got {repr(arg["add"])}'
        )
    return {"add": tuple(arg["add"])}


def _construct_str_mapping(pctx: StructParseParseContext) -> Mapping[str, str]:
    arg = common.structparse_check_strdict(pctx.arg, pctx.yamlpath)
    result: dict[str, str] = {}
    for key, value in arg.items():
        if not key:
            raise pctx.value_error("label key cannot be empty")
        if value is None:
            result[key] = ""
        elif isinstance(value, str):
            result[key] = value
        else:
            raise pctx.value_error(
                f"expects string label values but got {repr(value)}",
                key=key,
            )
    return result


T2 = TypeVar("T2", bound="ConfNodeServer | ConfNodeClient")


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class _ConfBaseConnectionItem(StructParseBaseNamed, abc.ABC):
    @property
    def connection(self) -> "ConfConnection":
        return self._owner_reference.get(ConfConnection)


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class ConfNodeBase(_ConfBaseConnectionItem, abc.ABC):
    sriov: bool
    offload_on_dpu: Optional[bool] = None
    pod_type: PodType
    default_network: str
    privileged_pod: Optional[bool]
    capabilities_pod: Optional[Mapping[str, tuple[str, ...]]]
    secondary_network_nad: Optional[str]
    runtime_class_name: Optional[str]

    # Extra arguments for the client/server. Their actual meaning depend on the
    # "type". These might be command line arguments passed to the tool.
    args: Optional[tuple[str, ...]]

    @property
    def is_persistent_server(self) -> bool:
        return False

    @property
    def effective_secondary_network_nad(self) -> Optional[str]:
        nad = self.secondary_network_nad
        if nad is None:
            return None
        namespace = self.connection.namespace
        if "/" not in nad:
            nad = f"{namespace}/{nad}"
        return nad

    def serialize(self) -> dict[str, Any]:
        d: dict[str, Any] = {}
        common.dict_add_optional(d, "offload_on_dpu", self.offload_on_dpu)
        common.dict_add_optional(d, "privileged_pod", self.privileged_pod)
        common.dict_add_optional(d, "capabilities_pod", self.capabilities_pod)
        common.dict_add_optional(d, "secondary_network_nad", self.secondary_network_nad)
        common.dict_add_optional(d, "runtime_class_name", self.runtime_class_name)
        if self.args is not None:
            d["args"] = list(self.args)
        return {
            **super().serialize(),
            "sriov": self.sriov,
            "default_network": self.default_network,
            **d,
        }

    @staticmethod
    def _parse(
        conf_type: type[T2],
        pctx: StructParseParseContext,
    ) -> T2:
        with pctx.with_strdict() as varg:

            name = common.structparse_pop_str_name(
                varg.for_name(),
                check=common.validate_dns_name,
            )

            sriov = common.structparse_pop_bool(
                varg.for_key("sriov"),
                default=False,
            )

            default_network = common.structparse_pop_str(
                varg.for_key("default_network"),
                default=None,
            )
            if default_network is None:
                default_network = common.structparse_pop_str(
                    varg.for_key("default-network"),
                    default="default/default",
                )

            offload_on_dpu = common.structparse_pop_bool(
                varg.for_key("offload_on_dpu"),
                default=None,
            )

            privileged_pod = common.structparse_pop_bool(
                varg.for_key("privileged_pod"),
                default=None,
            )

            capabilities_pod = common.structparse_pop_obj(
                varg.for_key("capabilities_pod"),
                construct=_construct_capabilities_pod,
                default=None,
            )

            def _construct_args(pctx2: StructParseParseContext) -> tuple[str, ...]:
                if isinstance(pctx2.arg, str):
                    try:
                        lst = shlex.split(pctx2.arg)
                    except Exception:
                        raise pctx2.value_error(
                            f"cannot parse command line {repr(pctx2.arg)}"
                        )
                    return tuple(lst)
                if isinstance(pctx2.arg, list):
                    if not all(isinstance(x, str) for x in pctx2.arg):
                        raise pctx2.value_error(
                            f"expects a list of strings but got {repr(pctx2.arg)}"
                        )
                    return tuple(pctx2.arg)
                raise pctx2.value_error(
                    f"expects a string or a list of strings but got {repr(pctx2.arg)}"
                )

            args = common.structparse_pop_obj(
                varg.for_key("args"),
                construct=_construct_args,
                default=None,
            )

            secondary_network_nad = common.structparse_pop_str(
                varg.for_key("secondary_network_nad"),
                default=None,
            )

            runtime_class_name = common.structparse_pop_str(
                varg.for_key("runtime_class_name"),
                default=None,
                check=validate_runtime_class_name,
            )

            type_specific_kwargs: dict[str, Any] = {}

            if conf_type == ConfNodeServer:
                persistent = common.structparse_pop_bool(
                    varg.for_key("persistent"),
                    default=False,
                )
                type_specific_kwargs["persistent"] = persistent

                pod_port = common.structparse_pop_int(
                    varg.for_key("pod_port"),
                    default=5201,
                    check=lambda val: 1 <= val <= 65535,
                    description="port number for server pod to bind to (1-65535)",
                )
                type_specific_kwargs["pod_port"] = pod_port

                host_port = common.structparse_pop_int(
                    varg.for_key("host_port"),
                    default=5301,
                    check=lambda val: 1 <= val <= 65535,
                    description="port number for server host to bind to (1-65535)",
                )
                type_specific_kwargs["host_port"] = host_port

        result = conf_type(
            yamlidx=pctx.yamlidx,
            yamlpath=pctx.yamlpath,
            name=name,
            pod_type=PodType.SRIOV if sriov else PodType.NORMAL,
            sriov=sriov,
            offload_on_dpu=offload_on_dpu,
            default_network=default_network,
            privileged_pod=privileged_pod,
            capabilities_pod=capabilities_pod,
            secondary_network_nad=secondary_network_nad,
            runtime_class_name=runtime_class_name,
            args=args,
            **type_specific_kwargs,
        )

        return typing.cast("T2", result)

    def _validate(self, test_type: TestType) -> None:
        if self.args is not None:
            if test_type not in (
                TestType.SIMPLE,
                TestType.IPERF_TCP,
                TestType.IPERF_UDP,
                TestType.IB_WRITE_BW,
                TestType.IB_READ_BW,
                TestType.IB_SEND_BW,
            ):
                raise self.value_error(
                    f"not supported with test type {repr(test_type.name)}",
                    key="args",
                )


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class ConfPlugin(_ConfBaseConnectionItem):
    plugin: Plugin
    test_cases: Optional[tuple[TestCaseType, ...]]

    def serialize(self) -> dict[str, Any]:
        from pluginMeasureCpu import PluginMeasureCpu
        from pluginValidateOffload import PluginValidateOffload

        result = super().serialize()
        if isinstance(self.plugin, PluginValidateOffload):
            result["validation_mode"] = self.plugin.validation_mode
            result["vf_rep_traffic_threshold"] = self.plugin.vf_rep_traffic_threshold
            if self.plugin.node is not None:
                result["node"] = self.plugin.node
            if self.plugin.host_network_interfaces is not None:
                result["host_network_interfaces"] = self.plugin.host_network_interfaces
        if isinstance(self.plugin, PluginMeasureCpu):
            if self.plugin.idle_threshold is not None:
                result["idle_threshold"] = self.plugin.idle_threshold
        return result

    def applies_to_test_case(self, test_case: TestCaseType) -> bool:
        # If test_cases is None, the plugin runs for all test cases.
        return self.test_cases is None or test_case in self.test_cases

    @staticmethod
    def parse(pctx: StructParseParseContext) -> "ConfPlugin":

        from pluginMeasureCpu import PluginMeasureCpu
        from pluginValidateOffload import PluginValidateOffload
        from pluginValidateOffload import VF_REP_TRAFFIC_THRESHOLD

        is_plain_name = isinstance(pctx.arg, str)

        if is_plain_name:
            # For convenience, we allow that the entry is a plain string instead
            # of a dictionary with "name" entry.
            name = pctx.arg
            test_cases = None
            plugin = _check_plugin_name(pctx, name, is_plain_name)
        else:
            with pctx.with_strdict() as varg:
                name = common.structparse_pop_str_name(varg.for_name())
                plugin = _check_plugin_name(pctx, name, is_plain_name)
                if isinstance(plugin, PluginValidateOffload):
                    validation_mode = common.structparse_pop_str(
                        varg.for_key("validation_mode"),
                        default="counter",
                        check=lambda val: val in ("counter", "percentage"),
                    )
                    threshold: int | float
                    if validation_mode == "percentage":
                        threshold = common.structparse_pop_float(
                            varg.for_key("vf_rep_traffic_threshold"),
                            default=1.0,
                            check=lambda val: 0 <= val <= 100,
                            description="software packet percentage threshold between 0 and 100",
                        )
                    else:
                        threshold = common.structparse_pop_int(
                            varg.for_key("vf_rep_traffic_threshold"),
                            default=VF_REP_TRAFFIC_THRESHOLD,
                            check=lambda val: val > 0,
                            description="positive packet threshold for VF representor traffic",
                        )
                    node = common.structparse_pop_str(
                        varg.for_key("node"),
                        default=None,
                        empty_as_default=False,
                        check=lambda val: val in ("client", "server"),
                    )
                    interfaces = common.structparse_pop_obj(
                        varg.for_key("host_network_interfaces"),
                        construct=_construct_host_network_interfaces,
                        default=None,
                    )
                    plugin = type(plugin)(
                        vf_rep_traffic_threshold=threshold,
                        validation_mode=validation_mode,
                        node=node,
                        host_network_interfaces=interfaces,
                    )
                if isinstance(plugin, PluginMeasureCpu):
                    idle_threshold = common.structparse_pop_float(
                        varg.for_key("idle_threshold"),
                        default=None,
                        check=lambda val: 0 <= val <= 100,
                        description="CPU idle percentage between 0 and 100",
                    )
                    plugin = PluginMeasureCpu(idle_threshold=idle_threshold)
                test_cases_raw = common.structparse_pop_obj(
                    varg.for_key("test_cases"),
                    construct=_construct_test_cases,
                    default=None,
                )
                test_cases = test_cases_raw

        return ConfPlugin(
            yamlidx=pctx.yamlidx,
            yamlpath=pctx.yamlpath,
            name=name,
            plugin=plugin,
            test_cases=test_cases,
        )


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class ConfNodeServer(ConfNodeBase):
    persistent: bool
    pod_port: int
    host_port: int

    @property
    def is_persistent_server(self) -> bool:
        return self.persistent

    def serialize(self) -> dict[str, Any]:
        return {
            **super().serialize(),
            "persistent": self.persistent,
            "pod_port": self.pod_port,
            "host_port": self.host_port,
        }

    @staticmethod
    def parse(pctx: StructParseParseContext) -> "ConfNodeServer":
        return ConfNodeBase._parse(ConfNodeServer, pctx)


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class ConfNodeClient(ConfNodeBase):
    @staticmethod
    def parse(pctx: StructParseParseContext) -> "ConfNodeClient":
        return ConfNodeBase._parse(ConfNodeClient, pctx)


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class ConfEgressIP:
    ip: str
    node: Optional[str]

    def serialize(self) -> dict[str, Any]:
        d: dict[str, Any] = {"ip": self.ip}
        if self.node is not None:
            d["node"] = self.node
        return d

    @staticmethod
    def parse(pctx: StructParseParseContext) -> "ConfEgressIP":
        with pctx.with_strdict() as varg:
            ip_str = common.structparse_pop_str(
                varg.for_key("ip"),
            )
            try:
                ipaddress.ip_address(ip_str)
            except ValueError:
                raise pctx.value_error(
                    f"invalid IP address {repr(ip_str)}", key="ip"
                ) from None

            node = common.structparse_pop_str(
                varg.for_key("node"),
                default=None,
            )

        return ConfEgressIP(ip=ip_str, node=node)


def _construct_secondary_nad_topologies(
    pctx: StructParseParseContext,
) -> tuple[str, ...]:
    if not isinstance(pctx.arg, list) or not pctx.arg:
        raise pctx.value_error("requires a non-empty list of layer2 or layer3")
    topologies: list[str] = []
    for value in pctx.arg:
        if not isinstance(value, str) or value.strip().lower() not in (
            "layer2",
            "layer3",
        ):
            raise pctx.value_error("topologies must be layer2 or layer3")
        topology = value.strip().lower()
        if topology in topologies:
            raise pctx.value_error("topologies must not repeat")
        topologies.append(topology)
    return tuple(topologies)


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class ConfConnection(StructParseBaseNamed):
    test_type: TestType
    test_type_handler: TestTypeHandler
    test_cases: Optional[tuple[TestCaseType, ...]]
    instances: int
    reverse: bool
    server: tuple[ConfNodeServer, ...]
    client: tuple[ConfNodeClient, ...]
    plugins: tuple[ConfPlugin, ...]
    secondary_nad_topologies: tuple[str, ...] = ("layer3",)
    secondary_network_nad: Optional[str]
    resource_name: Optional[str]
    duration: Optional[int]
    ip_family: IpFamily
    cpu_request: Optional[str]
    cpu_limit: Optional[str]
    mem_request: Optional[str]
    mem_limit: Optional[str]
    egress_ip: Optional[ConfEgressIP]

    # This parameter is not expressed in YAML. It gets passed by the parent to
    # ConfConnection.parse()
    namespace: str

    def __post_init__(self) -> None:
        for s in self.server:
            s._owner_reference.init(self)
        for c in self.client:
            c._owner_reference.init(self)
        for p in self.plugins:
            p._owner_reference.init(self)

    @property
    def tft(self) -> "ConfTest":
        return self._owner_reference.get(ConfTest)

    @property
    def has_egress_ip(self) -> bool:
        return self.egress_ip is not None

    def get_effective_egress_node(self, client_node: str) -> str:
        if self.egress_ip is not None and self.egress_ip.node is not None:
            return self.egress_ip.node
        return client_node

    def get_conn_test_cases(self) -> tuple[TestCaseType, ...]:
        return tuple(dict.fromkeys(self.tft.test_cases + (self.test_cases or ())))

    def serialize(self) -> dict[str, Any]:
        extra: dict[str, Any] = {}
        common.dict_add_optional(
            extra, "secondary_network_nad", self.secondary_network_nad
        )
        common.dict_add_optional(extra, "resource_name", self.resource_name)
        common.dict_add_optional(extra, "duration", self.duration)
        common.dict_add_optional(extra, "cpu_request", self.cpu_request)
        common.dict_add_optional(extra, "cpu_limit", self.cpu_limit)
        common.dict_add_optional(extra, "mem_request", self.mem_request)
        common.dict_add_optional(extra, "mem_limit", self.mem_limit)
        if self.secondary_nad_topologies != ("layer3",):
            extra["secondary_nad_topologies"] = list(self.secondary_nad_topologies)
        if self.test_cases is not None:
            extra["test_cases"] = [t.name for t in self.test_cases]
        if self.egress_ip is not None:
            extra["egress_ip"] = self.egress_ip.serialize()
        return {
            **super().serialize(),
            "type": self.test_type.name,
            "instances": self.instances,
            "reverse": self.reverse,
            "ip_family": self.ip_family.name,
            "server": [s.serialize() for s in self.server],
            "client": [c.serialize() for c in self.client],
            "plugins": [p.serialize() for p in self.plugins],
            **extra,
        }

    def get_secondary_nad_topologies(
        self, test_case: TestCaseType
    ) -> tuple[Optional[str], ...]:
        # Endpoint NADs are user-owned; UDN cases select their own networks.
        if (
            any(
                node.secondary_network_nad is not None
                for node in (*self.server, *self.client)
            )
            or test_case.is_udn
            or not (
                self.secondary_network_nad is not None
                or test_case.name.startswith("POD_TO_POD_2ND_INTERFACE")
                or test_case == TestCaseType.POD_TO_POD_PRIMARY_INTERFACE_MNP_DENY_2ND
            )
        ):
            # None keeps one execution without choosing a generated topology.
            return (None,)
        return self.secondary_nad_topologies

    def get_secondary_network_nad(self, topology: str) -> str:
        nad = self.effective_secondary_network_nad
        if len(self.secondary_nad_topologies) == 1:
            return nad
        return f"{nad}-{topology}"

    @property
    def effective_secondary_network_nad(self) -> str:
        nad = self.secondary_network_nad
        if nad is None:
            nad = "tft-secondary"
        if "/" not in nad:
            nad = f"{self.namespace}/{nad}"
        return nad

    @staticmethod
    def parse(
        pctx: StructParseParseContext,
        *,
        test_name: str,
        namespace: str,
    ) -> "ConfConnection":
        with pctx.with_strdict() as varg:

            name = common.structparse_pop_str_name(
                varg.for_name(),
                default=f"Connection {test_name}/{pctx.yamlidx+1}",
            )

            test_type = common.structparse_pop_enum(
                varg.for_key("type"),
                enum_type=TestType,
                default=TestType.IPERF_TCP,
            )

            try:
                test_type_handler = TestTypeHandler.get(test_type)
            except ValueError:
                raise pctx.value_error(
                    f"{repr(test_type.name)} is not implemented", key="type"
                ) from None

            test_cases = common.structparse_pop_obj(
                varg.for_key("test_cases"),
                construct=_construct_test_cases,
                default=None,
            )

            instances = common.structparse_pop_int(
                varg.for_key("instances"),
                default=1,
                check=lambda val: val > 0,
            )

            reverse = common.structparse_pop_bool(
                varg.for_key("reverse"),
                default=True,
            )

            server = common.structparse_pop_objlist(
                varg.for_key("server"),
                construct=ConfNodeServer.parse,
            )

            client = common.structparse_pop_objlist(
                varg.for_key("client"),
                construct=ConfNodeClient.parse,
            )

            plugins = common.structparse_pop_objlist(
                varg.for_key("plugins"),
                construct=ConfPlugin.parse,
            )

            secondary_network_nad = common.structparse_pop_str(
                varg.for_key("secondary_network_nad"),
                default=None,
            )

            secondary_nad_topologies = common.structparse_pop_obj(
                varg.for_key("secondary_nad_topologies"),
                construct=_construct_secondary_nad_topologies,
                default=("layer3",),
            )

            resource_name = common.structparse_pop_str(
                varg.for_key("resource_name"),
                default=None,
            )

            ip_family = common.structparse_pop_enum(
                varg.for_key("ip_family"),
                enum_type=IpFamily,
                default=IpFamily.IPV4,
            )

            duration_conn = common.structparse_pop_int(
                varg.for_key("duration"),
                default=None,
                check=lambda val: val >= 0,
                description="a duration in seconds",
            )
            if duration_conn == 0:
                duration_conn = 3600

            cpu_request = common.structparse_pop_str(
                varg.for_key("cpu_request"),
                default=None,
            )

            cpu_limit = common.structparse_pop_str(
                varg.for_key("cpu_limit"),
                default=None,
            )

            mem_request = common.structparse_pop_str(
                varg.for_key("mem_request"),
                default=None,
            )

            mem_limit = common.structparse_pop_str(
                varg.for_key("mem_limit"),
                default=None,
            )

            egress_ip = common.structparse_pop_obj(
                varg.for_key("egress_ip"),
                construct=ConfEgressIP.parse,
                default=None,
            )

        if len(server) > 1:
            raise pctx.value_error(
                "currently only one server entry is supported", key="server"
            )

        if len(client) > 1:
            raise pctx.value_error(
                "currently only one client entry is supported", key="client"
            )

        for s in server:
            s._validate(test_type)

        for c in client:
            c._validate(test_type)

        return ConfConnection(
            yamlidx=pctx.yamlidx,
            yamlpath=pctx.yamlpath,
            name=name,
            test_type=test_type,
            test_type_handler=test_type_handler,
            test_cases=test_cases,
            instances=instances,
            reverse=reverse,
            server=server,
            client=client,
            plugins=plugins,
            secondary_nad_topologies=secondary_nad_topologies,
            secondary_network_nad=secondary_network_nad,
            resource_name=resource_name,
            duration=duration_conn,
            ip_family=ip_family,
            cpu_request=cpu_request,
            cpu_limit=cpu_limit,
            mem_request=mem_request,
            mem_limit=mem_limit,
            egress_ip=egress_ip,
            namespace=namespace,
        )


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class ConfRouteAdvertisement(StructParseBase):
    target_vrf: Optional[str]
    frr_configuration_selector: Mapping[str, str]

    def serialize(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "frr_configuration_selector": dict(self.frr_configuration_selector),
        }
        if self.target_vrf is not None:
            data["targetVRF"] = self.target_vrf
        return data

    @staticmethod
    def parse(pctx: StructParseParseContext) -> "ConfRouteAdvertisement":
        with pctx.with_strdict() as varg:
            target_vrf = common.structparse_pop_str(
                varg.for_key("targetVRF"),
                default=None,
                allow_empty=False,
            )
            frr_configuration_selector = common.structparse_pop_obj(
                varg.for_key("frr_configuration_selector"),
                construct=_construct_str_mapping,
            )

        if not frr_configuration_selector:
            raise pctx.value_error(
                "route_advertisement requires a non-empty "
                "frr_configuration_selector",
                key="frr_configuration_selector",
            )

        return ConfRouteAdvertisement(
            yamlidx=pctx.yamlidx,
            yamlpath=pctx.yamlpath,
            target_vrf=target_vrf,
            frr_configuration_selector=frr_configuration_selector,
        )


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class ConfUdnNetwork(StructParseBase):
    name: str
    mode: UdnNetworkMode
    topology: UdnNetworkTopology
    transport: Optional[UdnNetworkTransport]
    uplink_name: Optional[str]
    route_advertisement: Optional[ConfRouteAdvertisement]

    def serialize(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "name": self.name,
            "mode": self.mode.name,
            "topology": self.topology.name,
        }
        if self.transport is not None:
            data["transport"] = self.transport.name
        if self.uplink_name is not None:
            data["uplink_name"] = self.uplink_name
        if self.route_advertisement is not None:
            data["route_advertisement"] = self.route_advertisement.serialize()
        return data

    @staticmethod
    def parse(
        pctx: StructParseParseContext,
        *,
        is_primary: bool,
    ) -> "ConfUdnNetwork":
        default_name = "tft-primary"
        default_topology = (
            UdnNetworkTopology.LAYER3 if is_primary else UdnNetworkTopology.LAYER2
        )

        if pctx.arg is None:
            name = default_name
            mode = UdnNetworkMode.UDN
            topology = default_topology
            transport: Optional[UdnNetworkTransport] = UdnNetworkTransport.OVERLAY
            uplink_name: Optional[str] = None
            route_advertisement: Optional[ConfRouteAdvertisement] = None
        else:
            with pctx.with_strdict() as varg:
                transport_configured = "transport" in varg.vdict
                name = common.structparse_pop_str(
                    varg.for_key("name"),
                    default=default_name,
                    allow_empty=False,
                )
                mode = common.structparse_pop_enum(
                    varg.for_key("mode"),
                    enum_type=UdnNetworkMode,
                    default=UdnNetworkMode.UDN,
                )
                topology = common.structparse_pop_enum(
                    varg.for_key("topology"),
                    enum_type=UdnNetworkTopology,
                    default=default_topology,
                )
                transport = common.structparse_pop_enum(
                    varg.for_key("transport"),
                    enum_type=UdnNetworkTransport,
                    default=None,
                )
                uplink_name = common.structparse_pop_str(
                    varg.for_key("uplink_name"),
                    default=None,
                    allow_empty=False,
                )
                route_advertisement = common.structparse_pop_obj(
                    varg.for_key("route_advertisement"),
                    construct=ConfRouteAdvertisement.parse,
                    default=None,
                )
            if transport is None and topology != UdnNetworkTopology.LOCALNET:
                transport = UdnNetworkTransport.OVERLAY
            if topology == UdnNetworkTopology.LOCALNET and transport_configured:
                raise pctx.value_error(
                    "localnet topology does not support transport",
                    key="transport",
                )

        if topology == UdnNetworkTopology.LOCALNET and is_primary:
            raise pctx.value_error(
                "localnet topology is only supported for secondary networks",
                key="topology",
            )
        if topology == UdnNetworkTopology.LOCALNET and mode != UdnNetworkMode.CUDN:
            raise pctx.value_error(
                "localnet topology requires mode CUDN",
                key="mode",
            )
        if transport == UdnNetworkTransport.NO_OVERLAY and mode != UdnNetworkMode.CUDN:
            raise pctx.value_error(
                "no-overlay transport requires mode CUDN",
                key="mode",
            )
        if transport == UdnNetworkTransport.NO_OVERLAY and (
            not is_primary or topology != UdnNetworkTopology.LAYER3
        ):
            raise pctx.value_error(
                "no-overlay transport is only supported for layer3 primary CUDN",
                key="transport",
            )
        if route_advertisement is not None and (
            transport != UdnNetworkTransport.NO_OVERLAY
        ):
            raise pctx.value_error(
                "route_advertisement requires transport no-overlay",
                key="route_advertisement",
            )
        if uplink_name is not None and (not is_primary or mode != UdnNetworkMode.CUDN):
            raise pctx.value_error(
                "uplink_name is only supported for a primary CUDN",
                key="uplink_name",
            )

        return ConfUdnNetwork(
            yamlidx=pctx.yamlidx,
            yamlpath=pctx.yamlpath,
            name=name,
            mode=mode,
            topology=topology,
            transport=transport,
            uplink_name=uplink_name,
            route_advertisement=route_advertisement,
        )


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class ConfTest(StructParseBaseNamed):
    namespace: str
    test_cases: tuple[TestCaseType, ...]
    duration: int
    pre_provision: bool
    privileged_pod: bool
    capabilities_pod: Mapping[str, tuple[str, ...]]
    runtime_class_name: Optional[str]
    connections: tuple[ConfConnection, ...]
    logs: pathlib.Path
    udn_primary_network: ConfUdnNetwork

    def __post_init__(self) -> None:
        for c in self.connections:
            c._owner_reference.init(self)

    @property
    def config(self) -> "ConfConfig":
        return self._owner_reference.get(ConfConfig)

    def get_all_conn_test_cases(self) -> tuple[TestCaseType, ...]:
        return tuple(
            dict.fromkeys(
                test_case
                for connection in self.connections
                for test_case in connection.get_conn_test_cases()
            )
        )

    def serialize(self) -> dict[str, Any]:
        return {
            **super().serialize(),
            "namespace": self.namespace,
            "test_cases": [t.name for t in self.test_cases],
            "duration": self.duration,
            "pre_provision": self.pre_provision,
            "privileged_pod": self.privileged_pod,
            "capabilities_pod": self.capabilities_pod,
            "runtime_class_name": self.runtime_class_name,
            "connections": [c.serialize() for c in self.connections],
            "logs": str(self.logs),
            "udn_primary_network": self.udn_primary_network.serialize(),
        }

    @staticmethod
    def parse(pctx: StructParseParseContext) -> "ConfTest":

        with pctx.with_strdict() as varg:

            name = common.structparse_pop_str_name(
                varg.for_name(),
                default=f"Test {pctx.yamlidx+1}",
            )

            namespace = common.structparse_pop_str(
                varg.for_key("namespace"),
                default="default",
            )

            test_cases = common.structparse_pop_obj(
                varg.for_key("test_cases"),
                construct=_construct_test_cases,
                construct_default=True,
            )

            duration = common.structparse_pop_int(
                varg.for_key("duration"),
                default=0,
                check=lambda val: val >= 0,
                description="a duration in seconds",
            )
            if duration == 0:
                duration = 3600

            pre_provision = common.structparse_pop_bool(
                varg.for_key("pre_provision"),
                default=False,
            )

            privileged_pod = common.structparse_pop_bool(
                varg.for_key("privileged_pod"),
                default=False,
            )

            capabilities_pod: Mapping[str, tuple[str, ...]] = (
                common.structparse_pop_obj(
                    varg.for_key("capabilities_pod"),
                    construct=_construct_capabilities_pod,
                    default={"add": ()},
                )
            )

            runtime_class_name = common.structparse_pop_str(
                varg.for_key("runtime_class_name"),
                default=None,
                check=validate_runtime_class_name,
            )

            connections = common.structparse_pop_objlist(
                varg.for_key("connections"),
                construct=lambda pctx2: ConfConnection.parse(
                    pctx2,
                    test_name=name,
                    namespace=namespace,
                ),
                allow_empty=False,
            )

            logs = common.structparse_pop_str(
                varg.for_key("logs"),
                default="ft-logs",
            )

            udn_primary_network = common.structparse_pop_obj(
                varg.for_key("udn_primary_network"),
                construct=lambda pctx2: ConfUdnNetwork.parse(
                    pctx2,
                    is_primary=True,
                ),
                construct_default=True,
            )

        return ConfTest(
            yamlidx=pctx.yamlidx,
            yamlpath=pctx.yamlpath,
            name=name,
            namespace=namespace,
            test_cases=tuple(test_cases),
            duration=duration,
            pre_provision=pre_provision,
            privileged_pod=privileged_pod,
            capabilities_pod=capabilities_pod,
            runtime_class_name=runtime_class_name,
            connections=connections,
            logs=pathlib.Path(logs),
            udn_primary_network=udn_primary_network,
        )

    @property
    def logs_abspath(self) -> pathlib.Path:
        return common.path_norm(
            self.logs,
            cwd=self.config.test_config.cwddir,
        )

    @property
    def uses_secondary_network_pod(self) -> bool:
        return any(
            tc.info.uses_secondary_network_pod for tc in self.get_all_conn_test_cases()
        )

    def get_output_file(self) -> pathlib.Path:
        output_base = self.config.test_config.output_base

        if output_base is None:
            timestamp = datetime.datetime.now().strftime("%Y-%m-%d-%H-%M-%S")
            return self.logs_abspath / f"{timestamp}.json"

        path = common.path_norm(
            output_base,
            cwd=self.config.test_config.cwddir,
            preserve_dir=True,
        )
        tft_idx = f"{self.config.tft_idx:03d}"
        if path[-1] == "/":
            base = "result-"
        else:
            base = os.path.basename(path)
            path = os.path.dirname(path)
        return pathlib.Path(os.path.join(path, f"{base}{tft_idx}.json"))


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class ConfConfig(StructParseBase):
    tft: tuple[ConfTest, ...]
    kubeconfig: Optional[str]
    kubeconfig_infra: Optional[str]
    dpu_node_host_label: Optional[str]

    def __post_init__(self) -> None:
        for t in self.tft:
            t._owner_reference.init(self)

    @property
    def test_config(self) -> "TestConfig":
        return self._owner_reference.get(TestConfig)

    @property
    def tft_idx(self) -> int:
        return self.yamlidx

    def serialize(self) -> dict[str, Any]:
        return {
            "tft": [c.serialize() for c in self.tft],
            "kubeconfig": self.kubeconfig,
            "kubeconfig_infra": self.kubeconfig_infra,
            "dpu_node_host_label": self.dpu_node_host_label,
        }

    @staticmethod
    def parse(full_config: Any) -> "ConfConfig":
        pctx = StructParseParseContext(full_config)
        with pctx.with_strdict() as varg:

            tft = common.structparse_pop_objlist(
                varg.for_key("tft"),
                construct=ConfTest.parse,
                allow_empty=False,
            )

            kubeconfig = common.structparse_pop_str(
                varg.for_key("kubeconfig"),
                default=None,
            )

            kubeconfig_infra = common.structparse_pop_str(
                varg.for_key("kubeconfig_infra"),
                default=None,
            )

            dpu_node_host_label = common.structparse_pop_str(
                varg.for_key("dpu_node_host_label"),
                default=None,
            )

        if kubeconfig_infra is not None:
            if kubeconfig is None:
                raise pctx.value_error(
                    "missing parameter when kubeconfig_infra is given",
                    key="kubeconfig",
                )

        return ConfConfig(
            yamlidx=pctx.yamlidx,
            yamlpath=pctx.yamlpath,
            tft=tft,
            kubeconfig=kubeconfig,
            kubeconfig_infra=kubeconfig_infra,
            dpu_node_host_label=dpu_node_host_label,
        )


class TestConfig:
    KUBECONFIG_TENANT: str = "/root/kubeconfig.tenantcluster"
    KUBECONFIG_INFRA: str = "/root/kubeconfig.infracluster"
    KUBECONFIG_SINGLE: str = "/root/kubeconfig.nicmodecluster"
    KUBECONFIG_CX: str = "/root/kubeconfig.smartniccluster"

    full_config: dict[str, Any]
    config: ConfConfig
    configpath: Optional[str]
    configdir: str
    cwddir: str
    _kubeconfig_pair: Optional[tuple[str, Optional[str]]]
    _client_tenant: Optional[K8sClient]
    _client_infra: Optional[K8sClient]
    _lock: threading.Lock
    infra_namespaces: list[str]
    evaluator_config: Optional[str]
    output_base: Optional[str]

    @property
    def mode(self) -> ClusterMode:
        if self.kubeconfig_infra is None:
            return ClusterMode.SINGLE
        return ClusterMode.DPU

    @staticmethod
    def _detect_kubeconfigs(
        *,
        configpath: Optional[str],
        cwd: str,
    ) -> tuple[str, Optional[str]]:

        # Find out what type of cluster are we in.

        err_msg: Optional[str] = None
        kubeconfig: str = ""
        kubeconfig_infra: Optional[str] = None

        if host.local.file_exists(TestConfig.KUBECONFIG_SINGLE):
            kubeconfig = TestConfig.KUBECONFIG_SINGLE
        elif host.local.file_exists(TestConfig.KUBECONFIG_CX):
            kubeconfig = TestConfig.KUBECONFIG_CX
        elif host.local.file_exists(TestConfig.KUBECONFIG_TENANT):
            if host.local.file_exists(TestConfig.KUBECONFIG_INFRA):
                kubeconfig = TestConfig.KUBECONFIG_TENANT
                kubeconfig_infra = TestConfig.KUBECONFIG_INFRA
            else:
                err_msg = f"misses kubeconfig_infra file {repr(TestConfig.KUBECONFIG_INFRA)} while having a kubeconfig {repr(TestConfig.KUBECONFIG_TENANT)}"
        else:
            err_msg = f"neither have any of the default kubeconfig files {repr([TestConfig.KUBECONFIG_SINGLE, TestConfig.KUBECONFIG_CX, TestConfig.KUBECONFIG_TENANT])}"

        if err_msg is not None:
            prefix = f" {repr(configpath)}" if configpath else ""
            raise RuntimeError(
                f"kubeconfig not specified in configuration{prefix} and {err_msg}"
            )

        kubeconfig = common.path_norm(kubeconfig, cwd=cwd)
        kubeconfig_infra = common.path_norm(kubeconfig_infra, cwd=cwd)
        assert kubeconfig
        assert kubeconfig_infra is None or kubeconfig_infra
        return (kubeconfig, kubeconfig_infra)

    def __init__(
        self,
        *,
        full_config: Optional[dict[str, Any]] = None,
        config_path: Optional[str] = None,
        kubeconfigs: Optional[tuple[str, Optional[str]]] = None,
        evaluator_config: Optional[str] = None,
        output_base: Optional[str] = None,
        cwddir: str = ".",
    ) -> None:

        cwddir = common.path_norm(cwddir, cwd=os.getcwd())

        config_path = common.path_norm(config_path, cwd=cwddir)

        if config_path is not None:
            configdir = os.path.dirname(config_path)
        else:
            configdir = cwddir

        if config_path is not None:
            if full_config is not None:
                raise ValueError(
                    "Must either specify a full_config or a config_path argument"
                )
            try:
                with open(config_path, "r") as f:
                    full_config = yaml.safe_load(f)
            except Exception as e:
                raise ValueError(
                    f"Failure to read YAML configuration {repr(config_path)}: {e}"
                )

        if not isinstance(full_config, dict):
            raise ValueError(
                f"invalid config is not a dictionary but {type(full_config)}"
            )

        try:
            config = ConfConfig.parse(full_config)
        except Exception as e:
            p = (f" {repr(config_path)}") if config_path else ""
            raise ValueError(f"invalid configuration{p}: {e}")

        config._owner_reference.init(self)

        self.full_config = full_config
        self.config = config

        self.configdir = configdir
        self.cwddir = cwddir
        self.configpath = config_path

        self._lock = threading.Lock()
        self._client_tenant = None
        self._client_infra = None
        self.infra_namespaces = []

        if not output_base:
            output_base = None
        self.output_base = output_base

        kubconfig_pair: tuple[Optional[str], Optional[str]]
        if kubeconfigs is not None:
            kubconfig_pair = kubeconfigs
            kubeconfigs_cwd = cwddir
        else:
            kubconfig_pair = (self.config.kubeconfig, self.config.kubeconfig_infra)
            kubeconfigs_cwd = configdir
        kubeconfig, kubeconfig_infra = kubconfig_pair
        assert kubeconfig is None or kubeconfig
        assert kubeconfig_infra is None or kubeconfig_infra
        assert kubeconfig_infra is None or kubeconfig is not None
        if kubeconfig is not None:
            self._kubeconfig_pair = (
                common.path_norm(kubeconfig, cwd=kubeconfigs_cwd),
                common.path_norm(kubeconfig_infra, cwd=kubeconfigs_cwd),
            )
        else:
            self._kubeconfig_pair = None

        self.evaluator_config = evaluator_config

    @property
    def kubeconfig(self) -> str:
        kubeconfig, kubeconfig_infra = self._get_kubeconfigs()
        return kubeconfig

    @property
    def kubeconfig_infra(self) -> Optional[str]:
        kubeconfig, kubeconfig_infra = self._get_kubeconfigs()
        return kubeconfig_infra

    @property
    def dpu_node_host_label(self) -> Optional[str]:
        return self.config.dpu_node_host_label

    def _get_kubeconfigs(self) -> tuple[str, Optional[str]]:
        with self._lock:
            return self._get_kubeconfigs_with_lock()

    def _get_kubeconfigs_with_lock(self) -> tuple[str, Optional[str]]:
        if self._kubeconfig_pair is None:
            self._kubeconfig_pair = TestConfig._detect_kubeconfigs(
                configpath=self.configpath,
                cwd=self.cwddir,
            )
        kubeconfig, kubeconfig_infra = self._kubeconfig_pair
        assert kubeconfig
        assert kubeconfig_infra is None or kubeconfig_infra
        assert kubeconfig_infra is None or kubeconfig is not None
        return kubeconfig, kubeconfig_infra

    def client(self, *, tenant: bool) -> K8sClient:
        with self._lock:
            kubeconfig, kubeconfig_infra = self._get_kubeconfigs_with_lock()
            if tenant:
                client = self._client_tenant
            else:
                if kubeconfig_infra is None:
                    raise RuntimeError("TestConfig has no infra client")
                client = self._client_infra

            if client is None:
                if tenant:
                    self._client_tenant = (client := K8sClient(kubeconfig))
                else:
                    self._client_infra = (client := K8sClient(kubeconfig_infra))

            return client

    @property
    def client_tenant(self) -> K8sClient:
        return self.client(tenant=True)

    @property
    def client_infra(self) -> K8sClient:
        return self.client(tenant=False)

    def _system_check_kubeconfig(
        self,
        tenant: bool,
    ) -> None:

        kubeconfig: Optional[str]
        if tenant:
            kubeconfig = self.kubeconfig
            config_name = "kubeconfig"
            config_value = self.config.kubeconfig
        else:
            kubeconfig = self.kubeconfig_infra
            if kubeconfig is None:
                return
            config_name = "kubeconfig_infra"
            config_value = self.config.kubeconfig_infra

        try:
            self.client(tenant=tenant)
        except Exception:
            if not os.path.exists(kubeconfig):
                fail_msg = f"file {repr(kubeconfig)} does not exist"
            else:
                fail_msg = f"file {repr(kubeconfig)} is not a valid KUBECONFIG"
        else:
            return

        msg_path = f" {repr(self.configpath)}" if self.configpath else ""
        msg_source = ""

        if config_value is not None:
            msg_source = f'key ".{config_name}"'
        else:
            msg_source = f"autodetected {config_name}"

        raise ValueError(
            f"configuration{msg_path} is invalid: {msg_source} fails because {fail_msg}"
        )

    def _is_node_ready(self, node_data: dict[str, Any]) -> bool:
        try:
            conditions = node_data["status"]["conditions"]
            if isinstance(conditions, list):
                for cond in conditions:
                    if (
                        isinstance(cond, dict)
                        and cond.get("type") == "Ready"
                        and cond.get("status") == "True"
                    ):
                        return True
        except Exception:
            pass
        return False

    def validate_node_available(self, node_name: str, role: str) -> None:
        node_data = self.client_tenant.oc_get(
            f"node/{node_name}",
            may_fail=True,
        )
        if not isinstance(node_data, dict):
            raise RuntimeError(
                f'{role} node "{node_name}" does not exist or cannot be queried'
            )

        if not self._is_node_ready(node_data):
            raise RuntimeError(f'{role} node "{node_name}" is not available: NotReady')

    def validate_selected_nodes_available(
        self,
        *,
        client_node_name: str,
        server_node_name: str,
    ) -> None:
        checked: set[str] = set()
        nodes_to_check = (
            ("Client", client_node_name),
            ("Server", server_node_name),
        )
        for role, node_name in nodes_to_check:
            if node_name in checked:
                continue
            checked.add(node_name)
            self.validate_node_available(node_name, role)

    def _validate_runtime_classes(self) -> None:
        """Verify every configured RuntimeClass exists on the tenant cluster."""
        runtime_class_names: set[str] = set()
        for tft in self.config.tft:
            if tft.runtime_class_name is not None:
                runtime_class_names.add(tft.runtime_class_name)
            for connection in tft.connections:
                for node in (*connection.server, *connection.client):
                    if node.runtime_class_name is not None:
                        runtime_class_names.add(node.runtime_class_name)
        for runtime_class_name in sorted(runtime_class_names):
            runtime_class = self.client_tenant.oc_get(
                f"runtimeclass.node.k8s.io/{runtime_class_name}",
                may_fail=True,
            )
            if not isinstance(runtime_class, dict):
                raise RuntimeError(
                    f'Kubernetes RuntimeClass "{runtime_class_name}" does not exist '
                    "or cannot be queried on the tenant cluster"
                )

    def system_check(self) -> None:
        self._system_check_kubeconfig(tenant=True)
        self._system_check_kubeconfig(tenant=False)
        self._validate_runtime_classes()

        if self.evaluator_config is not None:
            if not os.path.exists(self.evaluator_config):
                raise ValueError(
                    f"evaluator_config file {shlex.quote(self.evaluator_config)} does not exist"
                )

    def log_config(self, *, logger: logging.Logger = logger) -> None:
        s = json.dumps(self.full_config["tft"])

        with self._lock:
            # In all other cases, accessing kubeconfig will initialize the
            # value.  But for logging, we look at it, and if it's not yet
            # initialized, log that it's unknown yet.
            kubeconfig: Optional[str] = None
            kubeconfig_infra: Optional[str] = None
            if self._kubeconfig_pair:
                kubeconfig, kubeconfig_infra = self._kubeconfig_pair
        if kubeconfig is not None:
            logger.info(f"config: KUBECONFIG={shlex.quote(kubeconfig)}")
        else:
            logger.info(
                "config: KUBECONFIG is not specified in YAML configuration and not (yet) detected"
            )
        if kubeconfig_infra is not None:
            logger.info(f"config: KUBECONFIG_INFRA={shlex.quote(kubeconfig_infra)}")

        if self.evaluator_config is not None:
            logger.info(f"config: EVAL_CONFIG={shlex.quote(self.evaluator_config)}")
        logger.info(f"config: {s}")
        logger.debug(f"config-full: {self.config.serialize_json()}")


@strict_dataclass
@dataclass(frozen=True)
class ConfigDescriptor:
    tc: TestConfig
    tft_idx: int = dataclasses.field(default=-1, kw_only=True)
    test_cases_idx: int = dataclasses.field(default=-1, kw_only=True)
    connections_idx: int = dataclasses.field(default=-1, kw_only=True)

    def _post_check(self) -> None:
        if self.tft_idx < -1 or self.tft_idx >= len(self.tc.config.tft):
            raise ValueError("tft_idx out of range")

        if self.test_cases_idx < -1:
            raise ValueError("test_cases_idx out of range")
        if self.test_cases_idx >= 0:
            if self.tft_idx < 0:
                raise ValueError("test_cases_idx requires tft_idx")
            if self.test_cases_idx >= len(self.get_tft().get_all_conn_test_cases()):
                raise ValueError("test_cases_idx out or range")

        if self.connections_idx < -1:
            raise ValueError("connections_idx out of range")
        if self.connections_idx >= 0:
            if self.tft_idx < 0:
                raise ValueError("connections_idx requires tft_idx")
            if self.connections_idx >= len(
                self.tc.config.tft[self.tft_idx].connections
            ):
                raise ValueError("connections_idx out or range")

    def get_tft(self) -> ConfTest:
        if self.tft_idx < 0:
            raise RuntimeError("No tft_idx set")
        return self.tc.config.tft[self.tft_idx]

    def get_test_case(self) -> TestCaseType:
        if self.test_cases_idx < 0:
            raise RuntimeError("No test_cases_idx set")
        return self.get_tft().get_all_conn_test_cases()[self.test_cases_idx]

    def get_connection(self) -> ConfConnection:
        if self.connections_idx < 0:
            raise RuntimeError("No connections_idx set")
        return self.get_tft().connections[self.connections_idx]

    def get_server(self) -> ConfNodeServer:
        c = self.get_connection()
        assert len(c.server) == 1
        return c.server[0]

    def get_client(self) -> ConfNodeClient:
        c = self.get_connection()
        assert len(c.client) == 1
        return c.client[0]

    def describe_all_tft(self) -> Generator["ConfigDescriptor", None, None]:
        for tft_idx in range(len(self.tc.config.tft)):
            yield ConfigDescriptor(tc=self.tc, tft_idx=tft_idx)

    def describe_all_test_cases(self) -> Generator["ConfigDescriptor", None, None]:
        for test_cases_idx, test_case in enumerate(
            self.get_tft().get_all_conn_test_cases()
        ):
            if (
                self.connections_idx >= 0
                and test_case not in self.get_connection().get_conn_test_cases()
            ):
                continue
            yield ConfigDescriptor(
                tc=self.tc,
                tft_idx=self.tft_idx,
                connections_idx=self.connections_idx,
                test_cases_idx=test_cases_idx,
            )

    def describe_all_connections(self) -> Generator["ConfigDescriptor", None, None]:
        for connections_idx, connection in enumerate(self.get_tft().connections):
            if (
                self.test_cases_idx >= 0
                and self.get_test_case() not in connection.get_conn_test_cases()
            ):
                continue
            yield ConfigDescriptor(
                tc=self.tc,
                tft_idx=self.tft_idx,
                test_cases_idx=self.test_cases_idx,
                connections_idx=connections_idx,
            )
