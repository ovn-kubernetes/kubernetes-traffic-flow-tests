# SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
# SPDX-License-Identifier: Apache-2.0

import dataclasses
import threading
import typing

from ktoolbox import common

import testConfig
import tftbase

from tftbase import PodInfo
from tftbase import TestMetadata


@common.strict_dataclass
@dataclasses.dataclass(frozen=True, kw_only=True)
class TestSettings:
    """Settings shared by the server, client, and monitors of one execution.

    cfg_descr identifies the test case and configured connection;
    instance_index distinguishes repeated instances, reverse selects the
    traffic direction, and target_access_mode selects how to reach the server.
    ip_family is the connection's request and may be DUAL_STACK.
    active_ip_family is the concrete IPv4 or IPv6 family for this execution.
    It remains fixed: dual-stack creates separate settings for each family.
    The events synchronize server readiness and client completion.
    """

    cfg_descr: testConfig.ConfigDescriptor
    instance_index: int
    reverse: bool
    target_access_mode: tftbase.TargetAccessMode = tftbase.TargetAccessMode.IP
    secondary_nad_topology: typing.Optional[str] = None
    active_ip_family: tftbase.IpFamily = tftbase.IpFamily.IPV4

    event_server_alive: threading.Event = dataclasses.field(
        init=False, default_factory=threading.Event
    )

    event_client_finished: threading.Event = dataclasses.field(
        init=False, default_factory=threading.Event
    )

    def _post_check(self) -> None:
        # As threading.Lock is not a regular type, @strict_dataclass
        # cannot handle fields of it. Set the attribute here.
        self._lock: threading.Lock
        object.__setattr__(self, "_lock", threading.Lock())

        # Access some properties here. We would get an exception early on, if
        # there is something wrong.
        self.connection
        self.test_case_id.info
        self._node_server
        self.node_client
        self._validate_selected_nodes_available

    @property
    def _validate_selected_nodes_available(self) -> None:
        self.cfg_descr.tc.validate_selected_nodes_available(
            client_node_name=self.node_client.name,
            server_node_name=self.node_server.name,
        )

    @property
    def _node_server(self) -> testConfig.ConfNodeServer:
        # For now, only one server/client is supported and TestConfig already
        # enforces that. Do tuple-unpacking here, to further assert that there
        # is only one server/client.
        (c_server,) = self.connection.server
        return c_server

    @property
    def node_client(self) -> testConfig.ConfNodeBase:
        # For now, only one server/client is supported and TestConfig already
        # enforces that. Do tuple-unpacking here, to further assert that there
        # is only one server/client.
        (c_client,) = self.connection.client
        if self.test_case_id.info.is_same_node:
            return self._node_server
        return c_client

    @property
    def node_server(self) -> testConfig.ConfNodeBase:
        return self._node_server

    @property
    def clmo_barrier(self) -> threading.Barrier:
        with self._lock:
            b = getattr(self, "_clmo_barrier", None)
            if b is None:
                raise RuntimeError(
                    "Cannot access the client-monitor barrier before calling initialize_clmo_barrier()"
                )
            return typing.cast(threading.Barrier, b)

    def initialize_clmo_barrier(self, parties: int) -> None:
        with self._lock:
            if hasattr(self, "_clmo_barrier"):
                raise RuntimeError("initialize_clmo_barrier() can only be called once")

            b = threading.Barrier(parties=parties)

            # TestSettings is for the most part an immutable, frozen object.
            # Here we lie about it. We do initialize the _clmo_barrier only
            # during initialize_clmo_barrier().
            #
            # Note that clmo_barrier will raise an exception if called before
            # initializing it. So you will only ever see one instance of the
            # barrier that never changes. That almost counts as "immutable".
            object.__setattr__(self, "_clmo_barrier", b)

    @property
    def connection(self) -> testConfig.ConfConnection:
        return self.cfg_descr.get_connection()

    @property
    def test_case_id(self) -> tftbase.TestCaseType:
        return self.cfg_descr.get_test_case()

    @property
    def server_is_tenant(self) -> bool:
        # TODO: Handle Case when not tenant
        return True

    @property
    def client_is_tenant(self) -> bool:
        # TODO: Handle Case when not tenant
        return True

    @property
    def server_index(self) -> int:
        # TODO: Add task indexing
        return self.instance_index

    @property
    def client_index(self) -> int:
        # TODO: Add task indexing
        return self.instance_index

    @property
    def server_pod_type(self) -> tftbase.PodType:
        return self.test_case_id.info.get_server_pod_type(self.node_server.pod_type)

    @property
    def client_pod_type(self) -> tftbase.PodType:
        return self.test_case_id.info.get_client_pod_type(self.node_client.pod_type)

    @property
    def ip_family(self) -> tftbase.IpFamily:
        return self.connection.ip_family

    @property
    def connection_mode(self) -> tftbase.ConnectionMode:
        return self.test_case_id.info.connection_mode

    @property
    def secondary_nad_topology_label(self) -> typing.Optional[str]:
        # A single topology keeps the existing log and result format.
        if (
            self.secondary_nad_topology is not None
            and len(self.connection.get_secondary_nad_topologies(self.test_case_id)) > 1
        ):
            return self.secondary_nad_topology
        return None

    def get_test_info(self, *, client_pod_name: str, server_pod_name: str) -> str:
        target_access_name = self.target_access_mode.name
        if (
            self.target_access_mode == tftbase.TargetAccessMode.IP
            and self.connection_mode
            in (
                tftbase.ConnectionMode.NODE_PORT_IP,
                tftbase.ConnectionMode.NODE_PORT_SERVER_IP,
            )
        ):
            target_access_name = tftbase.ConnectionMode.CLUSTER_IP.name
        topology = (
            f", secondary-nad-topology={self.secondary_nad_topology_label}"
            if self.secondary_nad_topology_label is not None
            else ""
        )
        return f"""type={self.connection.test_type.name}, test-case={self.test_case_id.name}, ip_family={self.active_ip_family.name}: {self.client_pod_type.name} pod to {self.connection_mode.name} to {self.server_pod_type.name} pod - {self.test_case_id.info.node_location}, target-access={target_access_name}{topology}
        Client Pod: {client_pod_name}
        Client Node: {self.node_client.name}
            Tenant={self.client_is_tenant}
            Index={self.client_index}
        Server Pod: {server_pod_name}
        Server Node: {self.node_server.name}
            Exec Persistence: {self.node_server.is_persistent_server}
            Tenant={self.server_is_tenant}
            Index={self.server_index}"""

    def get_test_str(self) -> str:
        direction = ""
        if self.reverse:
            direction = "-REV"
        target_access = ""
        if self.target_access_mode != tftbase.get_default_target_access_mode(
            self.connection_mode
        ):
            target_access = f"-{self.target_access_mode.name}"
        topology = (
            f"-{self.secondary_nad_topology_label}"
            if self.secondary_nad_topology_label
            else ""
        )
        return f"{self.test_case_id.name}-{self.client_pod_type.name}_TO_{self.connection_mode.name}_TO_{self.server_pod_type.name}-{self.test_case_id.info.node_location}{direction}{target_access}{topology}-{self.active_ip_family.name}"

    def get_test_metadata(
        self,
        *,
        client_pod_name: str = "",
        server_pod_name: str = "",
    ) -> TestMetadata:
        return TestMetadata(
            tft_idx=self.cfg_descr.tft_idx,
            test_cases_idx=self.cfg_descr.test_cases_idx,
            connections_idx=self.cfg_descr.connections_idx,
            test_case_id=self.test_case_id,
            test_type=self.connection.test_type,
            reverse=self.reverse,
            target_access_mode=self.target_access_mode,
            secondary_nad_topology=self.secondary_nad_topology_label,
            server=PodInfo(
                name=self.node_server.name,
                pod_type=self.server_pod_type,
                is_tenant=self.server_is_tenant,
                index=self.server_index,
                pod_name=server_pod_name,
            ),
            client=PodInfo(
                name=self.node_client.name,
                pod_type=self.client_pod_type,
                is_tenant=self.client_is_tenant,
                index=self.client_index,
                pod_name=client_pod_name,
            ),
            active_ip_family=self.active_ip_family,
            expects_blocked=self.test_case_id.info.expects_blocked,
            num_instances=self.connection.instances,
        )
