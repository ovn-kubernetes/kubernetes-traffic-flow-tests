# SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
# SPDX-License-Identifier: Apache-2.0

import concurrent.futures
import dataclasses
import json
import logging
import print_results
import task
import time as _time

from pathlib import Path

from ktoolbox import common
from ktoolbox import host
from ktoolbox import kjinja2

import testConfig
import tftbase

from evaluator import Evaluator
from task import Task
from testConfig import ConfigDescriptor
from testSettings import TestSettings
from tftbase import ConnectionMode
from tftbase import TftResult
from tftbase import TftResults

logger = common.ExtendedLogger("tft." + __name__)


class TrafficFlowTests:
    def __init__(self, *, no_cleanup: int = 0) -> None:
        self._no_cleanup = no_cleanup
        # Only namespaces created by this run may be deleted during cleanup.
        self._udn_namespaces: dict[str, bool] = {}
        self._udn_setup_done: bool = False

    def _uses_base_namespace(self, cfg_descr: ConfigDescriptor) -> bool:
        return any(
            tc.uses_base_namespace
            for tc in cfg_descr.get_tft().get_all_conn_test_cases()
        )

    def _configure_namespace(
        self, cfg_descr: ConfigDescriptor, *, namespace: str | None = None
    ) -> bool:
        if namespace is None:
            namespace = cfg_descr.get_tft().namespace
        client = cfg_descr.tc.client_tenant

        existing = client.oc_get(
            f"namespace/{namespace}", may_fail=True, namespace=None
        )
        if not existing:
            logger.info(f"Namespace {namespace} not found, creating it")
            client.oc(f"create ns {namespace}", die_on_error=True, namespace=None)

        logger.info(f"Configuring namespace {namespace}")
        client.oc(
            f"label ns --overwrite {namespace} pod-security.kubernetes.io/enforce=privileged \
                                        pod-security.kubernetes.io/enforce-version=v1.24 \
                                        security.openshift.io/scc.podSecurityLabelSync=false",
            die_on_error=True,
        )
        return not existing

    def _wait_for_cudn_transport_accepted(
        self,
        cfg_descr: ConfigDescriptor,
        cudn_name: str,
    ) -> None:
        client = cfg_descr.tc.client_tenant
        deadline = _time.monotonic() + tftbase.UDN_TRANSPORT_ACCEPTED_TIMEOUT
        while _time.monotonic() < deadline:
            data = (
                client.oc_get(
                    f"clusteruserdefinednetwork/{cudn_name}",
                    may_fail=True,
                )
                or {}
            )
            conditions = data.get("status", {}).get("conditions", [])
            if isinstance(conditions, list):
                for condition in conditions:
                    if (
                        isinstance(condition, dict)
                        and condition.get("type") == "TransportAccepted"
                    ):
                        if condition.get("status") == "True":
                            return
                        break
            _time.sleep(2)
        logger.info(
            f"ClusterUserDefinedNetwork/{cudn_name} TransportAccepted not True, continuing"
        )

    def _setup_udn_route_advertisements(
        self,
        cfg_descr: ConfigDescriptor,
        *,
        network: testConfig.ConfUdnNetwork,
        network_name: str,
        network_label: str,
    ) -> None:
        route_advertisement = network.route_advertisement
        if route_advertisement is None:
            logger.info(
                "No no-overlay RouteAdvertisements configuration provided; "
                f"not creating RouteAdvertisements for {network_name}"
            )
            return

        client = cfg_descr.tc.client_tenant
        in_template = tftbase.get_manifest("udn-route-advertisements.yaml.j2")
        out_yaml = tftbase.get_manifest_renderpath(
            f"udn-route-advertisements-{network_label}.yaml"
        )
        _j = json.dumps
        kjinja2.render_file(
            in_template,
            {
                "network_name": _j(network_name),
                "network_label": _j(network_label),
                "has_target_vrf": route_advertisement.target_vrf is not None,
                "target_vrf": _j(route_advertisement.target_vrf or ""),
                "frr_configuration_selector": [
                    (_j(k), _j(v))
                    for k, v in route_advertisement.frr_configuration_selector.items()
                ],
            },
            out_file=out_yaml,
        )
        logger.info(
            f'Generate {network_label} RouteAdvertisements "{out_yaml}" '
            f'(from "{in_template}")'
        )
        client.oc(f"apply -f {out_yaml}", die_on_error=True)

    def _setup_udn_network(
        self,
        cfg_descr: ConfigDescriptor,
        *,
        udn_ns: str,
        resource_name: str | None,
        network: testConfig.ConfUdnNetwork,
        network_name: str,
        is_primary: bool,
        subnets: tuple[tuple[str, int], ...],
        ipam_mode: str | None,
    ) -> None:
        client = cfg_descr.tc.client_tenant
        network_label = network_name
        topology_name = tftbase.get_udn_network_topology_name(network.topology)
        transport_name = tftbase.get_udn_network_transport_name(network.transport)
        is_localnet = network.topology == tftbase.UdnNetworkTopology.LOCALNET
        is_no_overlay = network.transport == tftbase.UdnNetworkTransport.NO_OVERLAY
        physical_network_name = (
            tftbase.get_cudn_localnet_physical_network() if is_localnet else ""
        )
        no_overlay_outbound_snat = ""
        no_overlay_routing = ""
        routing_managed = False
        if is_no_overlay:
            routing_managed = tftbase.get_udn_no_overlay_routing_managed()
            no_overlay_outbound_snat = (
                "Enabled"
                if tftbase.get_udn_no_overlay_outbound_snat_enabled()
                else "Disabled"
            )
            no_overlay_routing = "Managed" if routing_managed else "Unmanaged"
        if routing_managed and network.route_advertisement is not None:
            raise RuntimeError(
                "route_advertisement requires "
                "TFT_UDN_NO_OVERLAY_ROUTING_MANAGED=false"
            )
        uplink_name = network.uplink_name or ""
        template_name = (
            "cudn.yaml.j2"
            if network.mode == tftbase.UdnNetworkMode.CUDN
            else "udn.yaml.j2"
        )
        in_template = tftbase.get_manifest(template_name)
        out_yaml = tftbase.get_manifest_renderpath(
            f"{network.mode.name.lower()}-{network_label}.yaml"
        )
        _j = json.dumps
        kjinja2.render_file(
            in_template,
            {
                "has_resource_name": resource_name is not None,
                "resource_name": _j(resource_name or ""),
                "network_name": _j(network_name),
                "network_label": _j(network_label),
                "name_space": _j(udn_ns),
                "topology": _j(topology_name),
                "topology_name": topology_name,
                "network_type": _j("Primary" if is_primary else "Secondary"),
                "has_ipam_mode": ipam_mode is not None,
                "ipam_mode": _j(ipam_mode or ""),
                "has_subnets": ipam_mode in (None, "Enabled"),
                "subnets": [
                    {"cidr": _j(cidr), "host_subnet": host_subnet}
                    for cidr, host_subnet in subnets
                ],
                "physical_network_name": _j(physical_network_name),
                "transport_name": transport_name,
                "no_overlay_outbound_snat": _j(no_overlay_outbound_snat),
                "no_overlay_routing": _j(no_overlay_routing),
                "has_uplink": bool(uplink_name),
                "uplink_name": _j(uplink_name),
            },
            out_file=out_yaml,
        )
        logger.info(f'Generate {network_label} "{out_yaml}" (from "{in_template}")')
        client.oc(f"apply -f {out_yaml}", die_on_error=True)
        if is_no_overlay and not routing_managed:
            self._setup_udn_route_advertisements(
                cfg_descr,
                network=network,
                network_name=network_name,
                network_label=network_label,
            )
        if is_no_overlay:
            self._wait_for_cudn_transport_accepted(cfg_descr, network_name)

    def _get_udn_namespaces(self, cfg_descr: ConfigDescriptor) -> tuple[str, ...]:
        """Include the second namespace only when UDN-to-UDN cases are selected."""
        tft = cfg_descr.get_tft()
        namespaces: tuple[str, ...] = (tftbase.get_udn_namespace(tft.namespace),)
        if any(
            tc.info.server_uses_other_primary_network
            for tc in tft.get_all_conn_test_cases()
        ):
            namespaces += (tftbase.get_udn_namespace(tft.namespace, other=True),)
        return namespaces

    def _setup_udn_namespace(
        self,
        cfg_descr: ConfigDescriptor,
        udn_ns: str,
        *,
        needs_primary: bool,
    ) -> None:
        """Share namespace creation, primary-label validation, and security setup.

        Track creation separately so cleanup preserves reused namespaces.
        """
        client = cfg_descr.tc.client_tenant
        self._udn_namespaces[udn_ns] = False

        ns_data = client.oc_get(f"namespace/{udn_ns}", may_fail=True)
        if ns_data is not None:
            if needs_primary:
                labels = ns_data.get("metadata", {}).get("labels", {})
                if "k8s.ovn.org/primary-user-defined-network" not in labels:
                    raise RuntimeError(
                        f"Namespace {udn_ns} exists without the "
                        f"k8s.ovn.org/primary-user-defined-network label. "
                        f"Delete it and retry."
                    )
        else:
            ns_yaml = tftbase.get_manifest_renderpath(f"{udn_ns}-namespace.yaml")
            with open(ns_yaml, "w") as f:
                f.write(
                    f"apiVersion: v1\nkind: Namespace\nmetadata:\n  name: {udn_ns}\n"
                )
                if needs_primary:
                    # OVN requires this label when the namespace is created.
                    f.write("  labels:\n")
                    f.write('    k8s.ovn.org/primary-user-defined-network: ""\n')
            client.oc(f"apply -f {ns_yaml}", die_on_error=True)
            self._udn_namespaces[udn_ns] = True

        self._configure_namespace(cfg_descr, namespace=udn_ns)

    def _setup_existing_primary_cudn(
        self,
        cfg_descr: ConfigDescriptor,
        udn_ns: str,
        cudn_name: str,
    ) -> None:
        """Apply the same existing-CUDN validation and attachment to either namespace.

        Label the test namespace without modifying the user-owned CUDN.
        """
        client = cfg_descr.tc.client_tenant
        logger.info(
            "Configuring existing "
            f"ClusterUserDefinedNetwork/{cudn_name} "
            f"for namespace {udn_ns}"
        )
        cudn = client.oc_get(
            f"clusteruserdefinednetwork/{cudn_name}",
            namespace=None,
            die_on_error=True,
        )
        if cudn is None:
            raise RuntimeError(
                f"Failed to get existing ClusterUserDefinedNetwork/{cudn_name}"
            )
        cudn_spec = cudn.get("spec")
        network_spec = (
            cudn_spec.get("network", {}) if isinstance(cudn_spec, dict) else {}
        )
        topology = network_spec.get("topology", "")
        if (
            topology not in ("Layer2", "Layer3")
            or network_spec.get(topology.lower(), {}).get("role") != "Primary"
        ):
            raise RuntimeError(
                f"ClusterUserDefinedNetwork/{cudn_name} "
                "must have role Primary in its configured Layer2 or Layer3 topology"
            )
        namespace_selector = (
            cudn_spec.get("namespaceSelector") if isinstance(cudn_spec, dict) else None
        )
        if not isinstance(namespace_selector, dict):
            raise RuntimeError(
                "Existing "
                f"ClusterUserDefinedNetwork/{cudn_name} "
                "has no namespace selector"
            )
        if namespace_selector.get("matchExpressions"):
            raise RuntimeError(
                f"ClusterUserDefinedNetwork/{cudn_name} only supports "
                "namespace selectors with matchLabels"
            )
        # Match the namespace to the CUDN without changing its existing selection.
        match_labels = namespace_selector.get("matchLabels", {})
        if match_labels:
            client.oc(
                [
                    "label",
                    "namespace",
                    udn_ns,
                    "--overwrite",
                    *(f"{key}={value}" for key, value in match_labels.items()),
                ],
                namespace=None,
                die_on_error=True,
            )

    def _setup_udn(self, cfg_descr: ConfigDescriptor) -> None:
        tft = cfg_descr.get_tft()
        needs_primary = any(tc.is_udn_primary for tc in tft.get_all_conn_test_cases())
        secondary_networks: dict[str, tftbase.UDNSecondaryNetworkSpec] = {}
        for test_case in tft.get_all_conn_test_cases():
            network = test_case.udn_network_spec
            if network is not None:
                secondary_networks[network.name] = network

        if not needs_primary and not secondary_networks:
            return

        udn_ns = tftbase.get_udn_namespace(tft.namespace)
        existing_primary_cudn = (
            tftbase.get_existing_primary_cudn() if needs_primary else None
        )
        needs_other_primary = any(
            tc.info.server_uses_other_primary_network
            for tc in tft.get_all_conn_test_cases()
        )
        existing_other_primary_cudn = (
            tftbase.get_existing_other_primary_cudn() if needs_other_primary else None
        )
        for cudn_name in (existing_primary_cudn, existing_other_primary_cudn):
            if cudn_name is not None and cudn_name in secondary_networks:
                raise RuntimeError(
                    "TFT cannot create a secondary network with the same name as "
                    f"the existing primary CUDN: {cudn_name}"
                )
        if needs_other_primary:
            primary_name = existing_primary_cudn
            other_name = existing_other_primary_cudn
            # Config mode determines generated names, not existing CUDN eligibility.
            if tft.udn_primary_network.mode == tftbase.UdnNetworkMode.CUDN:
                primary_name = primary_name or tft.udn_primary_network.name
                other_name = other_name or f"{tft.udn_primary_network.name}-2"
            if primary_name is not None and primary_name == other_name:
                raise RuntimeError(
                    "UDN-to-UDN tests require two distinct primary CUDNs: "
                    f"{primary_name} is selected for both networks"
                )

        logger.info(f"Setting up UDN in namespace {udn_ns}")

        # Only annotate the UDN with a resource name if every connection agrees
        # on the same value. A missing resource_name in any connection means that
        # connection doesn't need SR-IOV for the UDN.
        resource_names = {c.resource_name for c in tft.connections}
        resource_name = (
            resource_names.pop()
            if len(resource_names) == 1 and None not in resource_names
            else None
        )

        self._setup_udn_namespace(cfg_descr, udn_ns, needs_primary=needs_primary)

        if needs_primary:
            if existing_primary_cudn is not None:
                self._setup_existing_primary_cudn(
                    cfg_descr, udn_ns, existing_primary_cudn
                )
            else:
                self._setup_udn_network(
                    cfg_descr,
                    udn_ns=udn_ns,
                    resource_name=resource_name,
                    network=tft.udn_primary_network,
                    network_name=tft.udn_primary_network.name,
                    is_primary=True,
                    subnets=tftbase.get_udn_primary_subnets(),
                    ipam_mode=None,
                )

        for network in secondary_networks.values():
            network_config = dataclasses.replace(
                tft.udn_primary_network,
                mode=network.mode,
                topology=network.topology,
                transport=network.transport,
                uplink_name=None,
                route_advertisement=None,
            )
            self._setup_udn_network(
                cfg_descr,
                udn_ns=udn_ns,
                resource_name=resource_name,
                network=network_config,
                network_name=network.name,
                is_primary=False,
                subnets=((network.get_cidr(), tftbase.UDN_DEFAULT_HOST_SUBNET),),
                ipam_mode=(
                    network.get_ipam_mode()
                    if network.get_ipam_mode is not None
                    else None
                ),
            )

        if needs_other_primary:
            other_ns = tftbase.get_udn_namespace(tft.namespace, other=True)
            self._setup_udn_namespace(cfg_descr, other_ns, needs_primary=True)
            if existing_other_primary_cudn is not None:
                self._setup_existing_primary_cudn(
                    cfg_descr, other_ns, existing_other_primary_cudn
                )
            else:
                # Generate from TFT settings, not from the client's existing CUDN.
                other_network = dataclasses.replace(
                    tft.udn_primary_network,
                    name=f"{tft.udn_primary_network.name}-2",
                )
                self._setup_udn_network(
                    cfg_descr,
                    udn_ns=other_ns,
                    resource_name=resource_name,
                    network=other_network,
                    network_name=other_network.name,
                    is_primary=True,
                    subnets=tftbase.get_udn_primary_other_subnets(),
                    ipam_mode=None,
                )

        self._udn_setup_done = True

    def _setup_secondary_nad(self, cfg_descr: ConfigDescriptor) -> None:
        tft = cfg_descr.get_tft()
        networks: dict[str, tuple[str, tuple[str, ...], set[tftbase.IpFamily]]] = {}
        for connection_descr in cfg_descr.describe_all_connections():
            conn = connection_descr.get_connection()
            test_cases = conn.get_conn_test_cases()
            if not any(tc.uses_base_namespace for tc in test_cases):
                continue
            if (
                not any(
                    not tc.is_udn
                    and tc.info.connection_mode
                    in (
                        tftbase.ConnectionMode.MULTI_HOME,
                        tftbase.ConnectionMode.MNP_2ND_ALLOW,
                        tftbase.ConnectionMode.MNP_2ND_DENY,
                        tftbase.ConnectionMode.MNP_PRIMARY_DENY,
                    )
                    for tc in test_cases
                )
                and conn.secondary_network_nad is None
            ):
                continue

            server_nad = conn.server[0].effective_secondary_network_nad
            client_nad = conn.client[0].effective_secondary_network_nad
            if server_nad is not None or client_nad is not None:
                continue

            # Several cases may share the same NAD; create each NAD only once
            nad_topologies = {
                conn.get_secondary_network_nad(topology): topology
                for test_case in test_cases
                for topology in conn.get_secondary_nad_topologies(test_case)
                if topology is not None
            }
            for nad, topology in nad_topologies.items():
                _, _, families = networks.setdefault(
                    nad, (topology, conn.secondary_nad_topologies, set())
                )
                families.update(conn.ip_family.ip_families())

        for nad, (topology, topologies, families) in networks.items():
            namespace, nad_name = nad.split("/", 1)
            client = cfg_descr.tc.client_tenant

            existing = client.oc_get(
                f"network-attachment-definition/{nad_name}",
                namespace=namespace,
                may_fail=True,
            )
            if existing is not None:
                continue

            logger.info(f"Creating secondary NAD {nad} in namespace {namespace}")

            resource_names = {c.resource_name for c in tft.connections}
            resource_name = (
                resource_names.pop()
                if len(resource_names) == 1 and None not in resource_names
                else None
            )

            _j = json.dumps
            in_template = tftbase.get_manifest("secondary-nad.yaml.j2")
            out_yaml = tftbase.get_manifest_renderpath("secondary-nad.yaml")
            kjinja2.render_file(
                in_template,
                {
                    "nad_name": _j(nad_name),
                    "name_space": _j(namespace),
                    "net_attach_def_name": _j(nad),
                    "subnets": _j(
                        tftbase.get_secondary_nad_subnets(
                            topology, topologies, frozenset(families)
                        )
                    ),
                    "mtu": tftbase.get_secondary_nad_mtu(),
                    "topology": _j(topology),
                    "has_resource_name": resource_name is not None,
                    "resource_name": _j(resource_name or ""),
                },
                out_file=out_yaml,
            )
            client.oc(f"apply -f {out_yaml}", die_on_error=True)

    def _cleanup_secondary_nad(self, cfg_descr: ConfigDescriptor) -> None:
        tft = cfg_descr.get_tft()
        namespaces = {tft.namespace}
        namespaces.update(
            conn.effective_secondary_network_nad.split("/", 1)[0]
            for conn in tft.connections
        )
        client = cfg_descr.tc.client_tenant
        for namespace in sorted(namespaces):
            client.oc(
                "delete network-attachment-definition -l tft-tests=secondary-nad",
                namespace=namespace,
                may_fail=True,
            )

    def _cleanup_multi_network_policies(
        self,
        cfg_descr: ConfigDescriptor,
        force_cleanup: bool = False,
    ) -> None:
        namespace = cfg_descr.get_tft().namespace
        client = cfg_descr.tc.client_tenant
        if force_cleanup:
            namespaces = [namespace]
            if self._udn_setup_done:
                namespaces.extend(self._udn_namespaces)
        elif cfg_descr.get_test_case().is_udn:
            namespaces = [tftbase.get_udn_namespace(namespace)]
        else:
            namespaces = [namespace]
        for ns in namespaces:
            logger.info(
                f"Cleaning multi-networkpolicies and networkpolicies with label tft-tests in namespace {ns}"
            )
            client.oc(
                "delete multi-networkpolicies -l tft-tests",
                namespace=ns,
                may_fail=True,
                check_success=client.check_success_delete_ignore_noexist(
                    "multi-networkpolicies"
                ),
            )
            client.oc(
                "delete networkpolicies -l tft-tests",
                namespace=ns,
                may_fail=True,
                check_success=client.check_success_delete_ignore_noexist(
                    "networkpolicies"
                ),
            )

        client.oc(
            "delete adminnetworkpolicies -l tft-tests",
            namespace=None,
            may_fail=True,
            check_success=client.check_success_delete_ignore_noexist(
                "adminnetworkpolicies"
            ),
        )

    def _cleanup_udn_resources(
        self,
        cfg_descr: ConfigDescriptor,
        udn_namespaces: dict[str, bool],
    ) -> None:
        """Clean both namespaces before deleting cluster-scoped network resources."""
        client = cfg_descr.tc.client_tenant
        for udn_ns, delete_namespace in udn_namespaces.items():
            client.oc(
                "delete userdefinednetwork -l tft-tests",
                namespace=udn_ns,
                may_fail=True,
            )
            if delete_namespace:
                client.oc(
                    f"delete namespace {udn_ns}",
                    namespace=None,
                    may_fail=True,
                )
                client.oc(
                    f"wait --for=delete namespace/{udn_ns} --timeout=120s",
                    namespace=None,
                    may_fail=True,
                )
        client.oc(
            "delete routeadvertisements -l tft-tests",
            namespace=None,
            may_fail=True,
        )
        client.oc(
            "delete clusteruserdefinednetwork -l tft-tests --timeout=120s",
            namespace=None,
            may_fail=True,
        )

    def _cleanup_stale_udn(self, cfg_descr: ConfigDescriptor) -> None:
        client = cfg_descr.tc.client_tenant
        namespaces = {
            ns: False
            for ns in self._get_udn_namespaces(cfg_descr)
            if client.oc_get(f"namespace/{ns}", may_fail=True) is not None
        }
        self._cleanup_udn_resources(cfg_descr, namespaces)

    def _cleanup_previous_testspace(
        self, cfg_descr: ConfigDescriptor, force_cleanup: bool = False
    ) -> None:
        pre_provision = cfg_descr.get_tft().pre_provision
        namespace = cfg_descr.get_tft().namespace
        client = cfg_descr.tc.client_tenant
        if not pre_provision or force_cleanup:
            logger.info(
                f"Cleaning pods and services with label tft-tests in namespace {namespace}"
            )
            client.oc("delete pods -l tft-tests", namespace=namespace)
            client.oc("delete services -l tft-tests", namespace=namespace)
            self._cleanup_multi_network_policies(cfg_descr, force_cleanup=force_cleanup)
            if force_cleanup:
                self._cleanup_secondary_nad(cfg_descr)

            if self._udn_setup_done:
                for udn_ns in self._udn_namespaces:
                    client.oc("delete pods -l tft-tests", namespace=udn_ns)
                    client.oc("delete services -l tft-tests", namespace=udn_ns)

            logger.info(
                f"Cleaning external containers {task.EXTERNAL_PERF_SERVER}* (if present)"
            )
            r_names = host.local.run(
                f"podman ps -a --filter name=^{task.EXTERNAL_PERF_SERVER} --format '{{{{.Names}}}}'",
                log_level_fail=logging.DEBUG,
            )
            for cname in r_names.out.split():
                host.local.run(
                    f"podman rm --force {cname}",
                    log_level_fail=logging.DEBUG,
                )

            logger.info("Cleaning EgressIP resources (if present)")
            client.oc(
                "delete egressip -l tft-tests",
                namespace=None,
                may_fail=True,
            )
            r = client.oc(
                "get nodes -l tft-tests-egress-node=true -o jsonpath='{.items[*].metadata.name}'",
                namespace=None,
                may_fail=True,
            )
            if r.success and r.out.strip():
                for node_name in r.out.strip().split():
                    client.oc(
                        f"label node {node_name} k8s.ovn.org/egress-assignable- tft-tests-egress-node-",
                        namespace=None,
                        may_fail=True,
                    )
        else:
            connection_mode = cfg_descr.get_test_case().info.connection_mode
            if connection_mode in (
                ConnectionMode.MNP_2ND_DENY,
                ConnectionMode.MNP_2ND_ALLOW,
                ConnectionMode.MNP_PRIMARY_DENY,
                ConnectionMode.ANP_ALLOW,
                ConnectionMode.ANP_DENY,
                ConnectionMode.ANP_PASS_NP_DENY,
                ConnectionMode.NP_DENY,
                ConnectionMode.NP_ALLOW,
                ConnectionMode.NP_NS_SELECTOR_ALLOW,
            ):
                self._cleanup_multi_network_policies(cfg_descr)
            if connection_mode == ConnectionMode.LOAD_BALANCER:
                lb_namespaces = [namespace]
                if cfg_descr.get_test_case().is_udn and self._udn_setup_done:
                    lb_namespaces.extend(self._udn_namespaces)
                for ns in lb_namespaces:
                    logger.info(f"Cleaning LoadBalancer services in namespace {ns}")
                    client.oc(
                        "delete services -l tft-svc-type=loadbalancer",
                        namespace=ns,
                    )

    def _cleanup_udn(self, cfg_descr: ConfigDescriptor) -> None:
        if not self._udn_namespaces:
            return
        self._cleanup_udn_resources(cfg_descr, self._udn_namespaces)
        self._udn_namespaces.clear()
        self._udn_setup_done = False

    def _create_log_paths_from_tests(self, test: testConfig.ConfTest) -> Path:
        log_file = test.get_output_file()
        log_file.parent.mkdir(parents=True, exist_ok=True)
        logger.info(f"Logs will be written to {log_file}")
        return log_file

    def _final_cleanup(self, cfg_descr: ConfigDescriptor, ns_created: bool) -> None:
        if self._no_cleanup == -1:
            logger.info("Skipping cleanup")
            return
        if self._no_cleanup > 0:
            logger.info(
                f"Deferring cleanup: waiting {self._no_cleanup} seconds before cleanup"
            )
            _time.sleep(self._no_cleanup)
        self._cleanup_previous_testspace(cfg_descr, force_cleanup=True)
        self._cleanup_udn(cfg_descr)
        if ns_created:
            logger.info(f"Deleting namespace {cfg_descr.get_tft().namespace}")
            cfg_descr.tc.client_tenant.oc(
                f"delete ns {cfg_descr.get_tft().namespace}",
                may_fail=True,
                namespace=None,
            )
        for namespace in reversed(cfg_descr.tc.infra_namespaces):
            logger.info(f"Deleting namespace {namespace} on DPU cluster")
            cfg_descr.tc.client_infra.oc(
                f"delete ns {namespace}",
                may_fail=True,
                namespace=None,
            )
        cfg_descr.tc.infra_namespaces.clear()

    def _run_test_case_instance(
        self,
        cfg_descr: ConfigDescriptor,
        instance_index: int,
        target_access_mode: tftbase.TargetAccessMode,
        reverse: bool = False,
        secondary_nad_topology: str | None = None,
        active_ip_family: tftbase.IpFamily = tftbase.IpFamily.IPV4,
    ) -> TftResult:
        connection = cfg_descr.get_connection()

        servers: list[task.ServerTask] = []
        clients: list[task.ClientTask] = []
        monitors: list[Task] = []

        ts = TestSettings(
            cfg_descr=cfg_descr,
            instance_index=instance_index,
            reverse=reverse,
            target_access_mode=target_access_mode,
            secondary_nad_topology=secondary_nad_topology,
            active_ip_family=active_ip_family,
        )
        s, c = connection.test_type_handler.create_server_client(ts)
        logger.info(
            f"Starting test {ts.get_test_info(client_pod_name=c.pod_name, server_pod_name=s.pod_name)}"
        )
        servers.append(s)
        clients.append(c)
        current_test_case = cfg_descr.get_test_case()
        for plugin in connection.plugins:
            if not plugin.applies_to_test_case(current_test_case):
                continue
            m = plugin.plugin.enable(
                ts=ts,
                perf_server=servers[-1],
                perf_client=clients[-1],
                tenant=True,
            )
            monitors.extend(m)

        ts.initialize_clmo_barrier(len(clients) + len(monitors))

        pre_provision = cfg_descr.get_tft().pre_provision
        for sc_task in servers + clients:
            if not pre_provision:
                sc_task.initialize()
            elif connection.has_egress_ip and isinstance(sc_task, task.ClientTask):
                sc_task.create_egressip()
            sc_task.start_setup(skip_pod_setup=pre_provision)
        for mon in monitors:
            mon.initialize()
            mon.start_setup()

        ts.event_server_alive.wait()

        for tasks in servers + clients + monitors:
            tasks.start_task()

        ts.event_client_finished.wait()

        for tasks in servers + clients + monitors:
            tasks.finish_task()

        for tasks in servers + clients + monitors:
            tasks.finish_setup()

        tft_result_builder = tftbase.TftResultBuilder()

        for tasks in servers + clients + monitors:
            tasks.aggregate_output(tft_result_builder)

        return tft_result_builder.build()

    def _provision_all_resources(self, cfg_descr: ConfigDescriptor) -> None:
        logger.info("Pre-provisioning all pods and services for the test run")

        seen_server_pods: set[tuple[str, str]] = set()
        seen_client_pods: set[tuple[str, str]] = set()

        for cfg_descr2 in cfg_descr.describe_all_test_cases():
            if cfg_descr2.get_test_case().is_udn and not self._udn_setup_done:
                self._setup_udn(cfg_descr2)
            for cfg_descr3 in cfg_descr2.describe_all_connections():
                connection = cfg_descr3.get_connection()
                for instance_index in range(connection.instances):
                    ts = TestSettings(
                        cfg_descr=cfg_descr3,
                        instance_index=instance_index,
                        reverse=False,
                    )
                    s, c = connection.test_type_handler.create_server_client(ts)

                    s_key = (s.get_namespace(), s.pod_name)
                    c_key = (c.get_namespace(), c.pod_name)

                    # EXTERNAL_IP runs via podman; leave those per-test.
                    if s_key not in seen_server_pods:
                        seen_server_pods.add(s_key)
                        s.initialize()
                        s.start_setup(provisioning=True)
                    else:
                        s.ensure_services()

                    if c_key not in seen_client_pods:
                        seen_client_pods.add(c_key)
                        # EgressIP is an ephemeral per-test resource: skip it
                        # during provisioning and let the serialized runtime
                        # path handle creation/deletion between iterations.
                        if connection.has_egress_ip:
                            c.render_pod_file("Client Pod Yaml")
                        else:
                            c.initialize()
                        c.start_setup(provisioning=True)

    def _run_test_case(self, cfg_descr: ConfigDescriptor) -> list[TftResult]:
        tft_results: list[TftResult] = []
        for cfg_descr2 in cfg_descr.describe_all_connections():
            connection = cfg_descr2.get_connection()
            logger.info(f"Starting {connection.name}")
            logger.info(f"Number Of Simultaneous connections {connection.instances}")
            target_access_modes = tftbase.get_target_access_modes(
                cfg_descr2.get_test_case().info.connection_mode
            )
            can_reverse = connection.test_type_handler.can_run_reverse(connection)
            for active_family in connection.ip_family.ip_families():
                for topology in connection.get_secondary_nad_topologies(
                    cfg_descr2.get_test_case()
                ):
                    for target_access_mode in target_access_modes:
                        tft_results.extend(
                            self._run_instances(
                                cfg_descr2,
                                connection=connection,
                                target_access_mode=target_access_mode,
                                secondary_nad_topology=topology,
                                active_ip_family=active_family,
                                can_reverse=can_reverse,
                            )
                        )
                    self._cleanup_previous_testspace(cfg_descr2)
        return tft_results

    def _run_instances(
        self,
        cfg_descr: ConfigDescriptor,
        *,
        connection: testConfig.ConfConnection,
        target_access_mode: tftbase.TargetAccessMode,
        secondary_nad_topology: str | None,
        active_ip_family: tftbase.IpFamily,
        can_reverse: bool,
    ) -> list[TftResult]:
        """Run all instances for a single (family, topology, access_mode) combination.

        When instances > 1, each pod pair runs in its own thread.
        Forward and reverse for the same instance run sequentially
        since they share the same pods.
        """
        num_instances = connection.instances

        def run_one_instance(instance_index: int) -> list[TftResult]:
            results: list[TftResult] = []
            results.append(
                self._run_test_case_instance(
                    cfg_descr,
                    instance_index=instance_index,
                    target_access_mode=target_access_mode,
                    secondary_nad_topology=secondary_nad_topology,
                    active_ip_family=active_ip_family,
                )
            )
            if can_reverse:
                results.append(
                    self._run_test_case_instance(
                        cfg_descr,
                        instance_index=instance_index,
                        reverse=True,
                        target_access_mode=target_access_mode,
                        secondary_nad_topology=secondary_nad_topology,
                        active_ip_family=active_ip_family,
                    )
                )
            return results

        if num_instances <= 1:
            return run_one_instance(0)

        # Some configurations require sequential execution even with
        # instances > 1:
        #  - EgressIP CRs claim a single IP; concurrent creates cause
        #    duplicate-assignment timeouts.
        #  - A shared external server (TFT_EXTERNAL_SERVER) accepts one
        #    iperf3 client at a time; parallel clients get "server busy."
        serialize = connection.has_egress_ip or (
            cfg_descr.get_test_case().info.connection_mode == ConnectionMode.EXTERNAL_IP
            and tftbase.get_tft_external_server() is not None
        )
        if serialize:
            all_results: list[TftResult] = []
            for i in range(num_instances):
                if connection.has_egress_ip:
                    cfg_descr.tc.client_tenant.oc(
                        "delete egressip -l tft-tests",
                        namespace=None,
                        may_fail=True,
                    )
                all_results.extend(run_one_instance(i))
            return all_results

        all_results = []
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=num_instances
        ) as executor:
            futures = [
                executor.submit(run_one_instance, i) for i in range(num_instances)
            ]
            for future in concurrent.futures.as_completed(futures):
                all_results.extend(future.result())
        return all_results

    def _run_test_cases(self, cfg_descr: ConfigDescriptor) -> TftResults:
        tft_results_lst: list[TftResult] = []
        for cfg_descr2 in cfg_descr.describe_all_test_cases():
            if cfg_descr2.get_test_case().is_udn and not self._udn_setup_done:
                self._setup_udn(cfg_descr)
            tft_results_lst.extend(self._run_test_case(cfg_descr2))
        return TftResults(lst=tuple(tft_results_lst))

    def test_run(
        self,
        cfg_descr: ConfigDescriptor,
        evaluator: Evaluator,
    ) -> TftResults:
        test = cfg_descr.get_tft()
        ns_created = False
        if self._uses_base_namespace(cfg_descr):
            ns_created = self._configure_namespace(cfg_descr)
        self._cleanup_stale_udn(cfg_descr)
        self._cleanup_previous_testspace(cfg_descr, force_cleanup=True)
        self._setup_secondary_nad(cfg_descr)

        try:
            if test.pre_provision:
                self._provision_all_resources(cfg_descr)

            logger.info(f"Running test {test.name} for {test.duration} seconds")
            tft_results = self._run_test_cases(cfg_descr)

            logger.info("Evaluating results of tests")
            tft_results = evaluator.eval(tft_results=tft_results)

            result_status = tft_results.get_pass_fail_status()
            result_status.log()

            log_file = self._create_log_paths_from_tests(test)

            logger.info(f"Write results to {log_file}")
            tft_results.serialize_to_file(log_file)
            # For backward compatiblity, still write the "-RESULTS" file. It's
            # mostly useless now as it's identical to the main file.
            tft_results.serialize_to_file(
                log_file.parent / (str(log_file.stem) + "-RESULTS")
            )

            if not result_status.result:
                logger.error(f"Failure detected in {cfg_descr.get_tft().name} results")

            print_results.process_results(tft_results, log=logger.info)

            return TftResults(
                lst=tft_results.lst,
                filename=str(log_file),
            )
        finally:
            self._final_cleanup(cfg_descr, ns_created)
