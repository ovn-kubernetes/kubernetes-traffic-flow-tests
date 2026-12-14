# SPDX-FileCopyrightText: Copyright The OVN-Kubernetes Contributors
# SPDX-License-Identifier: Apache-2.0

import dataclasses
import functools
import json
import logging
import math
import os
import re
import shlex
import typing

from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any
from typing import Optional
from typing import Union

from ktoolbox import common
from ktoolbox import host
from ktoolbox.common import strict_dataclass

logger = common.ExtendedLogger("tft." + __name__)


ENV_TFT_TEST_IMAGE = "TFT_TEST_IMAGE"
ENV_TFT_RDMA_TEST_IMAGE = "TFT_RDMA_TEST_IMAGE"
ENV_TFT_IMAGE_PULL_POLICY = "TFT_IMAGE_PULL_POLICY"

ENV_TFT_PRIVILEGED_POD = "TFT_PRIVILEGED_POD"

ENV_TFT_TEST_IMAGE_DEFAULT = (
    "ghcr.io/ovn-kubernetes/kubernetes-traffic-flow-tests:latest"
)

ENV_TFT_MANIFESTS_OVERRIDES = "TFT_MANIFESTS_OVERRIDES"
ENV_TFT_MANIFESTS_YAMLS = "TFT_MANIFESTS_YAMLS"

ENV_TFT_EXTERNAL_URL = "TFT_EXTERNAL_URL"
ENV_TFT_EXTERNAL_SERVER = "TFT_EXTERNAL_SERVER"
ENV_TFT_EXTERNAL_SERVER_STRING = "TFT_EXTERNAL_SERVER_STRING"

ENV_TFT_HOST_NETWORK_NAMESPACE = "TFT_HOST_NETWORK_NAMESPACE"
ENV_TFT_POD_BRINGUP_TIMEOUT = "TFT_POD_BRINGUP_TIMEOUT"

ENV_TFT_LOG_PREAMBLE = "TFT_LOG_PREAMBLE"
ENV_TFT_ENABLE_TARGET_ACCESS_SUBTESTS = "TFT_ENABLE_TARGET_ACCESS_SUBTESTS"
ENV_TFT_DEFAULT_TARGET_ACCESS_MODE = "TFT_DEFAULT_TARGET_ACCESS_MODE"


def get_environ(name: str) -> Optional[str]:
    # Some environment variables are honored as configuration.
    # Which ones? Run `git grep -w get_environ`!
    return common.getenv_config(name)


def _get_log_preamble() -> bool:
    return common.str_to_bool(
        get_environ(ENV_TFT_LOG_PREAMBLE), on_default=True, on_error=True
    )


@functools.cache
def get_tft_enable_target_access_subtests() -> bool:
    value = common.str_to_bool(
        get_environ(ENV_TFT_ENABLE_TARGET_ACCESS_SUBTESTS),
        on_default=False,
        on_error=False,
    )
    logger.info(
        f"env: {ENV_TFT_ENABLE_TARGET_ACCESS_SUBTESTS}={common.bool_to_str(value)}"
    )
    return value


@functools.cache
def get_tft_default_target_access_mode_override() -> Optional["TargetAccessMode"]:
    value = get_environ(ENV_TFT_DEFAULT_TARGET_ACCESS_MODE)
    if value is None:
        return None

    if value in ("IP", "SERVICE_NAME"):
        mode = TargetAccessMode[value]
        logger.info(f"env: {ENV_TFT_DEFAULT_TARGET_ACCESS_MODE}={mode.name}")
        return mode

    return None


def configure_logging(
    level: Optional[Union[int, bool, str]],
    *loggers: Union[str, logging.Logger],
) -> None:
    # Wraps `common.log_config_logger` so the timestamp/thread preamble that
    # ktoolbox always prepends (e.g. "2026-01-01 07:39:38.957 INFO    [th:123]:")
    # can be stripped via the TFT_LOG_PREAMBLE env var.
    # Default (true) preserves ktoolbox's built-in formatter.
    common.log_config_logger(level, *loggers)

    if _get_log_preamble():
        return

    formatter = logging.Formatter("%(levelname)-7s: %(message)s")

    seen: set[int] = set()
    for lg in loggers:
        real_logger = common.ExtendedLogger.unwrap(lg)
        cur: Optional[logging.Logger] = real_logger
        while cur is not None:
            for h in cur.handlers:
                if id(h) in seen:
                    continue
                seen.add(id(h))
                h.setFormatter(formatter)
            if not cur.propagate:
                break
            cur = cur.parent


def _is_ib_test_type(test_type: "TestType") -> bool:
    """Check if the test type requires RDMA/IB tools."""
    return test_type in (TestType.IB_WRITE_BW, TestType.IB_READ_BW, TestType.IB_SEND_BW)


def _derive_rdma_image(base_image: str) -> str:
    """Derive RDMA image name from base image by adding -rdma suffix before the tag.

    Example: ghcr.io/user/image:tag -> ghcr.io/user/image-rdma:tag
    """
    if ":" in base_image:
        name, tag = base_image.rsplit(":", 1)
        return f"{name}-rdma:{tag}"
    return f"{base_image}-rdma"


@functools.cache
def get_tft_test_image() -> str:
    """Get the base test image (without RDMA). Use get_tft_test_image_for_type() for auto-switching."""
    s = get_environ(ENV_TFT_TEST_IMAGE) or ENV_TFT_TEST_IMAGE_DEFAULT
    logger.info(f"env: {ENV_TFT_TEST_IMAGE}={shlex.quote(s)}")
    return s


@functools.cache
def get_tft_rdma_test_image() -> str:
    """Get the RDMA test image.

    If TFT_RDMA_TEST_IMAGE is set, use it (manual override).
    Otherwise, derive from the base image by adding -rdma suffix.
    """
    s = get_environ(ENV_TFT_RDMA_TEST_IMAGE)
    if not s:
        s = _derive_rdma_image(get_tft_test_image())
    logger.info(f"env: {ENV_TFT_RDMA_TEST_IMAGE}={shlex.quote(s)}")
    return s


def get_tft_test_image_for_type(test_type: "TestType") -> str:
    """Get the appropriate test image based on test type.

    - For ib-* test types: use RDMA image (from TFT_RDMA_TEST_IMAGE or auto-derived)
    - For all other test types: use base image (from TFT_TEST_IMAGE or default)
    """
    if _is_ib_test_type(test_type):
        image = get_tft_rdma_test_image()
        logger.info(f"Using RDMA image for {test_type.name}: {shlex.quote(image)}")
    else:
        image = get_tft_test_image()
        logger.debug(f"Using base image for {test_type.name}: {shlex.quote(image)}")
    return image


@functools.cache
def get_tft_image_pull_policy() -> str:
    s: Optional[str] = None
    s_env = get_environ(ENV_TFT_IMAGE_PULL_POLICY)
    if s_env is not None:
        s0 = s_env.strip().lower()
        if s0 == "always":
            s = "Always"
        elif s0 == "ifnotpresent":
            s = "IfNotPresent"
        elif s0 == "never":
            s = "Never"
        else:
            logger.error(
                f'env: invalid environment variable in {ENV_TFT_IMAGE_PULL_POLICY}="{shlex.quote(s_env)}". Set to one of "IfNotPresent", "Always", "Never"'
            )
    if s is None:
        if get_environ(ENV_TFT_TEST_IMAGE):
            s = "Always"
        else:
            s = "IfNotPresent"
    logger.info(f"env: {ENV_TFT_IMAGE_PULL_POLICY}={shlex.quote(s)}")
    return s


@functools.cache
def get_tft_privileged_pod() -> Optional[bool]:
    d = get_environ(ENV_TFT_PRIVILEGED_POD)
    value = common.str_to_bool(d, on_default=None)
    logger.info(
        f"env: {ENV_TFT_PRIVILEGED_POD}={common.bool_to_str(value) if value is not None else ''}"
    )
    return value


@functools.cache
def get_tft_manifests_overrides() -> Optional[str]:
    d = get_environ(ENV_TFT_MANIFESTS_OVERRIDES)
    if d:
        path = common.path_norm(d, cwd=cwd)
    elif d == "":
        path = None
    else:
        path = tftfile("manifests/overrides")

    # We don't check whether the overrides directory exist. Since the
    # individual overrides files are optional, so is the entire directory.

    logger.info(f"env: {ENV_TFT_MANIFESTS_OVERRIDES}={shlex.quote(path or '')}")
    return path


@functools.cache
def get_tft_manifests_yamls() -> str:
    d = get_environ(ENV_TFT_MANIFESTS_YAMLS)
    if d:
        path = common.path_norm(d, cwd=cwd)
    else:
        path = tftfile("manifests/yamls")

    if not os.path.isdir(path):
        raise RuntimeError(
            f"{ENV_TFT_MANIFESTS_YAMLS} output directory {shlex.quote(path)} does not exist"
        )

    logger.info(f"env: {ENV_TFT_MANIFESTS_YAMLS}={shlex.quote(path)}")
    return path


@functools.cache
def get_tft_external_url() -> Optional[str]:
    d = get_environ(ENV_TFT_EXTERNAL_URL)
    logger.info(f"env: {ENV_TFT_EXTERNAL_URL}={shlex.quote(d or '')}")
    return d or None


@functools.cache
def get_tft_external_server() -> Optional[tuple[str, Optional[int]]]:
    d = get_environ(ENV_TFT_EXTERNAL_SERVER)
    logger.info(f"env: {ENV_TFT_EXTERNAL_SERVER}={shlex.quote(d or '')}")
    if not d:
        return None
    if d.startswith("["):
        bracket_end = d.find("]")
        if bracket_end == -1:
            return (d, None)
        host = d[1:bracket_end]
        rest = d[bracket_end + 1 :]
        if rest.startswith(":"):
            return (host, int(rest[1:]))
        return (host, None)
    if d.count(":") == 1:
        host, port_str = d.split(":", 1)
        return (host, int(port_str))
    if ":" in d:
        return (d, None)
    return (d, None)


@functools.cache
def get_tft_external_server_string() -> Optional[str]:
    d = get_environ(ENV_TFT_EXTERNAL_SERVER_STRING)
    logger.info(f"env: {ENV_TFT_EXTERNAL_SERVER_STRING}={shlex.quote(d or '')}")
    return d or None


@functools.cache
def get_tft_pod_bringup_timeout() -> str:
    timeout = get_environ(ENV_TFT_POD_BRINGUP_TIMEOUT) or "2m"
    logger.info(f"env: {ENV_TFT_POD_BRINGUP_TIMEOUT}={shlex.quote(timeout)}")
    return timeout


TFT_TESTS = "tft-tests"

UDN_TRANSPORT_ACCEPTED_TIMEOUT = 120

ENV_TFT_EXISTING_PRIMARY_CUDN = "TFT_EXISTING_PRIMARY_CUDN"
ENV_TFT_EXISTING_OTHER_PRIMARY_CUDN = "TFT_EXISTING_OTHER_PRIMARY_CUDN"
ENV_TFT_UDN_PRIMARY_CIDR = "TFT_UDN_PRIMARY_CIDR"
ENV_TFT_UDN_PRIMARY_OTHER_CIDR = "TFT_UDN_PRIMARY_OTHER_CIDR"
ENV_TFT_CUDN_SECONDARY_LAYER3_CIDR = "TFT_CUDN_SECONDARY_LAYER3_CIDR"
ENV_TFT_UDN_SECONDARY_LAYER3_CIDR = "TFT_UDN_SECONDARY_LAYER3_CIDR"
ENV_TFT_CUDN_SECONDARY_LAYER2_CIDR = "TFT_CUDN_SECONDARY_LAYER2_CIDR"
ENV_TFT_UDN_SECONDARY_LAYER2_CIDR = "TFT_UDN_SECONDARY_LAYER2_CIDR"
ENV_TFT_CUDN_SECONDARY_LOCALNET_CIDR = "TFT_CUDN_SECONDARY_LOCALNET_CIDR"
ENV_TFT_CUDN_SECONDARY_LAYER2_IPAM_MODE = "TFT_CUDN_SECONDARY_LAYER2_IPAM_MODE"
ENV_TFT_UDN_SECONDARY_LAYER2_IPAM_MODE = "TFT_UDN_SECONDARY_LAYER2_IPAM_MODE"
ENV_TFT_CUDN_SECONDARY_LOCALNET_IPAM_MODE = "TFT_CUDN_SECONDARY_LOCALNET_IPAM_MODE"
ENV_TFT_CUDN_LOCALNET_PHYSICAL_NETWORK = "TFT_CUDN_LOCALNET_PHYSICAL_NETWORK"
ENV_TFT_UDN_NO_OVERLAY_OUTBOUND_SNAT_ENABLED = (
    "TFT_UDN_NO_OVERLAY_OUTBOUND_SNAT_ENABLED"
)
ENV_TFT_UDN_NO_OVERLAY_ROUTING_MANAGED = "TFT_UDN_NO_OVERLAY_ROUTING_MANAGED"
UDN_DEFAULT_HOST_SUBNET = 24

ENV_TFT_SECONDARY_NAD_SUBNETS = "TFT_SECONDARY_NAD_SUBNETS"
ENV_TFT_SECONDARY_NAD_MTU = "TFT_SECONDARY_NAD_MTU"


def _parse_udn_primary_subnet(s: str) -> tuple[str, int]:
    cidr, separator, host_subnet = s.rpartition("/")
    if separator and "/" in cidr:
        return cidr, int(host_subnet)
    return s, UDN_DEFAULT_HOST_SUBNET


@functools.cache
def get_udn_primary_subnets() -> tuple[tuple[str, int], ...]:
    s = get_environ(ENV_TFT_UDN_PRIMARY_CIDR) or "15.1.0.0/16"
    logger.info(f"env: {ENV_TFT_UDN_PRIMARY_CIDR}={shlex.quote(s)}")
    return tuple(
        _parse_udn_primary_subnet(cidr.strip()) for cidr in s.split(",") if cidr.strip()
    )


@functools.cache
def get_udn_primary_other_subnets() -> tuple[tuple[str, int], ...]:
    """Give the other primary network CIDRs independent of the first network."""
    s = get_environ(ENV_TFT_UDN_PRIMARY_OTHER_CIDR) or "15.7.0.0/16"
    logger.info(f"env: {ENV_TFT_UDN_PRIMARY_OTHER_CIDR}={shlex.quote(s)}")
    return tuple(
        _parse_udn_primary_subnet(cidr.strip()) for cidr in s.split(",") if cidr.strip()
    )


@functools.cache
def get_existing_primary_cudn() -> Optional[str]:
    s = get_environ(ENV_TFT_EXISTING_PRIMARY_CUDN)
    logger.info(f"env: {ENV_TFT_EXISTING_PRIMARY_CUDN}={shlex.quote(s or '')}")
    return s or None


@functools.cache
def get_existing_other_primary_cudn() -> Optional[str]:
    """Select a user-owned server-side primary CUDN for UDN-to-UDN cases."""
    s = get_environ(ENV_TFT_EXISTING_OTHER_PRIMARY_CUDN)
    logger.info(f"env: {ENV_TFT_EXISTING_OTHER_PRIMARY_CUDN}={shlex.quote(s or '')}")
    return s or None


@functools.cache
def get_cudn_secondary_layer3_cidr() -> str:
    s = get_environ(ENV_TFT_CUDN_SECONDARY_LAYER3_CIDR) or "15.2.0.0/16"
    logger.info(f"env: {ENV_TFT_CUDN_SECONDARY_LAYER3_CIDR}={shlex.quote(s)}")
    return s


@functools.cache
def get_udn_secondary_layer3_cidr() -> str:
    s = get_environ(ENV_TFT_UDN_SECONDARY_LAYER3_CIDR) or "15.3.0.0/16"
    logger.info(f"env: {ENV_TFT_UDN_SECONDARY_LAYER3_CIDR}={shlex.quote(s)}")
    return s


@functools.cache
def get_cudn_secondary_layer2_cidr() -> str:
    s = get_environ(ENV_TFT_CUDN_SECONDARY_LAYER2_CIDR) or "15.4.0.0/16"
    logger.info(f"env: {ENV_TFT_CUDN_SECONDARY_LAYER2_CIDR}={shlex.quote(s)}")
    return s


@functools.cache
def get_udn_secondary_layer2_cidr() -> str:
    s = get_environ(ENV_TFT_UDN_SECONDARY_LAYER2_CIDR) or "15.5.0.0/16"
    logger.info(f"env: {ENV_TFT_UDN_SECONDARY_LAYER2_CIDR}={shlex.quote(s)}")
    return s


@functools.cache
def get_cudn_secondary_localnet_cidr() -> str:
    s = get_environ(ENV_TFT_CUDN_SECONDARY_LOCALNET_CIDR) or "15.6.0.0/24"
    logger.info(f"env: {ENV_TFT_CUDN_SECONDARY_LOCALNET_CIDR}={shlex.quote(s)}")
    return s


def _get_udn_ipam_mode(name: str) -> Optional[str]:
    mode = get_environ(name)
    if mode is not None:
        logger.info(f"env: {name}={shlex.quote(mode)}")
    return mode


@functools.cache
def get_cudn_secondary_layer2_ipam_mode() -> Optional[str]:
    return _get_udn_ipam_mode(ENV_TFT_CUDN_SECONDARY_LAYER2_IPAM_MODE)


@functools.cache
def get_udn_secondary_layer2_ipam_mode() -> Optional[str]:
    return _get_udn_ipam_mode(ENV_TFT_UDN_SECONDARY_LAYER2_IPAM_MODE)


@functools.cache
def get_cudn_secondary_localnet_ipam_mode() -> Optional[str]:
    return _get_udn_ipam_mode(ENV_TFT_CUDN_SECONDARY_LOCALNET_IPAM_MODE)


def get_udn_namespace(base_namespace: str, *, other: bool = False) -> str:
    """Use a separate namespace for the other network: only one primary is allowed."""
    return f"{base_namespace}-udn" + ("-2" if other else "")


@functools.cache
def get_host_network_namespace() -> str:
    s = get_environ(ENV_TFT_HOST_NETWORK_NAMESPACE) or "ovn-host-network"
    logger.info(f"env: {ENV_TFT_HOST_NETWORK_NAMESPACE}={shlex.quote(s)}")
    return s


@functools.cache
def get_cudn_localnet_physical_network() -> str:
    s = get_environ(ENV_TFT_CUDN_LOCALNET_PHYSICAL_NETWORK) or "physnet"
    logger.info(f"env: {ENV_TFT_CUDN_LOCALNET_PHYSICAL_NETWORK}={shlex.quote(s)}")
    return s


def _get_bool_env(name: str, *, default: bool) -> bool:
    raw = get_environ(name)
    try:
        value = common.str_to_bool(
            None if raw == "<nil>" else raw,
            on_default=default,
        )
    except ValueError as e:
        raise ValueError(f"Invalid {name}: {shlex.quote(raw or '')}") from e
    logger.info(f"env: {name}={shlex.quote(raw or '')} -> {value}")
    return value


@functools.cache
def get_udn_no_overlay_outbound_snat_enabled() -> bool:
    return _get_bool_env(
        ENV_TFT_UDN_NO_OVERLAY_OUTBOUND_SNAT_ENABLED,
        default=True,
    )


@functools.cache
def get_udn_no_overlay_routing_managed() -> bool:
    return _get_bool_env(
        ENV_TFT_UDN_NO_OVERLAY_ROUTING_MANAGED,
        default=False,
    )


@functools.cache
def get_secondary_nad_subnets(
    topology: str, topologies: tuple[str, ...], families: frozenset["IpFamily"]
) -> str:
    s = get_environ(ENV_TFT_SECONDARY_NAD_SUBNETS)
    if s:
        entries = tuple(value.strip() for value in s.split(","))
        per_topology, remainder = divmod(len(entries), len(topologies))
        if remainder or per_topology not in (1, 2) or any(not s for s in entries):
            raise ValueError(
                f"{ENV_TFT_SECONDARY_NAD_SUBNETS} must contain one subnet or one "
                "IPv4/IPv6 pair per topology, in secondary_nad_topologies order"
            )
        start = topologies.index(topology) * per_topology
        subnets = entries[start : start + per_topology]
    else:
        defaults = {
            "layer2": ("10.194.0.0/16", "fd00:10:194::/48"),
            "layer3": ("10.193.0.0/16/26", "fd00:10:193::/48/64"),
        }
        subnets = tuple(
            subnet
            for subnet in defaults[topology]
            if any(family.matches(subnet) for family in families)
        )
    logger.info(
        f"env: {ENV_TFT_SECONDARY_NAD_SUBNETS}={shlex.quote(','.join(subnets))}"
    )
    # Layer 2 allocates from one shared subnet rather than per-node subnets.
    if topology == "layer2":
        subnets = tuple(_parse_udn_primary_subnet(subnet)[0] for subnet in subnets)
    return ",".join(subnets)


@functools.cache
def get_secondary_nad_mtu() -> int:
    s = get_environ(ENV_TFT_SECONDARY_NAD_MTU) or "1500"
    logger.info(f"env: {ENV_TFT_SECONDARY_NAD_MTU}={shlex.quote(s)}")
    return int(s)


T = typing.TypeVar("T")


cwd = os.getcwd()

basedir = common.path_norm(os.path.dirname(__file__), cwd=cwd)


def tftfile(*components: str) -> str:
    f = basedir + "/" + "/".join(components)
    return common.path_norm(f)


@functools.cache
def get_manifest(filename: str) -> str:
    assert ".." not in filename.split("/")
    overrides = get_tft_manifests_overrides()
    if overrides is not None:
        f1 = common.path_norm(overrides + "/" + filename, cwd=cwd)
        if os.path.exists(f1):
            return f1
    f2 = tftfile("manifests", filename)
    if os.path.exists(f2):
        return f2
    msg = ""
    if overrides is not None:
        msg = f"{repr(f1)} and "
    raise ValueError(
        f"Could not find manifest file {repr(filename)}. Checked in {msg}{repr(f2)}."
    )


def str_sanitize(value: str) -> str:
    # Sanitize the string like a DNS label.
    #
    # The main purpose is to use this as a pod name.
    #
    # - reversible (in theory)
    # - only lower case characters, digits and '-'.
    # - encoding:
    #     "-"     => "--"
    #     "A"-"Y" => "-a" to "-y"
    #     "."     => "-0"
    #     "Z"     => "-z-"
    #     *       => "-z<hex>-"
    # - no '-' at begining or end of string. Leading or trailing "[-ps]" get
    #   prefix/suffix "p-"/"-s".
    def _repl(m: re.Match[str]) -> str:
        ch = m.group(0)
        if ch == "-":
            return "--"
        if "A" <= ch <= "Y":
            return f"-{ch.lower()}"
        if ch == ".":
            return "-0"
        if "Z" == ch:
            return "-z-"
        return f"-z{ord(ch):02x}-"

    v = re.sub(r"[^a-z0-9]", _repl, value)

    # No leading or tailing dash. Replace them with
    # "p-"/"-s".
    prefix = ""
    suffix = ""
    if v:
        if v[0] in ("-", "p", "s"):
            prefix = "p-"
        if len(v) > 1 and v[-1] in ("-", "p", "s"):
            suffix = "-s"
    return prefix + v + suffix


@functools.cache
def get_manifest_renderpath(filename: str) -> str:
    return common.path_norm(get_tft_manifests_yamls() + "/" + filename)


def eval_binary_opt_in(
    a: Optional[bool],
    b: Optional[bool],
) -> tuple[bool, bool]:
    if a is None and b is None:
        # If both are unset, we return True,True
        return True, True

    # Normalize values to a Optional[bool].
    if a is not None:
        a = bool(a)
    if b is not None:
        b = bool(b)

    # if one of the arguments is unset, it's the opposite
    # of the other.
    if a is None:
        a = not b
    if b is None:
        b = not a

    return a, b


class IpFamily(Enum):
    """Connection family selection, expanded into concrete families per run.

    DUAL_STACK requests an IPv4 run followed by an IPv6 run; it does not
    discover cluster capabilities or fall back to an available family.
    Address selection helpers operate on already parsed IP addresses.
    """

    IPV4 = 1
    IPV6 = 2
    DUAL_STACK = 3

    def ip_families(self) -> tuple["IpFamily", ...]:
        """Return concrete execution families in their test order."""
        if self == IpFamily.DUAL_STACK:
            return (IpFamily.IPV4, IpFamily.IPV6)
        return (self,)

    @staticmethod
    def is_ipv6(addr: str) -> bool:
        """Identify an IPv6 address, including addresses with a CIDR suffix."""
        return ":" in addr

    def matches(self, addr: str) -> bool:
        """Check an address against this concrete execution family."""
        if self == IpFamily.IPV6:
            return IpFamily.is_ipv6(addr)
        return not IpFamily.is_ipv6(addr)

    def pick_ip(self, ips: list[str]) -> Optional[str]:
        """Return the first matching address, or None if that family is absent."""
        for ip in ips:
            if self.matches(ip):
                return ip
        return None


class ClusterMode(Enum):
    SINGLE = 1
    DPU = 3


class TaskRole(Enum):
    CLIENT = 1
    SERVER = 2


class TestType(Enum):
    IPERF_TCP = 1
    IPERF_UDP = 2
    HTTP = 3
    NETPERF_TCP_STREAM = 4
    NETPERF_TCP_RR = 5
    SIMPLE = 6
    IB_WRITE_BW = 7
    IB_READ_BW = 8
    IB_SEND_BW = 9


class PodType(Enum):
    NORMAL = 1
    SRIOV = 2
    HOSTBACKED = 3
    SECONDARY = 4


class UdnNetworkMode(Enum):
    UDN = 1
    CUDN = 2


class UdnNetworkTopology(Enum):
    LAYER3 = 1
    LAYER2 = 2
    LOCALNET = 3


class UdnNetworkTransport(Enum):
    OVERLAY = 1
    NO_OVERLAY = 2


def get_udn_network_topology_name(topology: UdnNetworkTopology) -> str:
    return {
        UdnNetworkTopology.LAYER3: "Layer3",
        UdnNetworkTopology.LAYER2: "Layer2",
        UdnNetworkTopology.LOCALNET: "Localnet",
    }[topology]


def get_udn_network_transport_name(
    transport: Optional[UdnNetworkTransport],
) -> str:
    if transport is None:
        return ""
    return {
        UdnNetworkTransport.OVERLAY: "Overlay",
        UdnNetworkTransport.NO_OVERLAY: "NoOverlay",
    }[transport]


@dataclass(frozen=True, kw_only=True)
class UDNSecondaryNetworkSpec:
    name: str
    mode: UdnNetworkMode
    topology: UdnNetworkTopology
    transport: Optional[UdnNetworkTransport]
    get_cidr: typing.Callable[[], str]
    get_ipam_mode: Optional[typing.Callable[[], Optional[str]]] = None


CUDN_SECONDARY_LAYER3_NETWORK = UDNSecondaryNetworkSpec(
    name="tft-cudn-layer3",
    mode=UdnNetworkMode.CUDN,
    topology=UdnNetworkTopology.LAYER3,
    transport=UdnNetworkTransport.OVERLAY,
    get_cidr=get_cudn_secondary_layer3_cidr,
)
UDN_SECONDARY_LAYER3_NETWORK = UDNSecondaryNetworkSpec(
    name="tft-udn-layer3",
    mode=UdnNetworkMode.UDN,
    topology=UdnNetworkTopology.LAYER3,
    transport=UdnNetworkTransport.OVERLAY,
    get_cidr=get_udn_secondary_layer3_cidr,
)
CUDN_SECONDARY_LAYER2_NETWORK = UDNSecondaryNetworkSpec(
    name="tft-cudn-layer2",
    mode=UdnNetworkMode.CUDN,
    topology=UdnNetworkTopology.LAYER2,
    transport=UdnNetworkTransport.OVERLAY,
    get_cidr=get_cudn_secondary_layer2_cidr,
    get_ipam_mode=get_cudn_secondary_layer2_ipam_mode,
)
UDN_SECONDARY_LAYER2_NETWORK = UDNSecondaryNetworkSpec(
    name="tft-udn-layer2",
    mode=UdnNetworkMode.UDN,
    topology=UdnNetworkTopology.LAYER2,
    transport=UdnNetworkTransport.OVERLAY,
    get_cidr=get_udn_secondary_layer2_cidr,
    get_ipam_mode=get_udn_secondary_layer2_ipam_mode,
)
CUDN_SECONDARY_LOCALNET_NETWORK = UDNSecondaryNetworkSpec(
    name="tft-cudn-localnet",
    mode=UdnNetworkMode.CUDN,
    topology=UdnNetworkTopology.LOCALNET,
    transport=None,
    get_cidr=get_cudn_secondary_localnet_cidr,
    get_ipam_mode=get_cudn_secondary_localnet_ipam_mode,
)


class TestCaseType(Enum):
    POD_TO_POD_SAME_NODE = 1
    POD_TO_POD_DIFF_NODE = 2
    POD_TO_HOST_SAME_NODE = 3
    POD_TO_HOST_DIFF_NODE = 4
    POD_TO_CLUSTER_IP_TO_POD_SAME_NODE = 5
    POD_TO_CLUSTER_IP_TO_POD_DIFF_NODE = 6
    POD_TO_CLUSTER_IP_TO_HOST_SAME_NODE = 7
    POD_TO_CLUSTER_IP_TO_HOST_DIFF_NODE = 8
    POD_TO_NODE_PORT_TO_POD_SAME_NODE = 9
    POD_TO_NODE_PORT_TO_POD_DIFF_NODE = 10
    POD_TO_NODE_PORT_TO_HOST_SAME_NODE = 11
    POD_TO_NODE_PORT_TO_HOST_DIFF_NODE = 12
    HOST_TO_HOST_SAME_NODE = 13
    HOST_TO_HOST_DIFF_NODE = 14
    HOST_TO_POD_SAME_NODE = 15
    HOST_TO_POD_DIFF_NODE = 16
    HOST_TO_CLUSTER_IP_TO_POD_SAME_NODE = 17
    HOST_TO_CLUSTER_IP_TO_POD_DIFF_NODE = 18
    HOST_TO_CLUSTER_IP_TO_HOST_SAME_NODE = 19
    HOST_TO_CLUSTER_IP_TO_HOST_DIFF_NODE = 20
    HOST_TO_NODE_PORT_TO_POD_SAME_NODE = 21
    HOST_TO_NODE_PORT_TO_POD_DIFF_NODE = 22
    HOST_TO_NODE_PORT_TO_HOST_SAME_NODE = 23
    HOST_TO_NODE_PORT_TO_HOST_DIFF_NODE = 24
    POD_TO_EXTERNAL = 25
    HOST_TO_EXTERNAL = 26
    POD_TO_POD_2ND_INTERFACE_SAME_NODE = 27
    POD_TO_POD_2ND_INTERFACE_DIFF_NODE = 28
    POD_TO_POD_2ND_INTERFACE_MNP_ALLOW_2ND = 29
    POD_TO_POD_2ND_INTERFACE_MNP_DENY_2ND = 30
    POD_TO_POD_PRIMARY_INTERFACE_MNP_DENY_2ND = 31
    POD_TO_POD_ANP_ALLOW = 32
    POD_TO_POD_ANP_DENY = 33
    POD_TO_POD_ANP_PASS_NP_DENY = 34
    POD_TO_POD_NP_DENY = 35
    POD_TO_POD_NP_ALLOW = 36
    UDN_PRIMARY_POD_TO_POD_SAME_NODE = 37
    UDN_PRIMARY_POD_TO_POD_DIFF_NODE = 38
    UDN_PRIMARY_POD_TO_CLUSTER_IP_TO_POD_SAME_NODE = 39
    UDN_PRIMARY_POD_TO_CLUSTER_IP_TO_POD_DIFF_NODE = 40
    UDN_PRIMARY_POD_TO_NODE_PORT_TO_POD_SAME_NODE = 41
    UDN_PRIMARY_POD_TO_NODE_PORT_TO_POD_DIFF_NODE = 42
    UDN_PRIMARY_POD_TO_EXTERNAL = 43
    UDN_PRIMARY_POD_TO_POD_NP_DENY = 44
    UDN_PRIMARY_POD_TO_POD_NP_ALLOW = 45
    UDN_PRIMARY_POD_TO_LOAD_BALANCER_TO_POD_SAME_NODE = 46
    UDN_PRIMARY_POD_TO_LOAD_BALANCER_TO_POD_DIFF_NODE = 47
    POD_TO_LOAD_BALANCER_TO_POD_SAME_NODE = 60
    POD_TO_LOAD_BALANCER_TO_POD_DIFF_NODE = 61
    POD_TO_LOAD_BALANCER_TO_HOST_SAME_NODE = 62
    POD_TO_LOAD_BALANCER_TO_HOST_DIFF_NODE = 63
    HOST_TO_LOAD_BALANCER_TO_POD_SAME_NODE = 64
    HOST_TO_LOAD_BALANCER_TO_POD_DIFF_NODE = 65
    HOST_TO_LOAD_BALANCER_TO_HOST_SAME_NODE = 66
    HOST_TO_LOAD_BALANCER_TO_HOST_DIFF_NODE = 67
    POD_TO_EXTERNAL_EGRESS = 68
    HOST_TO_POD_NP_NS_SELECTOR_ALLOW = 69
    CUDN_LAYER3_POD_TO_POD_SAME_NODE = 70
    CUDN_LAYER3_POD_TO_POD_DIFF_NODE = 71
    UDN_LAYER3_POD_TO_POD_SAME_NODE = 72
    UDN_LAYER3_POD_TO_POD_DIFF_NODE = 73
    CUDN_LAYER2_POD_TO_POD_SAME_NODE = 74
    CUDN_LAYER2_POD_TO_POD_DIFF_NODE = 75
    UDN_LAYER2_POD_TO_POD_SAME_NODE = 76
    UDN_LAYER2_POD_TO_POD_DIFF_NODE = 77
    CUDN_LOCALNET_POD_TO_POD_SAME_NODE = 78
    CUDN_LOCALNET_POD_TO_POD_DIFF_NODE = 79
    UDN_PRIMARY_POD_TO_CDN_POD_SAME_NODE = 80
    UDN_PRIMARY_POD_TO_CDN_POD_DIFF_NODE = 81
    CUDN_LAYER3_POD_TO_POD_MNP_DENY = 82
    CUDN_LAYER3_POD_TO_POD_MNP_ALLOW = 83
    UDN_LAYER3_POD_TO_POD_MNP_DENY = 84
    UDN_LAYER3_POD_TO_POD_MNP_ALLOW = 85
    CUDN_LAYER2_POD_TO_POD_MNP_DENY = 86
    CUDN_LAYER2_POD_TO_POD_MNP_ALLOW = 87
    UDN_LAYER2_POD_TO_POD_MNP_DENY = 88
    UDN_LAYER2_POD_TO_POD_MNP_ALLOW = 89
    CUDN_LOCALNET_POD_TO_POD_MNP_DENY = 90
    CUDN_LOCALNET_POD_TO_POD_MNP_ALLOW = 91
    POD_TO_NODE_PORT_SERVER_TO_POD_SAME_NODE = 92
    POD_TO_NODE_PORT_SERVER_TO_POD_DIFF_NODE = 93
    POD_TO_NODE_PORT_SERVER_TO_HOST_SAME_NODE = 94
    POD_TO_NODE_PORT_SERVER_TO_HOST_DIFF_NODE = 95
    HOST_TO_NODE_PORT_SERVER_TO_POD_SAME_NODE = 96
    HOST_TO_NODE_PORT_SERVER_TO_POD_DIFF_NODE = 97
    HOST_TO_NODE_PORT_SERVER_TO_HOST_SAME_NODE = 98
    HOST_TO_NODE_PORT_SERVER_TO_HOST_DIFF_NODE = 99
    UDN_PRIMARY_POD_TO_NODE_PORT_SERVER_TO_POD_SAME_NODE = 100
    UDN_PRIMARY_POD_TO_NODE_PORT_SERVER_TO_POD_DIFF_NODE = 101
    UDN_PRIMARY_POD_TO_OTHER_UDN_POD_SAME_NODE = 102
    UDN_PRIMARY_POD_TO_OTHER_UDN_POD_DIFF_NODE = 103

    @property
    def is_egress_ip(self) -> bool:
        return self.name.endswith("_EGRESS")

    @property
    def is_udn(self) -> bool:
        return self.is_udn_primary or self.is_udn_secondary

    @property
    def is_udn_primary(self) -> bool:
        return self.name.startswith("UDN_PRIMARY_")

    @property
    def is_udn_secondary(self) -> bool:
        return self.udn_network_spec is not None

    @property
    def is_udn_localnet(self) -> bool:
        network = self.udn_network_spec
        return network is not None and network.topology == UdnNetworkTopology.LOCALNET

    @property
    def udn_network_spec(self) -> Optional[UDNSecondaryNetworkSpec]:
        return self.info.udn_network_spec

    @property
    def uses_base_namespace(self) -> bool:
        return self.info.uses_base_namespace

    @property
    def info(self) -> "TestCaseTypInfo":
        return _test_case_typ_infos[self]


class ConnectionMode(Enum):
    POD_IP = 1
    CLUSTER_IP = 2
    NODE_PORT_IP = 3
    EXTERNAL_IP = 4
    MULTI_HOME = 5
    MNP_2ND_ALLOW = 6
    MNP_2ND_DENY = 7
    MNP_PRIMARY_DENY = 8
    ANP_ALLOW = 9
    ANP_DENY = 10
    ANP_PASS_NP_DENY = 11
    NP_DENY = 12
    NP_ALLOW = 13
    LOAD_BALANCER = 14
    NP_NS_SELECTOR_ALLOW = 15
    NODE_PORT_SERVER_IP = 16


class TargetAccessMode(Enum):
    IP = 1
    SERVICE_NAME = 2
    CLIENT_NODE_IP = 3
    SERVER_NODE_IP = 4


_SERVICE_TARGET_ACCESS_CONNECTION_MODES = (
    ConnectionMode.CLUSTER_IP,
    ConnectionMode.LOAD_BALANCER,
)


def get_default_target_access_mode(
    connection_mode: ConnectionMode,
) -> TargetAccessMode:
    if connection_mode == ConnectionMode.NODE_PORT_IP:
        return TargetAccessMode.CLIENT_NODE_IP
    if connection_mode == ConnectionMode.NODE_PORT_SERVER_IP:
        return TargetAccessMode.SERVER_NODE_IP
    if connection_mode in _SERVICE_TARGET_ACCESS_CONNECTION_MODES:
        override = get_tft_default_target_access_mode_override()
        if override is not None:
            return override
    return TargetAccessMode.IP


def get_target_access_modes(
    connection_mode: ConnectionMode,
) -> tuple[TargetAccessMode, ...]:
    if not get_tft_enable_target_access_subtests():
        return (get_default_target_access_mode(connection_mode),)
    if connection_mode == ConnectionMode.CLUSTER_IP:
        return (TargetAccessMode.IP, TargetAccessMode.SERVICE_NAME)
    if connection_mode == ConnectionMode.NODE_PORT_IP:
        return (
            TargetAccessMode.IP,
            TargetAccessMode.SERVICE_NAME,
            TargetAccessMode.CLIENT_NODE_IP,
        )
    if connection_mode == ConnectionMode.NODE_PORT_SERVER_IP:
        return (
            TargetAccessMode.IP,
            TargetAccessMode.SERVICE_NAME,
            TargetAccessMode.SERVER_NODE_IP,
        )
    if connection_mode == ConnectionMode.LOAD_BALANCER:
        return (TargetAccessMode.IP, TargetAccessMode.SERVICE_NAME)
    return (TargetAccessMode.IP,)


def get_service_protocol(test_type: "TestType") -> str:
    if test_type == TestType.IPERF_UDP:
        return "UDP"
    return "TCP"


_SECONDARY_MODES = (
    ConnectionMode.MULTI_HOME,
    ConnectionMode.MNP_2ND_DENY,
    ConnectionMode.MNP_2ND_ALLOW,
    ConnectionMode.MNP_PRIMARY_DENY,
)


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class Bitrate:
    tx: Optional[float]
    rx: Optional[float]

    NA: typing.ClassVar["Bitrate"]

    def __init__(
        self,
        *,
        tx: None | int | float = None,
        rx: None | int | float = None,
    ) -> None:
        if isinstance(tx, int):
            tx = float(tx)
        if isinstance(rx, int):
            rx = float(rx)
        object.__setattr__(self, "tx", tx)
        object.__setattr__(self, "rx", rx)

    def _valid_x(self, f: Optional[float]) -> bool:
        return f is None or (f >= 0.0 and not math.isinf(f) and not math.isnan(f))

    def _post_init(self) -> None:
        if not self._valid_x(self.tx):
            raise ValueError("tx is not a valid bitrange")
        if not self._valid_x(self.rx):
            raise ValueError("rx is not a valid bitrange")

    @property
    def is_na(self) -> bool:
        return self.tx is None and self.rx is None

    def is_passing(
        self,
        threshold: Optional[float],
        *,
        rx: Optional[bool] = None,
        tx: Optional[bool] = None,
    ) -> bool:
        if threshold is None:
            return True
        rx, tx = eval_binary_opt_in(rx, tx)
        if tx:
            if self.tx is not None and self.tx < threshold:
                return False
        if rx:
            if self.rx is not None and self.rx < threshold:
                return False
        return True

    @property
    def pretty_str(self) -> str:
        return f"[rx={self.rx},tx={self.tx}]"

    @staticmethod
    def get_pretty_str(bitrate: Optional["Bitrate"]) -> str:
        if bitrate is None:
            return "None"
        return bitrate.pretty_str


Bitrate.NA = Bitrate()


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class PodInfo:
    name: str
    pod_type: PodType
    is_tenant: bool
    index: int
    pod_name: str = ""


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class PluginMetadata:
    plugin_name: str
    node_name: str
    pod_name: str
    plugin_role: str = ""


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class TestMetadata:
    tft_idx: int
    test_cases_idx: int
    connections_idx: int
    test_case_id: TestCaseType
    test_type: TestType
    reverse: bool
    server: PodInfo
    client: PodInfo
    target_access_mode: TargetAccessMode = TargetAccessMode.IP
    active_ip_family: IpFamily = IpFamily.IPV4
    expects_blocked: bool = False
    secondary_nad_topology: Optional[str] = None
    num_instances: int = 1


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class EvalResult:
    success: bool
    msg: Optional[str] = None
    bitrate_threshold_rx: Optional[float] = None
    bitrate_threshold_tx: Optional[float] = None


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class BaseOutput:
    success: bool = True
    msg: Optional[str] = None

    @property
    def eval_success(self) -> bool:
        return self.eval_msg is None

    @property
    def eval_msg(self) -> Optional[str]:
        if self.success:
            return None
        if self.msg is not None:
            return self.msg
        return "unspecified failure"

    @staticmethod
    def from_cmd(
        result: host.Result, *, success: Optional[bool] = None
    ) -> "BaseOutput":
        if success is None:
            success = result.success
        return BaseOutput(
            success=success,
            msg=result.debug_msg(),
        )


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class AggregatableOutput(BaseOutput):
    pass


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class FlowTestOutput(AggregatableOutput):
    tft_metadata: TestMetadata
    command: str
    result: dict[str, Any]
    bitrate_gbps: Bitrate
    eval_result: Optional[EvalResult] = None

    def clone(
        self,
        *,
        eval_result: common._MISSING_TYPE | Optional[EvalResult] = common.MISSING,
    ) -> "FlowTestOutput":
        if isinstance(eval_result, common._MISSING_TYPE):
            eval_result = self.eval_result
        result: FlowTestOutput = dataclasses.replace(self, eval_result=eval_result)
        return result

    @property
    def eval_msg(self) -> Optional[str]:
        # Check eval_result first - it has the final evaluation decision
        if self.eval_result is not None:
            if self.eval_result.success:
                return None
            if self.eval_result.msg is not None:
                return self.eval_result.msg
            return "evaluation failed"
        # Fallback if no eval_result (shouldn't happen after evaluation)
        if not self.success:
            if self.msg is not None:
                return self.msg
            return "unspecified failure"
        return None


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class PluginOutput(AggregatableOutput):
    command: str
    result: dict[str, Any]
    plugin_metadata: PluginMetadata

    @property
    def plugin(self) -> "Plugin":
        import pluginbase

        return pluginbase.get_by_name(self.plugin_metadata.plugin_name)

    def result_get(self, key: str, vtype: type[T]) -> T:
        return common.dict_get_typed(self.result, key, vtype)


@strict_dataclass
@dataclass(kw_only=True)
class TftResultBuilder:
    _flow_test: Optional[FlowTestOutput] = None
    _plugins: list[PluginOutput] = dataclasses.field(default_factory=list)

    def set_flow_test(self, flow_test: FlowTestOutput) -> None:
        if self._flow_test is not None:
            raise RuntimeError("Cannot set multiple FlowTestOutput results")
        self._flow_test = flow_test

    def add_plugin(self, plugin_output: PluginOutput) -> None:
        assert isinstance(plugin_output, PluginOutput)
        self._plugins.append(plugin_output)

    def build(self) -> "TftResult":
        if self._flow_test is None:
            raise RuntimeError("Failed to collect a FlowTestOutput")
        return TftResult(
            flow_test=self._flow_test,
            plugins=tuple(self._plugins),
        )


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class TftResult:
    """Aggregated output of a single tft run. A single run of a trafficFlowTests._run_tests() will
    pass a reference to an instance of TftResult to each task to which the task will append
    it's respective output. A list of this class will be the expected format of input provided to
    evaluator.py.

    Attributes:
        flow_test: an object of type FlowTestOutput containing the results of a flow test run
        plugins: a list of objects derivated from type PluginOutput for each optional plugin to append
        resulting output to."""

    flow_test: FlowTestOutput
    plugins: tuple[PluginOutput, ...]

    @property
    def eval_flow_test_success(self) -> bool:
        return self.flow_test.eval_success

    @property
    def eval_plugins_success(self) -> bool:
        return all(p.eval_success for p in self.plugins)

    @property
    def eval_all_success(self) -> bool:
        return self.eval_flow_test_success and self.eval_plugins_success


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class TftResults:
    lst: tuple[TftResult, ...]
    filename: Optional[str] = None

    TFT_TESTS: typing.ClassVar[str] = "tft-tests"

    def __iter__(self) -> typing.Iterator[TftResult]:
        return iter(self.lst)

    def __len__(self) -> int:
        return len(self.lst)

    @property
    def log_detail(self) -> str:
        if self.filename is None:
            return ""
        return f" in {repr(self.filename)}"

    # IPv4 is the historic default; omit it to keep old result files stable.
    @staticmethod
    def _serialize_result(result: TftResult) -> dict[str, Any]:
        data = common.dataclass_to_dict(result)
        tft_metadata = data["flow_test"]["tft_metadata"]
        if tft_metadata.get("active_ip_family") == IpFamily.IPV4.name:
            del tft_metadata["active_ip_family"]
        return data

    def serialize(self) -> dict[str, Any]:
        # Keep default IP access compatible with existing result JSON.
        data = [TftResults._serialize_result(o) for o in self]
        for item in data:
            metadata = item["flow_test"]["tft_metadata"]
            if metadata.get("target_access_mode") in (
                None,
                TargetAccessMode.IP.name,
            ):
                metadata.pop("target_access_mode", None)
            # Single-topology runs retain the existing JSON shape.
            if metadata.get("secondary_nad_topology") is None:
                metadata.pop("secondary_nad_topology", None)
        return {TftResults.TFT_TESTS: data}

    def serialize_to_file(
        self,
        file: str | Path | typing.IO[str],
    ) -> None:
        common.json_dump(self.serialize(), file)

    @staticmethod
    def parse(
        data: Any,
        *,
        filename: Optional[str | Path] = None,
    ) -> "TftResults":

        err = "data"
        if filename is not None:
            # The filename is only used for the error message.
            err = f"file {repr(str(filename))}"

        if not isinstance(data, dict):
            raise RuntimeError(f"{err} needs to contain a dictionary")

        if TftResults.TFT_TESTS not in data:
            raise RuntimeError(f'{err} needs a top level key "{TftResults.TFT_TESTS}"')

        k = list(data)
        k.remove(TftResults.TFT_TESTS)
        if k:
            raise RuntimeError(f'{err} has unknown top level key "{k[0]}"')

        data_tft_tests = data[TftResults.TFT_TESTS]

        if not isinstance(data_tft_tests, list):
            raise RuntimeError(
                f'{err} needs a list at top level key "{TftResults.TFT_TESTS}" but has {type(data)}'
            )

        lst: list[TftResult] = []
        for data_tft_test in data_tft_tests:
            try:
                result = common.dataclass_from_dict(TftResult, data_tft_test)
            except Exception as e:
                raise RuntimeError(f"{err} has invalid data: {e}")
            lst.append(result)

        for r_idx, result in enumerate(lst):
            for plugin_output in result.plugins:
                try:
                    plugin_output.plugin
                except ValueError:
                    raise RuntimeError(
                        f'{err} has invalid plugin name "{plugin_output.plugin_metadata.plugin_name}" in result #{r_idx}'
                    )

        return TftResults(
            lst=tuple(lst),
            filename=(str(filename) if filename is not None else None),
        )

    @staticmethod
    def parse_from_file(filename: str | Path) -> "TftResults":
        try:
            f = open(filename, "r")
        except Exception as e:
            raise RuntimeError(f"cannot load file {filename}: {e}")
        try:
            data = json.load(f)
        except Exception:
            raise RuntimeError(f"File {filename} does not contain valid JSON")
        finally:
            f.close()

        return TftResults.parse(data, filename=filename)

    def group_by_success(self) -> tuple["TftResults", "TftResults"]:

        group_success = [o for o in self if o.eval_all_success]
        group_fail = [o for o in self if not o.eval_all_success]

        def _key_fcn(o: TftResult) -> int:
            comp_val = 0
            if o.eval_flow_test_success:
                comp_val += 10
            if o.eval_plugins_success:
                comp_val += 1
            return comp_val

        group_fail.sort(key=_key_fcn)

        return (
            TftResults(lst=tuple(group_success), filename=self.filename),
            TftResults(lst=tuple(group_fail), filename=self.filename),
        )

    def get_pass_fail_status(self) -> "PassFailStatus":
        tft_passing = 0
        tft_failing = 0
        plugin_passing = 0
        plugin_failing = 0
        for result in self:
            if result.eval_flow_test_success:
                tft_passing += 1
            else:
                tft_failing += 1
            for plugin in result.plugins:
                if plugin.eval_success:
                    plugin_passing += 1
                else:
                    plugin_failing += 1

        return PassFailStatus(
            result=tft_failing + plugin_failing == 0,
            num_tft_passed=tft_passing,
            num_tft_failed=tft_failing,
            num_plugin_passed=plugin_passing,
            num_plugin_failed=plugin_failing,
        )


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class PassFailStatus:
    """Pass/Fail ratio and result from evaluating a full tft Flow Test result

    Attributes:
        result: boolean representing whether the test was successful (100% passing)
        num_passed: int number of test cases passed
        num_failed: int number of test cases failed"""

    result: bool
    num_tft_passed: int
    num_tft_failed: int
    num_plugin_passed: int
    num_plugin_failed: int

    def log(
        self,
    ) -> None:
        logger.info(f"RESULT: Success = {self.result}.")
        logger.info(
            f"  FlowTest results: Passed {self.num_tft_passed}/{self.num_tft_passed + self.num_tft_failed}"
        )
        logger.info(
            f"  Plugin results: Passed {self.num_plugin_passed}/{self.num_plugin_passed + self.num_plugin_failed}"
        )


@strict_dataclass
@dataclass(frozen=True, kw_only=True)
class TestCaseTypInfo:
    test_case_type: TestCaseType
    connection_mode: ConnectionMode
    is_same_node: bool
    is_server_hostbacked: bool
    is_client_hostbacked: bool
    expects_blocked: bool = False
    udn_network_spec: Optional[UDNSecondaryNetworkSpec] = None
    server_uses_default_network: bool = False
    server_uses_other_primary_network: bool = False

    @property
    def node_location(self) -> str:
        if self.is_same_node:
            return "same-node"
        return "diff-node"

    @property
    def uses_secondary_network_pod(self) -> bool:
        return (
            self.connection_mode in _SECONDARY_MODES
            or self.test_case_type.is_udn_secondary
            or self.test_case_type.is_udn_localnet
        )

    @property
    def uses_base_namespace(self) -> bool:
        return not self.test_case_type.is_udn or self.server_uses_default_network

    def uses_primary_udn(self, task_role: TaskRole) -> bool:
        if task_role == TaskRole.CLIENT:
            return self.test_case_type.is_udn_primary
        if task_role == TaskRole.SERVER:
            return (
                self.test_case_type.is_udn_primary
                and not self.server_uses_default_network
            )
        raise ValueError(f"Invalid task role {task_role}")

    def get_namespace(self, base_namespace: str, task_role: TaskRole) -> str:
        if self.uses_primary_udn(task_role):
            return get_udn_namespace(
                base_namespace,
                other=(
                    task_role == TaskRole.SERVER
                    and self.server_uses_other_primary_network
                ),
            )
        if self.test_case_type.is_udn_secondary:
            return get_udn_namespace(base_namespace)
        return base_namespace

    def get_server_pod_type(self, pod_type: PodType) -> PodType:
        if self.is_server_hostbacked:
            return PodType.HOSTBACKED
        if self.uses_secondary_network_pod:
            return PodType.SECONDARY
        if pod_type == PodType.SRIOV:
            return PodType.SRIOV
        return PodType.NORMAL

    def get_client_pod_type(self, pod_type: PodType) -> PodType:
        if self.is_client_hostbacked:
            return PodType.HOSTBACKED
        if self.uses_secondary_network_pod:
            return PodType.SECONDARY
        if pod_type == PodType.SRIOV:
            return PodType.SRIOV
        return PodType.NORMAL


_test_case_typ_infos = {
    ti.test_case_type: ti
    for ti in (
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_HOST_SAME_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=True,
            is_server_hostbacked=True,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_HOST_DIFF_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=False,
            is_server_hostbacked=True,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_CLUSTER_IP_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.CLUSTER_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_CLUSTER_IP_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.CLUSTER_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_CLUSTER_IP_TO_HOST_SAME_NODE,
            connection_mode=ConnectionMode.CLUSTER_IP,
            is_same_node=True,
            is_server_hostbacked=True,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_CLUSTER_IP_TO_HOST_DIFF_NODE,
            connection_mode=ConnectionMode.CLUSTER_IP,
            is_same_node=False,
            is_server_hostbacked=True,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_NODE_PORT_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.NODE_PORT_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_NODE_PORT_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.NODE_PORT_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_NODE_PORT_TO_HOST_SAME_NODE,
            connection_mode=ConnectionMode.NODE_PORT_IP,
            is_same_node=True,
            is_server_hostbacked=True,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_NODE_PORT_TO_HOST_DIFF_NODE,
            connection_mode=ConnectionMode.NODE_PORT_IP,
            is_same_node=False,
            is_server_hostbacked=True,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_HOST_SAME_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=True,
            is_server_hostbacked=True,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_HOST_DIFF_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=False,
            is_server_hostbacked=True,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_CLUSTER_IP_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.CLUSTER_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_CLUSTER_IP_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.CLUSTER_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_CLUSTER_IP_TO_HOST_SAME_NODE,
            connection_mode=ConnectionMode.CLUSTER_IP,
            is_same_node=True,
            is_server_hostbacked=True,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_CLUSTER_IP_TO_HOST_DIFF_NODE,
            connection_mode=ConnectionMode.CLUSTER_IP,
            is_same_node=False,
            is_server_hostbacked=True,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_NODE_PORT_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.NODE_PORT_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_NODE_PORT_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.NODE_PORT_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_NODE_PORT_TO_HOST_SAME_NODE,
            connection_mode=ConnectionMode.NODE_PORT_IP,
            is_same_node=True,
            is_server_hostbacked=True,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_NODE_PORT_TO_HOST_DIFF_NODE,
            connection_mode=ConnectionMode.NODE_PORT_IP,
            is_same_node=False,
            is_server_hostbacked=True,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_EXTERNAL,
            connection_mode=ConnectionMode.EXTERNAL_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_EXTERNAL,
            connection_mode=ConnectionMode.EXTERNAL_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_2ND_INTERFACE_SAME_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_2ND_INTERFACE_DIFF_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_2ND_INTERFACE_MNP_ALLOW_2ND,
            connection_mode=ConnectionMode.MNP_2ND_ALLOW,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_2ND_INTERFACE_MNP_DENY_2ND,
            connection_mode=ConnectionMode.MNP_2ND_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_PRIMARY_INTERFACE_MNP_DENY_2ND,
            connection_mode=ConnectionMode.MNP_PRIMARY_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_ANP_ALLOW,
            connection_mode=ConnectionMode.ANP_ALLOW,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_ANP_DENY,
            connection_mode=ConnectionMode.ANP_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_ANP_PASS_NP_DENY,
            connection_mode=ConnectionMode.ANP_PASS_NP_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_NP_DENY,
            connection_mode=ConnectionMode.NP_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_POD_NP_ALLOW,
            connection_mode=ConnectionMode.NP_ALLOW,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_CLUSTER_IP_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.CLUSTER_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_CLUSTER_IP_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.CLUSTER_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_NODE_PORT_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.NODE_PORT_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_NODE_PORT_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.NODE_PORT_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_EXTERNAL,
            connection_mode=ConnectionMode.EXTERNAL_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_POD_NP_DENY,
            connection_mode=ConnectionMode.NP_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_POD_NP_ALLOW,
            connection_mode=ConnectionMode.NP_ALLOW,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_LOAD_BALANCER_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.LOAD_BALANCER,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_LOAD_BALANCER_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.LOAD_BALANCER,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_LOAD_BALANCER_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.LOAD_BALANCER,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_LOAD_BALANCER_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.LOAD_BALANCER,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_LOAD_BALANCER_TO_HOST_SAME_NODE,
            connection_mode=ConnectionMode.LOAD_BALANCER,
            is_same_node=True,
            is_server_hostbacked=True,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_LOAD_BALANCER_TO_HOST_DIFF_NODE,
            connection_mode=ConnectionMode.LOAD_BALANCER,
            is_same_node=False,
            is_server_hostbacked=True,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_LOAD_BALANCER_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.LOAD_BALANCER,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_LOAD_BALANCER_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.LOAD_BALANCER,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_LOAD_BALANCER_TO_HOST_SAME_NODE,
            connection_mode=ConnectionMode.LOAD_BALANCER,
            is_same_node=True,
            is_server_hostbacked=True,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_LOAD_BALANCER_TO_HOST_DIFF_NODE,
            connection_mode=ConnectionMode.LOAD_BALANCER,
            is_same_node=False,
            is_server_hostbacked=True,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_EXTERNAL_EGRESS,
            connection_mode=ConnectionMode.EXTERNAL_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_POD_NP_NS_SELECTOR_ALLOW,
            connection_mode=ConnectionMode.NP_NS_SELECTOR_ALLOW,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LAYER3_POD_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=CUDN_SECONDARY_LAYER3_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LAYER3_POD_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=CUDN_SECONDARY_LAYER3_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_LAYER3_POD_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=UDN_SECONDARY_LAYER3_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_LAYER3_POD_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=UDN_SECONDARY_LAYER3_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LAYER2_POD_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=CUDN_SECONDARY_LAYER2_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LAYER2_POD_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=CUDN_SECONDARY_LAYER2_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_LAYER2_POD_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=UDN_SECONDARY_LAYER2_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_LAYER2_POD_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=UDN_SECONDARY_LAYER2_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LOCALNET_POD_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=CUDN_SECONDARY_LOCALNET_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LOCALNET_POD_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.MULTI_HOME,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=CUDN_SECONDARY_LOCALNET_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_CDN_POD_SAME_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
            server_uses_default_network=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_CDN_POD_DIFF_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
            server_uses_default_network=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LAYER3_POD_TO_POD_MNP_DENY,
            connection_mode=ConnectionMode.MNP_2ND_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
            udn_network_spec=CUDN_SECONDARY_LAYER3_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LAYER3_POD_TO_POD_MNP_ALLOW,
            connection_mode=ConnectionMode.MNP_2ND_ALLOW,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=CUDN_SECONDARY_LAYER3_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_LAYER3_POD_TO_POD_MNP_DENY,
            connection_mode=ConnectionMode.MNP_2ND_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
            udn_network_spec=UDN_SECONDARY_LAYER3_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_LAYER3_POD_TO_POD_MNP_ALLOW,
            connection_mode=ConnectionMode.MNP_2ND_ALLOW,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=UDN_SECONDARY_LAYER3_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LAYER2_POD_TO_POD_MNP_DENY,
            connection_mode=ConnectionMode.MNP_2ND_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
            udn_network_spec=CUDN_SECONDARY_LAYER2_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LAYER2_POD_TO_POD_MNP_ALLOW,
            connection_mode=ConnectionMode.MNP_2ND_ALLOW,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=CUDN_SECONDARY_LAYER2_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_LAYER2_POD_TO_POD_MNP_DENY,
            connection_mode=ConnectionMode.MNP_2ND_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
            udn_network_spec=UDN_SECONDARY_LAYER2_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_LAYER2_POD_TO_POD_MNP_ALLOW,
            connection_mode=ConnectionMode.MNP_2ND_ALLOW,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=UDN_SECONDARY_LAYER2_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LOCALNET_POD_TO_POD_MNP_DENY,
            connection_mode=ConnectionMode.MNP_2ND_DENY,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
            udn_network_spec=CUDN_SECONDARY_LOCALNET_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.CUDN_LOCALNET_POD_TO_POD_MNP_ALLOW,
            connection_mode=ConnectionMode.MNP_2ND_ALLOW,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            udn_network_spec=CUDN_SECONDARY_LOCALNET_NETWORK,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_NODE_PORT_SERVER_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.NODE_PORT_SERVER_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_NODE_PORT_SERVER_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.NODE_PORT_SERVER_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_NODE_PORT_SERVER_TO_HOST_SAME_NODE,
            connection_mode=ConnectionMode.NODE_PORT_SERVER_IP,
            is_same_node=True,
            is_server_hostbacked=True,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.POD_TO_NODE_PORT_SERVER_TO_HOST_DIFF_NODE,
            connection_mode=ConnectionMode.NODE_PORT_SERVER_IP,
            is_same_node=False,
            is_server_hostbacked=True,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_NODE_PORT_SERVER_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.NODE_PORT_SERVER_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_NODE_PORT_SERVER_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.NODE_PORT_SERVER_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_NODE_PORT_SERVER_TO_HOST_SAME_NODE,
            connection_mode=ConnectionMode.NODE_PORT_SERVER_IP,
            is_same_node=True,
            is_server_hostbacked=True,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.HOST_TO_NODE_PORT_SERVER_TO_HOST_DIFF_NODE,
            connection_mode=ConnectionMode.NODE_PORT_SERVER_IP,
            is_same_node=False,
            is_server_hostbacked=True,
            is_client_hostbacked=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_NODE_PORT_SERVER_TO_POD_SAME_NODE,
            connection_mode=ConnectionMode.NODE_PORT_SERVER_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_NODE_PORT_SERVER_TO_POD_DIFF_NODE,
            connection_mode=ConnectionMode.NODE_PORT_SERVER_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_OTHER_UDN_POD_SAME_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=True,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
            server_uses_other_primary_network=True,
        ),
        TestCaseTypInfo(
            test_case_type=TestCaseType.UDN_PRIMARY_POD_TO_OTHER_UDN_POD_DIFF_NODE,
            connection_mode=ConnectionMode.POD_IP,
            is_same_node=False,
            is_server_hostbacked=False,
            is_client_hostbacked=False,
            expects_blocked=True,
            server_uses_other_primary_network=True,
        ),
    )
}


if typing.TYPE_CHECKING:
    from pluginbase import Plugin
