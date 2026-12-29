"""Host IPv4-interface discovery shared by EyeBond data-entry flows."""

from __future__ import annotations

import ipaddress
import json
import re
import socket
import subprocess
from typing import Any

_INTERNAL_INTERFACE_NAMES = frozenset({"docker0", "hassio"})
_INVENTORY_TIMEOUT_SECONDS = 3.0
_INTERNAL_INTERFACE_PREFIXES = (
    "br-",
    "cni",
    "docker",
    "flannel",
    "veth",
    "virbr",
)
_IP_ADDR_SHOW_ONELINE = re.compile(
    r"^\d+:\s+(?P<ifname>\S+)\s+inet\s+(?P<ip>\d+\.\d+\.\d+\.\d+)/(?P<prefixlen>\d+)"
    r"(?:\s+brd\s+(?P<broadcast>\d+\.\d+\.\d+\.\d+))?\s+scope\s+(?P<scope>\S+)"
)


def _is_user_selectable_interface(ifname: str) -> bool:
    normalized = str(ifname or "").strip().lower().split("@", 1)[0]
    if not normalized:
        return True
    if normalized in _INTERNAL_INTERFACE_NAMES:
        return False
    return not normalized.startswith(_INTERNAL_INTERFACE_PREFIXES)


def get_local_ip() -> str:
    """Return the host's default-route IPv4 address when available."""

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("8.8.8.8", 80))
            return sock.getsockname()[0]
    except OSError:
        return ""


def _build_interface_entry(
    *,
    ifname: str,
    ip: str,
    prefixlen: int | None = None,
    broadcast: str = "",
) -> dict[str, str]:
    label = f"{ifname} — {ip}" if ifname else ip
    interface: dict[str, str] = {"name": ifname, "ip": ip, "label": label}
    if prefixlen is not None and 0 < prefixlen <= 32:
        try:
            network = ipaddress.ip_interface(f"{ip}/{prefixlen}").network
        except ValueError:
            network = None
        if network is not None:
            interface["prefixlen"] = str(prefixlen)
            interface["network"] = str(network)
            if prefixlen < 31:
                interface["broadcast"] = str(network.broadcast_address)
    if broadcast:
        interface["broadcast"] = broadcast
    return interface


def _dedupe_interfaces(
    interfaces: list[dict[str, str]],
) -> list[dict[str, str]]:
    deduped: dict[str, dict[str, str]] = {}
    for interface in interfaces:
        deduped.setdefault(interface["ip"], interface)
    return list(deduped.values())


def _parse_json_interfaces(raw: list[dict[str, Any]]) -> list[dict[str, str]]:
    interfaces: list[dict[str, str]] = []
    for item in raw:
        ifname = str(item.get("ifname", "")).strip()
        if ifname and not _is_user_selectable_interface(ifname):
            continue
        for addr in item.get("addr_info", []):
            ip = str(addr.get("local", "")).strip()
            if not ip or addr.get("family") != "inet":
                continue
            if addr.get("scope") not in {"global", "site"}:
                continue
            if ip.startswith("127."):
                continue
            try:
                prefixlen = int(addr.get("prefixlen"))
            except (TypeError, ValueError):
                prefixlen = None
            interfaces.append(
                _build_interface_entry(
                    ifname=ifname,
                    ip=ip,
                    prefixlen=prefixlen,
                    broadcast=str(addr.get("broadcast", "")).strip(),
                )
            )
    return _dedupe_interfaces(interfaces)


def _parse_oneline_interfaces(output: str) -> list[dict[str, str]]:
    interfaces: list[dict[str, str]] = []
    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        match = _IP_ADDR_SHOW_ONELINE.match(line)
        if match is None:
            continue
        ip = str(match.group("ip") or "").strip()
        if not ip or ip.startswith("127."):
            continue
        ifname = str(match.group("ifname") or "").strip()
        if ifname and not _is_user_selectable_interface(ifname):
            continue
        if str(match.group("scope") or "").strip() not in {"global", "site"}:
            continue
        try:
            prefixlen = int(match.group("prefixlen"))
        except (TypeError, ValueError):
            prefixlen = None
        interfaces.append(
            _build_interface_entry(
                ifname=ifname,
                ip=ip,
                prefixlen=prefixlen,
                broadcast=str(match.group("broadcast") or "").strip(),
            )
        )
    return _dedupe_interfaces(interfaces)


def get_ipv4_interfaces() -> list[dict[str, str]]:
    """Return usable IPv4 interfaces, never default-route around a known exclusion.

    A successful empty/internal-only inventory can be transient during startup.
    It is not permission to reintroduce a filtered Docker address as a fallback.
    The default-route fallback is only for hosts without usable enumeration.
    """

    inventory_available = False
    try:
        output = subprocess.check_output(
            ["ip", "-j", "-4", "addr", "show", "up"],
            timeout=_INVENTORY_TIMEOUT_SECONDS,
            text=True,
            stderr=subprocess.DEVNULL,
        )
        raw = json.loads(output)
        if not isinstance(raw, list) or any(not isinstance(item, dict) for item in raw):
            raise ValueError("invalid_interface_inventory")
        inventory_available = True
        interfaces = _parse_json_interfaces(raw)
        if interfaces:
            return interfaces
    except (OSError, subprocess.SubprocessError, ValueError):
        pass

    try:
        output = subprocess.check_output(
            ["ip", "-o", "-4", "addr", "show", "up"],
            timeout=_INVENTORY_TIMEOUT_SECONDS,
            text=True,
            stderr=subprocess.DEVNULL,
        )
        inventory_available = True
        interfaces = _parse_oneline_interfaces(output)
        if interfaces:
            return interfaces
    except (OSError, subprocess.SubprocessError):
        pass

    if inventory_available:
        return []
    fallback_ip = get_local_ip()
    if not fallback_ip:
        return []
    return [{"name": "default", "ip": fallback_ip, "label": fallback_ip}]


__all__ = ["get_ipv4_interfaces", "get_local_ip"]
