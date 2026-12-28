"""Manual UART choices and the explicitly enrolled collector's restore policy."""

from __future__ import annotations

from collections.abc import Mapping

from ..collector_identity import validated_collector_pn
from ..const import CONF_COLLECTOR_PN

COLLECTOR_UART_BAUDRATES = ("2400", "4800", "9600", "19200", "38400", "57600", "115200")
UART_RESTORE_OPTION = "collector_uart_restore"


def uart_restore_speed(options: Mapping[str, object], collector_pn: str) -> str:
    """Never substitute a cached reading, IP address or a replacement collector."""
    policy = options.get(UART_RESTORE_OPTION)
    if not isinstance(policy, Mapping) or not validated_collector_pn(collector_pn):
        return ""
    if policy.get(CONF_COLLECTOR_PN) != collector_pn:
        return ""
    speed = policy.get("baudrate")
    return speed if type(speed) is str and speed in COLLECTOR_UART_BAUDRATES else ""


def uart_restore_live(options: Mapping[str, object], collector_pn: str) -> bool:
    """An older reconnect-only opt-in never grants permission to monitor a live link."""
    policy = options.get(UART_RESTORE_OPTION)
    return bool(
        isinstance(policy, Mapping)
        and policy.get("during_polling") is True
        and uart_restore_speed(options, collector_pn)
    )
