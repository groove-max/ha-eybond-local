"""Experimental read-only VPHB/099E status payload inside EyeBond FC4.

The vendor's devcode 2462 XML describes the common 66-byte payload window.
Offsets below include the five-byte VPHB header. No observed extension
is needed for the mapped fields. See ADDING_DRIVERS.md for provenance.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from ..link_models import EybondLinkRoute
from ..link_transport import PayloadLinkTransport, async_send_payload
from . import RetryablePayloadError

PROTOCOL_ID = "EYBOND_099E_VPHB"
STATUS_REQUEST = bytes.fromhex("434d534706494e562d48420d")
OBSERVED_FRAME_LENGTHS = (78, 84, 86)
_FIELDS = (
    ("grid_voltage", 17, 2, 10),
    ("grid_frequency", 19, 2, 10),
    ("output_voltage", 21, 2, 10),
    ("output_frequency", 23, 2, 10),
    ("battery_voltage", 25, 2, 10),
    ("battery_soc", 27, 1, 1),
    ("load_percent", 29, 1, 1),
    ("pv_voltage", 39, 2, 1),
    ("controller_charging_current", 41, 1, 1),
)
_DIAGNOSTIC_BYTES = {
    "inverter_version_main": 14,
    "inverter_version_secondary": 15,
    "machine_type_code": 16,
    "inverter_status_code": 31,
    "reported_battery_count": 36,
    "controller_version_main": 37,
    "controller_version_secondary": 38,
    "controller_status_code": 43,
}
_OPERATING_MODES = {4: "Standby", 5: "Mains", 6: "Inverter"}
# Only flags with an unambiguous meaning. Some error labels in the source
# disagree between languages; never reinterpret their bits as another alarm.
_FLAGS = (
    ("battery_full", 5, 0),
    ("inverter_charging", 5, 1),
    ("solar_controller_charging", 5, 2),
    ("solar_controller_connected", 5, 3),
    ("controller_fault", 7, 0),
    ("controller_warning", 7, 1),
    ("inverter_fault", 7, 2),
    ("inverter_warning", 7, 3),
    ("storage_operation_warning", 8, 0),
    ("storage_data_warning", 8, 1),
    ("low_battery_voltage_warning", 8, 2),
    ("overload_warning", 8, 4),
    ("load_timeout_warning", 8, 5),
    ("high_temperature_warning", 8, 6),
    ("abnormal_load_warning", 8, 7),
    ("output_warning", 9, 0),
    ("scheduled_shutdown_notice", 9, 1),
    ("inverter_function_warning", 9, 2),
    ("low_battery_voltage_fault", 11, 0),
    ("high_battery_voltage_fault", 11, 1),
    ("overload_fault", 11, 2),
    ("abnormal_load_fault", 11, 3),
    ("load_timeout_fault", 11, 4),
    ("temperature_sensor_fault", 11, 5),
    ("over_temperature_fault", 11, 6),
    ("inverter_operation_fault", 11, 7),
    ("output_fault", 12, 0),
    ("current_sensing_fault", 13, 6),
    ("chip_startup_fault", 13, 7),
)


class VphbError(ValueError):
    """A frame does not satisfy the experimentally supported wire contract."""


class VphbLengthError(VphbError, RetryablePayloadError):
    """Unexpected envelope size, not a header, length-byte or checksum failure."""


@dataclass(frozen=True, slots=True)
class VphbStatus:
    """A validated envelope; retain the entire packet, including unknown bytes."""

    raw: bytes

    def __post_init__(self) -> None:
        if type(self.raw) is not bytes:
            raise VphbError("vphb_response_length")
        if len(self.raw) not in OBSERVED_FRAME_LENGTHS:
            expected = ",".join(map(str, OBSERVED_FRAME_LENGTHS))
            raise VphbLengthError(f"vphb_response_length:received={len(self.raw)}:expected={expected}")
        if self.raw[:4] != b"VPHB":
            raise VphbError("vphb_response_prefix")
        # Observed in each supported envelope; not a claim about other variants.
        if self.raw[4] != len(self.raw) - 5:
            raise VphbError("vphb_length_byte")
        if sum(self.raw[5:-1]) & 0xFF != self.raw[-1]:
            raise VphbError("vphb_checksum")

    def values(self) -> dict[str, object]:
        # #121: byte 32 rolls from 9 to 0 when the little-endian hour count
        # increments. An invalid fraction must not invalidate the other readings.
        tenths = self.raw[32]
        hours = int.from_bytes(self.raw[33:35], "little")
        return {
            "protocol_id": PROTOCOL_ID,
            "system_running_time": hours + tenths / 10 if tenths < 10 else None,
            "operating_mode": _OPERATING_MODES.get(self.raw[35]),
            # The vendor's uchar_ff type uses 0xff for "not available".
            "temperature": None if self.raw[30] == 0xff else self.raw[30],
            "solar_charger_temperature": None if self.raw[42] == 0xff else self.raw[42],
            **{key: self.raw[offset] for key, offset in _DIAGNOSTIC_BYTES.items()},
            **{key: bool(self.raw[offset] & (1 << bit)) for key, offset, bit in _FLAGS},
            **{
                key: int.from_bytes(self.raw[offset:offset + width], "little") / divisor
                for key, offset, width, divisor in _FIELDS
            },
        }

    def evidence(self) -> dict[str, object]:
        return {
            "response_hex": self.raw.hex(),
            "response_length": len(self.raw),
            "checksum_valid": True,
            # Use the existing wire-evidence contract: the archive redactor
            # preserves binary bytes but still masks embedded identifiers.
            "vendor_window": {"offset": 5, "payload_hex": self.raw[5:71].hex()},
            "unparsed_extension": {"offset": 71, "payload_hex": self.raw[71:-1].hex()},
            "field_map_verification": "experimental_replay_only",
        }


@dataclass(frozen=True, slots=True)
class VphbSession:
    transport: PayloadLinkTransport
    route: EybondLinkRoute
    timeout: float = 4.0

    async def read_status(self) -> bytes:
        if type(self.route) is not EybondLinkRoute:
            raise VphbError("vphb_requires_fc4")
        # No implicit UART/AT switch, route sweep or retry. The transport owns
        # FC4 transaction correlation and reconnect/cancellation handling.
        return await asyncio.wait_for(async_send_payload(
            self.transport, STATUS_REQUEST, route=self.route,
            request_timeout=self.timeout,
        ), timeout=self.timeout)
