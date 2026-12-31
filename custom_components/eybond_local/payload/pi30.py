"""Minimal PI30 ASCII helpers routed over a generic payload link."""

from __future__ import annotations

import asyncio
from datetime import date
import re
from typing import Any

from ..link_models import EybondLinkRoute, LinkRoute
from ..link_transport import PayloadLinkTransport, async_send_payload, select_payload_route


class Pi30Error(Exception):
    """Raised when a PI30 frame cannot be encoded or decoded."""


class Pi30EmptyPayloadError(Pi30Error):
    """A transport reply arrived, but it contained no PI30 bytes."""


def crc16_xmodem(data: bytes) -> int:
    """Compute the PI30 CRC16/XMODEM checksum."""

    crc = 0
    for byte in data:
        crc ^= byte << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
    return crc


def build_request(command: str) -> bytes:
    """Build one PI30 ASCII command frame."""

    if not command or not command.isascii():
        raise Pi30Error("invalid_command")

    payload = command.encode("ascii")
    return payload + _encode_crc(payload) + b"\r"


def parse_response(frame: bytes) -> str:
    """Decode one PI30 response frame into its ASCII payload without the leading '('."""

    if frame == b"":
        # Preserve the existing decode_error in diagnostic command exports.
        raise Pi30EmptyPayloadError("response_too_short")
    if len(frame) < 4:
        raise Pi30Error("response_too_short")
    if frame[-1] != 0x0D:
        raise Pi30Error("missing_terminator")

    body = frame[:-3]
    crc_received = frame[-3:-1]
    if crc_received != _encode_crc(body):
        raise Pi30Error("crc_mismatch")
    if not body.startswith(b"("):
        raise Pi30Error("unexpected_prefix")

    try:
        return body[1:].decode("ascii")
    except UnicodeDecodeError as exc:
        raise Pi30Error("invalid_ascii") from exc


def parse_space_fields(payload: str) -> list[str]:
    """Split one PI30 ASCII payload into space-delimited fields."""

    text = payload.strip()
    if not text:
        return []
    return [field for field in text.split(" ") if field != ""]


class Pi30Session:
    """PI30 ASCII session routed through one generic payload link."""

    def __init__(
        self,
        transport: PayloadLinkTransport,
        *,
        route: LinkRoute | None = None,
        devcode: int | None = None,
        collector_addr: int | None = None,
    ) -> None:
        self._transport = transport
        if route is None:
            if devcode is None or collector_addr is None:
                raise TypeError("pi30_route_required")
            route = EybondLinkRoute(
                devcode=devcode,
                collector_addr=collector_addr,
            )
        self._route: LinkRoute = route

    async def request(self, command: str) -> str:
        """Send one PI30 command and return the decoded ASCII payload."""

        try:
            route = select_payload_route(
                self._transport,
                self._route,
                payload_family="pi30_ascii",
            )
            response = await async_send_payload(
                self._transport,
                build_request(command),
                route=route,
            )
        except asyncio.TimeoutError as exc:
            raise Pi30Error("request_timeout") from exc

        payload = parse_response(response)
        if payload in {"NAK", "NOA", "ERCRC"}:
            raise Pi30Error(payload.lower())
        return payload


def parse_qpiri(payload: str) -> dict[str, Any]:
    """Decode static ratings/configuration fields from QPIRI."""

    fields = parse_space_fields(payload)
    if len(fields) < 21:
        raise Pi30Error("qpiri_field_count")

    layout = _QPIRI_LAYOUT_28 if len(fields) >= 28 else _QPIRI_LAYOUT_26 if len(fields) >= 26 else _QPIRI_LAYOUT_25 if len(fields) >= 25 else _QPIRI_LAYOUT_21
    values = _decode_fields(fields, layout)
    values["qpiri_field_count"] = len(fields)
    # #62/#120: e.g. "50.0 22 51.2" is not the MAX YYY Z CCC extension.
    # In particular int(float(...)) would invent a 51 A discharge limit.
    # Preserve the common settings and detection shape, clear stale values
    # on a periodic read and leave the unknown tokens in the original reply.
    if (len(fields) == 28 and "." in fields[25] and "." in fields[27]
            and values["operation_logic_code"] not in (0, 1, 2)):
        values["max_charging_time_cv_stage"] = None
        values["operation_logic_code"] = None
        values["max_discharging_current"] = None
    return values


def parse_qpigs(payload: str) -> dict[str, Any]:
    """Decode live values from QPIGS."""

    fields = parse_space_fields(payload)
    if len(fields) < 17:
        raise Pi30Error("qpigs_field_count")

    layout = _QPIGS_LAYOUT_24 if len(fields) >= 24 else _QPIGS_LAYOUT_21 if len(fields) >= 21 else _QPIGS_LAYOUT_17
    try:
        values = _decode_fields(fields, layout)
    except (ValueError, OverflowError):
        raise Pi30Error("invalid_numeric_field") from None
    values["qpigs_field_count"] = len(fields)

    # SUN D (#117) reports 0368 here, with no confirmed unit or divisor.
    # Keep the wire value, but don't publish hundreds of degrees or guess
    # a scale. An explicit unknown also clears an earlier (delta) reading.
    temperature = values["inverter_bus_temperature_raw"]
    values["inverter_bus_temperature"] = temperature if temperature < 200 else None

    pv_input_voltage = values.get("pv_input_voltage")
    pv_input_current = values.get("pv_input_current")
    if isinstance(pv_input_voltage, (int, float)) and isinstance(pv_input_current, (int, float)):
        values["pv_input_power"] = round(pv_input_voltage * pv_input_current, 1)

    battery_charge_current = values.get("battery_charge_current")
    battery_discharge_current = values.get("battery_discharge_current")
    if isinstance(battery_charge_current, (int, float)) and isinstance(battery_discharge_current, (int, float)):
        values["battery_power_balance_current"] = round(
            battery_charge_current - battery_discharge_current,
            1,
        )

    status_bits = values.get("status_bits")
    if isinstance(status_bits, str) and status_bits:
        values["status_bits_raw"] = status_bits

    return values


def parse_qpigs2_sample(payload: str) -> dict[str, float | int] | None:
    """Preview the PV2 sample layout from 0991/1901, not a capability probe.

    The response CRC covers the trailing space. Call only on a decoded
    payload. Reject extra fields rather than guessing a different layout.
    A zero sample does not prove a second tracker is physically present.
    """
    match = re.fullmatch(r"([0-9]{2}\.[0-9]) ([0-9]{3}\.[0-9]) ([0-9]{5}) *", payload)
    if not match:
        return None
    current, voltage, power = match.groups()
    return {"current_a": float(current), "voltage_v": float(voltage), "power_w": int(power)}


def parse_qpiri_max_sample(payload: str) -> dict[str, int | None] | None:
    """Preview the 48 V MAX example layout, never select a driver or a control.

    MAX §§2.7, 3.28, 3.31: 000 means automatic for the timer and disabled
    for the discharge limit. These are not zero minutes or zero amperes.
    """
    match = re.fullmatch(
        r"[0-9]{3}\.[0-9] [0-9]{2}\.[0-9] [0-9]{3}\.[0-9] (?:[0-9]{2}\.[0-9] ){2}"
        r"[0-9]{4,5} [0-9]{4,5} 48\.0 (?:[0-9]{2}\.[0-9] ){4}"
        r"[0-9] ([0-9]{2,3}) ([0-9]{3}) (?:[0-9] ){4}[0-9]{2} [0-9] [0-9] "
        r"[0-9]{2}\.[0-9] [01] [01] ([0-9]{3}) ([012]) ([0-9]{3})", payload,
    )
    if not match:
        return None
    ac, total, minutes, logic, discharge = map(int, match.groups())
    if minutes > 900 or minutes % 5 or (discharge and not 30 <= discharge <= 150):
        return None
    return {
        "max_ac_charge_current_a": ac, "max_charge_current_a": total,
        "cv_stage_limit_min": minutes or None, "operation_logic_code": logic,
        "discharge_limit_a": discharge or None,
    }


def parse_charge_current_choices(payload: str) -> tuple[int, ...]:
    """Accept a bounded list of distinct three-digit positive ampere values."""

    if not isinstance(payload, str) or not re.fullmatch(r"[0-9]{3}(?: [0-9]{3}){0,63}", payload):
        raise Pi30Error("invalid_charge_current_choices")
    values = tuple(int(field) for field in payload.split(" "))
    if 0 in values or len(set(values)) != len(values):
        raise Pi30Error("invalid_charge_current_choices")
    return values


def parse_charge_choices_sample(payload: str) -> list[int] | None:
    """QMCHGCR/QMUCHGCR: keep discrete choices in wire order, never infer a range."""
    try:
        return list(parse_charge_current_choices(payload))
    except Pi30Error:
        return None


def parse_qdi_sample(payload: str) -> dict[str, float | int] | None:
    """Decode defaults, never active settings or the range of a control.

    PI30 MAX §2.14 documents another trailing field. Match only the 26
    fields shared by 097C, 0991 and 1901. Use the first nine named fields.
    """
    match = re.fullmatch(
        r"([0-9]{3}\.[0-9]) ([0-9]{2}\.[0-9]) (00[0-9]{2}) "
        r"([0-9]{2}\.[0-9]) ([0-9]{2}\.[0-9]) ([0-9]{2}\.[0-9]) "
        r"([0-9]{2}\.[0-9]) ([0-9]{2}) ([01])"
        r"(?: [0-9]){13} [0-9]{2}\.[0-9] [0-9] [0-9] [0-9]{3}",
        payload,
    )
    if not match:
        return None
    voltage, freq, ac, low, floating, bulk, recharge, total, input_range = match.groups()
    return {
        "output_voltage_v": float(voltage), "output_frequency_hz": float(freq),
        "max_ac_charge_current_a": int(ac), "battery_under_voltage_v": float(low),
        "float_voltage_v": float(floating), "bulk_voltage_v": float(bulk),
        "recharge_voltage_v": float(recharge), "max_charge_current_a": int(total),
        "ac_input_range_code": int(input_range),
    }


def parse_qbeqi_sample(payload: str) -> dict[str, float | int | bool] | None:
    """Preview a CRC-checked 0991/1901 example, not a writable EQ profile.

    Both layouts mark fields 5 and 7 as space, even with non-zero data.
    Validate their positions but do not assign them a meaning.
    """
    match = re.fullmatch(
        r"([01]) ([0-9]{3}) ([0-9]{3}) ([0-9]{3}) [0-9]{3} "
        r"([0-9]{2}\.[0-9]{2}) [0-9]{3} ([0-9]{3}) ([01]) ([0-9]{4})",
        payload,
    )
    if not match:
        return None
    enabled, duration, period, current, voltage, timeout, active, elapsed = match.groups()
    return {
        "enabled": enabled == "1", "duration_min": int(duration), "period_days": int(period),
        "max_current_a": int(current), "voltage_v": float(voltage), "timeout_min": int(timeout),
        "active": active == "1", "elapsed_h": int(elapsed),
    }


def parse_qled_sample(payload: str) -> dict[str, int | bool | list[str]] | None:
    """Preview only the packed RGB response used by both MAX XML examples.

    Effect/brightness labels differ between MAX and the XML. Field five
    has incompatible meanings, so never infer the palette length from it.
    """
    match = re.fullmatch(
        r"([01]) ([0-2]) ([0-3]) ([0-9]) ([0-4]) ([0-9]{9}(?:[0-9]{9}){0,2})",
        payload,
    )
    if not match:
        return None
    enabled, speed, effect, brightness, field5, packed = match.groups()
    channels = [int(packed[i:i + 3]) for i in range(0, len(packed), 3)]
    if max(channels) > 255:
        return None
    colors = ["#" + bytes(channels[i:i + 3]).hex().upper() for i in range(0, len(channels), 3)]
    return {
        "enabled": enabled == "1", "speed_code": int(speed), "effect_code": int(effect),
        "brightness_code": int(brightness), "field5_code": int(field5), "rgb": colors,
    }


def parse_protocol_id(payload: str) -> dict[str, str]:
    """Decode the protocol identifier from QPI."""

    protocol_id = payload.strip()
    if not protocol_id:
        raise Pi30Error("protocol_id_empty")
    return {"protocol_id": protocol_id}


def parse_serial_number(payload: str) -> dict[str, str]:
    """Decode the inverter serial number from QID."""

    if type(payload) is not str:
        raise TypeError("serial_number_not_string")
    if payload != payload.strip():
        raise Pi30Error("serial_number_not_normalized")
    if not payload:
        raise Pi30Error("serial_number_empty")
    if not payload.isascii() or any(
        not character.isprintable() for character in payload
    ):
        raise Pi30Error("serial_number_invalid_ascii")
    return {"serial_number": payload}


def parse_extended_serial_number(payload: str) -> dict[str, str]:
    """Decode the length-prefixed extended inverter serial from QSID.

    PI30 MAX defines ``NN`` as the valid serial length followed by exactly 20
    character slots; unused slots are zero-filled.  QSID is optional on the
    wire, but a malformed positive response must never be accepted as identity.
    """

    if type(payload) is not str:
        raise TypeError("extended_serial_number_not_string")
    if payload != payload.strip():
        raise Pi30Error("extended_serial_number_not_normalized")
    if len(payload) != 22 or not payload[:2].isdigit():
        raise Pi30Error("extended_serial_number_shape")
    valid_length = int(payload[:2])
    if not 15 <= valid_length <= 20:
        raise Pi30Error("extended_serial_number_length")
    slots = payload[2:]
    serial_number = slots[:valid_length]
    padding = slots[valid_length:]
    if not serial_number or not serial_number.isascii() or any(
        not character.isprintable() for character in serial_number
    ):
        raise Pi30Error("extended_serial_number_invalid_ascii")
    if padding != "0" * len(padding):
        raise Pi30Error("extended_serial_number_padding")
    return {"serial_number": serial_number}


def parse_model_number(payload: str) -> dict[str, str]:
    """Decode the model number from QMN."""

    model_number = payload.strip()
    if not model_number:
        raise Pi30Error("model_number_empty")
    return {"model_number": model_number}


def parse_firmware_version(payload: str, *, key: str) -> dict[str, str]:
    """Decode one firmware version response."""

    firmware_version = payload.strip()
    if not firmware_version:
        raise Pi30Error("firmware_version_empty")
    return {key: firmware_version}


def parse_qflag(payload: str) -> dict[str, Any]:
    """Decode static capability flags from QFLAG."""

    text = payload.strip()
    if not text or not text.startswith("E"):
        raise Pi30Error("qflag_format")

    disabled_index = text.find("D", 1)
    enabled_letters = text[1:disabled_index] if disabled_index >= 0 else text[1:]
    disabled_letters = text[disabled_index + 1 :] if disabled_index >= 0 else ""
    enabled_set = set(enabled_letters)
    disabled_set = set(disabled_letters)

    values: dict[str, Any] = {
        "capability_flags_enabled": enabled_letters,
        "capability_flags_disabled": disabled_letters,
        "capability_flags_all": enabled_letters + disabled_letters,
    }
    for letter, key in _QFLAG_KEY_MAP.items():
        if letter in enabled_set:
            values[key] = True
        elif letter in disabled_set:
            values[key] = False

    return values


def parse_qpiws(payload: str) -> dict[str, Any]:
    """Decode the PI30 alarm bitfield returned by QPIWS."""

    bits = payload.strip()
    if not bits or any(bit not in {"0", "1"} for bit in bits):
        raise Pi30Error("qpiws_format")

    alarm_active = any(bit == "1" for bit in bits)
    return {
        "alarm_bits_raw": bits,
        "alarm_active": alarm_active,
        "qpiws_bit_count": len(bits),
    }


def parse_q1(payload: str) -> dict[str, Any]:
    """Decode auxiliary PI30 telemetry returned by Q1."""

    fields = _parse_q1_fields(payload)
    if len(fields) < 13:
        raise Pi30Error("q1_field_count")

    layout = _Q1_LAYOUT_27 if len(fields) >= 27 else _Q1_LAYOUT_22 if len(fields) >= 22 else _Q1_LAYOUT_17 if len(fields) >= 17 else _Q1_LAYOUT_13
    try:
        return _decode_optional_fields(fields, layout)
    except (ValueError, OverflowError):
        raise Pi30Error("invalid_numeric_field") from None


def parse_energy_counter(payload: str, *, key: str) -> dict[str, int]:
    """Decode one integer energy counter payload.

    A non-integer payload is a parser failure, not a Python error: it is
    normalized to :class:`Pi30Error` with a clear code so the caller treats it
    exactly like any other command failure (no broad ``except``).
    """

    text = payload.strip()
    if not text:
        raise Pi30Error("energy_counter_empty")
    try:
        return {key: int(text)}
    except ValueError as exc:
        raise Pi30Error("energy_counter_not_int") from exc


def parse_qt_clock(payload: str) -> dict[str, str]:
    """Decode the QT clock payload used to construct dated energy queries."""

    # Only the YYYYMMDD prefix is used. An unset clock can return all zeroes.
    token = payload.strip()[:8]
    if not re.fullmatch(r"[0-9]{8}", token):
        raise Pi30Error("qt_clock_format")
    try:
        date(int(token[:4]), int(token[4:6]), int(token[6:]))
    except ValueError:
        raise Pi30Error("qt_clock_format") from None
    return {"clock_token": token}


def parse_qmod(payload: str) -> dict[str, str]:
    """Decode the current operating mode returned by QMOD."""

    mode_code = payload.strip()
    if not mode_code:
        raise Pi30Error("mode_code_empty")
    return {"operating_mode_code": mode_code}


def _encode_crc(payload: bytes) -> bytes:
    crc = crc16_xmodem(payload)
    high = (crc >> 8) & 0xFF
    low = crc & 0xFF
    return bytes((_escape_crc_byte(high), _escape_crc_byte(low)))


def _escape_crc_byte(value: int) -> int:
    return value + 1 if value in {0x28, 0x0D, 0x0A} else value


def _decode_fields(fields: list[str], layout: tuple[tuple[str, str], ...]) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for index, (key, kind) in enumerate(layout):
        if index >= len(fields):
            break
        raw = fields[index]
        values[key] = _decode_value(raw, kind)
    return values


def _decode_optional_fields(
    fields: list[str],
    layout: tuple[tuple[str | None, str], ...],
) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for index, (key, kind) in enumerate(layout):
        if index >= len(fields):
            break
        if key is None:
            continue
        raw = fields[index]
        if raw == "":
            continue
        values[key] = _decode_value(raw, kind)
    return values


def _parse_q1_fields(payload: str) -> list[str]:
    text = payload.strip()
    if not text:
        return []
    primary = [field for field in text.split(" ") if field != ""]
    fallback = [field for field in text.split(",") if field != ""]
    return fallback if len(fallback) > len(primary) else primary


def _decode_value(raw: str, kind: str) -> Any:
    if kind == "str":
        return raw
    if kind == "bool":
        return raw not in {"0", "00", "000", "0000", "0.0", "0.00"}
    if kind == "int_or_dash" and raw == "-":
        return None
    if kind in ("int", "int_or_dash"):
        try:
            return int(raw)
        except ValueError:
            return int(float(raw))
    if kind == "float":
        return round(float(raw), 2)
    raise Pi30Error(f"unsupported_kind:{kind}")


_QPIRI_LAYOUT_21: tuple[tuple[str, str], ...] = (
    ("input_rating_voltage", "float"),
    ("input_rating_current", "float"),
    ("output_rating_voltage", "float"),
    ("output_rating_frequency", "float"),
    ("output_rating_current", "float"),
    ("output_rating_apparent_power", "int"),
    ("output_rating_active_power", "int"),
    ("battery_rating_voltage", "float"),
    ("battery_recharge_voltage", "float"),
    ("battery_under_voltage", "float"),
    ("battery_bulk_voltage", "float"),
    ("battery_float_voltage", "float"),
    ("battery_type_code", "int"),
    ("max_ac_charging_current", "int"),
    ("max_charging_current", "int"),
    ("input_voltage_range_code", "int"),
    ("output_source_priority_code", "int"),
    ("charger_source_priority_code", "int"),
    # A single '-' occupies this slot on the SUN D SSD P-3-70 (#117).
    ("parallel_max_num", "int_or_dash"),
    ("machine_type_code", "int"),
    ("topology_code", "int"),
)

_QPIRI_LAYOUT_25: tuple[tuple[str, str], ...] = (
    *_QPIRI_LAYOUT_21,
    ("output_mode_code", "int"),
    ("battery_redischarge_voltage", "float"),
    ("pv_ok_condition_for_parallel_code", "int"),
    ("pv_power_balance_code", "int"),
)

_QPIRI_LAYOUT_26: tuple[tuple[str, str], ...] = (
    *_QPIRI_LAYOUT_25,
    ("max_charging_time_cv_stage", "int"),
)

_QPIRI_LAYOUT_28: tuple[tuple[str, str], ...] = (
    *_QPIRI_LAYOUT_26,
    ("operation_logic_code", "int"),
    ("max_discharging_current", "int"),
)

_QPIGS_LAYOUT_17: tuple[tuple[str, str], ...] = (
    ("input_voltage", "float"),
    ("input_frequency", "float"),
    ("output_voltage", "float"),
    ("output_frequency", "float"),
    ("output_apparent_power", "int"),
    ("output_active_power", "int"),
    ("load_percent", "int"),
    ("inverter_bus_voltage", "int"),
    ("battery_voltage", "float"),
    ("battery_charge_current", "int"),
    ("battery_percent", "int"),
    ("inverter_bus_temperature_raw", "int"),
    ("pv_input_current", "float"),
    ("pv_input_voltage", "float"),
    ("battery_scc_voltage", "float"),
    ("battery_discharge_current", "int"),
    ("status_bits", "str"),
)

_QPIGS_LAYOUT_21: tuple[tuple[str, str], ...] = (
    *_QPIGS_LAYOUT_17,
    ("battery_voltage_offset_fans_on", "int"),
    ("eeprom_version", "int"),
    ("pv_charging_power", "int"),
    ("device_status_bits", "str"),
)

_QPIGS_LAYOUT_24: tuple[tuple[str, str], ...] = (
    *_QPIGS_LAYOUT_21,
    ("solar_feed_to_grid_status", "int"),
    ("country_code", "int"),
    ("solar_feed_to_grid_power", "int"),
)

_Q1_LAYOUT_13: tuple[tuple[str | None, str], ...] = (
    ("time_until_absorb_charge", "int"),
    ("time_until_float_charge", "int"),
    (None, "int"),
    ("tracker_temperature", "int"),
    ("inverter_temperature", "int"),
    ("battery_temperature", "int"),
    ("transformer_temperature", "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
    ("fan_speed", "int"),
    (None, "int"),
    ("inverter_charge_state_code", "int"),
)

_Q1_LAYOUT_17: tuple[tuple[str | None, str], ...] = (
    ("time_until_absorb_charge", "int"),
    ("time_until_float_charge", "int"),
    (None, "bool"),
    (None, "bool"),
    (None, "int"),
    ("tracker_temperature", "int"),
    ("inverter_temperature", "int"),
    ("battery_temperature", "int"),
    ("transformer_temperature", "int"),
    (None, "int"),
    ("fan_lock_status", "bool"),
    (None, "int"),
    ("fan_speed", "int"),
    (None, "int"),
    (None, "bool"),
    (None, "float"),
    ("inverter_charge_state_code", "int"),
)

_Q1_LAYOUT_22: tuple[tuple[str | None, str], ...] = (
    *_Q1_LAYOUT_17,
    (None, "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
)

_Q1_LAYOUT_27: tuple[tuple[str | None, str], ...] = (
    ("time_until_absorb_charge", "int"),
    ("time_until_float_charge", "int"),
    ("scc_flag", "bool"),
    ("allow_scc_on_flag", "bool"),
    ("charge_average_current", "int"),
    ("tracker_temperature", "int"),
    ("inverter_temperature", "int"),
    ("battery_temperature", "int"),
    ("transformer_temperature", "int"),
    (None, "int"),
    ("fan_lock_status", "bool"),
    (None, "int"),
    ("fan_speed", "int"),
    ("scc_charge_power", "int"),
    ("parallel_warning", "bool"),
    ("sync_frequency", "float"),
    ("inverter_charge_state_code", "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
    (None, "int"),
)

def qpigs_output_keys() -> frozenset[str]:
    """Return all QPIGS fields, including locally derived parser values."""

    return frozenset(name for name, _kind in _QPIGS_LAYOUT_24) | frozenset({
        "qpigs_field_count", "pv_input_power", "battery_power_balance_current",
        "status_bits_raw", "inverter_bus_temperature",
    })


def qpiws_output_keys() -> frozenset[str]:
    """Return the runtime value keys produced by :func:`parse_qpiws`."""

    return frozenset({"alarm_bits_raw", "alarm_active", "qpiws_bit_count"})


def q1_output_keys() -> frozenset[str]:
    """Return the union of named fields across every Q1 layout."""

    keys: set[str] = set()
    for layout in (_Q1_LAYOUT_13, _Q1_LAYOUT_17, _Q1_LAYOUT_22, _Q1_LAYOUT_27):
        keys.update(name for name, _kind in layout if name)
    return frozenset(keys)


_QFLAG_KEY_MAP = {
    "a": "buzzer_enabled",
    "b": "overload_bypass_enabled",
    "d": "solar_feed_to_grid_enabled",
    "j": "power_saving_enabled",
    "k": "lcd_reset_to_default_enabled",
    "l": "data_log_pop_up_enabled",
    "u": "overload_restart_enabled",
    "v": "over_temperature_restart_enabled",
    "x": "lcd_backlight_enabled",
    "y": "primary_source_interrupt_alarm_enabled",
    "z": "record_fault_code_enabled",
}
