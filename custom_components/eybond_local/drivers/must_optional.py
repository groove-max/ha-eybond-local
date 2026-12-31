"""Optional MUST windows: cache only the nameplate rating, never live measurements."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from ..metadata.register_schema_models import RegisterBlockLayout, RegisterSchemaMetadata
from ..payload.modbus import ModbusError
from ..payload.register_decode import decode_block


ENERGY_TOTALS = (
    "battery_charge_energy_total", "battery_discharge_energy_total",
    "grid_import_energy_total", "grid_export_energy_total",
    "load_energy_total", "self_use_energy_total",
    "pv_export_energy_total", "grid_charge_energy_total",
)
PV_CHANNEL_KEYS = frozenset({
    "pv1_input_power", "pv2_input_voltage", "pv2_input_current", "pv2_input_power",
})

# Keep these reads separate from the original mandatory windows. An older
# revision can reject an extension without losing the working page beside it.
_SPEC_WINDOWS = {
    "pv2": (16205, 4),
    "charger_battery": (15206, 1),
    "grid_ac": (25218, 5),
    "load_va": (25219, 1),
    "dc_heatsink": (25235, 1),
    "charger_clock": (15220, 2),
    "grid_relay": (25238, 1),
    "nameplate": (25203, 1),
}


def optional_blocks(schema: RegisterSchemaMetadata) -> tuple[RegisterBlockLayout, ...]:
    """Only exact opt-in windows are polled, never a family-wide scan."""
    return tuple(
        block for block in schema.blocks
        if block.function == 3 and (
            (block.key, block.start, block.count) == ("energy_counters", 25245, 16)
            or (_SPEC_WINDOWS.get(block.key) == (block.start, block.count)
                and block.key in schema.spec_sets)
        )
    )


@dataclass
class _Window:
    transport: object
    inverter: object
    last_clock: float
    retry_at: float = 0
    detected: bool = False
    status: str = "not_checked"
    rated_watts: int | None = None


def _counters(words):
    # 09C4 / 1916 energy_mustsolar: kilo-kWh plus tenths, not uint32.
    # Never substitute zero for an invalid pair: HA would infer a reset.
    if not any(words):
        return {}
    result = {}
    for index, key in enumerate(ENERGY_TOTALS):
        high, low = words[2 * index:2 * index + 2]
        if high != 65535 and low < 10000:
            result[key] = (10000 * high + low) / 10
    return result


def _pv2(words, schema, detected):
    voltage, _, current, power = words
    # 16206 is battery voltage, not evidence for a second input. An unused
    # slot may return only zeros; after detection these are real night zeros.
    if any(word >= 0x7FFF for word in (voltage, current, power)):
        raise ModbusError("invalid_pv2_measurement")
    if not voltage:
        if current or power:
            raise ModbusError("pv2_without_voltage")
        if not detected:
            return {}
    return decode_block(16205, words, schema.spec_set("pv2"))


def _measurements(block, words, schema, detected):
    if block.key == "energy_counters":
        return _counters(words)
    if block.key == "pv2":
        return _pv2(words, schema, detected)
    if block.key == "charger_clock" and (words[0] >= 24 or words[1] >= 60):
        # 15219 is read separately. Never synthesize a running total across
        # two polls, especially at the day boundary.
        return {}
    decoded = decode_block(block.start, words, schema.spec_set(block.key))
    for key in ("grid_va", "output_va"):
        if decoded.get(key) is not None and decoded[key] < 0:
            decoded.pop(key)
    return {key: value for key, value in decoded.items() if value is not None}


async def read_optional(session, transport, inverter, schema, block, state, now, values):
    """Refresh live data. The fixed rating is scoped to this connection and identity."""
    key = f"must_{block.key}"
    window = state.get(key)
    if (not isinstance(window, _Window) or window.transport is not transport
            or window.inverter is not inverter or now < window.last_clock):
        window = state[key] = _Window(transport, inverter, now)
    window.last_clock = now
    decoded = {}
    timed_out = False
    if window.rated_watts is not None:
        decoded["inverter_rated_power"] = window.rated_watts
    elif now >= window.retry_at:
        delay = 60
        try:
            async with asyncio.timeout(3):
                words = await session.read_registers(block.start, block.count, function=3)
            if len(words) != block.count or any(type(w) is not int or not 0 <= w <= 65535 for w in words):
                raise ModbusError("invalid_optional_block")
            decoded = _measurements(block, words, schema, window.detected)
        except ConnectionError:
            raise
        except Exception as exc:
            if getattr(transport, "connected", True) is False:
                raise ConnectionError(f"{key}_connection_lost") from exc
            if isinstance(exc, ModbusError) and str(exc) in ("exception_code:1", "exception_code:2"):
                window.status, delay = "unsupported", 300
            else:
                timed_out = isinstance(exc, TimeoutError) or str(exc) == "request_timeout"
                window.status = "timeout" if timed_out else "invalid_response"
        else:
            window.status = "ok" if decoded else "no_data"
            if decoded:
                window.detected, delay = True, 0
                if block.key == "nameplate":
                    window.rated_watts = decoded["inverter_rated_power"]
        window.retry_at = now + delay

    values.update(decoded)
    if block.key == "pv2" and window.detected:
        # Preserve the existing aggregate key consumed by both the canonical
        # PV source and the charging flow. No V * charger current estimate.
        first = values.pop("pv_charging_power", None)
        if first is not None:
            values["pv1_input_power"] = first
            if decoded.get("pv2_input_power") is not None:
                values["pv_charging_power"] = first + decoded["pv2_input_power"]
    diagnostics = {f"{key}_status": window.status, f"{key}_retry_after_seconds": max(0, window.retry_at - now)}
    return diagnostics, timed_out
