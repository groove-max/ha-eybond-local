"""Optional MUST windows: cache device identity, never live measurements."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from ..metadata.register_schema_models import RegisterBlockLayout, RegisterSchemaMetadata
from ..models import RegisterValueSpec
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


def _window(state, key, transport, inverter, now):
    window = state.get(key)
    if (not isinstance(window, _Window) or window.transport is not transport
            or window.inverter is not inverter or now < window.last_clock):
        window = state[key] = _Window(transport, inverter, now)
    window.last_clock = now
    return window


# Only these complete signatures have owner-confirmed discharge-positive
# readings. A PV1800/3900 marker, XML family or power rating alone is ambiguous.
# Schema -> model, (HW, SW), rated watts, battery grade.
_DISCHARGE_POSITIVE = {
    "must_pv18": ("PV1800", (10101, 23516), 2000, 12),   # #124 PV18-2012 ECO
    "must_pv3900": ("PV3900", (10005, 10005), 12000, 48),  # #125 Manyi
}
_BATTERY_WORDS = (
    RegisterValueSpec("battery_power", 25273, signed=True),
    RegisterValueSpec("battery_current", 25274, signed=True),
)
_DEFAULT_PERCENT = RegisterValueSpec("load_percent", 25216, divisor=100, decimals=2)


async def apply_revision(session, transport, inverter, schema, state, now, values, *, allow_read):
    """Qualify corrections by static identity, never by instantaneous watts."""
    revision = _DISCHARGE_POSITIVE.get(schema.key)
    if revision is None:
        return {}
    expected_model, version, watts, grade = revision
    model = values.get("model_number")
    if model is not None and model != expected_model:
        return {}
    window = _window(state, "must_battery_direction", transport, inverter, now)
    # PV1800 already has a cached nameplate read. On PV3900 check version
    # first, before requesting either of the two extra identification words.
    reuse_rating = schema.key == "must_pv18"
    if (allow_read and model == expected_model and now >= window.retry_at
            and window.status not in ("matched", "different_revision")
            and (not reuse_rating or values.get("inverter_rated_power") == watts)):
        try:
            async with asyncio.timeout(3):
                window.detected = (
                    await _identity_words(session, 20004, 2) == version
                    and (reuse_rating or await _identity_words(session, 25203, 1) == (watts,))
                    and await _identity_words(session, 15215, 1) == (grade,)
                )
        except ConnectionError:
            raise
        except Exception as exc:
            if getattr(transport, "connected", True) is False:
                raise ConnectionError("must_battery_direction_connection_lost") from exc
            unsupported = isinstance(exc, ModbusError) and str(exc) in ("exception_code:1", "exception_code:2")
            window.status = "unsupported" if unsupported else "unconfirmed"
            window.retry_at = now + (300 if unsupported else 60)
        else:
            window.status = "matched" if window.detected else "different_revision"
    if window.detected:
        # The base.json overlay in #124 already inverts these fields. Only
        # normalize unchanged wire specs, independently for each measurement.
        runtime = schema.spec_set("runtime")
        for spec in _BATTERY_WORDS:
            if spec in runtime and values.get(spec.key) is not None:
                values[spec.key] = -values[spec.key]
        # #125: 13 at 1598 W on the 12 kW Manyi means 13%, not 0.13%.
        # Undo only the built-in decoding; a local map may already use %.
        if (schema.key == "must_pv3900" and _DEFAULT_PERCENT in runtime
                and values.get("load_percent") is not None):
            values["load_percent"] = round(values["load_percent"] * 100)
    return {"must_battery_direction_status": window.status}


async def _identity_words(session, start, count):
    words = await session.read_registers(start, count, function=3)
    if len(words) != count or any(type(w) is not int or not 0 < w < 65535 for w in words):
        raise ModbusError("invalid_must_identity")
    return tuple(words)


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


def _pv2(words, schema):
    voltage, _, current, power = words
    # 16206 is battery voltage, not evidence for a second input. An unused
    # slot may return only zeros; after detection these are real night zeros.
    if any(word >= 0x7FFF for word in (voltage, current, power)):
        raise ModbusError("invalid_pv2_measurement")
    if not voltage and (current or power):
        raise ModbusError("pv2_without_voltage")
    return decode_block(16205, words, schema.spec_set("pv2"))


def _measurements(block, words, schema):
    if block.key == "energy_counters":
        return _counters(words)
    if block.key == "pv2":
        return _pv2(words, schema)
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
    window = _window(state, key, transport, inverter, now)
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
            decoded = _measurements(block, words, schema)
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
                delay = 0
                if block.key != "pv2" or words[0] > 0:
                    window.detected = True
                if block.key == "nameplate":
                    window.rated_watts = decoded["inverter_rated_power"]
        window.retry_at = now + delay

    values.update(decoded)
    diagnostics = {f"{key}_status": window.status, f"{key}_retry_after_seconds": max(0, window.retry_at - now)}
    return diagnostics, timed_out


def finish_pv2(state, inverter, now, values, diagnostics):
    """Separate the channels only after checking live identity and this poll's reply."""
    window = state["must_pv2"]
    revision = diagnostics.get("must_battery_direction_status")
    remembered = inverter.details.get("must_pv2_confirmed") is True
    if remembered and revision == "matched":
        window.detected = True
    if not window.detected:
        if window.status == "ok":
            # The second slot answered with zeros. Without prior evidence
            # it may be unused, so retry after sunrise rather than invent PV2.
            for key in PV_CHANNEL_KEYS:
                values.pop(key, None)
            window.status, window.retry_at = "no_data", now + 60
            diagnostics.update(must_pv2_status="no_data", must_pv2_retry_after_seconds=60)
        if remembered and revision != "different_revision":
            values.pop("pv_charging_power", None)
        return
    # Preserve the existing aggregate key consumed by the canonical PV
    # source and the charging flow. Never report half of a known total.
    first = values.pop("pv_charging_power", None)
    if first is not None:
        values["pv1_input_power"] = first
        if window.status == "ok" and values.get("pv2_input_power") is not None:
            values["pv_charging_power"] = first + values["pv2_input_power"]
