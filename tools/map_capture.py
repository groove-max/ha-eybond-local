"""Offline replay of typed support captures. No ZIP extraction, real links or writes."""

from __future__ import annotations

from dataclasses import dataclass
import json
import re
from pathlib import PurePosixPath
from zipfile import ZipFile

from custom_components.eybond_local.canonical_telemetry import project_canonical_telemetry
from custom_components.eybond_local.drivers.marsrock import MarsRockDriver
from custom_components.eybond_local.drivers.modbus_catalog import ModbusCatalogDriver
from custom_components.eybond_local.drivers.must import MustPvPh18Driver
from custom_components.eybond_local.drivers.smartess_local import SmartEssLocalDriver
from custom_components.eybond_local.drivers.smg import SmgModbusDriver
from custom_components.eybond_local.drivers.srne import SrneModbusDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransport, FixtureTransportError
from custom_components.eybond_local.models import ProbeTarget
from custom_components.eybond_local.payload.modbus import ModbusError
from custom_components.eybond_local.telemetry import TypedTelemetryFrame, fold_driver_telemetry


DRIVERS = {
    "marsrock_read_only": MarsRockDriver,
    "must_pv_ph18_modbus_register_dump": MustPvPh18Driver,
    "modbus_register_dump": SmgModbusDriver,
    "srne_modbus_register_dump": SrneModbusDriver,
    "modbus_catalog_register_dump": ModbusCatalogDriver,
    "smartess_0925_modbus_register_dump": SmartEssLocalDriver,
}
EXTRAS = {
    "must_pv_ph18": ("bms_read_diagnostics", "pv2_read_diagnostics"),
    "srne_modbus": ("dc_subrange_diagnostics",),
}


@dataclass
class Capture:
    driver: str
    windows: set[tuple[int, int, int]]
    words: dict[tuple[int, int], int]
    cloud_code: str | None
    generic: bool = False


def _member(archive, name):
    matches = [i for i in archive.infolist()
               if PurePosixPath(i.filename).name == name and not i.filename.startswith("__MACOSX/")]
    if not matches:
        return {}
    if len(matches) != 1 or matches[0].file_size > 4_194_304:
        raise ValueError("ambiguous or oversized member")
    obj = json.loads(archive.read(matches[0]))
    if not isinstance(obj, dict):
        raise ValueError("invalid member")
    return obj


def members(path):
    with ZipFile(path) as archive:
        return _member(archive, "raw_capture.json"), _member(archive, "cloud_evidence.json")


def capture(path, *, capture_index=None):
    return decode(*members(path), capture_index=capture_index)


def decode(raw, cloud, *, capture_index=None):
    """Do not trust paths, serials, scripts or connection targets from an archive."""
    generic = raw.get("capture_kind") == "generic_register_dump"
    if generic:
        entries = raw.get("captures", [])
        if capture_index is None or not 0 <= capture_index < len(entries):
            raise ValueError("select one generic candidate explicitly")
        raw = entries[capture_index]
        # Generic dumps are probe attempts, never a binding or proof of driver.
        driver = "generic"
    else:
        cls = DRIVERS.get(raw.get("capture_kind"))
        if not cls or raw.get("driver_key") != cls.key or capture_index is not None:
            raise ValueError("need a typed live capture")
        driver = cls.key
    windows, registers = set(), {}
    for section in (raw, *(raw.get(k, {}) for k in EXTRAS.get(driver, ()))):
        for block in section.get("captured_ranges", []):
            start, count, words = block["start"], block["count"], block["words"]
            if driver == "marsrock_grid_tie" and (start, count) not in ((0, 20), (59, 66)):
                # Point reads were recorded later. Never splice them into the baseline.
                continue
            fc = block.get("function", 3)
            if (type(start) is not int or type(count) is not int or not 1 <= count <= 125
                    or type(fc) is not int or fc not in (3, 4) or not 0 <= start <= 65536 - count
                    or (fc == 4 and driver not in ("modbus_catalog", "generic"))
                    or not isinstance(words, list) or len(words) != count):
                raise ValueError("invalid window")
            for address, word in enumerate(words, start):
                key = (fc, address)
                if type(word) is not int or not 0 <= word <= 65535 or key in registers:
                    raise ValueError("invalid or overlapping data")
                registers[key] = word
            windows.add((fc, start, count))
    if not registers:
        raise ValueError("empty capture")
    # Collector heartbeat, FC4 route and app assets are NOT inverter map IDs.
    code = (cloud.get("device_identity") or {}).get("devcode")
    hint = f"{code:04X}" if type(code) is int and 0 < code <= 65535 else None
    return Capture(driver, windows, registers, hint, generic)


class _Replay(FixtureTransport):
    """Even an accidental write from a future probe must not mutate the fixture."""

    async def async_send_forward(self, payload, *, devcode, collector_addr):
        if payload[1] not in (3, 4):
            raise AssertionError("only FC03 and FC04 may be replayed")
        return await super().async_send_forward(payload, devcode=devcode, collector_addr=collector_addr)


class _SmartEssReplay(_Replay):
    # 0925 exports decoded words. Restore byte order for its data route only.
    # Construct both fixture routes locally, never from archive-provided targets.
    def __init__(self, words):
        data, config = {}, {}
        for reg, word in words.items():
            if reg < 5000:
                data[reg] = (word & 255) << 8 | word >> 8
            else:
                config[reg] = word
        super().__init__(registers=data, command_responses=None, probe_target=ProbeTarget(1, 255, 5))
        self.config = _Replay(registers=config, command_responses=None, probe_target=ProbeTarget(1, 5, 5))

    async def async_send_payload(self, payload, *, route):
        if route.collector_addr == 5:
            return await self.config.async_send_payload(payload, route=route)
        return await super().async_send_payload(payload, route=route)


async def replay(sample: Capture):
    if sample.generic:
        return {"status": "probe_only", "schema": None}
    driver = next(cls for cls in DRIVERS.values() if cls.key == sample.driver)()
    holding = {a: v for (fc, a), v in sample.words.items() if fc == 3}
    inputs = {a: v for (fc, a), v in sample.words.items() if fc == 4}
    target = driver.probe_targets[0]
    if driver.key == "smartess_local":
        link = _SmartEssReplay(holding)
    else:
        link = _Replay(registers=holding, input_registers=inputs, command_responses=None, probe_target=target)
    # Failure to identify a sibling model must not erase coverage evidence.
    inverter = None
    try:
        inverter = await driver.async_probe(link, target)
        if not inverter:
            return {"status": "unresolved", "schema": None}
        reading = await driver.async_read_values(link, inverter)
    except (FixtureTransportError, ModbusError, RuntimeError) as exc:
        if driver.key == "must_pv_ph18":
            raise ValueError("incomplete MUST capture") from exc
        partial = {"status": "incomplete", "schema": getattr(inverter, "register_schema_name", None)}
        if isinstance(exc, FixtureTransportError) and (missing := re.fullmatch(r"missing_register:([0-9]{1,5})", str(exc))):
            partial["missing_register"] = int(missing[1])
        return partial

    frame = project_canonical_telemetry(fold_driver_telemetry(
        TypedTelemetryFrame.empty(), driver_key=driver.key, values=reading.values, replace=True,
    ))
    keys = ("grid_power", "load_percent", "output_power", "battery_power", "battery_current",
            "pv1_input_power", "pv2_input_power", "pv_power", "grid_import_energy_total",
            "battery_charge_energy_total", "battery_discharge_energy_total", "grid_charge_energy_total")
    # Only built-in keys and numeric observations. Never serialize a device name,
    # serial, arbitrary error, trace, network or support-bundle metadata.
    identity = {}
    if driver.key == "must_pv_ph18":
        identity = {key: holding.get(reg) for key, reg in (
            ("model_suffix", 20001), ("hardware", 20004), ("software", 20005),
            ("rated_w", 25203), ("battery_grade_raw", 15215))}
    return {"status": "replayed", "schema": inverter.register_schema_name, "identity": identity,
            "numeric_values": {k: frame.value(k) for k in keys if type(frame.value(k)) in (int, float)}}
