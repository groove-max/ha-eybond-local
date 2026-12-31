from __future__ import annotations

import asyncio
from dataclasses import replace
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, patch


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from custom_components.eybond_local.drivers.must import MustPvPh18Driver  # noqa: E402
from custom_components.eybond_local.canonical_telemetry import apply_canonical_measurements
from custom_components.eybond_local.drivers.must import _support_capture_ranges  # noqa: E402
from custom_components.eybond_local.drivers.read_result import (  # noqa: E402
    DriverReadMode,
    DriverReadResult,
)
from custom_components.eybond_local.fixtures.transport import FixtureTransport  # noqa: E402
from custom_components.eybond_local.models import ProbeTarget  # noqa: E402
from custom_components.eybond_local.metadata.register_schema_loader import (
    load_register_schema,
    set_external_register_schema_roots,
)
from custom_components.eybond_local.metadata.profile_loader import load_driver_profile
from custom_components.eybond_local.payload.modbus import ModbusError
from custom_components.eybond_local.schema import capability_write_exposure_allowed


_PV3300_TESTED_KEYS = {
    "grid_max_charge_current", "max_combined_charge_current",
    "charge_source_priority", "energy_use_mode",
}


def _full_values(result: DriverReadResult) -> dict[str, object]:
    if type(result) is not DriverReadResult or result.mode is not DriverReadMode.FULL:
        raise AssertionError("MUST runtime read must be an exact FULL result")
    return result.values


def _must_registers() -> dict[int, int]:
    registers = {
        10103: 540,
        10110: 2,
        15201: 2,
        15202: 1,
        15203: 2,
        15205: 3760,
        15207: 54,
        15208: 850,
        15209: 33,
        15212: 1,
        15217: 12,
        15218: 345,
        15219: 7,
        20000: int.from_bytes(b"PV", "big"),
        20001: 18,
        25201: 2,
        25205: 256,
        25206: 2301,
        25207: 2298,
        25208: 3800,
        25209: 0,
        25210: 12,
        25211: 13,
        25212: 14,
        25213: 450,
        25214: 0xFFCE,
        25215: 440,
        25216: 2534,
        25225: 5001,
        25226: 4998,
        25233: 41,
        25234: 42,
        25273: 16,
        25274: 0xFF9C,
    }
    return registers


# Only the identification and measurement words needed to replay issue #124.
_ECO = {20001: 1800, 20004: 10101, 20005: 23516, 25203: 2000, 15215: 12,
        25201: 4, 25214: (-333) & 65535, 25215: 337, 25216: 19, 15208: 0,
        25273: (-62) & 65535, 25274: (-4) & 65535}


class MustPvPh18DriverTests(unittest.IsolatedAsyncioTestCase):
    async def test_map_extensions_preserve_primary_readings_and_do_not_cross_models(self):
        driver, target = MustPvPh18Driver(), ProbeTarget(1, 255, 4)
        samples = {
            1800: {"grid_va": 105, "grid_reactive_power": -87, "pv_charger_battery_voltage": 27.7},
            3300: {"output_va": 710, "dc_heatsink_temperature": 31,
                   "pv_operating_hour": 14, "pv_operating_minute": 26},
            3900: {}, 3500: {},
        }
        keys = {key for expected in samples.values() for key in expected}
        for suffix, expected in samples.items():
            bank = _must_registers() | {
                20001: suffix, 15206: 277, 15219: 43, 15220: 14, 15221: 26, 25205: 275,
                25215: 636, 25218: 105, 25219: 710, 25220: 0, 25221: 0, 25222: 65536 - 87,
                25233: 29, 25235: 31,
            }
            link = FixtureTransport(registers=bank, command_responses=None, probe_target=target)
            inverter = await driver.async_probe(link, target)
            result = await driver.async_read_values(link, inverter)
            values = result.values
            self.assertEqual({k: values[k] for k in keys & values.keys()}, expected)
            self.assertEqual((values["battery_voltage"], values["ac_output_power"]), (27.5, 636))
            self.assertEqual((values["pv_operating_days"], values["inverter_temperature"]), (43, 29))
            self.assertTrue(keys.isdisjoint(c.key for c in inverter.capabilities))
            link._registers.update({15206: 0, 15221: 60, 25218: 65535, 25219: 65535,
                                    25222: 65535, 25235: 32768})
            invalid = (await driver.async_read_values(link, inverter)).values
            self.assertTrue(keys.isdisjoint(invalid))
            self.assertEqual(invalid["ac_output_power"], 636)
            if suffix == 3300:
                for hour, minute in ((24, 0), (0, 0), (23, 59)):
                    link._registers.update({15220: hour, 15221: minute, 25219: 0, 25215: 0})
                    fresh = (await driver.async_read_values(link, inverter)).values
                    self.assertEqual(fresh["output_va"], 0)
                    self.assertEqual(fresh.get("pv_operating_hour"), hour if hour < 24 else None)
                    self.assertEqual(fresh.get("pv_operating_minute"), minute if hour < 24 else None)

    async def test_rating_is_static_but_grid_relay_is_live_and_model_specific(self):
        driver, target = MustPvPh18Driver(), ProbeTarget(1, 255, 4)
        for suffix in (1800, 3300, 3900):
            registers = _must_registers() | {20001: suffix, 25203: 6000, 25238: 1}
            link = FixtureTransport(registers=registers, command_responses=None, probe_target=target)
            inverter = await driver.async_probe(link, target)
            state = {}
            calls = []
            original = link.async_send_forward

            async def read(payload, **kwargs):
                calls.append(int.from_bytes(payload[2:4], "big"))
                return await original(payload, **kwargs)

            link.async_send_forward = read
            for now, raw in enumerate((1, 0, 2)):
                link._registers.update({25238: raw, 25203: 6000 if not now else 0})
                values = (await driver.async_read_values(
                    link, inverter, now_monotonic=now, runtime_state=state,
                )).values
                self.assertEqual(values.get("inverter_rated_power"), None if suffix == 3900 else 6000)
                expected = {0: "Disconnected", 1: "Connected"}.get(raw) if suffix == 3300 else None
                self.assertEqual(values.get("grid_relay_state"), expected)
            self.assertEqual(calls.count(25203), int(suffix != 3900))
            self.assertEqual(calls.count(25238), 3 if suffix == 3300 else 0)
            new_link = FixtureTransport(registers=registers | {25203: 3200}, command_responses=None,
                                        probe_target=target)
            fresh = await driver.async_read_values(new_link, inverter, runtime_state=state, now_monotonic=3)
            self.assertEqual(fresh.values.get("inverter_rated_power"), None if suffix == 3900 else 3200)

    async def test_optional_timeouts_do_not_fan_out_or_poison_base_reads(self):
        driver, target = MustPvPh18Driver(), ProbeTarget(1, 255, 4)
        link = FixtureTransport(registers=_must_registers() | {20001: 3300, 25235: 32, 15220: 1, 15221: 2},
                                command_responses=None, probe_target=target)
        inverter = await driver.async_probe(link, target)
        events, state = [], {}
        session = driver._session(link, target)
        original = session.read_registers

        async def read(start, count, *, function):
            if start in (25219, 25235, 15220):
                events.append((start, count, function))
            if start == 25219 and len(events) == 1:
                raise TimeoutError()
            return await original(start, count, function=function)

        session.read_registers = read
        with patch.object(driver, "_session", return_value=session):
            for now in (0, 10):
                values = (await driver.async_read_values(
                    link, inverter, runtime_state=state, now_monotonic=now,
                )).values
                self.assertEqual(values["battery_voltage"], 25.6)
                self.assertNotIn("output_va", values)
                if now == 0:
                    self.assertEqual(events, [(25219, 1, 3)])
                else:
                    self.assertEqual(values["dc_heatsink_temperature"], 32)
                    self.assertEqual(events[1:], [(25235, 1, 3), (15220, 2, 3)])
            link._registers[25219] = 234
            values = (await driver.async_read_values(
                link, inverter, runtime_state=state, now_monotonic=61,
            )).values
            self.assertEqual((values["output_va"], values["dc_heatsink_temperature"]), (234, 32))
            self.assertEqual(events[3:], [(25219, 1, 3), (25235, 1, 3), (15220, 2, 3)])

    async def test_pv1800_uses_whole_percent_and_import_positive_only(self):
        driver = MustPvPh18Driver()
        target = ProbeTarget(1, 255, 4)
        for power, load, percent in ((-47, 29, 1), (-51, 36, 2), (-221, 221, 12), (10, 0, 0)):
            registers = _must_registers() | {
                20001: 1800, 25201: 4, 25214: power & 65535, 25215: load, 25216: percent,
            }
            link = FixtureTransport(registers=registers, command_responses=None, probe_target=target)
            inverter = await driver.async_probe(link, target)
            values = _full_values(await driver.async_read_values(link, inverter))
            self.assertEqual(values["grid_power"], -power)
            self.assertEqual(values["load_percent"], percent)
            self.assertEqual(values["battery_current"], -100)
            self.assertEqual(values["battery_power"], 16)
            self.assertEqual(values["inverter_power"], 450)

    async def test_eco_corrects_battery_flows_only_for_the_confirmed_revision(self):
        driver, target = MustPvPh18Driver(), ProbeTarget(1, 255, 4)
        state = {}
        for changes in ({}, {20004: 10102}, {20005: 22534}, {25203: 3200}, {15215: 24},
                        {20001: 18}, {20000: 0x5048}, {20005: 0}, {15215: 65535}):
            with self.subTest(changes=changes):
                link = FixtureTransport(registers=_must_registers() | _ECO | changes,
                                        command_responses=None, probe_target=target)
                inverter = await driver.async_probe(link, target)
                values = (await driver.async_read_values(link, inverter, runtime_state=state)).values
                self.assertEqual((values["battery_power"], values["battery_current"]),
                                 (-62, -4) if changes else (62, 4))
                if changes:
                    continue
                self.assertEqual((values["grid_power"], values["load_percent"]), (333, 19))
                apply_canonical_measurements(driver.key, values)
                self.assertEqual(values["battery_to_home_power"], 0)
                link._registers.update({25201: 2, 25214: 0, 25273: 104, 25274: 8})
                values = (await driver.async_read_values(link, inverter, runtime_state=state)).values
                apply_canonical_measurements(driver.key, values)
                self.assertEqual((values["battery_power"], values["battery_current"]), (-104, -8))
                self.assertEqual(values["battery_to_home_power"], 104)

    async def test_eco_identity_is_optional_paced_and_scoped_to_the_binding(self):
        driver, target = MustPvPh18Driver(), ProbeTarget(1, 255, 4)
        link = FixtureTransport(registers=_must_registers() | _ECO, command_responses=None, probe_target=target)
        inverter = await driver.async_probe(link, target)
        state, events = {}, []
        original = link.async_send_forward

        async def read(payload, **kwargs):
            address = int.from_bytes(payload[2:4], "big")
            self.assertEqual(payload[1], 3)
            if address in (20004, 15215, 25203):
                events.append((address, int.from_bytes(payload[4:6], "big")))
                if address == 20004 and events.count((20004, 2)) == 1:
                    raise TimeoutError()
            return await original(payload, **kwargs)

        link.async_send_forward = read
        for now, power in ((0, -62), (10, -62), (61, 62), (71, 62)):
            values = (await driver.async_read_values(
                link, inverter, runtime_state=state, now_monotonic=now)).values
            self.assertEqual(values["battery_power"], power)
            self.assertEqual(values["ac_output_power"], 337)
        self.assertEqual(events, [(25203, 1), (20004, 2), (20004, 2), (15215, 1)])
        link._registers[20005] = 22534
        rebound = await driver.async_probe(link, target)
        values = (await driver.async_read_values(link, rebound, runtime_state=state)).values
        self.assertEqual(values["battery_power"], -62)

    async def test_pv1800_preserves_external_base_battery_overrides(self):
        with tempfile.TemporaryDirectory() as folder:
            base = Path(folder) / "must_pv_ph18/base.json"
            base.parent.mkdir()
            base.write_text(json.dumps({
                "extends": "builtin:must_pv_ph18/base.json",
                "spec_sets": {"runtime": [{"key": key, "multiplier": -1} for key in
                                           ("grid_power", "battery_power", "battery_current")]},
            }), encoding="utf-8")
            set_external_register_schema_roots((Path(folder),))
            try:
                driver = MustPvPh18Driver()
                target = ProbeTarget(1, 255, 4)
                link = FixtureTransport(
                    registers=_must_registers() | _ECO | {25214: (-221) & 65535, 25273: 16, 25274: (-100) & 65535},
                    command_responses=None, probe_target=target,
                )
                inverter = await driver.async_probe(link, target)
                values = _full_values(await driver.async_read_values(link, inverter))
                self.assertEqual(values["grid_power"], 221)
                self.assertEqual(values["battery_current"], 100)
                self.assertEqual(values["battery_power"], -16)
            finally:
                set_external_register_schema_roots(())

    async def test_pv18_energy_pairs_and_rollover_are_not_unsigned_32_bit(self):
        driver = MustPvPh18Driver()
        target = ProbeTarget(1, 255, 4)
        names = ("battery_charge", "battery_discharge", "grid_import", "grid_export",
                 "load", "self_use", "pv_export", "grid_charge")
        words = [1, 9999, 2, 0, 3, 5, 0, 0, 65535, 0, 0, 10000, 1, 65535, 2, 1]
        link = FixtureTransport(registers=_must_registers() | {20001: 1800} | dict(enumerate(words, 25245)),
                                command_responses=None, probe_target=target)
        inverter = await driver.async_probe(link, target)
        schema = load_register_schema(inverter.register_schema_name)
        values = _full_values(await driver.async_read_values(link, inverter))
        for name, expected in zip(names, (1999.9, 2000, 3000.5, 0, None, None, None, 2000.1), strict=True):
            key = f"{name}_energy_total"
            self.assertEqual(values.get(key), expected)
            description = schema.measurement_description(key)
            self.assertEqual((description.unit, description.state_class), ("kWh", "total_increasing"))
        self.assertEqual(values["pv_energy_total"], 12034.5)
        link._registers.update(dict(enumerate([0] * 16, 25245)))
        empty = _full_values(await driver.async_read_values(link, inverter))
        self.assertNotIn("grid_import_energy_total", empty)

    async def test_energy_read_is_optional_scoped_and_backs_off(self):
        driver = MustPvPh18Driver()
        target = ProbeTarget(1, 255, 4)
        state, reads = {}, []
        for suffix in (1800, 3500):
            link = FixtureTransport(registers=_must_registers() | {20001: suffix},
                                    command_responses=None, probe_target=target)
            inverter = await driver.async_probe(link, target)
            session = driver._session(link, target)
            original = session.read_registers

            async def read(start, count, *, function):
                if start == 25245:
                    reads.append((start, count, function))
                    raise ModbusError("exception_code:2")
                return await original(start, count, function=function)

            with patch.object(driver, "_session", return_value=session), patch.object(session, "read_registers", read):
                for now in (0, 10, 300):
                    result = await driver.async_read_values(link, inverter, runtime_state=state, now_monotonic=now)
                    self.assertNotIn("grid_import_energy_total", result.values)
                    self.assertEqual(result.values["battery_voltage"], 25.6)
        self.assertEqual(reads, [(25245, 16, 3)] * 2)

    async def test_pv3300_identity_selects_override_without_changing_other_must_models(self) -> None:
        for prefix, suffix, schema, percent in (
            ("PV", 3300, "pv3300", 14),
            ("PV", 18, "base", 0.14),
            ("PV", 1800, "base", 14),
            ("PH", 3300, "base", 0.14),
            ("EP", 3300, "base", 0.14),
            ("PV", 3500, "base", 0.14),
            ("PV", 3301, "base", 0.14),
        ):
            with self.subTest(prefix=prefix, suffix=suffix):
                driver = MustPvPh18Driver()
                target = ProbeTarget(1, 255, 4)
                transport = FixtureTransport(registers=_must_registers() | {
                    20000: int.from_bytes(prefix.encode(), "big"), 20001: suffix, 25216: 14,
                }, command_responses=None, probe_target=target)
                inverter = await driver.async_probe(transport, target)
                registers_schema = "pv18" if prefix == "PV" and suffix == 1800 else schema
                self.assertEqual(inverter.register_schema_name, f"must_pv_ph18/{registers_schema}.json")
                self.assertEqual(inverter.profile_name, f"must_pv_ph18/{schema}.json")
                self.assertEqual(inverter.capabilities, load_driver_profile(inverter.profile_name).capabilities)
                values = _full_values(await driver.async_read_values(transport, inverter))
                self.assertEqual(values["load_percent"], percent)
                self.assertEqual({c.key for c in inverter.capabilities if c.tested},
                                 _PV3300_TESTED_KEYS if schema == "pv3300" else set())
                self.assertTrue(all(not c.tested for c in driver.write_capabilities))

    def test_pv3300_only_changes_four_qualifications_and_keeps_write_gates(self) -> None:
        base = load_driver_profile("must_pv_ph18/base.json")
        pv3300 = load_driver_profile("must_pv_ph18/pv3300.json")
        self.assertEqual(len(pv3300.capabilities), 27)
        self.assertEqual(pv3300.groups, base.groups)
        self.assertEqual(pv3300.presets, base.presets)
        self.assertEqual({c.key for c in pv3300.capabilities if c.tested}, _PV3300_TESTED_KEYS)
        for capability in pv3300.capabilities:
            common = base.get_capability(capability.key)
            if capability.key in _PV3300_TESTED_KEYS:
                self.assertEqual(capability.provenance, "verified")
                self.assertIn("PV3300 only", capability.support_notes)
                self.assertIn("issuecomment-5939601570", capability.support_notes)
                self.assertEqual(replace(capability, tested=common.tested,
                                         provenance=common.provenance,
                                         support_notes=common.support_notes), common)
            else:
                self.assertEqual(capability, common)
        for profile in (base, pv3300):
            for capability in profile.capabilities:
                for mode in ("read_only", "auto", "full"):
                    for confidence in ("none", "low", "medium", "high"):
                        with self.subTest(profile=profile.key, key=capability.key,
                                          mode=mode, confidence=confidence):
                            self.assertEqual(capability_write_exposure_allowed(
                                capability, control_mode=mode, detection_confidence=confidence,
                                profile_name=profile.source_name, profile_source_scope="builtin",
                                schema_source_scope="builtin",
                            ), mode == "full" or (mode == "auto" and confidence == "high" and capability.tested))

    async def test_pv3300_confirmed_sequences_use_fc06_and_round_trip_native_values(self) -> None:
        class RecordingTransport(FixtureTransport):
            async def async_send_payload(self, payload, *, route):
                if payload[1] != 3:
                    writes.append((payload[1], int.from_bytes(payload[2:4], "big"),
                                   int.from_bytes(payload[4:6], "big")))
                return await super().async_send_payload(payload, route=route)

        driver = MustPvPh18Driver()
        target = ProbeTarget(1, 255, 4)
        writes = []
        registers = {reg: 0 for start, count in _support_capture_ranges("must_pv_ph18/base.json")
                     for reg in range(start, start + count)} | _must_registers() | {20001: 3300}
        transport = RecordingTransport(registers=registers, command_responses=None, probe_target=target)
        inverter = await driver.async_probe(transport, target)
        sequences = (
            ("grid_max_charge_current", 20125, ((30, 300), (25, 250), (30, 300))),
            ("max_combined_charge_current", 20132, ((80, 800), (70, 700), (80, 800))),
            ("charge_source_priority", 20143,
             (("Solar and Utility", 2), ("Solar First", 0), ("Solar and Utility", 2))),
            ("energy_use_mode", 20109,
             (("UTI (Utility First)", 3), ("SOL (Solar First)", 4), ("UTI (Utility First)", 3))),
        )
        for key, register, values in sequences:
            for native, raw in values:
                with self.subTest(key=key, native=native):
                    writes.clear()
                    self.assertEqual(await driver.async_write_capability(transport, inverter, key, native), native)
                    self.assertEqual(writes, [(6, register, raw)])
                    self.assertEqual(_full_values(await driver.async_read_values(transport, inverter))[key], native)

    async def test_pv3300_charge_discharge_grid_and_flow_directions(self) -> None:
        from custom_components.eybond_local.canonical_telemetry import project_canonical_telemetry
        from custom_components.eybond_local.telemetry import TypedTelemetryFrame, fold_driver_telemetry

        # Synthetic two-state replay of #46. AC converter power keeps its native
        # sign; battery/grid powers use the integration's charge/import convention.
        for current, battery, grid, load, voltage, converter in (
            (16, 844, 0, 750, 0, 844),
            (-30, -1613, -1753, 0, 2050, -1559),
            (0, 0, 0, 0, 0, 0),
            (0, 0, 500, 0, 2300, 500),
        ):
            with self.subTest(battery=battery, grid=grid):
                driver = MustPvPh18Driver()
                target = ProbeTarget(1, 255, 4)
                registers = _must_registers() | {
                    20001: 3300, 15208: 0, 25207: voltage, 25213: converter & 0xFFFF,
                    25214: grid & 0xFFFF, 25215: load, 25216: 14,
                    25273: battery & 0xFFFF, 25274: current & 0xFFFF,
                }
                transport = FixtureTransport(registers=registers, command_responses=None, probe_target=target)
                inverter = await driver.async_probe(transport, target)
                values = _full_values(await driver.async_read_values(transport, inverter))
                self.assertEqual(values["battery_current"], -current)
                self.assertEqual(values["battery_power"], -battery)
                self.assertEqual(values["grid_power"], -grid)
                self.assertEqual(values["inverter_power"], converter)
                self.assertEqual(values["load_percent"], 14)
                frame = project_canonical_telemetry(fold_driver_telemetry(
                    TypedTelemetryFrame.empty(), driver_key=driver.key, values=values, replace=True,
                )).values()
                self.assertEqual(frame["battery_to_home_power"], load if battery > 0 else 0)
                self.assertEqual(frame["grid_to_battery_power"], -battery if battery < 0 else 0)

    async def test_missing_pv3300_battery_block_remains_missing(self) -> None:
        driver = MustPvPh18Driver()
        target = ProbeTarget(1, 255, 4)
        registers = _must_registers() | {20001: 3300}
        del registers[25273]
        transport = FixtureTransport(registers=registers, command_responses=None, probe_target=target)
        inverter = await driver.async_probe(transport, target)
        values = _full_values(await driver.async_read_values(transport, inverter))
        self.assertNotIn("battery_power", values)
        self.assertNotIn("battery_current", values)

    async def test_converter_power_and_load_are_distinct_signed_words(self) -> None:
        from custom_components.eybond_local.canonical_telemetry import project_canonical_telemetry
        from custom_components.eybond_local.telemetry import TypedTelemetryFrame, fold_driver_telemetry

        for converter_raw, load_raw, converter, load in (
            (65049, 0, -487, 0),  # #46: charging converter, unloaded AC output.
            (450, 440, 450, 440),
            (0x8000, 0xFFFF, -32768, -1),
            (0x7FFF, 1200, 32767, 1200),
        ):
            with self.subTest(converter_raw=converter_raw, load_raw=load_raw):
                registers = _must_registers() | {25213: converter_raw, 25215: load_raw}
                driver = MustPvPh18Driver()
                target = ProbeTarget(1, 255, 4)
                transport = FixtureTransport(registers=registers, command_responses=None, probe_target=target)
                inverter = await driver.async_probe(transport, target)
                assert inverter is not None
                values = _full_values(await driver.async_read_values(transport, inverter))
                self.assertEqual(values["inverter_power"], converter)
                self.assertEqual(values["ac_output_power"], load)
                self.assertNotIn("output_power", values)
                frame = project_canonical_telemetry(fold_driver_telemetry(
                    TypedTelemetryFrame.empty(), driver_key=driver.key, values=values, replace=True,
                ))
                self.assertEqual(frame.values()["output_power"], load)

    async def test_pv_energy_uses_documented_high_low_units_and_fresh_identity(self) -> None:
        from custom_components.eybond_local.metadata.register_schema_loader import load_register_schema

        schema = load_register_schema("must_pv_ph18/base.json")
        descriptions = {item.key: item for item in schema.measurement_descriptions}
        self.assertNotIn("pv_generation_sum", descriptions)
        self.assertNotIn("pv_generation_day", descriptions)
        self.assertEqual(descriptions["pv_energy_total"].unit, "kWh")
        self.assertEqual(descriptions["pv_energy_total"].state_class, "total_increasing")
        days = descriptions["pv_operating_days"]
        self.assertEqual(days.unit, "d")
        self.assertNotEqual(days.device_class, "energy")
        self.assertTrue(days.diagnostic)
        self.assertFalse(days.enabled_default)
        for high, low, expected in ((0, 0, 0), (0, 1, 0.1), (12, 345, 12034.5), (0, 9999, 999.9), (1, 0, 1000)):
            with self.subTest(high=high, low=low):
                driver = MustPvPh18Driver()
                target = ProbeTarget(1, 255, 4)
                registers = _must_registers() | {15217: high, 15218: low, 15219: 39}
                transport = FixtureTransport(registers=registers, command_responses=None, probe_target=target)
                inverter = await driver.async_probe(transport, target)
                assert inverter is not None
                values = _full_values(await driver.async_read_values(transport, inverter))
                self.assertEqual(values["pv_energy_total"], expected)
                self.assertEqual(values["pv_operating_days"], 39)
                self.assertNotIn("pv_generation_sum", values)
                self.assertNotIn("pv_generation_day", values)

    async def test_missing_pv_counter_block_does_not_publish_zero_energy(self) -> None:
        registers = _must_registers()
        del registers[15218]
        driver = MustPvPh18Driver()
        target = ProbeTarget(1, 255, 4)
        transport = FixtureTransport(registers=registers, command_responses=None, probe_target=target)
        inverter = await driver.async_probe(transport, target)
        assert inverter is not None
        values = _full_values(await driver.async_read_values(transport, inverter))
        self.assertNotIn("pv_energy_total", values)
        self.assertNotIn("pv_operating_days", values)
        self.assertEqual(values["inverter_power"], 450)
        self.assertEqual(values["ac_output_power"], 440)

    async def test_probe_detects_must_pv18_on_slave_four(self) -> None:
        driver = MustPvPh18Driver()
        target = ProbeTarget(devcode=1, collector_addr=255, device_addr=4)
        transport = FixtureTransport(
            registers=_must_registers(),
            command_responses=None,
            probe_target=target,
        )

        inverter = await driver.async_probe(transport, target)

        self.assertIsNotNone(inverter)
        assert inverter is not None
        self.assertEqual(inverter.driver_key, "must_pv_ph18")
        self.assertEqual(inverter.protocol_family, "must_pv_ph18")
        self.assertEqual(inverter.model_name, "MUST PV18")
        self.assertEqual(inverter.variant_key, "pv_ph18")
        self.assertEqual(inverter.profile_name, "must_pv_ph18/base.json")
        self.assertEqual(inverter.register_schema_name, "must_pv_ph18/base.json")
        self.assertEqual(inverter.probe_target.device_addr, 4)
        # The profile's untested controls ride along with the probe result.
        self.assertTrue(inverter.capabilities)

    async def test_probe_detects_numeric_pv1800_model_register(self) -> None:
        driver = MustPvPh18Driver()
        target = ProbeTarget(devcode=1, collector_addr=255, device_addr=4)
        registers = _must_registers()
        registers.pop(20000)
        registers[20001] = 1800
        transport = FixtureTransport(
            registers=registers,
            command_responses=None,
            probe_target=target,
        )

        inverter = await driver.async_probe(transport, target)

        self.assertIsNotNone(inverter)
        assert inverter is not None
        self.assertEqual(inverter.driver_key, "must_pv_ph18")
        self.assertEqual(inverter.protocol_family, "must_pv_ph18")
        self.assertEqual(inverter.model_name, "MUST PV1800")
        self.assertEqual(inverter.variant_key, "pv_ph18")
        self.assertEqual(inverter.register_schema_name, "must_pv_ph18/pv18.json")

    async def test_every_control_reads_back_a_current_value(self) -> None:
        # The control registers are sparse; the read blocks must be gap-free so
        # the device does not reject them and every control shows its current
        # value (not just after a write). Regression guard for the batch where
        # the wide 20101-20106 / 20125-20132 blocks spanned absent registers and
        # left all controls blank.
        from custom_components.eybond_local.control_policy import can_expose_capability
        from custom_components.eybond_local.const import CONTROL_MODE_FULL

        driver = MustPvPh18Driver()
        target = ProbeTarget(devcode=1, collector_addr=255, device_addr=4)
        registers = _must_registers()
        registers.update(
            {
                20101: 1, 20102: 2300, 20103: 5000, 20104: 0, 20106: 1,
                20108: 1, 20109: 1, 20111: 0, 20112: 1, 20113: 200,
                20118: 480, 20119: 560, 20125: 450, 20127: 440, 20128: 590,
                20132: 600, 20143: 3,
                10103: 540, 10104: 560, 10108: 600, 10110: 2, 10111: 200,
                10118: 1, 10119: 600, 10121: 60, 10122: 120, 10123: 30,
            }
        )
        transport = FixtureTransport(
            registers=registers, command_responses=None, probe_target=target
        )
        inverter = await driver.async_probe(transport, target)
        assert inverter is not None

        values = _full_values(await driver.async_read_values(transport, inverter))

        # Every writable control resolves a current value from its own register.
        for capability in inverter.capabilities:
            self.assertIn(capability.value_key, values, capability.key)
        # The four that used to sit inside the gap-spanning blocks.
        self.assertEqual(values["inverter_output_voltage"], 230.0)
        self.assertEqual(values["inverter_output_frequency"], "50 Hz")
        self.assertEqual(values["battery_low_voltage"], 44.0)
        self.assertEqual(values["battery_high_voltage"], 59.0)
        # Enum read-back decodes to the exact select option label.
        self.assertEqual(values["energy_use_mode"], "SBU (Solar, Battery, Utility)")
        self.assertEqual(values["grid_protect_standard"], "VDE4105")
        # And those decoded labels are valid options on the exposed selects.
        by_key = {c.key: c for c in inverter.capabilities}
        for key in ("energy_use_mode", "grid_protect_standard", "solar_use_aim"):
            capability = by_key[key]
            self.assertTrue(
                can_expose_capability(
                    capability,
                    control_mode=CONTROL_MODE_FULL,
                )
            )
            labels = {choice.label for choice in capability.choices}
            self.assertIn(values[key], labels, key)

    async def test_read_values_decodes_third_party_register_map(self) -> None:
        driver = MustPvPh18Driver()
        target = ProbeTarget(devcode=1, collector_addr=255, device_addr=4)
        transport = FixtureTransport(
            registers=_must_registers(),
            command_responses=None,
            probe_target=target,
        )
        inverter = await driver.async_probe(transport, target)
        assert inverter is not None

        values = _full_values(await driver.async_read_values(transport, inverter))

        self.assertEqual(values["model_number"], "PV18")
        self.assertEqual(values["battery_type"], "Lithium")
        self.assertEqual(values["pv_charger_workstate"], "Work")
        self.assertEqual(values["pv_charger_mppt_state"], "MPPT")
        self.assertEqual(values["pv_charger_charge_state"], "Float")
        self.assertEqual(values["inverter_operation_mode"], "Off-Grid")
        self.assertEqual(values["battery_float_voltage"], 54.0)
        self.assertEqual(values["pv_input_voltage"], 376.0)
        self.assertEqual(values["pv_input_current"], 5.4)
        self.assertEqual(values["pv_charging_power"], 850)
        self.assertEqual(values["pv_energy_total"], 12034.5)
        self.assertEqual(values["pv_operating_days"], 7)
        self.assertEqual(values["battery_voltage"], 25.6)
        self.assertEqual(values["output_voltage"], 230.1)
        self.assertEqual(values["grid_voltage"], 229.8)
        self.assertEqual(values["output_current"], 1.2)
        self.assertEqual(values["load_percent"], 25.34)
        self.assertEqual(values["output_frequency"], 50.01)
        self.assertEqual(values["grid_frequency"], 49.98)
        self.assertEqual(values["grid_power"], -50)
        self.assertEqual(values["battery_current"], -100)
        self.assertEqual(values["battery_power"], 16)

    async def test_write_capability_uses_single_register_writes(self) -> None:
        driver = MustPvPh18Driver()
        target = ProbeTarget(devcode=1, collector_addr=255, device_addr=4)
        transport = FixtureTransport(
            registers=_must_registers(),
            command_responses=None,
            probe_target=target,
        )
        inverter = await driver.async_probe(transport, target)
        assert inverter is not None

        result = await driver.async_write_capability(
            transport, inverter, "charge_source_priority", "Only Solar"
        )
        self.assertEqual(result, "Only Solar")
        self.assertEqual(transport._registers[20143], 3)

        result = await driver.async_write_capability(
            transport, inverter, "grid_max_charge_current", 45.0
        )
        self.assertEqual(result, 45.0)
        self.assertEqual(transport._registers[20125], 450)

    async def test_cloud_catalog_controls_require_explicit_full_control(self) -> None:
        from custom_components.eybond_local.control_policy import can_expose_capability
        from custom_components.eybond_local.const import CONTROL_MODE_AUTO, CONTROL_MODE_FULL, CONTROL_MODE_READ_ONLY

        # A cloud catalog proves a setting exists, not that our local write
        # function/range/enum works on every inheriting MUST firmware.
        cloud_catalog_keys = {
            "offgrid_output_enable",
            "power_save_mode",
            "charge_source_priority",
            "grid_max_charge_current",
            "max_combined_charge_current",
            "inverter_output_voltage",
            "inverter_output_frequency",
            "pv_max_charge_current",
            "float_voltage",
            "absorption_voltage",
            "battery_type",
            "battery_stop_charge_voltage",
            "battery_stop_discharge_voltage",
            "battery_low_voltage",
            "battery_high_voltage",
            "max_discharge_current",
            "energy_use_mode",
            "grid_protect_standard",
            "solar_use_aim",
            "discharge_to_grid_enable",
        }
        driver = MustPvPh18Driver()
        by_key = {c.key: c for c in driver.write_capabilities}
        self.assertEqual(len(by_key), 27)
        self.assertTrue(cloud_catalog_keys.issubset(by_key))
        for key in cloud_catalog_keys:
            capability = by_key[key]
            self.assertFalse(capability.tested, key)
            self.assertFalse(
                can_expose_capability(
                    capability,
                    control_mode=CONTROL_MODE_AUTO,
                    detection_confidence="high",
                ),
                key,
            )
            self.assertFalse(can_expose_capability(capability, control_mode=CONTROL_MODE_READ_ONLY), key)
            self.assertTrue(can_expose_capability(capability, control_mode=CONTROL_MODE_FULL), key)

    async def test_datasheet_only_controls_stay_untested_and_full_control_only(self) -> None:
        from custom_components.eybond_local.control_policy import can_expose_capability
        from custom_components.eybond_local.const import (
            CONTROL_MODE_AUTO,
            CONTROL_MODE_FULL,
        )

        # Datasheet-only controls (in the 1.4.15 xlsx but not exposed by the
        # SmartESS cloud) ship untested: hidden in auto, shown in full control.
        expected_untested = {
            "grid_charge_enable",
            "battery_equalization_enable",
            "battery_equalization_voltage",
            "battery_ah",
            "battery_equalized_time",
            "battery_equalized_timeout",
            "battery_equalization_interval",
        }
        driver = MustPvPh18Driver()
        by_key = {c.key: c for c in driver.write_capabilities}
        self.assertTrue(expected_untested.issubset(by_key))
        for key in expected_untested:
            capability = by_key[key]
            self.assertFalse(capability.tested, key)
            self.assertFalse(
                can_expose_capability(capability, control_mode=CONTROL_MODE_AUTO),
                key,
            )
            self.assertTrue(
                can_expose_capability(capability, control_mode=CONTROL_MODE_FULL),
                key,
            )

    async def test_support_evidence_captures_planned_ranges(self) -> None:
        driver = MustPvPh18Driver()
        target = ProbeTarget(devcode=1, collector_addr=255, device_addr=4)
        registers = _must_registers()
        for start, count in _support_capture_ranges("must_pv_ph18/base.json"):
            for register in range(start, start + count):
                registers.setdefault(register, 0)
        transport = FixtureTransport(
            registers=registers,
            command_responses=None,
            probe_target=target,
        )
        inverter = await driver.async_probe(transport, target)
        assert inverter is not None

        evidence = await driver.async_capture_support_evidence(transport, inverter)

        self.assertEqual(evidence["capture_kind"], "must_pv_ph18_modbus_register_dump")
        self.assertEqual(evidence["range_failures"], [])
        planned = [(item["start"], item["count"]) for item in evidence["planned_ranges"]]
        self.assertIn((20000, 17), planned)
        self.assertIn((25201, 74), planned)
        self.assertEqual(len(evidence["fixture_ranges"]), len(planned))

    def test_support_capture_ranges_include_cloud_observed_diagnostic_windows(self) -> None:
        ranges = _support_capture_ranges("must_pv_ph18/base.json")

        self.assertIn((20000, 17), ranges)
        self.assertIn((20101, 32), ranges)
        self.assertIn((20213, 2), ranges)
        self.assertIn((25201, 74), ranges)

    def test_current_labels_match_documented_nodes_without_rekeying_entities(self):
        for name in ("base", "pv3300"):
            schema = load_register_schema(f"must_pv_ph18/{name}.json")
            for key, label, address in (
                ("output_current", "Inverter Current", 25210),
                ("ac_output_current", "Grid Current", 25211),
                ("inverter_load_current", "Load Current", 25212),
            ):
                self.assertEqual(schema.measurement_description(key).name, label)
                spec = next(s for specs in schema.spec_sets.values() for s in specs if s.key == key)
                self.assertEqual(spec.register, address)
                self.assertEqual(spec.divisor, 10)

    async def test_pv3300_zero_current_comparison_is_support_only(self):
        for suffix, bulk, missing, expected in (
            (3300, 0, False, True), (3300, 12, False, False),
            (3300, 0, True, False), (18, 0, False, False),
        ):
            with self.subTest(suffix=suffix, bulk=bulk, missing=missing):
                driver = MustPvPh18Driver()
                target = ProbeTarget(1, 255, 4)
                link = FixtureTransport(registers=_must_registers() | {20001: suffix},
                                        command_responses=None, probe_target=target)
                inverter = await driver.async_probe(link, target)

                async def read(start, count):
                    if (start, count) == (25201, 74):
                        if missing:
                            raise ModbusError("exception_code:2")
                        return [bulk if address in (25210, 25211, 25212) else 0
                                for address in range(start, start + count)]
                    if count == 1 and start in (25210, 25211, 25212):
                        return [13]
                    return [0] * count

                session = type("Session", (), {"read_holding": AsyncMock(side_effect=read)})()
                with patch.object(driver, "_session", return_value=session):
                    evidence = await driver.async_capture_support_evidence(link, inverter)
                self.assertEqual("current_read_diagnostics" in evidence, expected)
                if expected:
                    extra = evidence["current_read_diagnostics"]
                    self.assertEqual(extra["status"], "completed")
                    self.assertEqual([block["words"] for block in extra["captured_ranges"]], [[13]] * 3)
                    original = next(b for b in evidence["fixture_ranges"] if b["start"] == 25201)
                    self.assertEqual(original["values"][9:12], [0, 0, 0])
                singles = [call for call in session.read_holding.await_args_list if call.args[1] == 1]
                self.assertEqual(len(singles), 3 if expected else 0)

    async def test_bms_evidence_preserves_raw_invalid_values_and_model_scope(self):
        for suffix in (3300, 3900, 1800):
            has_bms = suffix in (3300, 3900)
            driver = MustPvPh18Driver()
            target = ProbeTarget(1, 255, 4)
            link = FixtureTransport(registers=_must_registers() | {20001: suffix},
                                    command_responses=None, probe_target=target)
            inverter = await driver.async_probe(link, target)
            # Keep zero, plausible and invalid SOC words as evidence, not as
            # claimed sensor values. No guesses from voltage or Ah capacity.
            for words in ([527, 0xFFF6, 25, 0, 72], [0] * 5, [527, 0, 25, 0, 65535]):
                async def read(start, count, **kwargs):
                    if (start, count) == (109, 5):
                        return words
                    return [12] * count
                session = type("Session", (), {"read_holding": AsyncMock(side_effect=read),
                                               "read_registers": AsyncMock(side_effect=read)})()
                with patch.object(driver, "_session", return_value=session):
                    values = _full_values(await driver.async_read_values(link, inverter))
                    self.assertEqual(session.read_holding.await_count, int(has_bms))
                    self.assertFalse(any(call.args[0] == 109 for call in session.read_registers.await_args_list))
                    evidence = await driver.async_capture_support_evidence(link, inverter)
                self.assertEqual(values.get("battery_soc"), 72 if has_bms and words[-1] == 72 else None)
                self.assertNotIn("battery_percent", values)
                self.assertEqual("bms_read_diagnostics" in evidence, has_bms)
                if has_bms:
                    extra = evidence["bms_read_diagnostics"]
                    self.assertEqual(extra["status"], "completed")
                    self.assertEqual(extra["captured_ranges"], [{"start": 109, "count": 5, "words": words}])
                    self.assertNotIn(109, [b["start"] for b in evidence["fixture_ranges"]])
                    # One runtime read and one independently bounded export read.
                    self.assertEqual(
                        sum(call.args == (109, 5) for call in session.read_holding.await_args_list), 2
                    )
                if suffix == 3900:
                    self.assertNotIn("current_read_diagnostics", evidence)

    async def test_bms_unsupported_or_timed_out_does_not_break_support_export(self):
        for suffix in (3300, 3900):
            with self.subTest(model=suffix):
                await self._check_bms_capture_failures(suffix)

    async def _check_bms_capture_failures(self, suffix):
        driver = MustPvPh18Driver()
        link = FixtureTransport(registers=_must_registers() | {20001: suffix},
                                command_responses=None, probe_target=ProbeTarget(1, 255, 4))
        inverter = await driver.async_probe(link, ProbeTarget(1, 255, 4))
        for kind in ("unsupported", "disconnect", "timeout"):
            async def read(start, count):
                if start == 109:
                    if kind == "timeout":
                        await asyncio.Event().wait()
                    if kind == "unsupported":
                        raise ModbusError("exception_code:2")
                    raise ConnectionError("disconnected")
                return [12] * count
            session = type("Session", (), {"read_holding": AsyncMock(side_effect=read)})()
            with patch.object(driver, "_session", return_value=session), patch(
                "custom_components.eybond_local.drivers.must._BMS_DIAGNOSTIC_TIMEOUT_SECONDS", 0.02
            ):
                evidence = await asyncio.wait_for(driver.async_capture_support_evidence(link, inverter), 1)
            extra = evidence["bms_read_diagnostics"]
            self.assertTrue(evidence["captured_ranges"])
            self.assertEqual(len(extra["range_failures"]), 1)
            self.assertEqual(extra["captured_ranges"], [])
            self.assertEqual(extra["status"], {"unsupported": "completed", "disconnect": "stopped_on_error", "timeout": "budget_exhausted"}[kind])
            self.assertEqual(session.read_holding.await_args_list[-1].args, (109, 5))

    async def test_bms_probe_does_not_continue_after_current_transport_error(self):
        driver = MustPvPh18Driver()
        link = FixtureTransport(registers=_must_registers() | {20001: 3300},
                                command_responses=None, probe_target=ProbeTarget(1, 255, 4))
        inverter = await driver.async_probe(link, ProbeTarget(1, 255, 4))
        async def read(start, count):
            if count == 1:
                raise ConnectionError("disconnected")
            return [0] * count
        session = type("Session", (), {"read_holding": AsyncMock(side_effect=read)})()
        with patch.object(driver, "_session", return_value=session):
            evidence = await driver.async_capture_support_evidence(link, inverter)
        self.assertEqual(evidence["bms_read_diagnostics"]["status"], "skipped_after_current_read_failure")
        self.assertNotIn(unittest.mock.call(109, 5), session.read_holding.await_args_list)

    async def test_cancelled_bms_capture_does_not_swallow_cancellation(self):
        driver = MustPvPh18Driver()
        target = ProbeTarget(1, 255, 4)
        link = FixtureTransport(registers=_must_registers() | {20001: 3300},
                                command_responses=None, probe_target=target)
        inverter = await driver.async_probe(link, target)
        started = asyncio.Event()
        async def read(start, count):
            if start == 109:
                started.set()
                await asyncio.Event().wait()
            return [12] * count
        session = type("Session", (), {"read_holding": AsyncMock(side_effect=read)})()
        with patch.object(driver, "_session", return_value=session):
            task = asyncio.create_task(driver.async_capture_support_evidence(link, inverter))
            try:
                await asyncio.wait_for(started.wait(), 1)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
            finally:
                if not task.done():
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
        self.assertEqual(session.read_holding.await_args_list[-1].args, (109, 5))


if __name__ == "__main__":
    unittest.main()
