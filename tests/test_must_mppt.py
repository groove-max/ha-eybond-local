"""Second charger detection and same-cycle PV accounting on MUST PV3900."""
from __future__ import annotations

import asyncio
from dataclasses import replace
import unittest
from unittest.mock import AsyncMock, patch

from custom_components.eybond_local.canonical_telemetry import apply_canonical_measurements
from custom_components.eybond_local.drivers.must import MustPvPh18Driver
from custom_components.eybond_local.drivers.must_optional import PV_CHANNEL_KEYS
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.metadata.register_schema_loader import load_register_schema
from custom_components.eybond_local.models import ProbeTarget, RuntimeSnapshot
from custom_components.eybond_local.payload.modbus import ModbusError
from custom_components.eybond_local.runtime.must_pv2 import remember_pv2, restored_pv2
from test_must_driver import _must_registers


class MustMpptTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.driver = MustPvPh18Driver()
        self.target = ProbeTarget(1, 255, 4)
        self.state = {}
        self.calls = []
        self.error = None
        self.bank = _must_registers() | {20001: 3900, 15208: 1950, 109: 537, 110: 97, 111: 30, 112: 0, 113: 83}
        self.link = FixtureTransport(registers=self.bank, command_responses=None, probe_target=self.target)
        self.inverter = await self.driver.async_probe(self.link, self.target)
        self.session = self.driver._session(self.link, self.target)
        original = self.session.read_registers

        async def read(start, count, *, function):
            if start == 16205:
                self.calls.append((count, function))
                if self.error is not None:
                    raise self.error
                return self.reply
            return await original(start, count, function=function)

        self.session.read_registers = read

    async def sample(self, now, words, inverter=None):
        self.reply = words
        with patch.object(self.driver, "_session", return_value=self.session):
            return await self.driver.async_read_values(
                self.link, inverter or self.inverter, runtime_state=self.state, now_monotonic=now,
            )

    async def test_manyi_12kw_battery_polarity_does_not_invert_bms_or_change_pv(self):
        # #125 live capture. The inverter and the BMS use opposite polarity.
        self.link._registers.update({20004: 10005, 20005: 10005, 25203: 12000, 15215: 48,
                                     25205: 534, 15208: 1095, 25214: 0, 25215: 1789, 25216: 14,
                                     25273: (-485) & 65535, 25274: (-9) & 65535, 110: 90})
        words = [1411, 538, 228, 1237]
        values = (await self.sample(0, words)).values
        apply_canonical_measurements(self.driver.key, values)
        self.assertEqual((values["battery_power"], values["battery_current"]), (485, 9))
        self.assertEqual(values["bms_battery_current"], 9)
        self.assertEqual(values["load_percent"], 14)
        self.assertEqual(values["pv_power"], 2332)
        self.assertEqual((values["pv_to_battery_power"], values["battery_to_home_power"]), (485, 0))

        # A subsequent discharge must not become a fictitious PV charge.
        self.link._registers.update({25273: 104, 25274: 2, 110: (-20) & 65535, 15208: 1570, 25215: 1634})
        values = (await self.sample(10, [0, 530, 0, 0])).values
        apply_canonical_measurements(self.driver.key, values)
        self.assertEqual((values["battery_power"], values["battery_current"]), (-104, -2))
        self.assertEqual(values["bms_battery_current"], -2)
        self.assertEqual(values["pv_to_battery_power"], 0)
        self.assertGreater(values["battery_to_home_power"], 0)

        # Other ratings, firmware or battery grades under the same model marker
        # keep their old interpretation, even if the BMS sign disagrees.
        for reg, other in ((25203, 8000), (20004, 10006), (20005, 10006), (15215, 24)):
            with self.subTest(reg=reg):
                original = self.link._registers[reg]
                self.link._registers[reg] = other
                binding = await self.driver.async_probe(self.link, self.target)
                other_values = (await self.sample(20, words, binding)).values
                self.assertEqual(other_values["battery_power"], 104)
                self.assertEqual(other_values["load_percent"], 0.14)
                self.link._registers[reg] = original

    async def test_manyi_retains_custom_load_scale_and_checks_revision_before_night_restore(self):
        self.link._registers.update({20004: 10005, 20005: 10005, 25203: 12000, 15215: 48,
                                     25215: 1598, 25216: 13})
        schema = load_register_schema(self.inverter.register_schema_name)
        night = [0, 530, 0, 0]
        for divisor in (1, 10):
            specs = tuple(replace(s, divisor=divisor) if s.key == "load_percent" else s
                          for s in schema.spec_set("runtime"))
            custom = replace(schema, spec_sets=dict(schema.spec_sets, runtime=specs))
            with patch("custom_components.eybond_local.drivers.must.load_register_schema", return_value=custom):
                result = await self.sample(0, night)
                self.assertEqual(result.values["load_percent"], 13 / divisor)
                self.assertNotIn("pv2_input_power", result.values)
        restored = replace(self.inverter, details={"must_pv2_confirmed": True})
        result = await self.sample(10, night, restored)
        self.assertEqual(result.values["load_percent"], 13)
        self.assertEqual(result.values["pv2_input_power"], 0)
        self.assertEqual(result.values["pv_charging_power"], 1950)
        self.state.clear()
        result = await self.sample(20, [0, 530, 1, 0], restored)
        self.assertNotIn("pv2_input_power", result.values)
        self.assertNotIn("pv_charging_power", result.values)
        self.assertEqual(result.diagnostics["must_pv2_status"], "invalid_response")
        self.state.clear()
        self.link._registers[20005] = 10006
        result = await self.sample(30, night, restored)
        self.assertEqual(result.values["load_percent"], 0.13)
        self.assertNotIn("pv2_input_power", result.values)

    async def test_pv2_evidence_is_scoped_and_never_saved_on_a_dark_or_stale_reply(self):
        data = {"collector_pn": "V0000000000001"}
        snapshot = RuntimeSnapshot(connected=True, inverter=self.inverter, values={
            "must_battery_direction_status": "matched", "must_pv2_status": "ok", "pv2_input_voltage": 0,
        })
        schema = self.inverter.register_schema_name
        remember_pv2(data, snapshot)
        self.assertFalse(restored_pv2(data, schema, self.target))
        snapshot.values.update(pv2_input_voltage=368.1, must_pv2_status="timeout")
        remember_pv2(data, snapshot)
        self.assertFalse(restored_pv2(data, schema, self.target))
        snapshot.values["must_pv2_status"] = "ok"
        remember_pv2(data, snapshot)
        self.assertIs(self.inverter.details.get("must_pv2_confirmed"), True)
        self.assertTrue(restored_pv2(data, schema, self.target))
        self.assertFalse(restored_pv2(dict(data, collector_pn="other"), schema, self.target))
        self.assertFalse(restored_pv2(data, schema, replace(self.target, device_addr=5)))
        self.assertFalse(restored_pv2(data, "must_pv_ph18/base.json", self.target))
        snapshot.values["must_battery_direction_status"] = "different_revision"
        remember_pv2(data, snapshot)
        self.assertFalse(restored_pv2(data, schema, self.target))
        self.assertNotIn("must_pv2_confirmed", self.inverter.details)

    async def test_night_transport_replacement_needs_live_revision_and_valid_pv2(self):
        self.link._registers.update({20004: 10005, 20005: 10005, 25203: 12000, 15215: 48, 15208: 440})
        day = await self.sample(0, [3681, 530, 35, 404])
        self.assertEqual(day.values["pv_charging_power"], 844)
        data = {"collector_pn": "V0000000000001"}
        remember_pv2(data, RuntimeSnapshot(connected=True, inverter=self.inverter,
                                           values={**day.values, **day.diagnostics}))

        # Change the transport, keeping the driver and live inverter object.
        link = FixtureTransport(
            registers={**self.link._registers, **dict.fromkeys((15208, 16205, 16206, 16207, 16208), 0)},
            command_responses=None, probe_target=self.target,
        )
        night = await self.driver.async_read_values(
            link, self.inverter, runtime_state=self.state, now_monotonic=10,
        )
        self.assertEqual(night.diagnostics["must_pv2_status"], "ok")
        for key in PV_CHANNEL_KEYS | {"pv_charging_power"}:
            self.assertEqual(night.values[key], 0)
        del link._registers[16208]
        missing = await self.driver.async_read_values(
            link, self.inverter, runtime_state=self.state, now_monotonic=20,
        )
        self.assertNotIn("pv2_input_power", missing.values)
        self.assertNotIn("pv_charging_power", missing.values)

        # A switch to a different route must also revoke the in-memory hint.
        data["collector_pn"] = "Q0000000000001"
        remember_pv2(data, RuntimeSnapshot(connected=True, inverter=self.inverter,
                                           values={**night.values, **night.diagnostics}))
        self.assertNotIn("must_pv2_confirmed", self.inverter.details)
        self.assertFalse(restored_pv2(data, self.inverter.register_schema_name, self.target))

    async def test_night_before_and_after_detection_then_missing_pv1(self):
        night = [0, 530, 0, 0]
        for now in (0, 10):
            result = await self.sample(now, night)
            self.assertFalse(PV_CHANNEL_KEYS.intersection(result.values))
            self.assertEqual(result.values["pv_charging_power"], 1950)
        self.assertEqual(self.calls, [(4, 3)])
        result = await self.sample(61, [3681, 530, 357, 1890])
        self.assertEqual(result.values["pv_charging_power"], 3840)
        self.assertEqual(result.values["pv1_input_power"], 1950)
        self.assertEqual(result.values["pv2_input_current"], 35.7)
        self.assertEqual(result.values["pv2_input_voltage"], 368.1)
        self.assertEqual(result.values["pv2_input_power"], 1890)
        self.assertEqual(result.values["battery_soc"], 83)
        self.assertEqual(result.values["pv_energy_total"], 12034.5)
        result = await self.sample(70, night)
        self.assertEqual(result.values["pv2_input_power"], 0)
        self.assertEqual(result.values["pv_charging_power"], 1950)
        self.link._registers[15208] = 65535
        result = await self.sample(80, [3681, 530, 357, 1890])
        self.assertNotIn("pv_charging_power", result.values)
        self.assertNotIn("pv1_input_power", result.values)
        self.assertEqual(result.values["pv2_input_power"], 1890)

    async def test_invalid_replies_and_non_pv3900_never_create_channels(self):
        for words in ([65535] * 4, [0, 530, 100, 100], [3000, 530, 100, 65535],
                      [3000, 530, 2], [True, 0, 0, 0], [65534, 0, 0, 0]):
            self.state.clear()
            result = await self.sample(0, words)
            self.assertFalse(PV_CHANNEL_KEYS.intersection(result.values))
            self.assertEqual(result.diagnostics["must_pv2_status"], "invalid_response")
        self.calls.clear()
        for suffix in (18, 1800, 3300, 3901):
            self.link._registers[20001] = suffix
            binding = await self.driver.async_probe(self.link, self.target)
            await self.sample(0, [3681, 530, 357, 1890], binding)
        self.assertEqual(self.calls, [])

    async def test_missing_response_never_counts_half_or_carries_stale_power(self):
        valid = [3681, 530, 357, 1890]
        await self.sample(0, valid)
        self.error = ModbusError("exception_code:2")
        for now in (1, 300):
            result = await self.sample(now, valid)
            self.assertNotIn("pv_charging_power", result.values)
            self.assertNotIn("pv2_input_power", result.values)
            self.assertEqual(result.values["pv1_input_power"], 1950)
            self.assertEqual(result.values["battery_soc"], 83)
        self.assertEqual(self.calls, [(4, 3)] * 2)
        self.error = None
        self.assertEqual((await self.sample(301, valid)).values["pv_charging_power"], 3840)
        # Bindings must not share the positive observation or the retry timer.
        other = await self.driver.async_probe(self.link, self.target)
        self.error = TimeoutError()
        self.assertEqual((await self.sample(302, valid, other)).values["pv_charging_power"], 1950)
        for exc in (ConnectionError(), asyncio.CancelledError()):
            self.error = exc
            with self.assertRaises(type(exc)):
                await self.sample(500, valid)

    async def test_existing_runtime_overlay_cannot_duplicate_optional_read(self):
        schema = load_register_schema(self.inverter.register_schema_name)
        overlay = replace(schema, spec_sets=dict(
            schema.spec_sets, runtime=schema.spec_set("runtime") + schema.spec_set("pv2"),
        ))
        with patch("custom_components.eybond_local.drivers.must.load_register_schema", return_value=overlay):
            result = await self.sample(0, [3681, 530, 357, 1890])
        self.assertEqual(self.calls, [(4, 3)])
        self.assertEqual(result.values["pv_charging_power"], 3840)

    async def test_archive_one_contiguous_fc03_and_no_other_model_probe(self):
        self.link._registers.update(dict(enumerate([3681, 530, 357, 1890], 16205)))
        captured = await self.driver.async_capture_support_evidence(self.link, self.inverter)
        self.assertNotIn(16205, [block["start"] for block in captured["planned_ranges"]])
        self.assertEqual(captured["pv2_read_diagnostics"]["captured_ranges"],
                         [{"start": 16205, "count": 4, "words": [3681, 530, 357, 1890]}])
        self.link._registers[20001] = 3300
        other = await self.driver.async_probe(self.link, self.target)
        self.assertNotIn("pv2_read_diagnostics", await self.driver.async_capture_support_evidence(self.link, other))

    async def test_archive_retains_core_before_silent_optional_read(self):
        async def read(start, count):
            if start == 16205:
                await asyncio.Event().wait()
            return [0] * count

        self.session.read_holding = AsyncMock(side_effect=read)
        with patch.object(self.driver, "_session", return_value=self.session), patch(
            "custom_components.eybond_local.drivers.must._PV2_DIAGNOSTIC_TIMEOUT_SECONDS", 0.02
        ):
            evidence = await asyncio.wait_for(self.driver.async_capture_support_evidence(self.link, self.inverter), 1)
        self.assertEqual(self.session.read_holding.await_args_list[-1].args, (16205, 4))
        self.assertTrue(evidence["captured_ranges"])
        self.assertEqual(evidence["pv2_read_diagnostics"]["status"], "budget_exhausted")
        self.assertEqual(evidence["bms_read_diagnostics"]["status"], "skipped_after_pv2_read_failure")
