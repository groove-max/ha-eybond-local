"""Optional MPPT aux solicitation: 0200 runtime, separate 0202 settings."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "tests")]

from test_eybond_short_ascii import _Transport, _responses
from test_short_ascii_mppt import runtime_frame
from test_short_ascii_optional import _rb, _rh
from custom_components.eybond_local.drivers import eybond_short_ascii
from custom_components.eybond_local.drivers.eybond_short_ascii import EybondShortAsciiDriver
from custom_components.eybond_local.drivers.short_ascii_mppt_optional import (
    ADMIT_OPTION_KEY, HEALTH_KEY, HEALTH_HEALTHY, HEALTH_POISONED, RUNTIME_QUERY_0200,
    SETTINGS_QUERY_0202, STRUCTURAL_BACKOFF, assert_runtime_query_only, mppt_health_for, values_from_reply,
)
from custom_components.eybond_local.drivers.command_support import unsupported_commands
from custom_components.eybond_local.drivers.short_ascii_optional import STATE_KEY
from custom_components.eybond_local.metadata.register_schema_loader import (
    clear_register_schema_loader_cache,
    load_register_schema,
)
from custom_components.eybond_local.models import ProbeTarget


MPPT_SCHEMA_KEYS = (
    "pv_voltage",
    "pv_power",
    "mppt_battery_voltage",
    "mppt_temperature",
    "dc_load_current",
    "mppt_work_mode_code",
    "mppt_daily_energy",
    "mppt_total_energy",
    "mppt_error_code",
    "mppt_error",
)


def _settings_query() -> bytes:
    return b"\x5a\xa5\x02\x02" + bytes(16) + b"\x04"


class MpptOptionalHelpersTests(unittest.TestCase):
    def test_only_documented_0200_query_is_accepted(self):
        assert_runtime_query_only(RUNTIME_QUERY_0200)
        self.assertEqual(len(RUNTIME_QUERY_0200), 21)
        with self.assertRaises(ValueError):
            assert_runtime_query_only(_settings_query())
        with self.assertRaises(ValueError):
            assert_runtime_query_only(b"")

    def test_decode_maps_runtime_fields_for_later_schema_keys(self):
        values = values_from_reply(runtime_frame().wire)
        self.assertEqual(values["pv_voltage"], 120.0)
        self.assertEqual(values["pv_power"], 370)
        self.assertEqual(values["mppt_battery_voltage"], 51.2)
        self.assertEqual(values["mppt_temperature"], 27.8)
        self.assertEqual(values["dc_load_current"], 3.1)
        self.assertEqual(values["mppt_work_mode_code"], 1)
        self.assertEqual(values["mppt_daily_energy"], 2.3)
        self.assertEqual(values["mppt_total_energy"], 42.0)
        self.assertEqual(values["mppt_error_code"], 0)
        self.assertEqual(values["mppt_error"], "normal")
        for key in ("battery_voltage", "temperature", "load_power", "aabb_last_wire"):
            self.assertNotIn(key, values)
        for key in MPPT_SCHEMA_KEYS:
            self.assertIn(key, values)

    def test_settings_0202_reply_is_not_live_telemetry(self):
        with self.assertRaises(ValueError):
            values_from_reply(runtime_frame(subtype=0x0202).wire)


class MpptSchemaAdmissionTests(unittest.TestCase):
    def setUp(self):
        clear_register_schema_loader_cache()
        self.driver = EybondShortAsciiDriver()
        self.schema = load_register_schema(self.driver.register_schema_name)

    def test_mppt_keys_present_and_opt_in(self):
        keys = {item.key for item in self.schema.measurement_descriptions}
        quiet_faults = {"mppt_error_code", "mppt_error"}
        for key in MPPT_SCHEMA_KEYS:
            with self.subTest(key=key):
                self.assertIn(key, keys)
                description = self.schema.measurement_description(key)
                if key in quiet_faults:
                    self.assertTrue(description.enabled_default)
                else:
                    self.assertFalse(description.enabled_default)

    def test_mppt_units_device_classes_and_quiet_error(self):
        expected = {
            "pv_voltage": ("V", "voltage", "measurement", False, False),
            "pv_power": ("W", "power", "measurement", False, False),
            "mppt_battery_voltage": ("V", "voltage", "measurement", False, False),
            "mppt_temperature": ("°C", "temperature", "measurement", False, False),
            "dc_load_current": ("A", "current", "measurement", False, False),
            "mppt_work_mode_code": (None, None, None, True, False),
            "mppt_daily_energy": ("kWh", "energy", "total_increasing", False, False),
            "mppt_total_energy": ("kWh", "energy", "total_increasing", False, False),
            "mppt_error_code": (None, None, None, True, True),
            "mppt_error": (None, None, None, True, True),
        }
        for key, (unit, device_class, state_class, diagnostic, enabled) in expected.items():
            with self.subTest(key=key):
                description = self.schema.measurement_description(key)
                self.assertEqual(description.unit, unit)
                self.assertEqual(description.device_class, device_class)
                self.assertEqual(description.state_class, state_class)
                self.assertEqual(description.diagnostic, diagnostic)
                self.assertEqual(description.enabled_default, enabled)

        # Distinct owners: names must not collide with BMS / AC / inverter labels.
        self.assertEqual(
            self.schema.measurement_description("mppt_battery_voltage").name,
            "MPPT Battery Voltage",
        )
        self.assertEqual(
            self.schema.measurement_description("dc_load_current").name,
            "MPPT DC Load Current",
        )
        self.assertEqual(
            self.schema.measurement_description("mppt_temperature").name,
            "MPPT Temperature",
        )
        self.assertNotEqual(
            self.schema.measurement_description("mppt_battery_voltage").name,
            self.schema.measurement_description("bms_total_voltage").name,
        )
        self.assertNotEqual(
            self.schema.measurement_description("mppt_temperature").name,
            self.schema.measurement_description("temperature").name,
        )

    def test_new_mp_rh_and_settings_rows_default_off(self):
        quiet_on = {"mppt_error_code", "mppt_error", "short_ascii_fault_code", "short_ascii_fault"}
        gated = (
            "mp_operating_mode",
            "mp_battery_type",
            "mp_mains_charge_current",
            "mp_buzzer",
            "mp_energy_saving_percent",
            "mp_frequency_setting",
            "mp_mains_charge_allowed",
            "mp_mains_frequency_low",
            "mp_mains_frequency_high",
            "mp_short_circuit_restart",
            "mp_generator_mode",
            "mp_solar_charge_current_limit",
            "rh_mains_auto_start",
            "rh_clock_switch",
            "rh_battery_priority_switch_count",
            "rh_ac_output_enhance",
            "mppt_settings_charge_current",
            "mppt_settings_battery_type",
            "mppt_settings_constant_voltage",
            "mppt_settings_float_voltage",
            "mppt_settings_lamp_current",
            "mppt_settings_lamp_undervoltage",
            "mppt_settings_lamp_recovery_voltage",
        )
        for key in gated:
            with self.subTest(key=key):
                self.assertFalse(self.schema.measurement_description(key).enabled_default)
        for key in quiet_on:
            with self.subTest(key=key):
                self.assertTrue(self.schema.measurement_description(key).enabled_default)
        self.assertTrue(self.schema.binary_sensor_description("inverter_fault").enabled_default)


def _settings_frame():
    body = bytearray(18)
    body[0:2] = b"\x02\x02"
    body[2] = 80
    body[3] = 4
    body[4:6] = (560).to_bytes(2, "big")
    body[6:8] = (536).to_bytes(2, "big")
    return b"\xaa\xbb" + bytes(body) + bytes([sum(body) & 255])


class MpptOptionalReadTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.driver = EybondShortAsciiDriver()
        responses = _responses() | {
            "RB": _rb(), "F": b"#115.0 105 48.00 60.0\r", "RH": _rh(accuracy=1),
        }
        self.transport = _Transport(
            responses, aux_responses={RUNTIME_QUERY_0200: runtime_frame().wire},
        )
        self.inverter = await self.driver.async_probe(self.transport, ProbeTarget(767, 255, 1))
        self.state = {ADMIT_OPTION_KEY: True}
        self.transport.requests.clear()
        self.transport.aux_requests.clear()

    async def read(self, now):
        return await self.driver.async_read_values(
            self.transport, self.inverter, runtime_state=self.state, now_monotonic=now,
        )

    async def _prime_through_rh(self):
        await self.read(0)
        await self.read(1)
        await self.read(2)
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        mppt.next_due = 0
        self.transport.aux_requests.clear()

    async def test_stock_install_does_not_poll_0200_without_admission(self):
        self.state.pop(ADMIT_OPTION_KEY, None)
        for now in (0, 1, 2, 3, 4):
            result = await self.read(now)
        self.assertEqual(self.transport.aux_requests, [])
        self.assertNotIn(b"MP\x01\r", self.transport.requests)
        self.assertNotIn("pv_power", result.values)
        self.assertNotIn("mp_operating_mode", result.values)
        reads = self.state[STATE_KEY]
        self.assertEqual(reads.mp_values, {})
        self.assertIsNone(reads.mp_sampled_at)
        self.assertEqual(reads.mp_next_due, 0)
        self.assertIsNone(mppt_health_for(self.state).mp_retry_at)
        self.assertIn("MPPT=not_admitted", result.diagnostics["short_ascii_optional_status"])
        self.assertEqual(result.diagnostics.get("short_ascii_mppt_admission"), ADMIT_OPTION_KEY)

    async def test_false_admit_does_not_publish_held_mp_or_0202(self):
        await self.read(0)
        reads = self.state[STATE_KEY]
        reads.mp_values = {"mp_operating_mode": "Mains priority"}
        reads.mp_sampled_at = 0
        reads.mppt_settings_values = {"mppt_settings_constant_voltage": 56.0}
        reads.mppt_settings_sampled_at = 0
        self.state[ADMIT_OPTION_KEY] = False
        for sample in reads.samples:
            sample.next_due = 10_000
        self.transport.requests.clear()
        result = await self.read(1)
        self.assertNotIn(b"MP\x01\r", self.transport.requests)
        self.assertNotIn("mp_operating_mode", result.values)
        self.assertNotIn("mppt_settings_constant_voltage", result.values)
        self.assertEqual(reads.mp_values["mp_operating_mode"], "Mains priority")
        self.assertEqual(reads.mppt_settings_values["mppt_settings_constant_voltage"], 56.0)
        self.assertEqual(reads.mp_sampled_at, 0)
        self.assertEqual(reads.mppt_settings_sampled_at, 0)

    async def test_solicits_documented_0200_on_stale_rb_collision(self):
        """Admitted MPPT: first stale RB collision solicits documented 0200."""
        result = await self.read(0)
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertNotIn(_settings_query(), self.transport.aux_requests)
        self.assertEqual(result.values["pv_voltage"], 120.0)
        self.assertEqual(result.values["pv_power"], 370)
        self.assertIn("MPPT=ok", result.diagnostics["short_ascii_optional_status"])

    async def test_ttl_expiry_clears_mppt_without_tip_harvest_fields(self):
        await self._prime_through_rh()
        # Pin schedule so expiry is observable without anti-starve re-polling.
        for sample in self.state[STATE_KEY].samples:
            sample.next_due = 10_000
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        if mppt.sampled_at is None:
            mppt.values = {"pv_voltage": 120.0, "pv_power": 370}
            mppt.sampled_at = 0.0
            mppt.outcome = "ok"
        expired = await self.read(64)
        self.assertNotIn("pv_voltage", expired.values)
        self.assertNotIn("pv_power", expired.values)
        self.assertNotIn("short_ascii_mppt_age_seconds", expired.diagnostics)
        self.assertIn("MPPT=expired", expired.diagnostics["short_ascii_optional_status"])
        for key in expired.values:
            self.assertFalse(key.startswith("aabb_last_"))

    async def test_settings_0202_waits_for_an_idle_cycle_and_a_failure_does_not_poison_0200(self):
        self.transport.aux_responses[SETTINGS_QUERY_0202] = _settings_frame()
        busy = await self.read(0)
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertNotIn("mppt_settings_constant_voltage", busy.values)
        self.assertEqual(busy.values["pv_power"], 370)
        for sample in self.state[STATE_KEY].samples:
            sample.next_due = 10_000
        self.state[STATE_KEY].mp_next_due = 10_000
        self.transport.aux_requests.clear()
        idle = await self.read(1)
        self.assertEqual(self.transport.aux_requests, [SETTINGS_QUERY_0202])
        self.assertEqual(idle.values["mppt_settings_constant_voltage"], 56.0)
        self.assertEqual(idle.values["pv_power"], 370)
        self.assertEqual(mppt_health_for(self.state).state, HEALTH_HEALTHY)
        self.transport.aux_responses.pop(SETTINGS_QUERY_0202)
        mppt_health_for(self.state).settings_next_due = 0
        self.transport.aux_requests.clear()
        failed = await self.read(2)
        self.assertEqual(failed.diagnostics["mppt_settings_outcome"], "failed")
        self.assertEqual(mppt_health_for(self.state).state, HEALTH_HEALTHY)
        self.assertEqual(failed.values["pv_power"], 370)
        self.assertNotIn("mppt_settings_constant_voltage", failed.values)
        held = self.state[STATE_KEY]
        self.assertEqual(held.mppt_settings_values, {})
        self.assertIsNone(held.mppt_settings_sampled_at)

    async def test_settings_0202_connection_loss_raises_without_poisoning_0200(self):
        """0202 ConnectionError or a disconnected transport is a link failure."""

        cases = (
            ("connection_error", ConnectionError("collector_disconnected"), True),
            ("disconnected", asyncio.TimeoutError(), False),
        )
        for name, failure, connected in cases:
            with self.subTest(name=name):
                await self.asyncSetUp()
                await self.read(0)
                for sample in self.state[STATE_KEY].samples:
                    sample.next_due = 10_000
                self.state[STATE_KEY].mp_next_due = 10_000
                info = self.transport.collector_info
                previous_latch = info.mppt_framing_failure_latch
                info.mppt_framing_failure_latch = "binary_frame_ambiguous"
                self.transport.aux_responses[SETTINGS_QUERY_0202] = failure
                self.transport.connected = connected
                self.transport.aux_requests.clear()
                try:
                    with self.assertRaises(ConnectionError) as caught:
                        await self.read(1)
                    self.assertEqual(
                        str(caught.exception), "short_ascii_optional_connection_lost",
                    )
                    self.assertEqual(self.transport.aux_requests, [SETTINGS_QUERY_0202])
                    health = mppt_health_for(self.state)
                    self.assertEqual(health.state, HEALTH_HEALTHY)
                    self.assertFalse(health.is_poisoned())
                    self.assertEqual(
                        info.mppt_framing_failure_latch, "binary_frame_ambiguous",
                    )
                finally:
                    info.mppt_framing_failure_latch = previous_latch

    async def test_0202_socket_close_backoff_survives_clear_and_health_reset(self):
        """A closed-socket 0202 failure keeps its deadline on MpptHealth."""
        from custom_components.eybond_local.drivers.short_ascii_mppt_optional import (
            SETTINGS_INTERVAL,
        )

        await self.read(0)
        for sample in self.state[STATE_KEY].samples:
            sample.next_due = 10_000
        self.state[STATE_KEY].mp_next_due = 10_000
        self.transport.aux_responses[SETTINGS_QUERY_0202] = asyncio.TimeoutError()
        self.transport.connected = False
        self.transport.aux_requests.clear()
        with self.assertRaises(ConnectionError) as caught:
            await self.read(1)
        self.assertEqual(str(caught.exception), "short_ascii_optional_connection_lost")
        self.assertEqual(self.transport.aux_requests, [SETTINGS_QUERY_0202])
        health = mppt_health_for(self.state)
        self.assertEqual(health.state, HEALTH_HEALTHY)
        self.assertFalse(health.is_poisoned())
        self.assertAlmostEqual(health.settings_next_due, 1 + SETTINGS_INTERVAL, delta=2)
        due = health.settings_next_due
        health.mark_poisoned()
        health.mark_healthy()
        self.assertEqual(health.settings_next_due, due)
        self.assertEqual(health.state, HEALTH_HEALTHY)
        self.state[STATE_KEY].clear()
        self.assertEqual(health.settings_next_due, due)
        self.state.clear()
        self.state[HEALTH_KEY] = health
        self.state[ADMIT_OPTION_KEY] = True
        self.assertIs(mppt_health_for(self.state), health)

        self.transport.connected = True
        self.transport.aux_responses[SETTINGS_QUERY_0202] = _settings_frame()
        self.transport.aux_requests.clear()
        await self.read(2)
        reads = self.state[STATE_KEY]
        for sample in reads.samples:
            sample.next_due = due + 10_000
        reads.mp_next_due = due + 10_000
        self.transport.aux_requests.clear()
        early = await self.read(due - 1)
        self.assertNotIn(SETTINGS_QUERY_0202, self.transport.aux_requests)
        self.assertNotIn("mppt_settings_outcome", early.diagnostics)
        self.transport.aux_requests.clear()
        sent = await self.read(due)
        self.assertEqual(self.transport.aux_requests, [SETTINGS_QUERY_0202])
        self.assertEqual(sent.values["mppt_settings_constant_voltage"], 56.0)
        self.assertEqual(health.state, HEALTH_HEALTHY)
        self.assertFalse(health.is_poisoned())

    async def test_failed_mp_leaves_the_next_idle_cycle_for_0202(self):
        """A failed MP stays retryable, but the next due idle slot goes to 0202."""

        busy = await self.read(0)
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertNotIn(SETTINGS_QUERY_0202, self.transport.aux_requests)
        for sample in self.state[STATE_KEY].samples:
            sample.next_due = 10_000
        self.transport.responses["MP"] = b"NAK\r"
        self.transport.requests.clear()
        self.transport.aux_requests.clear()
        failed = await self.read(1)
        self.assertEqual(failed.diagnostics["mp_outcome"], "failed")
        self.assertEqual(self.transport.requests, [b"Q1\x01\r", b"MP\x01\r"])
        self.assertEqual(self.transport.aux_requests, [])
        self.assertNotIn("short_ascii:MP", failed.diagnostics["driver_unsupported_commands"])
        self.assertEqual(mppt_health_for(self.state).state, HEALTH_HEALTHY)
        # Past the ~30 s failure backoff, so MP is due again and would starve 0202.
        self.transport.requests.clear()
        self.transport.aux_requests.clear()
        yielded = await self.read(40)
        self.assertEqual(self.transport.requests, [b"Q1\x01\r"])
        self.assertEqual(self.transport.aux_requests, [SETTINGS_QUERY_0202])
        self.assertNotIn("mp_outcome", yielded.diagnostics)
        self.assertEqual(mppt_health_for(self.state).state, HEALTH_HEALTHY)

    def _reconnect(self):
        from custom_components.eybond_local.runtime.hub.refresh import HubRefreshMixin

        HubRefreshMixin._reset_runtime_read_state(SimpleNamespace(
            _runtime_read_state=self.state,
            _persistent_unsupported_commands=set(),
            _admit_short_ascii_mppt=True,
        ))
        self.transport = _Transport(
            self.transport.responses, aux_responses=self.transport.aux_responses,
        )
        self.inverter = replace(self.inverter)

    async def test_repeated_mp_disconnects_yield_first_eligible_slot_to_settings(self):
        # self.read(now) sets the poll start. Give the simulated replies zero
        # latency so real elapsed time cannot move a 30 s deadline past a tick.
        # Replace only the driver's clock, not the asyncio event loop's.
        clock = SimpleNamespace(monotonic=lambda: 0.0)
        self.enterContext(patch.object(eybond_short_ascii, "time", clock))
        self.transport.responses["MP"] = ConnectionError("collector_disconnected")
        self.transport.aux_responses[SETTINGS_QUERY_0202] = _settings_frame()
        failures, settings, recovered = [], [], []
        for now in range(0, 1200, 10):
            self.transport.requests.clear()
            self.transport.aux_requests.clear()
            try:
                result = await self.read(now)
            except ConnectionError:
                self.assertEqual(self.transport.requests[-1], b"MP\x01\r")
                failures.append(now)
                self._reconnect()
                continue
            if failures and now == failures[-1] + 10:
                self.assertEqual(self.transport.requests[0], b"Q1\x01\r")
                self.assertNotIn("mppt_settings_constant_voltage", result.values)
                recovered.append(now)
            if SETTINGS_QUERY_0202 in self.transport.aux_requests:
                self.assertEqual(result.values["mppt_settings_constant_voltage"], 56.0)
                settings.append(now)
            # After 0202 wins the first idle slot, live reads take priority
            # at their exact deadlines. MP can only retry on the next idle tick.
            if now == 140:
                self.assertEqual(self.transport.requests, [b"Q1\x01\r", b"RB\x01\r"])
                self.assertEqual(self.transport.aux_requests, [])
            elif now == 150:
                self.assertEqual(self.transport.requests, [b"Q1\x01\r"])
                self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertGreaterEqual(len(settings), 3)
        self.assertEqual(settings[0], 130)
        self.assertEqual(failures, [60, 160])
        self.assertEqual(recovered, [70, 170])
        self.assertFalse(mppt_health_for(self.state).is_poisoned())
        self.assertTrue(result.values["pv_power"])

    async def test_repeated_0202_disconnects_do_not_suspend_mp_or_runtime(self):
        self.transport.aux_responses[SETTINGS_QUERY_0202] = ConnectionError("collector_disconnected")
        losses, mp = [], []
        for now in range(0, 1200, 10):
            self.transport.aux_requests.clear()
            try:
                result = await self.read(now)
            except ConnectionError:
                self.assertIn(SETTINGS_QUERY_0202, self.transport.aux_requests)
                losses.append(now)
                self._reconnect()
                continue
            if result.diagnostics.get("mp_outcome") == "ok":
                mp.append(now)
        self.assertEqual(len(losses), 2)
        self.assertGreaterEqual(losses[1] - losses[0], 300)
        self.assertGreater(mp[-1], losses[-1])
        self.assertFalse(mppt_health_for(self.state).is_poisoned())
        self.assertTrue(result.values["pv_power"])

    async def test_idle_backoff_expires_and_a_good_mp_breaks_the_streak(self):
        await self.read(0)
        reads, health = self.state[STATE_KEY], mppt_health_for(self.state)
        health.settings_next_due = 100_000
        for now in (1, 32, 3633, 3934):
            for sample in reads.samples:
                sample.next_due = 100_000
            if now == 3633:
                self.transport.responses["MP"] = _responses()["MP"]
                result = await self.read(now)
                self.assertEqual(result.diagnostics["mp_outcome"], "ok")
                self.assertIsNone(health.mp_retry_at)
                continue
            self.transport.responses["MP"] = ConnectionError("collector_disconnected")
            with self.assertRaises(ConnectionError):
                await self.read(now)
            self.assertAlmostEqual(health.mp_retry_at - now, 3600 if now == 32 else 30, delta=1)

    async def test_mp_disconnect_backoff_only_follows_same_binding(self):
        for change in ("same", "inverter", "collector", "clock"):
            with self.subTest(change=change):
                await self.asyncSetUp()
                await self.read(100)
                for sample in self.state[STATE_KEY].samples:
                    sample.next_due = 10_000
                mppt_health_for(self.state).settings_next_due = 10_000
                self.transport.responses["MP"] = ConnectionError("collector_disconnected")
                with self.assertRaises(ConnectionError):
                    await self.read(101)
                self._reconnect()
                self.transport.responses["MP"] = _responses()["MP"]
                if change == "inverter":
                    self.inverter = replace(self.inverter, serial_number="replacement")
                if change == "collector":
                    self.transport.collector_info = replace(
                        self.transport.collector_info, collector_pn="E5000099990001",
                    )
                now = 0 if change == "clock" else 102
                await self.read(now)
                for sample in self.state[STATE_KEY].samples:
                    sample.next_due = 10_000
                await self.read(now + 1)
                if change == "same":
                    await self.read(130)
                    self.assertNotIn(b"MP\x01\r", self.transport.requests)
                    await self.read(132)
                self.assertEqual(self.transport.requests.count(b"MP\x01\r"), 1)

    async def test_mp_connection_loss_raises(self):
        """MP ConnectionError or a disconnected transport is a link failure."""
        cases = (
            ("connection_error", ConnectionError("collector_disconnected"), True),
            ("disconnected", asyncio.TimeoutError(), False),
        )
        for name, failure, connected in cases:
            with self.subTest(name=name):
                await self.asyncSetUp()
                await self.read(0)
                for sample in self.state[STATE_KEY].samples:
                    sample.next_due = 10_000
                self.transport.responses["MP"] = failure
                self.transport.connected = connected
                self.transport.requests.clear()
                with self.assertRaises(ConnectionError) as caught:
                    await self.read(1)
                self.assertEqual(
                    str(caught.exception), "short_ascii_optional_connection_lost",
                )
                self.assertEqual(self.transport.requests, [b"Q1\x01\r", b"MP\x01\r"])

    async def test_no_tip_harvest_or_waiter_state(self):
        result = await self.read(0)
        reads = self.state[STATE_KEY]
        self.assertFalse(hasattr(reads, "aabb_last_wire"))
        self.assertFalse(hasattr(reads, "aabb_waiter"))
        for key in result.values:
            self.assertFalse(key.startswith("aabb_last_"))
        self.assertFalse(any("harvest" in key for key in result.diagnostics))

    async def test_mandatory_failure_clears_mppt_sample(self):
        await self._prime_through_rh()
        await self.read(3)
        self.assertIn("pv_voltage", (await self.read(4)).values)
        self.transport.responses["Q1"] = b"NAK\r"
        with self.assertRaises(Exception):
            await self.read(5)
        self.assertTrue(all(not sample.values for sample in self.state[STATE_KEY].samples))

    async def test_binding_change_drops_mppt_without_reuse(self):
        await self._prime_through_rh()
        await self.read(3)
        # Channel just killed: poison survives OptionalReads rebuild on rebind.
        health = mppt_health_for(self.state)
        health.mark_poisoned()
        self.transport.requests.clear()
        self.transport.aux_requests.clear()
        self.inverter = replace(self.inverter)
        result = await self.read(4)
        # New binding rebuilds optional state (no reused samples). Poison blocks
        # anti-starve force even though last_success_at is None on the new diag.
        self.assertEqual(self.transport.aux_requests, [])
        self.assertNotIn("pv_voltage", result.values)
        self.assertEqual(result.diagnostics["mppt_forced_anti_starve"], 0)
        self.assertIs(self.state[HEALTH_KEY], health)
        self.assertEqual(health.state, HEALTH_POISONED)

    async def test_poisoned_blocks_force_after_optional_reads_rebuild(self):
        """R4: poison survives transport rebuild; anti-starve must not force."""
        await self._prime_through_rh()
        health = mppt_health_for(self.state)
        health.mark_poisoned()
        # New transport object rebuilds OptionalReads (last_success_at None).
        responses = _responses() | {
            "RB": _rb(), "F": b"#115.0 105 48.00 60.0\r", "RH": _rh(accuracy=1),
        }
        self.transport = _Transport(
            responses, aux_responses={RUNTIME_QUERY_0200: runtime_frame().wire},
        )
        for sample in self.state[STATE_KEY].samples:
            sample.next_due = 0
        result = await self.read(3)
        self.assertEqual(self.transport.aux_requests, [])
        self.assertNotIn("pv_power", result.values)
        self.assertEqual(result.diagnostics["mppt_forced_anti_starve"], 0)
        self.assertEqual(self.state[HEALTH_KEY].state, HEALTH_POISONED)
        self.assertTrue(self.state[HEALTH_KEY].is_poisoned())

    async def test_successful_0200_after_poison_returns_healthy(self):
        """R5: checksum-valid 0200 clears poison; later stale collision may force."""
        import time

        await self._prime_through_rh()
        health = mppt_health_for(self.state)
        health.mark_poisoned()
        # Expire poison via monotonic deadline (not wall clock).
        health.poisoned_until = time.monotonic() - 1.0
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        mppt.next_due = 3
        mppt.clear()
        mppt.outcome = "not_checked"
        self.transport.aux_requests.clear()
        recovered = await self.read(3)
        self.assertEqual(recovered.values["pv_power"], 370)
        self.assertEqual(health.state, HEALTH_HEALTHY)
        self.assertFalse(health.is_poisoned())
        # Later stale RB+MPPT collision may force again.
        diag = self.state[STATE_KEY].mppt_diag
        diag.last_success_at = None
        diag.forced_anti_starve = 0
        for sample in self.state[STATE_KEY].samples:
            sample.next_due = 4
        mppt.clear()
        mppt.outcome = "not_checked"
        self.transport.requests.clear()
        self.transport.aux_requests.clear()
        forced = await self.read(4)
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertEqual(forced.diagnostics["mppt_forced_anti_starve"], 1)

    async def test_framing_latch_poisons_without_retry_even_if_disconnect_cleared(self):
        """R6: latch (not last_disconnect_reason) drives poison; no in-cycle retry."""
        from custom_components.eybond_local.models import CollectorInfo

        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        # Simulate run() having cleared last_disconnect_reason on reconnect
        # while the framing latch still holds the kill reason.
        self.transport.collector_info = CollectorInfo(
            collector_pn="I30000200000000001",
            last_disconnect_reason="",
            mppt_framing_failure_latch="binary_frame_ambiguous",
        )
        self.transport.aux_responses[RUNTIME_QUERY_0200] = ConnectionError(
            "collector_disconnected",
        )
        result = await self.read(3)
        self.assertNotIn("pv_power", result.values)
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertEqual(self.transport.collector_info.mppt_framing_failure_latch, "")
        health = self.state[HEALTH_KEY]
        self.assertEqual(health.state, HEALTH_POISONED)
        self.assertTrue(health.is_poisoned())
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        self.assertAlmostEqual(mppt.next_due, 3.0 + STRUCTURAL_BACKOFF, delta=1.0)
        self.assertEqual(
            result.diagnostics.get("mppt_fail_disconnect_reason"),
            "binary_frame_ambiguous",
        )
        self.assertEqual(unsupported_commands(self.state), ())

    async def test_timeout_with_framing_latch_poisons_without_retry(self):
        """TimeoutError must not take-clear a framing latch and then discard it."""
        from custom_components.eybond_local.models import CollectorInfo

        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        self.transport.collector_info = CollectorInfo(
            collector_pn="I30000200000000001",
            last_disconnect_reason="",
            mppt_framing_failure_latch="aabb_checksum_invalid",
        )
        self.transport.aux_responses[RUNTIME_QUERY_0200] = asyncio.TimeoutError()
        result = await self.read(3)
        self.assertNotIn("pv_power", result.values)
        # Latch is poison — no in-cycle second 0200.
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertEqual(self.transport.collector_info.mppt_framing_failure_latch, "")
        health = self.state[HEALTH_KEY]
        self.assertEqual(health.state, HEALTH_POISONED)
        self.assertTrue(health.is_poisoned())
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        self.assertAlmostEqual(mppt.next_due, 3.0 + STRUCTURAL_BACKOFF, delta=1.0)
        self.assertEqual(
            result.diagnostics.get("mppt_fail_disconnect_reason"),
            "aabb_checksum_invalid",
        )
        self.assertEqual(unsupported_commands(self.state), ())

    async def test_successful_0200_drains_latch_so_later_timeout_is_flaky(self):
        """Stale framing latch must not false-poison after a checksum-valid 0200."""
        from custom_components.eybond_local.models import CollectorInfo

        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        # Latch left from a prior framing kill; success must take-discard it.
        self.transport.collector_info = CollectorInfo(
            collector_pn="I30000200000000001",
            last_disconnect_reason="",
            mppt_framing_failure_latch="binary_frame_ambiguous",
        )
        self.transport.aux_responses[RUNTIME_QUERY_0200] = runtime_frame().wire
        ok = await self.read(3)
        self.assertEqual(ok.values["pv_power"], 370)
        self.assertEqual(self.transport.collector_info.mppt_framing_failure_latch, "")
        self.assertEqual(self.state[HEALTH_KEY].state, HEALTH_HEALTHY)
        self.assertFalse(self.state[HEALTH_KEY].is_poisoned())

        # Later flaky TimeoutError: one in-cycle retry, not poison from stale latch.
        self.transport.aux_requests.clear()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        mppt.next_due = 4
        mppt.clear()
        mppt.outcome = "not_checked"
        self.transport.aux_responses[RUNTIME_QUERY_0200] = [
            asyncio.TimeoutError(),
            runtime_frame().wire,
        ]
        recovered = await self.read(4)
        self.assertEqual(
            self.transport.aux_requests,
            [RUNTIME_QUERY_0200, RUNTIME_QUERY_0200],
        )
        self.assertEqual(recovered.values["pv_power"], 370)
        self.assertEqual(self.state[HEALTH_KEY].state, HEALTH_HEALTHY)
        self.assertFalse(self.state[HEALTH_KEY].is_poisoned())
        self.assertEqual(unsupported_commands(self.state), ())

    async def test_successful_0200_keeps_latch_set_during_read_and_poisons(self):
        """Follow-on framing kill after a good 0200 must not be take-cleared."""
        from custom_components.eybond_local.models import CollectorInfo

        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        # Snapshot empty (or stale); latch changes during the successful read.
        self.transport.collector_info = CollectorInfo(
            collector_pn="I30000200000000001",
            last_disconnect_reason="",
            mppt_framing_failure_latch="",
        )

        async def ok_then_follow_on_kill(payload, *, request_timeout):
            self.transport.aux_requests.append(payload)
            # Reader parses a buffered follow-on frame after accept returns.
            self.transport.collector_info.mppt_framing_failure_latch = (
                "binary_frame_ambiguous"
            )
            return runtime_frame().wire

        self.transport.async_send_auxiliary_read = ok_then_follow_on_kill
        result = await self.read(3)
        self.assertEqual(result.values["pv_power"], 370)
        self.assertIn("MPPT=ok", result.diagnostics["short_ascii_optional_status"])
        # Live kill latch must survive — next attempt poisons from it.
        self.assertEqual(
            self.transport.collector_info.mppt_framing_failure_latch,
            "binary_frame_ambiguous",
        )
        health = self.state[HEALTH_KEY]
        self.assertEqual(health.state, HEALTH_POISONED)
        self.assertTrue(health.is_poisoned())
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        self.assertAlmostEqual(mppt.next_due, 3.0 + STRUCTURAL_BACKOFF, delta=1.0)
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertEqual(unsupported_commands(self.state), ())

    async def test_retry_then_framing_kill_poisons_not_healthy(self):
        """Second in-cycle failure that is a framing kill must poison, not heal."""
        from custom_components.eybond_local.models import CollectorInfo

        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        self.transport.collector_info = CollectorInfo(
            collector_pn="I30000200000000001",
            last_disconnect_reason="",
            mppt_framing_failure_latch="",
        )
        responses = [
            asyncio.TimeoutError(),
            ConnectionError("collector_disconnected"),
        ]

        async def flaky_then_framing_kill(payload, *, request_timeout):
            self.transport.aux_requests.append(payload)
            result = responses.pop(0)
            if isinstance(result, ConnectionError):
                # Kill lands on the retry: latch set by the framed reader.
                self.transport.collector_info.mppt_framing_failure_latch = (
                    "binary_frame_ambiguous"
                )
            raise result

        self.transport.async_send_auxiliary_read = flaky_then_framing_kill
        result = await self.read(3)
        self.assertNotIn("pv_power", result.values)
        self.assertEqual(
            self.transport.aux_requests,
            [RUNTIME_QUERY_0200, RUNTIME_QUERY_0200],
        )
        health = self.state[HEALTH_KEY]
        self.assertEqual(health.state, HEALTH_POISONED)
        self.assertTrue(health.is_poisoned())
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        self.assertAlmostEqual(mppt.next_due, 3.0 + STRUCTURAL_BACKOFF, delta=1.0)
        self.assertLess(3.0 + 15.0, mppt.next_due)
        self.assertEqual(
            result.diagnostics.get("mppt_fail_disconnect_reason"),
            "binary_frame_ambiguous",
        )
        self.assertEqual(unsupported_commands(self.state), ())

    async def test_disconnect_during_mppt_does_not_wipe_q1(self):
        """MPPT fence must not raise from refresh_one / wipe Q1 extras."""
        await self._prime_through_rh()
        # Keep prior FC4 samples so we can assert they survive the MPPT miss.
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        self.transport.aux_responses[RUNTIME_QUERY_0200] = asyncio.TimeoutError()
        self.transport.connected = False
        result = await self.read(3)
        self.assertEqual(result.values["grid_voltage"], 230.0)
        self.assertNotIn("pv_power", result.values)
        self.assertIn("MPPT=timeout", result.diagnostics["short_ascii_optional_status"])
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        self.assertAlmostEqual(mppt.next_due, 3.0, delta=1.0)
        self.assertEqual(unsupported_commands(self.state), ())
        self.assertEqual(result.diagnostics.get("driver_unsupported_commands"), "")
        # One attempt only — disconnected skips the in-cycle retry.
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])

    async def test_mppt_connection_error_does_not_wipe_fc4_or_q1(self):
        """Aux ConnectionError (fence) soft-fails like TimeoutError — keep Q1/FC4."""
        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        # Timeout then fence on retry — both soft; prior FC4/Q1 must survive.
        self.transport.aux_responses[RUNTIME_QUERY_0200] = [
            asyncio.TimeoutError(),
            ConnectionError("collector_session_changed"),
        ]
        result = await self.read(3)
        self.assertEqual(result.values["grid_voltage"], 230.0)
        self.assertEqual(result.values["battery_soc"], 80)
        self.assertEqual(result.values["short_ascii_rated_voltage"], 115)
        self.assertNotIn("pv_power", result.values)
        self.assertIn("MPPT=timeout", result.diagnostics["short_ascii_optional_status"])
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        self.assertAlmostEqual(mppt.next_due, 3.0, delta=1.0)
        self.assertEqual(unsupported_commands(self.state), ())
        self.assertEqual(result.diagnostics.get("driver_unsupported_commands"), "")
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200, RUNTIME_QUERY_0200])
        # Direct fence while down: still soft, one attempt, no wipe.
        self.transport.aux_requests.clear()
        self.transport.aux_responses[RUNTIME_QUERY_0200] = ConnectionError(
            "collector_not_connected",
        )
        self.transport.connected = False
        fenced = await self.read(4)
        self.assertEqual(fenced.values["grid_voltage"], 230.0)
        self.assertEqual(fenced.values["battery_soc"], 80)
        self.assertEqual(fenced.values["short_ascii_rated_voltage"], 115)
        self.assertNotIn("pv_power", fenced.values)
        self.assertIn("MPPT=timeout", fenced.diagnostics["short_ascii_optional_status"])
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertEqual(unsupported_commands(self.state), ())

    async def test_mppt_timeout_retries_once_then_succeeds(self):
        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        self.transport.aux_responses[RUNTIME_QUERY_0200] = [
            asyncio.TimeoutError(),
            runtime_frame().wire,
        ]
        result = await self.read(3)
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200, RUNTIME_QUERY_0200])
        self.assertEqual(result.values["pv_power"], 370)
        self.assertIn("MPPT=ok", result.diagnostics["short_ascii_optional_status"])
        self.assertEqual(unsupported_commands(self.state), ())
        self.assertEqual(result.diagnostics.get("driver_unsupported_commands"), "")
        self.assertEqual(self.state[HEALTH_KEY].state, HEALTH_HEALTHY)

    async def test_mppt_double_timeout_due_immediately_without_penalty(self):
        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        self.transport.aux_responses[RUNTIME_QUERY_0200] = asyncio.TimeoutError()
        result = await self.read(3)
        self.assertNotIn("pv_power", result.values)
        self.assertIn("MPPT=timeout", result.diagnostics["short_ascii_optional_status"])
        # First failure + one in-cycle retry — both timeout.
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200, RUNTIME_QUERY_0200])
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        self.assertAlmostEqual(mppt.next_due, 3.0, delta=1.0)
        self.assertLess(mppt.next_due, 3.0 + 15.0)
        self.assertEqual(unsupported_commands(self.state), ())
        self.assertEqual(self.state[HEALTH_KEY].state, HEALTH_HEALTHY)
        # Next poll can succeed immediately (no +30 s backoff).
        self.transport.aux_requests.clear()
        self.transport.aux_responses[RUNTIME_QUERY_0200] = runtime_frame().wire
        recovered = await self.read(4)
        self.assertEqual(recovered.values["pv_power"], 370)
        self.assertIn("MPPT=ok", recovered.diagnostics["short_ascii_optional_status"])
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])

    async def test_structural_typeerror_backs_off_without_retry(self):
        """Missing aux facade: no in-cycle retry; next_due far in the future."""
        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        self.transport.aux_responses[RUNTIME_QUERY_0200] = TypeError(
            "unsupported_auxiliary_transport:_Transport",
        )
        result = await self.read(3)
        self.assertNotIn("pv_power", result.values)
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertEqual(result.diagnostics.get("mppt_fail_reason"), "structural")
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        self.assertAlmostEqual(mppt.next_due, 3.0 + STRUCTURAL_BACKOFF, delta=1.0)
        self.assertEqual(self.state[HEALTH_KEY].state, HEALTH_POISONED)
        self.assertTrue(self.state[HEALTH_KEY].is_poisoned())
        self.assertEqual(unsupported_commands(self.state), ())
        self.assertEqual(result.diagnostics.get("driver_unsupported_commands"), "")

    async def test_ambiguous_aux_disconnect_backs_off_without_retry(self):
        """MIXED/AABB ambiguity closes the session — do not next_due=now thrash."""
        from custom_components.eybond_local.models import CollectorInfo

        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        self.transport.collector_info = CollectorInfo(
            collector_pn="I30000200000000001",
            last_disconnect_reason="binary_frame_ambiguous",
            mppt_framing_failure_latch="binary_frame_ambiguous",
        )
        self.transport.aux_responses[RUNTIME_QUERY_0200] = ConnectionError(
            "collector_disconnected",
        )
        result = await self.read(3)
        self.assertNotIn("pv_power", result.values)
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertEqual(result.diagnostics.get("mppt_fail_reason"), "connection")
        self.assertEqual(
            result.diagnostics.get("mppt_fail_disconnect_reason"),
            "binary_frame_ambiguous",
        )
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        self.assertAlmostEqual(mppt.next_due, 3.0 + STRUCTURAL_BACKOFF, delta=1.0)
        self.assertEqual(self.state[HEALTH_KEY].state, HEALTH_POISONED)
        self.assertEqual(unsupported_commands(self.state), ())

    async def test_framing_poison_blocks_0200_after_optional_state_is_cleared(self):
        """A reconnect drops OptionalReads. The poison must still block 0200."""
        await self.test_ambiguous_aux_disconnect_backs_off_without_retry()
        health = self.state[HEALTH_KEY]
        sent = len(self.transport.aux_requests)
        self.state.clear()
        self.state[ADMIT_OPTION_KEY] = True
        self.state[HEALTH_KEY] = health
        result = await self.read(5)
        self.assertNotIn("pv_power", result.values)
        self.assertEqual(len(self.transport.aux_requests), sent)
        self.assertTrue(health.is_poisoned())

    async def test_mppt_timeouts_never_blacklist_as_unsupported(self):
        """Aux 0200 contention must not persist short_ascii:MPPT forever."""
        await self._prime_through_rh()
        # Hold FC4 samples fresh so the ≤1 optional/cycle slot stays on MPPT.
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        self.transport.aux_responses[RUNTIME_QUERY_0200] = asyncio.TimeoutError()
        for now in (3, 4, 5, 6, 7):
            result = await self.read(now)
            self.assertNotIn("pv_power", result.values)
            self.assertIn("MPPT=timeout", result.diagnostics["short_ascii_optional_status"])
        self.assertEqual(unsupported_commands(self.state), ())
        self.assertEqual(result.diagnostics.get("driver_unsupported_commands"), "")
        self.transport.aux_responses[RUNTIME_QUERY_0200] = runtime_frame().wire
        recovered = await self.read(8)
        self.assertEqual(recovered.values["pv_power"], 370)
        self.assertIn("MPPT=ok", recovered.diagnostics["short_ascii_optional_status"])


    async def test_prefer_fc4_when_mppt_also_due(self):
        await self._prime_through_rh()
        # Fresh within TTL → prefer FC4 (anti-starve idle).
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        mppt.sampled_at = 2.0
        mppt.values = {"pv_power": 370}
        mppt.outcome = "ok"
        for sample in self.state[STATE_KEY].samples:
            sample.next_due = 3
        self.transport.requests.clear()
        self.transport.aux_requests.clear()
        result = await self.read(3)
        self.assertIn(b"RB\x01\r", self.transport.requests)
        self.assertEqual(self.transport.aux_requests, [])
        self.assertIn("battery_soc", result.values)

    async def test_stale_rb_collision_takes_mppt(self):
        """First RB+MPPT collision while MPPT is stale solicits 0200."""
        await self._prime_through_rh()
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        mppt.clear()
        mppt.outcome = "not_checked"
        for sample in self.state[STATE_KEY].samples:
            sample.next_due = 3
        self.transport.requests.clear()
        self.transport.aux_requests.clear()
        result = await self.read(3)
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertNotIn(b"RB\x01\r", self.transport.requests)
        self.assertEqual(result.values["pv_power"], 370)

    async def test_at_facade_typeerror_backs_off_without_retry(self):
        await self._prime_through_rh()
        for sample in self.state[STATE_KEY].samples:
            if sample.command != "MPPT":
                sample.next_due = 10_000
        self.transport.aux_responses[RUNTIME_QUERY_0200] = TypeError(
            "unsupported_auxiliary_transport:SharedCollectorAtTransport",
        )
        mppt = next(s for s in self.state[STATE_KEY].samples if s.command == "MPPT")
        mppt.next_due = 0
        self.transport.aux_requests.clear()
        result = await self.read(3)
        self.assertNotIn("pv_power", result.values)
        self.assertIn("MPPT=invalid_response", result.diagnostics["short_ascii_optional_status"])
        # One wire attempt only — no in-cycle retry for structural TypeError.
        self.assertEqual(self.transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertAlmostEqual(mppt.next_due, 3.0 + 120.0, delta=1.0)


class MpptSupportCaptureTests(unittest.IsolatedAsyncioTestCase):
    async def test_capture_includes_correlated_0200_request_reply(self):
        driver = EybondShortAsciiDriver()
        transport = _Transport(
            _responses(),
            aux_responses={RUNTIME_QUERY_0200: runtime_frame().wire},
        )
        inverter = await driver.async_probe(transport, ProbeTarget(767, 255, 1))
        transport.aux_requests.clear()
        stock = await driver.async_capture_support_evidence(transport, inverter)
        self.assertEqual(transport.aux_requests, [])
        self.assertNotIn("0200", stock["responses_hex"])
        evidence = await driver.async_capture_support_evidence(
            transport,
            inverter,
            runtime_state={ADMIT_OPTION_KEY: True},
        )
        self.assertEqual(evidence["capture_kind"], "short_ascii_read_only")
        self.assertEqual(transport.aux_requests, [RUNTIME_QUERY_0200])
        self.assertEqual(evidence["responses_hex"]["0200_request"], RUNTIME_QUERY_0200.hex())
        self.assertEqual(evidence["responses_hex"]["0200"], runtime_frame().wire.hex())


if __name__ == "__main__":
    unittest.main()
