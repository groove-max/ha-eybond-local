"""Synthetic B5C3 register checks; these are not captures from the PL logger."""

import asyncio
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from custom_components.eybond_local.control_policy import can_expose_capability
from custom_components.eybond_local.drivers.capability_codec import (
    CapabilityPostWriteReadError, CapabilityPreWriteReadError,
)
from custom_components.eybond_local.drivers.modbus_catalog import ModbusCatalogDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.metadata.device_catalog_loader import load_device_catalog
from custom_components.eybond_local.metadata.explicit_selection import explicit_catalog_entry
from custom_components.eybond_local.metadata.register_schema_loader import load_register_schema
from custom_components.eybond_local.payload.modbus import ModbusError, ModbusSession, ModbusWriteResponseError
from custom_components.eybond_local.runtime.driver_detection import (
    DriverSweepNoMatch, async_detect_inverter, async_detect_inverter_candidates,
)


ENTRY = "gootu_b5c3"
ORIGINAL = {
    0x38: 0, 0x39: 0, 0x50: 2294, 0x51: 987, 0x52: 4996,
    0x80: 538, 0x96: 2145, 0x97: 123, 0x98: 264,
    0x221: 1, 0x222: 2,  # intentionally exercise the upper word
}
WORDS = ORIGINAL | {
    0x4102: 1, 0x4103: 2, 0x4104: 0,
    0x4120: 10, 0x4121: 60, 0x4122: 20, 0x412A: 0, 0x4130: 1, 0x414B: 60,
    0x41: 1, 0x88: 534, 0x89: 0xFFD6, 0x8A: 76, 0x8B: 220,
    0x8C: 552, 0x8D: 1000, 0x8E: 762,
    88: 2305, 89: 579, 90: 5001, 91: 1250, 92: 1335, 93: 193,
    129: 0xFF85, 132: 753, 133: 0xFD6A,
    439: 0, 440: 123, 445: 1, 446: 1, 447: 0, 448: 456,
    453: 2, 454: 2, 551: 3, 552: 3, 615: 0, 616: 789, 621: 4, 622: 4,
    # Other maps also use these addresses. They must not become fallbacks.
    83: 990, 94: 1024, 338: 83, 540: 2080,
}
FAST = [(3, 80, 3), (3, 128, 1), (3, 150, 3), (3, 545, 2), (3, 88, 6)]
ROTATING = [
    (3, 0x4102, 3),
    (3, 0x412A, 1), (3, 0x4130, 1), (3, 0x4120, 3), (3, 0x414B, 1),
    (3, 551, 2), (3, 439, 2), (3, 445, 4), (3, 453, 2),
    (3, 615, 2), (3, 621, 2), (3, 129, 1), (3, 132, 2),
    (3, 65, 1), (3, 136, 7),
]
BMS = {
    "bms_voltage": 53.4, "bms_current": -4.2, "bms_soc": 76, "bms_temperature": 22.0,
    "bms_cv_voltage": 55.2, "bms_rated_capacity": 100.0, "bms_remaining_capacity": 76.2,
}


PRIORITIES = {
    "b5c3_output_priority": (0x4102, ("GPB", "PGB", "PBG", "MKS")),
    "b5c3_charging_priority": (0x4104, ("PNG", "OPV", "PVF")),
}
SWITCHES = {"b5c3_power_saving": 0x412A, "b5c3_buzzer_muted": 0x4130}
SOC = {
    "b5c3_low_shutdown_soc": (0x4120, [*range(5, 11), *range(15, 51, 5)]),
    "b5c3_transfer_to_grid_soc": (0x4122, range(10, 91)),
    "b5c3_secondary_cutoff_soc": (0x414B, range(5, 91)),
}
SETTINGS = {
    "setting_output_priority": "PGB", "setting_charging_priority": "PNG",
    "setting_power_saving": "Off", "setting_buzzer_muted": "On",
    "setting_low_shutdown_soc": "10%", "setting_transfer_to_grid_soc": "20%",
    "setting_secondary_cutoff_soc": "60%",
}


class B5C3Tests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.driver = ModbusCatalogDriver()
        self.target = self.driver.probe_targets[0]

    def transport(self, words):
        return FixtureTransport(
            registers=words, command_responses=None, probe_target=self.target,
        )

    @staticmethod
    def requests(send):
        return [
            (frame[1], int.from_bytes(frame[2:4], "big"), int.from_bytes(frame[4:6], "big"))
            for call in send.await_args_list
            for frame in [call.args[0] if call.args else call.kwargs["payload"]]
        ]

    async def test_only_selected_identity_and_telemetry_reads(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY), patch.object(
            transport, "async_send_forward", wraps=transport.async_send_forward,
        ) as send:
            inverter = await self.driver.async_probe(transport, self.target)
            self.assertIsNotNone(inverter)
            self.assertEqual(self.requests(send), [(3, 0x38, 2), (3, 0x80, 1)])
            self.assertEqual(inverter.variant_key, ENTRY)
            self.assertTrue(inverter.details["catalog_detection"]["provisional_identity"])
            self.assertEqual({c.key for c in inverter.capabilities}, set(PRIORITIES) | set(SWITCHES) | set(SOC))
            send.reset_mock()
            result = await self.driver.async_read_values(transport, inverter)
            self.assertEqual(self.requests(send), FAST + ROTATING)
            self.assertEqual(result.values, {
                **SETTINGS,
                "grid_voltage": 229.4, "grid_current": 9.87, "grid_frequency": 49.96,
                "output_voltage": 230.5, "output_current": 5.79, "output_frequency": 50.01,
                "output_power": 1250, "output_apparent_power": 1335, "output_load_percent": 19.3,
                "battery_voltage": 53.8, "battery_current_signed": -12.3,
                "battery_soc_raw": 753, "battery_power_signed": -662,
                "bms_connection_status": "Normal", **BMS,
                "pv1_input_voltage": 214.5, "pv1_input_current": 1.23,
                "pv1_input_power_raw": 264,
                "pv1_input_power": 264, "load_energy_today": 655.38, "load_energy_total": 1966.11,
                "grid_feed_day": 1.23, "grid_feed_total": 655.37,
                "grid_import_day": 4.56, "grid_import_total": 1310.74,
                "pv_energy_today": 7.89, "pv_energy_total": 2621.48,
            })
            send.reset_mock()
            with self.assertRaisesRegex(ValueError, "unsupported_capability"):
                await self.driver.async_write_capability(
                    transport, inverter, "output_source_priority", 0,
                )
            send.assert_not_awaited()

    async def test_rotation_is_bounded_and_never_reuses_a_different_session(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        state = {}
        with patch.object(transport, "async_send_forward", wraps=transport.async_send_forward) as send:
            for page in ROTATING + ROTATING[:1]:
                send.reset_mock()
                result = await self.driver.async_read_values(transport, inverter, runtime_state=state)
                self.assertEqual(self.requests(send), FAST + [page])
                self.assertEqual(result.values["setting_output_priority"], "PGB")
            self.assertEqual(result.values["load_energy_total"], 1966.11)
            self.assertEqual(len(result.values), 33 + len(SETTINGS))
            fresh = await self.driver.async_read_values(transport, inverter, runtime_state={})
            self.assertFalse({"battery_soc_raw", "bms_connection_status", *BMS} & fresh.values.keys())

    async def test_unsupported_new_pages_do_not_hide_original_telemetry_or_probe_aliases(self):
        transport = self.transport(ORIGINAL | {338: 83, 540: 2080})
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        with patch.object(transport, "async_send_forward", wraps=transport.async_send_forward) as send:
            result = await self.driver.async_read_values(transport, inverter)
            self.assertEqual(self.requests(send), FAST + ROTATING[:-1])
        self.assertEqual(set(result.values), {
            "grid_voltage", "grid_current", "grid_frequency", "battery_voltage",
            "pv1_input_voltage", "pv1_input_current", "pv1_input_power", "pv1_input_power_raw",
            "load_energy_today",
        })

    async def test_pv_power_uses_only_the_current_reply_not_the_mixed_power_word(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        state = {}
        # Synthetic V/I pair for the owner's 403 W vs 801 W discrepancy.
        for voltage, current, raw, watts in (
            (2015, 200, 801, 403), (2015, 0, 398, 0), (0, 0, 398, 0),
            (2015, 200, 0xFFFF, 403), (2015, 0x7FFF, 801, None),
            (0xFFFF, 0, 801, None), (2015, 0xFFFE, 801, None),
        ):
            with self.subTest(voltage=voltage, current=current, raw=raw):
                transport._registers.update({150: voltage, 151: current, 152: raw})
                values = (await self.driver.async_read_values(transport, inverter, runtime_state=state)).values
                self.assertEqual(values["pv1_input_power"], watts)
                self.assertEqual(values["pv1_input_power_raw"], raw if raw != 0xFFFF else None)
        del transport._registers[151]
        values = (await self.driver.async_read_values(transport, inverter, runtime_state=state)).values
        self.assertNotIn("pv1_input_power", values)
        self.assertNotIn("pv1_input_power_raw", values)
        self.assertEqual(values["grid_voltage"], 229.4)

    async def test_bms_is_separate_from_inverter_and_rejects_out_of_range_words(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        for word in (0, 100, 101, 753, 0xFFFF):
            with self.subTest(soc=word):
                transport._registers.update({
                    136: 23767, 137: 0xFFFF, 138: word, 139: 0xFFF6,
                    140: 0x7FFF, 141: 0xFFFF, 142: 0,
                })
                values = (await self.driver.async_read_values(transport, inverter)).values
                self.assertEqual(values["bms_soc"], word if word <= 100 else None)
                self.assertEqual(values["bms_current"], -0.1)
                self.assertEqual(values["bms_remaining_capacity"], 0)
                self.assertEqual(values["battery_voltage"], 53.8)
                self.assertEqual(values["battery_soc_raw"], 753)
                self.assertNotIn("battery_percent", values)
                for key in ("bms_voltage", "bms_temperature", "bms_cv_voltage", "bms_rated_capacity"):
                    self.assertIsNone(values[key])

    async def test_missing_or_non_normal_link_skips_bms_and_invalidates_old_values(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        for code, label in (
            (0, "Searching"), (2, "Serial lock"), (3, "Remote lock"),
            (4, "Unknown (4)"), (65535, None), (None, None),
        ):
            with self.subTest(code=code):
                state = {}
                transport._registers[65] = 1
                for _ in ROTATING:
                    previous = await self.driver.async_read_values(transport, inverter, runtime_state=state)
                self.assertEqual(previous.values["bms_soc"], 76)
                if code is None:
                    del transport._registers[65]
                else:
                    transport._registers[65] = code
                for _ in ROTATING[:-1]:
                    current = await self.driver.async_read_values(transport, inverter, runtime_state=state)
                self.assertEqual(current.values.get("bms_connection_status"), label)
                self.assertFalse(BMS.keys() & current.values.keys())
                with patch.object(transport, "async_send_forward", wraps=transport.async_send_forward) as send:
                    after = await self.driver.async_read_values(transport, inverter, runtime_state=state)
                    self.assertEqual(self.requests(send), FAST)
                self.assertFalse(BMS.keys() & after.values.keys())
                self.assertEqual(after.values["load_energy_total"], 1966.11)

    async def test_cancelled_status_read_cannot_qualify_the_next_page(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        state = {}
        for _ in range(2 * len(ROTATING) - 2):
            await self.driver.async_read_values(transport, inverter, runtime_state=state)
        read = ModbusSession.read_registers

        async def cancel_status(session, start, count, **kwargs):
            if start == 65:
                raise asyncio.CancelledError
            return await read(session, start, count, **kwargs)

        with patch.object(ModbusSession, "read_registers", cancel_status), self.assertRaises(asyncio.CancelledError):
            await self.driver.async_read_values(transport, inverter, runtime_state=state)
        with patch.object(transport, "async_send_forward", wraps=transport.async_send_forward) as send:
            after = await self.driver.async_read_values(transport, inverter, runtime_state=state)
            self.assertEqual(self.requests(send), FAST)
        self.assertFalse({"bms_connection_status", *BMS} & after.values.keys())

    async def test_bms_page_failure_or_fill_clears_only_that_page_then_recovers(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        state = {}
        for fill in ("valid", 0, "valid", 65535, "valid", None, "valid"):
            with self.subTest(fill=fill):
                transport._registers.update(WORDS)
                if fill is None:
                    del transport._registers[138]
                elif fill != "valid":
                    transport._registers.update(dict.fromkeys(range(136, 143), fill))
                for _ in ROTATING:
                    read = await self.driver.async_read_values(transport, inverter, runtime_state=state)
                self.assertEqual(read.values["bms_connection_status"], "Normal")
                self.assertEqual(read.values["grid_import_day"], 4.56)
                self.assertEqual({k: read.values[k] for k in BMS if k in read.values},
                                 BMS if fill == "valid" else {})

    async def test_unavailable_and_zero_are_distinct_and_signed_currents_keep_polarity(self):
        transport = self.transport(WORDS | {
            81: 0xFFFF, 89: 0xFFFE, 91: 0xFFFF, 93: 0, 129: 0xFFFF,
            132: 0xFFFF, 133: 0x7FFF, 445: 0xFFFF, 446: 0xFFFF, 447: 0, 448: 0,
        })
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        values = (await self.driver.async_read_values(transport, inverter)).values
        for key in ("output_power", "battery_soc_raw", "battery_power_signed", "grid_feed_total"):
            self.assertIsNone(values[key])
        self.assertEqual(values["grid_current"], -0.01)
        self.assertEqual(values["output_current"], -0.02)
        self.assertEqual(values["battery_current_signed"], -0.1)
        self.assertEqual(values["output_load_percent"], 0)
        self.assertEqual(values["grid_import_day"], 0)

    def test_no_fgi_settings_or_inferred_terminal_soc(self):
        schema = load_register_schema("gootu_b5c3/base.json")
        entities = {item.key: item for item in schema.measurement_descriptions}
        self.assertEqual(sum(item.enabled_default for item in entities.values()), 21)
        self.assertEqual({k for k, item in entities.items() if not item.enabled_default}, {
            "battery_current_signed", "battery_soc_raw", "battery_power_signed",
            "pv1_input_power_raw", "bms_connection_status", *BMS,
        })
        self.assertIsNone(entities["battery_soc_raw"].unit)
        self.assertEqual(entities["bms_soc"].unit, "%")
        self.assertEqual(set(entities) | set(SETTINGS),
                         {s.key for specs in schema.spec_sets.values() for s in specs})
        self.assertFalse({"battery_current", "battery_soc", "battery_power", "grid_power"} & entities.keys())
        self.assertEqual([(b.function, b.start, b.count) for b in schema.blocks], FAST + ROTATING)
        surface = load_device_catalog().surfaces["gootu_b5c3_priorities"]
        self.assertFalse(surface.read_only)
        self.assertEqual(list(surface.support_capture.ranges), [(b.start, b.count) for b in schema.blocks])
        self.assertFalse(any(b.prime_controls for b in schema.blocks))

    async def test_all_settings_are_opt_in_and_write_only_the_requested_register(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        state = {}
        controls = {key: (register, dict(enumerate(choices)))
                    for key, (register, choices) in PRIORITIES.items()}
        controls.update({key: (register, {0: "Off", 1: "On"}) for key, register in SWITCHES.items()})
        for key, (register, percentages) in SOC.items():
            controls[key] = (register, {n: f"{n}%" for n in percentages} | {0xFFF1: "Disabled"})
        for key, (register, choices) in controls.items():
            cap = inverter.get_capability(key)
            self.assertEqual(cap.register, register)
            self.assertEqual(cap.value_kind, "bool" if key in SWITCHES else "enum")
            self.assertEqual(cap.enum_value_map, choices)
            self.assertTrue(cap.experimental and cap.requires_confirm)
            self.assertFalse(cap.tested or cap.enabled_default)
            for mode in ("read_only", "auto", "full"):
                self.assertEqual(
                    can_expose_capability(cap, control_mode=mode, detection_confidence="high"),
                    mode == "full",
                )
            self.assertFalse(cap.runtime_state({}).editable)
            self.assertFalse(cap.runtime_state({cap.value_key: "Unknown"}).editable)
            # Return from the final choice (Disabled for SOC thresholds) to
            # the original value and check an independent uncached reading.
            original = WORDS[register]
            for code, label in (*choices.items(), (original, choices[original])):
                before = dict(transport._registers)
                with self.subTest(key=key, label=label), patch.object(
                    transport, "async_send_forward", wraps=transport.async_send_forward,
                ) as send, patch("asyncio.sleep", new_callable=AsyncMock):
                    result = await self.driver.async_write_capability(
                        transport, inverter, key, bool(code) if key in SWITCHES else label, runtime_state=state,
                    )
                    self.assertEqual(self.requests(send), [(fc, register, 1) for fc in (3, 16, 3)])
                    self.assertEqual(transport._registers, before | {register: code})
                    self.assertEqual(result, label)
                read = await self.driver.async_read_values(transport, inverter, runtime_state=state)
                self.assertEqual(read.values[cap.value_key], label)
                self.assertTrue(cap.runtime_state(read.values).editable)
                fresh = await self.driver.async_read_values(transport, inverter)
                self.assertEqual(fresh.values[cap.value_key], label)
            self.assertEqual(transport._registers, WORDS)

    async def test_ambiguous_switch_words_and_unknown_thresholds_are_never_rewritten(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        for key, bad_codes in (
            ("b5c3_power_saving", (2, 0xFFF1, 0xFFFF)),
            ("b5c3_buzzer_muted", (2, 0x8001, 0xFFFF)),
            ("b5c3_low_shutdown_soc", (4, 11, 14, 16, 51, 0xFFFF)),
            ("b5c3_transfer_to_grid_soc", (9, 91, 100, 0xFFFF)),
            ("b5c3_secondary_cutoff_soc", (4, 91, 0xFFFF)),
        ):
            cap = inverter.get_capability(key)
            for bad in bad_codes:
                transport._registers.update(WORDS)
                state = {}
                for _ in ROTATING:
                    good = await self.driver.async_read_values(transport, inverter, runtime_state=state)
                self.assertTrue(cap.runtime_state(good.values).editable)
                transport._registers[cap.register] = bad
                with self.subTest(key=key, bad=bad), patch.object(
                    transport, "async_send_forward", wraps=transport.async_send_forward,
                ) as send:
                    with self.assertRaises(ValueError):
                        await self.driver.async_write_capability(transport, inverter, key, bad)
                    send.assert_not_awaited()
                    with self.assertRaises(CapabilityPreWriteReadError):
                        await self.driver.async_write_capability(
                            transport, inverter, key, True if key in SWITCHES else "15%", runtime_state=state,
                        )
                    self.assertEqual(self.requests(send), [(3, cap.register, 1)])
                    self.assertEqual(transport._registers[cap.register], bad)
                after = await self.driver.async_read_values(transport, inverter, runtime_state=state)
                self.assertNotIn(cap.value_key, after.values)
                fresh = await self.driver.async_read_values(transport, inverter)
                self.assertIsNone(fresh.values[cap.value_key])
                self.assertFalse(cap.runtime_state(fresh.values).editable)
                self.assertEqual(fresh.values["grid_voltage"], 229.4)

    async def test_new_pages_expire_independently_and_never_write_to_reverting_neighbors(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        state = {}
        for missing in (None, 0x412A, 0x4130, 0x4121, 0x414B, None):
            transport._registers.update(WORDS)
            if missing:
                del transport._registers[missing]
            for _ in ROTATING:
                read = await self.driver.async_read_values(transport, inverter, runtime_state=state)
            for cap in inverter.capabilities:
                self.assertNotIn(cap.register, (0x4121, 0x4124, 0x4142))
                lost = missing == cap.register or (missing == 0x4121 and cap.register in (0x4120, 0x4122))
                self.assertEqual(cap.runtime_state(read.values).editable, not lost)
                self.assertEqual(read.values.get(cap.value_key), None if lost else SETTINGS[cap.value_key])

    async def test_missing_page_or_unknown_code_cannot_reuse_a_cached_priority(self):
        for bad in (None, 4, 65535):
            transport = self.transport(WORDS)
            with explicit_catalog_entry(ENTRY):
                inverter = await self.driver.async_probe(transport, self.target)
            state = {}
            for _ in ROTATING:
                previous = await self.driver.async_read_values(transport, inverter, runtime_state=state)
            self.assertEqual(previous.values["setting_output_priority"], "PGB")
            if bad is None:
                del transport._registers[0x4102]
            else:
                transport._registers[0x4102] = bad
            after = await self.driver.async_read_values(transport, inverter, runtime_state=state)
            self.assertIsNone(after.values.get("setting_output_priority"))
            self.assertEqual(after.values.get("setting_charging_priority"), None if bad is None else "PNG")
            self.assertFalse(inverter.get_capability("b5c3_output_priority").runtime_state(after.values).editable)
            self.assertEqual(after.values["grid_voltage"], 229.4)

    async def test_no_fc16_on_invalid_request_missing_live_probe_or_unknown_current_word(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        key = "b5c3_charging_priority"
        with patch.object(transport, "async_send_forward", wraps=transport.async_send_forward) as send:
            for bad in (True, "PGB", 3, -1):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    await self.driver.async_write_capability(transport, inverter, key, bad)
            with patch.dict(inverter.details, clear=True), self.assertRaisesRegex(ValueError, "unverified"):
                await self.driver.async_write_capability(transport, inverter, key, "PVF")
            send.assert_not_awaited()
            for bad in (3, 65535, None):
                if bad is None:
                    del transport._registers[0x4104]
                else:
                    transport._registers[0x4104] = bad
                send.reset_mock()
                with self.assertRaises(CapabilityPreWriteReadError):
                    await self.driver.async_write_capability(transport, inverter, key, "OPV")
                self.assertEqual(self.requests(send), [(3, 0x4104, 1)])

    async def test_no_optimistic_cache_or_replay_after_rejection_lost_ack_or_failed_readback(self):
        transport = self.transport(WORDS)
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        for rejection, observed, error in (
            (ModbusError("exception_code:3"), None, ModbusError),
            (ConnectionError("collector_disconnected"), None, ModbusWriteResponseError),
            (ModbusError("request_timeout"), None, ModbusWriteResponseError),
            (None, TimeoutError(), CapabilityPostWriteReadError),
            (None, [1], RuntimeError),
        ):
            state = {}
            await self.driver.async_read_values(transport, inverter, runtime_state=state)
            session = SimpleNamespace(read_holding=AsyncMock(side_effect=[[1], observed]),
                                      write_holding=AsyncMock(side_effect=rejection))
            with self.subTest(error=error), patch.object(self.driver, "_session", return_value=session), \
                    patch("asyncio.sleep", new_callable=AsyncMock), self.assertRaises(error) as raised:
                await self.driver.async_write_capability(
                    transport, inverter, "b5c3_output_priority", "PBG", runtime_state=state,
                )
            if error is RuntimeError:
                self.assertIn("readback_mismatch", str(raised.exception))
            session.write_holding.assert_awaited_once_with(0x4102, [2])
            after = await self.driver.async_read_values(transport, inverter, runtime_state=state)
            self.assertNotIn("setting_output_priority", after.values)
            self.assertEqual(after.values["setting_charging_priority"], "PNG")

    async def test_wrong_family_or_absent_battery_does_not_start_polling(self):
        for change in ({0x39: 32}, {0x38: 1}, {0x80: 0}, {0x80: 0xFFFF}):
            with self.subTest(change=change), explicit_catalog_entry(ENTRY):
                transport = self.transport(WORDS | change)
                with patch.object(transport, "async_send_forward", wraps=transport.async_send_forward) as send:
                    self.assertIsNone(await self.driver.async_probe(transport, self.target))
                    self.assertLessEqual(set(self.requests(send)), {(3, 0x38, 2), (3, 0x80, 1)})

    async def test_other_selections_do_not_bind_or_probe_b5c3(self):
        for selection in ("", "xindun_094b"):
            with self.subTest(selection=selection), explicit_catalog_entry(selection):
                transport = self.transport(WORDS)
                with patch.object(transport, "async_send_forward", wraps=transport.async_send_forward) as send:
                    self.assertIsNone(await self.driver.async_probe(transport, self.target))
                    # Auto can still use the shared FGI identity action at 0x38;
                    # never confirm B5C3 via 0x80 or read its telemetry pages.
                    reads = self.requests(send)
                    self.assertNotIn((3, 0x80, 1), reads)
                    self.assertTrue(all(r[1] not in (0x50, 0x96, 0x221) for r in reads))

    async def test_runtime_detection_rechecks_manual_choice_without_cross_map_fallback(self):
        for detect in (async_detect_inverter, async_detect_inverter_candidates):
            for selection, voltage in ((ENTRY, 538), (ENTRY, 0), ("", 538)):
                link = self.transport(WORDS | {0x80: voltage})
                hint = self.driver.key if selection else "auto"
                with (
                    self.subTest(detect=detect.__name__, selection=selection, voltage=voltage),
                    explicit_catalog_entry(selection),
                    patch.object(link, "async_send_forward", wraps=link.async_send_forward) as send,
                ):
                    if selection and voltage:
                        match = await detect(link, driver_hint=hint)
                        candidates = match.candidates if detect is async_detect_inverter_candidates else (match,)
                        self.assertEqual([c.inverter.variant_key for c in candidates], [ENTRY])
                    else:
                        with self.assertRaises(DriverSweepNoMatch):
                            await detect(link, driver_hint=hint)
                    if selection:
                        self.assertEqual(self.requests(send), [(3, 0x38, 2), (3, 0x80, 1)])
                    else:
                        frames = [c.args[0] if c.args else c.kwargs["payload"] for c in send.await_args_list]
                        self.assertFalse(any(p[:6] == bytes.fromhex("010300800001") for p in frames))
