"""Synthetic B5C3 register checks; these are not captures from the PL logger."""

import unittest
from unittest.mock import patch

from custom_components.eybond_local.drivers.modbus_catalog import ModbusCatalogDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.metadata.explicit_selection import explicit_catalog_entry
from custom_components.eybond_local.metadata.register_schema_loader import load_register_schema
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
    88: 2305, 89: 579, 90: 5001, 91: 1250, 92: 1335, 93: 193,
    129: 0xFF85, 132: 753, 133: 0xFD6A,
    439: 0, 440: 123, 445: 1, 446: 1, 447: 0, 448: 456,
    453: 2, 454: 2, 551: 3, 552: 3, 615: 0, 616: 789, 621: 4, 622: 4,
    # Other maps also use these addresses. They must not become fallbacks.
    83: 990, 94: 1024, 338: 83, 540: 2080,
}
FAST = [(3, 80, 3), (3, 128, 1), (3, 150, 3), (3, 545, 2), (3, 88, 6)]
ROTATING = [
    (3, 551, 2), (3, 439, 2), (3, 445, 4), (3, 453, 2),
    (3, 615, 2), (3, 621, 2), (3, 129, 1), (3, 132, 2),
]


class B5C3ReadOnlyTests(unittest.IsolatedAsyncioTestCase):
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
            self.assertFalse(inverter.capabilities)
            send.reset_mock()
            result = await self.driver.async_read_values(transport, inverter)
            self.assertEqual(self.requests(send), FAST + ROTATING)
            self.assertEqual(result.values, {
                "grid_voltage": 229.4, "grid_current": 9.87, "grid_frequency": 49.96,
                "output_voltage": 230.5, "output_current": 5.79, "output_frequency": 50.01,
                "output_power": 1250, "output_apparent_power": 1335, "output_load_percent": 19.3,
                "battery_voltage": 53.8, "battery_current_signed": -12.3,
                "battery_soc_raw": 753, "battery_power_signed": -662,
                "pv1_input_voltage": 214.5, "pv1_input_current": 1.23,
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
                self.assertEqual(result.values["load_energy_total"], 1966.11)
            self.assertEqual(len(result.values), 24)
            self.assertNotIn("battery_soc_raw", (
                await self.driver.async_read_values(transport, inverter, runtime_state={})
            ).values)

    async def test_unsupported_new_pages_do_not_hide_original_telemetry_or_probe_aliases(self):
        transport = self.transport(ORIGINAL | {338: 83, 540: 2080})
        with explicit_catalog_entry(ENTRY):
            inverter = await self.driver.async_probe(transport, self.target)
        with patch.object(transport, "async_send_forward", wraps=transport.async_send_forward) as send:
            result = await self.driver.async_read_values(transport, inverter)
            self.assertEqual(self.requests(send), FAST + ROTATING)
        self.assertEqual(set(result.values), {
            "grid_voltage", "grid_current", "grid_frequency", "battery_voltage",
            "pv1_input_voltage", "pv1_input_current", "pv1_input_power", "load_energy_today",
        })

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

    def test_shared_definitions_cannot_import_fgi_settings_or_create_percent_soc(self):
        schema = load_register_schema("gootu_b5c3/base.json")
        entities = {item.key: item for item in schema.measurement_descriptions}
        self.assertEqual(sum(item.enabled_default for item in entities.values()), 21)
        self.assertEqual({k for k, item in entities.items() if not item.enabled_default}, {
            "battery_current_signed", "battery_soc_raw", "battery_power_signed",
        })
        self.assertIsNone(entities["battery_soc_raw"].unit)
        self.assertEqual(set(entities), {s.key for specs in schema.spec_sets.values() for s in specs})
        self.assertFalse({"battery_current", "battery_soc", "battery_power", "grid_power"} & entities.keys())
        self.assertEqual([(b.function, b.start, b.count) for b in schema.blocks], FAST + ROTATING)
        self.assertFalse(any(b.prime_controls for b in schema.blocks))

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
