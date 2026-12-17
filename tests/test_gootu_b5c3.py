"""Synthetic B5C3 register checks; these are not captures from the PL logger."""

import unittest
from unittest.mock import patch

from custom_components.eybond_local.drivers.modbus_catalog import ModbusCatalogDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.metadata.explicit_selection import explicit_catalog_entry
from custom_components.eybond_local.runtime.driver_detection import (
    DriverSweepNoMatch, async_detect_inverter, async_detect_inverter_candidates,
)


ENTRY = "gootu_b5c3"
WORDS = {
    0x38: 0, 0x39: 0, 0x50: 2294, 0x51: 987, 0x52: 4996,
    0x80: 538, 0x96: 2145, 0x97: 123, 0x98: 264,
    0x221: 1, 0x222: 2,  # intentionally exercise the upper word
}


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
            self.assertEqual(self.requests(send), [
                (3, 0x50, 3), (3, 0x80, 1), (3, 0x96, 3), (3, 0x221, 2),
            ])
            self.assertEqual(result.values, {
                "grid_voltage": 229.4, "grid_frequency": 49.96, "battery_voltage": 53.8,
                "pv1_input_voltage": 214.5, "pv1_input_current": 1.23,
                "pv1_input_power": 264, "load_energy_today": 655.38,
            })
            send.reset_mock()
            with self.assertRaisesRegex(ValueError, "unsupported_capability"):
                await self.driver.async_write_capability(
                    transport, inverter, "output_source_priority", 0,
                )
            send.assert_not_awaited()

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
