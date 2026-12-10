"""Replay checks for the Xindun 094B read-only pack.

The fixture is one CRC-valid FC04 read of the 22-register live block
(0x3000-0x3015) from a Xindun LS-T behind its stock EyeBond Wi-Fi Plug II on
2026-12-06, at night with no mains connected. Field order and scaling come from
EyeBond's protocol XML for devcode 2379 (094B, vendor GDXTDY).

The map has no model, serial or protocol-version register, so the entry is
explicit-selection-only. These tests pin that boundary and the decoded values.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from custom_components.eybond_local.drivers.modbus_catalog import ModbusCatalogDriver  # noqa: E402
from custom_components.eybond_local.drivers.read_result import (  # noqa: E402
    DriverReadMode,
    DriverReadResult,
)
from custom_components.eybond_local.fixtures.transport import FixtureTransport  # noqa: E402
from custom_components.eybond_local.metadata.explicit_selection import (  # noqa: E402
    explicit_catalog_entry,
)
from custom_components.eybond_local.models import ProbeTarget  # noqa: E402
from custom_components.eybond_local.runtime.driver_detection import (  # noqa: E402
    DriverSweepNoMatch,
    async_detect_inverter,
)

FIXTURES = Path(__file__).parent / "fixtures"
LIVE = json.loads(
    (FIXTURES / "xindun_094b_live_20261206_registers.json").read_text(encoding="utf-8")
)

XINDUN_ENTRY = "xindun_094b"
LIVE_START = 0x3000
LIVE_COUNT = 22
WORKING_STATE = 0x300A
BATTERY_VOLTAGE = 0x3002


def _crc16_modbus(data: bytes) -> int:
    crc = 0xFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ 0xA001 if crc & 1 else crc >> 1
    return crc


def _input_registers(words: list[int] | None = None) -> dict[int, int]:
    words = LIVE["live"] if words is None else words
    return {LIVE["live_start"] + offset: word for offset, word in enumerate(words)}


def _target() -> ProbeTarget:
    return ModbusCatalogDriver().probe_targets[0]


def _transport(input_registers: dict[int, int]) -> FixtureTransport:
    return FixtureTransport(
        registers={},
        input_registers=input_registers,
        command_responses=None,
        probe_target=_target(),
    )


class XindunFixtureIntegrityTests(unittest.TestCase):
    def test_fixture_words_match_the_crc_valid_reply(self) -> None:
        reply = bytes.fromhex(LIVE["response_hex"])
        body, crc = reply[:-2], int.from_bytes(reply[-2:], "little")
        self.assertEqual(_crc16_modbus(body), crc)
        self.assertEqual(body[:3], bytes([1, 4, 2 * LIVE_COUNT]))
        words = [int.from_bytes(body[3 + 2 * i : 5 + 2 * i], "big") for i in range(LIVE_COUNT)]
        self.assertEqual(words, LIVE["live"])
        self.assertEqual(LIVE["live_start"], LIVE_START)

    def test_request_reads_exactly_the_live_block(self) -> None:
        request = bytes.fromhex(LIVE["request_hex"])
        self.assertEqual(_crc16_modbus(request[:-2]), int.from_bytes(request[-2:], "little"))
        self.assertEqual(request[:6], bytes([1, 4, 0x30, 0x00, 0x00, LIVE_COUNT]))


class XindunIdentityTests(unittest.IsolatedAsyncioTestCase):
    async def test_explicit_selection_binds_the_read_only_surface(self) -> None:
        driver = ModbusCatalogDriver()

        with explicit_catalog_entry(XINDUN_ENTRY):
            inverter = await driver.async_probe(_transport(_input_registers()), _target())

        assert inverter is not None
        self.assertEqual(inverter.variant_key, XINDUN_ENTRY)
        self.assertEqual(inverter.register_schema_name, "xindun_094b/base.json")
        detection = inverter.details["catalog_detection"]
        self.assertNotEqual(detection["resolution"], "exact")
        self.assertNotEqual(detection["confidence"], "high")
        self.assertIs(detection["provisional_identity"], True)

    async def test_auto_detection_never_binds_the_map(self) -> None:
        # A refused binding is insufficient: never put the manual-only page
        # on an unknown inverter's wire in the first place.
        for selection in ("", "lvyuan_ty_sic_6_5kbe_w1", XINDUN_ENTRY):
            transport = _transport(_input_registers())
            with self.subTest(selection=selection), explicit_catalog_entry(selection), patch.object(
                transport, "async_send_forward", wraps=transport.async_send_forward,
            ) as send:
                if selection == XINDUN_ENTRY:
                    await ModbusCatalogDriver().async_probe(transport, _target())
                else:
                    with self.assertRaises(DriverSweepNoMatch) as refused:
                        await async_detect_inverter(transport, driver_hint="auto")
                    # The fixture supplies data only for the excluded page.
                    self.assertTrue(refused.exception.silent)
                requests = [call.args[0] if call.args else call.kwargs["payload"]
                            for call in send.await_args_list]
                self.assertTrue(requests)
                page_reads = [r for r in requests if len(r) == 8 and r[1] == 4
                              and LIVE_START <= int.from_bytes(r[2:4], "big") < LIVE_START + LIVE_COUNT]
                self.assertEqual(page_reads, [bytes.fromhex(LIVE["request_hex"])]
                                 if selection == XINDUN_ENTRY else [])

    async def test_explicit_selection_of_another_entry_does_not_unlock_it(self) -> None:
        with explicit_catalog_entry("lvyuan_ty_sic_6_5kbe_w1"):
            with self.assertRaises(DriverSweepNoMatch):
                await async_detect_inverter(
                    _transport(_input_registers()),
                    driver_hint="auto",
                )

    async def test_undocumented_working_state_is_refused(self) -> None:
        registers = _input_registers()
        registers[WORKING_STATE] = 7
        driver = ModbusCatalogDriver()

        with explicit_catalog_entry(XINDUN_ENTRY):
            inverter = await driver.async_probe(_transport(registers), _target())

        self.assertIsNone(inverter)

    async def test_implausible_battery_voltage_is_refused(self) -> None:
        registers = _input_registers()
        registers[BATTERY_VOLTAGE] = 0
        driver = ModbusCatalogDriver()

        with explicit_catalog_entry(XINDUN_ENTRY):
            inverter = await driver.async_probe(_transport(registers), _target())

        self.assertIsNone(inverter)

    async def test_missing_live_block_is_refused(self) -> None:
        driver = ModbusCatalogDriver()

        with explicit_catalog_entry(XINDUN_ENTRY):
            inverter = await driver.async_probe(_transport({}), _target())

        self.assertIsNone(inverter)


class XindunTelemetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_live_block_decodes_with_vendor_scaling(self) -> None:
        driver = ModbusCatalogDriver()
        transport = _transport(_input_registers())

        with explicit_catalog_entry(XINDUN_ENTRY):
            inverter = await driver.async_probe(transport, _target())
        assert inverter is not None

        result = await driver.async_read_values(transport, inverter)
        self.assertIs(type(result), DriverReadResult)
        self.assertIs(result.mode, DriverReadMode.FULL)
        values = result.values

        # 0.1 V / 0.1 A / 0.1 Hz words.
        self.assertEqual(values["grid_voltage"], 1.0)
        self.assertEqual(values["output_voltage"], 110.1)
        self.assertEqual(values["battery_voltage"], 52.4)
        self.assertEqual(values["output_current"], 0.1)
        self.assertEqual(values["grid_frequency"], 0.0)
        self.assertEqual(values["pv1_input_voltage"], 1.9)
        self.assertEqual(values["pv1_input_current"], 0.2)
        self.assertEqual(values["pv2_input_voltage"], 0.0)
        self.assertEqual(values["pv2_input_current"], 0.0)

        # Unscaled words.
        self.assertEqual(values["load_percent"], 0)
        self.assertEqual(values["output_power"], 11)
        self.assertEqual(values["inverter_temperature"], 27)
        self.assertEqual(values["pv_generation_sum"], 347)
        self.assertEqual(values["inverter_operation_mode"], "Inverter")

    async def test_undocumented_words_are_not_exposed(self) -> None:
        driver = ModbusCatalogDriver()
        transport = _transport(_input_registers())

        with explicit_catalog_entry(XINDUN_ENTRY):
            inverter = await driver.async_probe(transport, _target())
        assert inverter is not None

        result = await driver.async_read_values(transport, inverter)
        exposed_raw = {
            key
            for key, value in result.values.items()
            if isinstance(value, int) and value in (2099, 1653, 521, 60, 39, 16)
        }
        # Charge duty, modulation, peak output voltage, MPPT battery voltage,
        # controller maximum charging current, peak arm current and the
        # unlabelled current have no qualified meaning in this pack.
        self.assertEqual(exposed_raw, set())


if __name__ == "__main__":
    unittest.main()
