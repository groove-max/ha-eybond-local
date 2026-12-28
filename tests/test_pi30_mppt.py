"""Replay the #120 mixed PI30 / RTU readings without using a real identity."""

import asyncio
from dataclasses import replace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from test_pi30_driver import _FakeTransport

from custom_components.eybond_local.drivers import pi30_mppt
from custom_components.eybond_local.drivers.pi30 import Pi30Driver
from custom_components.eybond_local.link_models import EybondLinkRoute, RawSerialLinkRoute
from custom_components.eybond_local.metadata.register_schema_loader import load_register_schema
from custom_components.eybond_local.models import ProbeTarget
from custom_components.eybond_local.payload.modbus import crc16_modbus


TARGET = ProbeTarget(0x0102, 255, 0)
QPIRI = ("230.0 44.3 230.0 50.0 44.3 0200 0200 48.0 46.0 42.0 56.4 54.0 2 "
         "030 010 1 1 1 1 01 0 0 54.0 0 1 46.0 10 44.0")
QPIGS = ("240.9 49.9 229.8 49.9 2137 1931 023 429 53.00 007 048 0024 "
         "07.8 146.1 00.00 00000 00010110 00 00 01119 010")
FIRST = bytes.fromhex("05031195000ed09a")
SECOND = bytes.fromhex("050311d30002314a")
LIVE = bytes.fromhex("05031c03007c09f401ef055b0411022f0006000000fd08f4015909dc081a0020e6")
PV2 = bytes.fromhex("0503043d0a4b0624af")


def reply(body):
    return body + crc16_modbus(body).to_bytes(2, "little")


class MixedTransport(_FakeTransport):
    def __init__(self, **changes):
        commands = {
            "QPI": "PI30", "QID": "SYNTHETIC00120", "QMN": "VMII-NXPW5KW",
            "QVFW": "VERFW:00079.04", "QPIRI": QPIRI, "QPIGS": QPIGS, "QMOD": "L",
            "QFLAG": "EbkuvzlDajxygd",
            "QPIWS": "0" * 32, "QET": "NAK", "Q1": "NAK",
            **changes,
        }
        super().__init__({(0x0102, 255, k): v for k, v in commands.items() if v is not None})
        self.requests = []
        self.replies = {FIRST: LIVE, SECOND: PV2}

    async def async_send_payload(self, payload, *, route):
        if payload.startswith(b"Q"):
            return await super().async_send_payload(payload, route=route)
        assert route == EybondLinkRoute(devcode=1, collector_addr=255)
        self.requests.append(payload)
        response = self.replies[payload]
        if isinstance(response, BaseException):
            raise response
        if response is None:
            await asyncio.Future()
        return response


class DualMpptTests(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.driver = Pi30Driver()
        self.link = MixedTransport()
        self.inverter = await self.driver.async_probe(self.link, TARGET)
        self.state = {}

    async def read(self, now=10):
        return await self.driver.async_read_values(
            self.link, self.inverter, runtime_state=self.state, now_monotonic=now,
        )

    async def test_exact_binding_and_captured_pair(self):
        self.assertEqual(self.inverter.variant_key, "pi30_max")
        self.assertEqual(self.inverter.model_name, "VMII-NXPW5KW")
        self.assertEqual(self.inverter.profile_name, "pi30_ascii/models/pi30_max.json")
        self.assertEqual(self.inverter.register_schema_name, pi30_mppt.SCHEMA)
        await self.driver.async_read_onboarding_values(self.link, self.inverter)
        self.assertEqual(self.link.requests, [])
        result = await self.read()
        self.assertEqual(self.link.requests, [FIRST, SECOND])
        self.assertNotIn("QPIGS2", self.link.commands)
        self.assertEqual({k: result.values[k] for k in pi30_mppt.OUTPUT_KEYS}, {
            "pv1_input_voltage": 151.9, "pv1_input_power": 1115,
            "pv2_input_voltage": 262.1, "pv2_input_power": 1611,
            "pv_mppt_combined_power": 2726,
        })
        self.assertEqual(result.values["pv_input_power"], 1139.6)
        self.assertEqual(result.values["pv_charging_power"], 1119)
        self.assertEqual(result.values["battery_voltage"], 53.0)
        self.assertIn("FC03:4501+14, FC03:4563+2", result.diagnostics["pi30_poll_commands"])

    async def test_no_extra_reads_or_entities_on_other_pi30_bindings(self):
        for changes in (
            {"QVFW": None}, {"QVFW": "VERFW:00079.03"}, {"QMN": "OTHER"}, {"QFLAG": "EabDxy"},
            {"QPIRI": QPIRI.replace("0200", "6200")},
            {"QPIRI": QPIRI.replace("44.3", "26.9")},
            {"QPIRI": " ".join(QPIRI.split()[:25])},
        ):
            with self.subTest(changes=changes):
                link = MixedTransport(**changes)
                inverter = await self.driver.async_probe(link, TARGET)
                self.assertIsNotNone(inverter)
                await self.driver.async_read_values(link, inverter, runtime_state={})
                self.assertEqual(link.requests, [])
                schema = load_register_schema(inverter.register_schema_name)
                self.assertTrue(pi30_mppt.OUTPUT_KEYS.isdisjoint(
                    desc.key for desc in schema.measurement_descriptions
                ))

    async def test_no_unverified_route_or_persisted_only_identity(self):
        current = self.inverter
        self.inverter = replace(current, details={})
        await self.read()
        self.inverter = replace(current, probe_target=ProbeTarget(0x0994, 255, 0))
        self.link._responses[(0x0994, 255, "QPIGS")] = QPIGS
        await self.read()
        self.inverter = current
        self.link.select_payload_route = lambda route, payload_family: (
            RawSerialLinkRoute() if payload_family == "modbus_rtu" else route
        )
        await self.read()
        self.assertEqual(self.link.requests, [])

    async def test_second_timeout_expires_old_sum_then_retries_without_reprobe(self):
        await self.read()
        self.link.replies[SECOND] = None
        with patch.object(pi30_mppt, "_TIMEOUT", 0.01):
            partial = await self.read(20)
        self.assertEqual(self.link.requests, [FIRST, SECOND] * 2)
        self.assertEqual(partial.values["battery_voltage"], 53.0)
        self.assertEqual(partial.values["pv1_input_power"], 1115)
        self.assertTrue({"pv2_input_voltage", "pv2_input_power", "pv_mppt_combined_power"}
                        <= partial.removed_keys)
        self.assertIn("PV2=request_timeout", partial.diagnostics["pi30_poll_error_reasons"])
        self.link.replies[SECOND] = PV2
        skipped = await self.read(30)
        self.assertEqual(self.link.requests, [FIRST, SECOND] * 2)
        self.assertTrue(pi30_mppt.OUTPUT_KEYS <= skipped.removed_keys)
        self.assertEqual((await self.read(80)).values["pv_mppt_combined_power"], 2726)

    async def test_bad_first_block_stops_pair_and_missing_qpigs_skips_it(self):
        for bad in (TimeoutError(), LIVE[:-2] + b"\x00\x00", reply(b"\x04" + LIVE[1:-2]),
                    reply(LIVE[:3] + bytes(28)),
                    reply(LIVE[:5] + b"\xff\xff" + LIVE[7:-2])):
            self.state.clear()
            self.link.requests.clear()
            self.link.replies[FIRST] = bad
            result = await self.read()
            self.assertEqual(self.link.requests, [FIRST])
            self.assertTrue(pi30_mppt.OUTPUT_KEYS <= result.removed_keys)
            self.assertEqual(result.values["output_active_power"], 1931)
        self.state.clear()
        self.link._responses[(0x0102, 255, "QPIGS")] = "NAK"
        self.assertTrue(pi30_mppt.OUTPUT_KEYS <= (await self.read()).removed_keys)
        self.assertEqual(self.link.requests, [FIRST])

    async def test_night_zero_invalid_second_and_cancellation(self):
        self.link.replies[SECOND] = reply(bytes.fromhex("05030400000000"))
        self.assertEqual((await self.read()).values["pv_mppt_combined_power"], 1115)
        self.link.replies[SECOND] = reply(bytes.fromhex("050304ffffffff"))
        self.assertIn("pv_mppt_combined_power", (await self.read()).removed_keys)
        self.link.replies[SECOND] = asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.read(80)
