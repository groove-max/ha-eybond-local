"""First-match recovery on separate, owned AT streams. No device or network."""

from __future__ import annotations

import asyncio
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from test_raw_modbus_lifetime import _Writer, _reply
from test_smartess_local_driver import _registers_for_0925

from custom_components.eybond_local.collector.transport import (
    SharedCollectorAtTransport, _CollectorAtConnection,
)
from custom_components.eybond_local.connection.models import EybondConnectionSpec
from custom_components.eybond_local.drivers.smartess_local import SmartEssLocalDriver
from custom_components.eybond_local.drivers.smg import SmgModbusDriver
from custom_components.eybond_local.drivers.srne import SrneModbusDriver
from custom_components.eybond_local.payload.modbus import decode_read_request
from custom_components.eybond_local.runtime.hub import EybondHub


class _OwnedLink:
    @property
    def connected(self):
        return self.transport.connected


class AtDetectionRetryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.hub = EybondHub(connection=EybondConnectionSpec(
            server_ip="192.0.2.1", collector_ip="192.0.2.46", tcp_port=8899,
            udp_port=58899, discovery_interval=30, heartbeat_interval=60,
            request_timeout=5.0,
        ))
        self.link = _OwnedLink()
        self.raw_sent = asyncio.Event()
        self.hub._link_manager = self.link
        self.drivers = (SmgModbusDriver(), SrneModbusDriver(), SmartEssLocalDriver())
        self.enterContext(patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=self.drivers,
        ))
        # Scale the production 4 s signature / 5 s FC4 deadline down together.
        self.enterContext(patch.object(SmartEssLocalDriver, "signature_timeout", 0.03))

    async def _detect(self, generation, pn="synthetic-collector", *, answer=True, wire="at_text"):
        reader = asyncio.StreamReader()
        writer = _Writer()
        registers = _registers_for_0925()
        self.requests = []

        def respond(data):
            request = decode_read_request(data)
            if request is None:
                return  # This fixture never answers the FC4 envelope.
            self.requests.append(data[0])
            self.raw_sent.set()
            if answer and data[0] == 5:
                values = tuple(registers[i] for i in range(
                    request.address, request.address + request.count
                ))
                reader.feed_data(_reply(slave=5, values=values))

        writer.on_write = respond
        conn = _CollectorAtConnection(
            remote_ip_hint="192.0.2.46", write_timeout=0.5,
            raw_passthrough_bootstrap="none", raw_passthrough_frame_format="plain_line",
            raw_passthrough_min_interval_ms=0,
        )
        task = asyncio.create_task(conn.run(reader, writer))
        transport = SharedCollectorAtTransport(
            host="192.0.2.1", port=8899, request_timeout=0.06, collector_ip="192.0.2.46",
        )
        transport.set_negotiated_wire("at_text")
        self.link.transport = transport
        self.link.owned_session_generation = generation
        self.link.confirmed_wire_binding = SimpleNamespace(
            session_protocol=wire, collector_pn=pn,
        )
        try:
            self.assertTrue(await conn.wait_until_connected(0.5))
            with patch.object(transport, "_at_connection", return_value=conn):
                result = await self.hub._async_detect_driver()
                if result == "collector_disconnected":
                    self.assertTrue(writer.closed)
                    self.assertEqual(conn.collector_info.last_disconnect_reason,
                                     "raw_modbus_request_unresolved")
                return result
        finally:
            await conn.disconnect()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_short_mixed_signature_gets_full_probe_on_replacement(self):
        self.assertEqual(await self._detect(1), "collector_disconnected")
        self.assertEqual(self.requests, [1])
        self.assertIsNone(self.hub._inverter)
        self.assertEqual(await self._detect(2), "")
        self.assertEqual(set(self.requests), {5})
        self.assertEqual(self.hub._inverter.variant_key, "smartess_0925")
        self.assertIsNone(self.hub._first_match_retry)

    async def test_different_pn_or_non_advancing_generation_restarts_normally(self):
        for generation, pn in ((1, "a"), (2, "b"), (2, "b"), (1, "b"), (3, "")):
            with self.subTest(generation=generation, pn=pn):
                self.assertEqual(await self._detect(generation, pn), "collector_disconnected")
                self.assertEqual(self.requests, [1])

    async def test_silence_exhausts_queue_without_skipping_a_driver_or_looping(self):
        for generation, expected in enumerate((1, 5, 1), start=1):
            self.assertEqual(await self._detect(generation, answer=False), "collector_disconnected")
            self.assertEqual(self.requests, [expected])
            self.assertIsNone(self.hub._inverter)
        self.assertIsNone(self.hub._first_match_retry)

    async def test_read_timeout_inside_signature_retries_with_full_probe(self):
        with patch.object(SmartEssLocalDriver, "signature_timeout", 0.6):
            self.assertEqual(await self._detect(1, answer=False), "collector_disconnected")
            self.assertEqual(self.requests, [5])
        self.assertEqual(await self._detect(2), "")
        self.assertEqual(self.hub._inverter.variant_key, "smartess_0925")

    async def test_session_guard_race_preserves_only_pending_driver_keys(self):
        async def handover(generation):
            while self.link.connected:
                await asyncio.sleep(0.002)
            self.link.owned_session_generation = generation + 1

        self.link.async_wait_for_owned_session_change = handover
        self.assertIn(await self._detect(1), {"collector_session_changed", "collector_disconnected"})
        self.assertEqual(await self._detect(3), "")
        self.assertEqual(self.hub._inverter.variant_key, "smartess_0925")

    async def test_cancel_during_raw_read_never_schedules_a_continuation(self):
        task = asyncio.create_task(self._detect(1))
        await asyncio.wait_for(self.raw_sent.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertIsNone(self.hub._first_match_retry)

    async def test_no_rotation_for_other_wire_manual_map_or_full_scan(self):
        for attr, value in (
            ("_driver_hint", "modbus_smg"),
            ("_explicit_catalog_entry_key", "synthetic"),
            ("_driver_detection_strategy", "full_scan"),
            (None, None),
        ):
            with self.subTest(attr=attr):
                self.assertEqual(await self._detect(1), "collector_disconnected")
                self.assertIsNotNone(self.hub._first_match_retry)
                if attr:
                    with patch.object(self.hub, attr, value):
                        result = await self._detect(2)
                else:
                    result = await self._detect(2, wire="eybond_framed")
                self.assertEqual(result, "collector_disconnected")
                self.assertEqual(self.requests, [1])
                self.assertIsNone(self.hub._first_match_retry)
