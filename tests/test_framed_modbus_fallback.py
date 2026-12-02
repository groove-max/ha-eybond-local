"""Request-bound unframed Modbus RTU fallback for _CollectorConnection."""

from __future__ import annotations

import asyncio
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "tests") not in sys.path:
    sys.path.insert(0, str(ROOT / "tests"))

from test_collector_auxiliary_session import _Writer, _wait
from custom_components.eybond_local.collector.protocol import (
    build_collector_request,
    decode_header,
)
from custom_components.eybond_local.collector.transport import connections as connections_mod
from custom_components.eybond_local.collector.transport.connections import _CollectorConnection
from custom_components.eybond_local.payload.modbus import (
    build_read_request,
    build_write_multiple_request,
    build_write_single_request,
    crc16_modbus,
)


def _crc(body: bytes) -> bytes:
    return body + crc16_modbus(body).to_bytes(2, "little")


def _eybond_frame(
    tid: int,
    *,
    fc: int = 4,
    devcode: int = 0x0001,
    address: int = 255,
    payload: bytes = b"",
    empty: bool = False,
) -> bytes:
    wire = build_collector_request(
        tid, payload, devcode=devcode, collector_addr=address, fcode=fc,
    )
    return wire[:4] + b"\x00\x00" + wire[6:8] if empty else wire


class FramedModbusFallbackTests(unittest.IsolatedAsyncioTestCase):
    def _task(self, coroutine):
        task = asyncio.create_task(coroutine)

        async def stop():
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        self.addAsyncCleanup(stop)
        return task

    async def _open(self, *, session_id: str = "s1", exchange_callback=None):
        connection = _CollectorConnection(heartbeat_interval=60, write_timeout=0.2)
        reader = asyncio.StreamReader()
        writer = _Writer(reader)
        run = self._task(
            connection.run(
                reader,
                writer,
                session_id=session_id,
                session_exchange_callback=exchange_callback,
            )
        )
        await _wait(lambda: connection._writer is writer and connection.connected)
        await _wait(lambda: any(decode_header(msg).fcode == 1 for msg in writer.writes))
        self.addAsyncCleanup(connection.disconnect)
        return connection, reader, writer, run

    async def _send_forward(
        self,
        connection: _CollectorConnection,
        writer: _Writer,
        payload: bytes,
        *,
        timeout: float = 1.0,
    ):
        before = len(writer.writes)
        task = self._task(
            connection.async_send_forward(
                payload,
                devcode=0x0001,
                collector_addr=255,
                request_timeout=timeout,
            )
        )
        await _wait(lambda: any(decode_header(msg).fcode == 4 for msg in writer.writes[before:]))
        request = next(msg for msg in writer.writes[before:] if decode_header(msg).fcode == 4)
        return task, decode_header(request).tid

    async def test_unframed_10_register_read_succeeds_and_keeps_session_healthy(self):
        exchanges: list[str] = []
        c, reader, writer, _ = await self._open(
            session_id="sess-10",
            exchange_callback=exchanges.append,
        )
        req1 = build_read_request(1, 100, 10)
        task1, _tid1 = await self._send_forward(c, writer, req1)

        rtu_10 = _crc(bytes.fromhex("0103140000000000") + bytes(15))
        self.assertEqual(len(rtu_10), 25)
        reader.feed_data(rtu_10)

        reply1 = await asyncio.wait_for(task1, 1.0)
        self.assertEqual(reply1, rtu_10)
        self.assertTrue(c.connected)
        self.assertFalse(writer.closed)
        self.assertIsNotNone(c._last_liveness_monotonic)
        self.assertIsNotNone(c.last_framed_exchange_monotonic)
        self.assertEqual(exchanges, ["sess-10"])

        # Follow up with a normal EyeBond FC4 read on the same socket.
        req2 = build_read_request(1, 186, 12)
        task2, tid2 = await self._send_forward(c, writer, req2)
        rtu_12 = _crc(bytes((1, 3, 24)) + bytes(24))
        reader.feed_data(_eybond_frame(tid2, payload=rtu_12))
        self.assertEqual(await asyncio.wait_for(task2, 1.0), rtu_12)
        self.assertTrue(c.connected)

    async def test_unframed_1_register_read_across_fragmentations(self):
        rtu_1 = _crc(bytes.fromhex("0103027a02"))
        self.assertEqual(len(rtu_1), 7)
        splits = [[rtu_1], [bytes([b]) for b in rtu_1]]
        splits += [[rtu_1[:i], rtu_1[i:]] for i in range(1, len(rtu_1))]

        for chunks in splits:
            with self.subTest(sizes=[len(ch) for ch in chunks]):
                c, reader, writer, _ = await self._open()
                task, _tid = await self._send_forward(c, writer, build_read_request(1, 171, 1))
                for chunk in chunks:
                    reader.feed_data(chunk)
                    await asyncio.sleep(0)
                self.assertEqual(await asyncio.wait_for(task, 1.0), rtu_1)
                self.assertTrue(c.connected)
                await c.disconnect()

    async def test_unframed_44_register_read_colliding_with_fc19_header(self):
        c, reader, writer, _ = await self._open()
        req = build_read_request(1, 201, 44)
        task, _tid = await self._send_forward(c, writer, req)

        # First 8 bytes parse as valid EyeBond header: tid=259, fc=19, payload=518.
        header_collision = bytes.fromhex("0103580002089813")
        rtu_44 = _crc(header_collision + bytes(88 + 3 - len(header_collision)))
        self.assertEqual(len(rtu_44), 93)
        reader.feed_data(rtu_44)

        self.assertEqual(await asyncio.wait_for(task, 1.0), rtu_44)
        self.assertTrue(c.connected)

    async def test_unframed_modbus_exception_reply_succeeds(self):
        c, reader, writer, _ = await self._open()
        task, _tid = await self._send_forward(c, writer, build_read_request(1, 100, 10))
        exc_reply = _crc(bytes((1, 0x83, 2)))
        self.assertEqual(len(exc_reply), 5)
        reader.feed_data(exc_reply)

        self.assertEqual(await asyncio.wait_for(task, 1.0), exc_reply)
        self.assertTrue(c.connected)

    async def test_unframed_fc06_and_fc16_write_replies_succeed(self):
        c, reader, writer, _ = await self._open()

        # FC06 exact echo
        req_fc06_exact = build_write_single_request(1, 300, 0x1234)
        t1, _ = await self._send_forward(c, writer, req_fc06_exact)
        reader.feed_data(req_fc06_exact)
        self.assertEqual(await asyncio.wait_for(t1, 1.0), req_fc06_exact)

        # FC06 status-value echo (strict_write_echo=False checks first 4 bytes)
        req_fc06_status = build_write_single_request(1, 301, 0x0001)
        status_reply = _crc(req_fc06_status[:4] + b"\x00\x00")
        t2, _ = await self._send_forward(c, writer, req_fc06_status)
        reader.feed_data(status_reply)
        self.assertEqual(await asyncio.wait_for(t2, 1.0), status_reply)

        # FC16 write multiple echo
        req_fc16 = build_write_multiple_request(1, 320, (10, 20))
        fc16_reply = _crc(req_fc16[:6])
        t3, _ = await self._send_forward(c, writer, req_fc16)
        reader.feed_data(fc16_reply)
        self.assertEqual(await asyncio.wait_for(t3, 1.0), fc16_reply)
        self.assertTrue(c.connected)

    async def test_colliding_eybond_tids_and_heartbeat_still_decode_as_eybond(self):
        cases = (
            (259, 0x0001, build_read_request(1, 100, 10), _crc(bytes((1, 3, 20)) + bytes(20))),
            (259, 0x0200, build_read_request(1, 100, 10), _crc(bytes((1, 3, 20)) + bytes(20))),
            (259, 0x0200, build_read_request(1, 171, 1), _crc(bytes.fromhex("0103027a02"))),
            (387, 0x0001, build_read_request(1, 100, 10), _crc(bytes((1, 0x83, 2)))),
            (262, 0x0001, build_write_single_request(1, 300, 1), build_write_single_request(1, 300, 1)),
            (272, 0x0001, build_write_multiple_request(1, 320, (1, 2)), _crc(build_write_multiple_request(1, 320, (1, 2))[:6])),
        )
        for tid_val, devcode, req_payload, reply_rtu in cases:
            with self.subTest(tid=tid_val, devcode=hex(devcode), req_len=len(req_payload)):
                c, reader, writer, _ = await self._open()
                c._tid._value = tid_val - 1
                task, tid = await self._send_forward(c, writer, req_payload)
                self.assertEqual(tid, tid_val)

                # Unrelated heartbeat with colliding tid/prefix first, then actual EyeBond FC4 reply
                hb = _eybond_frame(0x0103, fc=1, devcode=0x1400, payload=b"I20000000000000000")
                fc4 = _eybond_frame(tid, fc=4, devcode=devcode, payload=reply_rtu)
                reader.feed_data(hb + fc4)

                self.assertEqual(await asyncio.wait_for(task, 1.0), reply_rtu)
                self.assertTrue(c.connected)
                await c.disconnect()

    async def test_correlated_empty_fc4_with_tid_259_still_routes_to_empty_window(self):
        c, reader, writer, _ = await self._open()
        c._tid._value = 258
        req = build_read_request(1, 100, 10)
        task, tid = await self._send_forward(c, writer, req)
        self.assertEqual(tid, 259)

        # Send request with devcode=0x0001 -> empty reply must also match devcode=0x0001
        empty_wire = _eybond_frame(259, fc=4, devcode=0x0001, address=255, empty=True)
        reader.feed_data(empty_wire)
        with self.assertRaisesRegex(TimeoutError, "collector_empty_forward_response"):
            await asyncio.wait_for(task, 1.0)
        self.assertTrue(c.connected)

        # Next request with devcode=0x1400 and tid=259 also hits empty window
        c._tid._value = 258
        before = len(writer.writes)
        task2 = self._task(
            c.async_send_forward(req, devcode=0x1400, collector_addr=255, request_timeout=1.0)
        )
        await _wait(lambda: len(writer.writes) > before)
        reader.feed_data(_eybond_frame(259, fc=4, devcode=0x1400, address=255, empty=True))
        with self.assertRaisesRegex(TimeoutError, "collector_empty_forward_response"):
            await asyncio.wait_for(task2, 1.0)
        self.assertTrue(c.connected)

    async def test_bad_crc_unframed_rtu_fails_closed(self):
        c, reader, writer, run = await self._open()
        task, _tid = await self._send_forward(c, writer, build_read_request(1, 100, 10))

        bad_rtu = bytearray(_crc(bytes.fromhex("0103140000000000") + bytes(15)))
        bad_rtu[-1] ^= 0xFF
        reader.feed_data(bytes(bad_rtu))

        await asyncio.wait_for(run, 1.0)
        with self.assertRaises(ConnectionError):
            await task
        self.assertFalse(c.connected)
        self.assertEqual(c.collector_info.last_disconnect_reason, "collector_frame_length_invalid")

    async def test_unowned_or_late_unframed_rtu_fails_closed(self):
        # 1. No pending request
        c, reader, _writer, run = await self._open()
        rtu_10 = _crc(bytes.fromhex("0103140000000000") + bytes(15))
        reader.feed_data(rtu_10)
        await asyncio.wait_for(run, 1.0)
        self.assertFalse(c.connected)
        self.assertEqual(c.collector_info.last_disconnect_reason, "collector_frame_length_invalid")
        await c.disconnect()

        # 2. Arriving after cancelled FC4 request
        c2, reader2, writer2, run2 = await self._open()
        task2, _tid2 = await self._send_forward(c2, writer2, build_read_request(1, 100, 10))
        task2.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task2
        reader2.feed_data(rtu_10)
        await asyncio.wait_for(run2, 1.0)
        self.assertFalse(c2.connected)
        self.assertEqual(c2.collector_info.last_disconnect_reason, "collector_frame_length_invalid")

    async def test_truncated_unframed_rtu_prefix_times_out_and_closes(self):
        with patch.object(connections_mod, "_FRAMED_HEADER_COMPLETION_TIMEOUT", 0.03):
            c, reader, writer, run = await self._open()
            task, _tid = await self._send_forward(
                c, writer, build_read_request(1, 171, 1), timeout=1.0,
            )
            reader.feed_data(bytes.fromhex("010302"))
            await asyncio.wait_for(run, 1.0)
            with self.assertRaises(ConnectionError):
                await task
            self.assertFalse(c.connected)
            self.assertEqual(c.collector_info.last_disconnect_reason, "raw_modbus_frame_timeout")
