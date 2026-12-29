"""The FC1 heartbeat shares the request queue of _CollectorConnection.

Field trigger (debug capture of 2026-12-08 on a WFBLE.DTU.Bar, fw 8.50.18.3;
pcaps in #39 on an E500, fw 8.50.12.3): a collector that reads an FC1 together
with an FC4 request answers that request as bare Modbus RTU, without the
EyeBond envelope, and never answers the FC1. The heartbeat used to bypass
``_request_lock``: it could be written while a request was in flight, and a
request could be written right after it. At every reconnect the at-connect FC1
and the first request of the retry went out 5-18 ms apart, so one close turned
into an ``unavailable`` gap.
"""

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
    FC_FORWARD_TO_DEVICE,
    FC_HEARTBEAT,
    FC_QUERY_COLLECTOR,
    FC_SET_COLLECTOR,
    HEADER_SIZE,
    build_collector_request,
    decode_header,
)
from custom_components.eybond_local.collector.transport import connections as connections_mod
from custom_components.eybond_local.collector.transport.connections import _CollectorConnection
from custom_components.eybond_local.payload.modbus import (
    build_read_request,
    crc16_modbus,
    decode_read_request,
)


_DEVCODE = 0x0001
_COLLECTOR_ADDR = 255
# The first three reads of one poll cycle, and the single-register read of
# the #39 capture.
_STATUS_100_10 = build_read_request(1, 100, 10)
_LIVE_198_34 = build_read_request(1, 198, 34)
_REG_171_1 = build_read_request(1, 171, 1)
_HEARTBEAT_PAYLOAD = b"I30000200000000001" + b"\x00\x3c"


def _crc(body: bytes) -> bytes:
    return body + crc16_modbus(body).to_bytes(2, "little")


def _framed(
    tid: int,
    fcode: int,
    payload: bytes,
    *,
    devcode: int = _DEVCODE,
    devaddr: int = _COLLECTOR_ADDR,
) -> bytes:
    return build_collector_request(
        tid, payload, devcode=devcode, collector_addr=devaddr, fcode=fcode,
    )


def _rtu_reply(request: bytes) -> bytes:
    """The CRC-valid Modbus RTU answer to one read request."""

    read = decode_read_request(request)
    return _crc(bytes((read.slave_id, read.function_code, 2 * read.count)) + bytes(2 * read.count))


class _ArrivalWriter(_Writer):
    """Records when each frame reached the collector."""

    def __init__(self, reader):
        super().__init__(reader)
        self.arrivals: list[tuple[float, bytes]] = []

    def write(self, payload):
        self.arrivals.append((asyncio.get_running_loop().time(), payload))
        super().write(payload)


class _LoggerModel:
    """A collector with the field trigger, driven by arrival times.

    A heartbeat is answered ``heartbeat_latency`` after it arrived. A forward
    request that arrives before that answer is due has been read together with
    the heartbeat: it is answered as bare Modbus RTU and the heartbeat gets no
    answer.
    """

    def __init__(
        self, reader: asyncio.StreamReader, writer: _ArrivalWriter, *,
        heartbeat_latency: float = 0.02, forward_latency: float = 0.03,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._heartbeat_latency = heartbeat_latency
        self._forward_latency = forward_latency
        self._answered_until = float("-inf")
        self._heartbeat_reply = None
        self.bare_replies = 0
        self.framed_replies = 0
        self.heartbeats_answered = 0

    def _send(self, frame: bytes) -> None:
        self._reader.feed_data(frame)

    def _answer_heartbeat(self, tid: int) -> None:
        self.heartbeats_answered += 1
        self._send(_framed(tid, FC_HEARTBEAT, _HEARTBEAT_PAYLOAD))

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        index = 0
        while True:
            while len(self._writer.arrivals) <= index:
                await asyncio.sleep(0.001)
            arrived_at, frame = self._writer.arrivals[index]
            index += 1
            header = decode_header(frame)
            if header.fcode == FC_HEARTBEAT:
                self._answered_until = arrived_at + self._heartbeat_latency
                self._heartbeat_reply = loop.call_later(
                    self._heartbeat_latency, self._answer_heartbeat, header.tid,
                )
            elif header.fcode == FC_FORWARD_TO_DEVICE:
                rtu = _rtu_reply(frame[HEADER_SIZE:])
                if arrived_at < self._answered_until:
                    # Read together with the heartbeat that is still unanswered.
                    self._answered_until = float("-inf")
                    if self._heartbeat_reply is not None:
                        self._heartbeat_reply.cancel()
                        self._heartbeat_reply = None
                    self.bare_replies += 1
                    await asyncio.sleep(self._forward_latency)
                    self._send(rtu)
                else:
                    self.framed_replies += 1
                    await asyncio.sleep(self._forward_latency)
                    self._send(_framed(
                        header.tid, FC_FORWARD_TO_DEVICE, rtu,
                        devcode=header.devcode, devaddr=header.devaddr,
                    ))
            else:
                await asyncio.sleep(self._forward_latency)
                self._send(_framed(
                    header.tid, header.fcode, b"\x00" + frame[HEADER_SIZE:],
                    devcode=header.devcode, devaddr=header.devaddr,
                ))


class HeartbeatRequestSerializationTests(unittest.IsolatedAsyncioTestCase):
    def _task(self, coroutine):
        task = asyncio.create_task(coroutine)

        async def stop():
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        self.addAsyncCleanup(stop)
        return task

    async def _open(
        self, *, heartbeat_interval: float = 60.0,
        writer_cls=_Writer, initial_bytes: bytes = b"",
    ):
        connection = _CollectorConnection(
            heartbeat_interval=heartbeat_interval, write_timeout=0.5,
        )
        reader = asyncio.StreamReader()
        writer = writer_cls(reader)
        run = self._task(
            connection.run(reader, writer, initial_bytes=initial_bytes, session_id="s1")
        )
        await _wait(lambda: connection.connected)
        await _wait(lambda: len(writer.writes) == 1)
        self.addAsyncCleanup(connection.disconnect)
        return connection, reader, writer, run

    def _send_forward(self, connection: _CollectorConnection, payload: bytes):
        return self._task(
            connection.async_send_forward(
                payload,
                devcode=_DEVCODE,
                collector_addr=_COLLECTOR_ADDR,
                request_timeout=2.0,
            )
        )

    @staticmethod
    def _fcodes(writer: _Writer) -> list[int]:
        return [decode_header(msg).fcode for msg in writer.writes]

    @staticmethod
    def _answer_heartbeat(reader, writer: _Writer, index: int, *, tid=None) -> None:
        heartbeat = decode_header(writer.writes[index])
        reader.feed_data(_framed(
            heartbeat.tid if tid is None else tid, FC_HEARTBEAT, _HEARTBEAT_PAYLOAD,
        ))

    @staticmethod
    def _answer_forward(reader, frame: bytes) -> bytes:
        """Answer one written FC4 with its framed Modbus RTU reply."""

        header = decode_header(frame)
        reply = _rtu_reply(frame[HEADER_SIZE:])
        reader.feed_data(_framed(
            header.tid, FC_FORWARD_TO_DEVICE, reply,
            devcode=header.devcode, devaddr=header.devaddr,
        ))
        return reply

    async def test_at_connect_heartbeat_is_answered_before_the_first_request(self):
        c, reader, writer, _ = await self._open()
        heartbeat = decode_header(writer.writes[0])
        self.assertEqual((heartbeat.fcode, heartbeat.tid), (FC_HEARTBEAT, 1))

        # The 2026-12-08 capture: the first request of the retry used to
        # follow this FC1 by 5-18 ms and came back as bare RTU.
        request = self._send_forward(c, _STATUS_100_10)
        await asyncio.sleep(0.02)
        self.assertEqual(self._fcodes(writer), [FC_HEARTBEAT])

        self._answer_heartbeat(reader, writer, 0)
        await _wait(lambda: len(writer.writes) == 2)
        forward = decode_header(writer.writes[1])
        self.assertEqual((forward.fcode, forward.tid), (FC_FORWARD_TO_DEVICE, 2))
        reply = self._answer_forward(reader, writer.writes[1])
        self.assertEqual(await asyncio.wait_for(request, 1.0), reply)
        self.assertTrue(c.connected)
        self.assertTrue(c.collector_info.heartbeat_fresh)

    async def test_periodic_heartbeat_never_sits_next_to_a_forward_request(self):
        c, reader, writer, _ = await self._open()
        # A heartbeat of the collector's own, with its own TID, answers too.
        self._answer_heartbeat(reader, writer, 0, tid=0x8001)
        c.set_heartbeat_interval(0.03)

        # Capture 11:57:47 and 12:19:51: the FC1 used to be written 83 ms and
        # 486 ms after a request, while that request was in flight.
        request_a = self._send_forward(c, _STATUS_100_10)
        await _wait(lambda: len(writer.writes) == 2)
        await asyncio.sleep(0.1)  # three heartbeat intervals, request A unanswered
        self.assertEqual(self._fcodes(writer), [FC_HEARTBEAT, FC_FORWARD_TO_DEVICE])
        reply_a = self._answer_forward(reader, writer.writes[1])
        self.assertEqual(await asyncio.wait_for(request_a, 1.0), reply_a)

        # The FC1 that was due goes out only now, and nothing follows it
        # until it has been answered.
        await _wait(lambda: len(writer.writes) == 3)
        self.assertEqual(self._fcodes(writer)[2], FC_HEARTBEAT)
        request_b = self._send_forward(c, _LIVE_198_34)
        await asyncio.sleep(0.02)
        self.assertEqual(len(writer.writes), 3)
        self._answer_heartbeat(reader, writer, 2, tid=0x8002)
        await _wait(lambda: len(writer.writes) == 4)
        self.assertEqual(decode_header(writer.writes[3]).fcode, FC_FORWARD_TO_DEVICE)
        reply_b = self._answer_forward(reader, writer.writes[3])
        self.assertEqual(await asyncio.wait_for(request_b, 1.0), reply_b)
        self.assertTrue(c.connected)

    async def test_unanswered_heartbeat_holds_the_queue_only_for_the_bound(self):
        loop = asyncio.get_running_loop()
        with patch.object(connections_mod, "_HEARTBEAT_REPLY_TIMEOUT", 0.05):
            c, reader, writer, _ = await self._open()
            c.set_heartbeat_interval(0.03)
            started = loop.time()
            request = self._send_forward(c, _STATUS_100_10)
            await _wait(lambda: len(writer.writes) == 2)
            self.assertGreaterEqual(loop.time() - started, 0.04)
            reply = self._answer_forward(reader, writer.writes[1])
            self.assertEqual(await asyncio.wait_for(request, 1.0), reply)

            # One unanswered FC1 is no reason to stop asking.
            await _wait(lambda: self._fcodes(writer).count(FC_HEARTBEAT) >= 3)
            self.assertTrue(c.connected)
            self.assertFalse(c.collector_info.heartbeat_fresh)

    async def test_heartbeat_buffered_before_the_write_does_not_answer_it(self):
        early = _framed(0x8001, FC_HEARTBEAT, _HEARTBEAT_PAYLOAD)
        c, reader, writer, _ = await self._open(initial_bytes=early)
        request = self._send_forward(c, _STATUS_100_10)
        await _wait(lambda: c.collector_info.heartbeat_fresh)
        await asyncio.sleep(0.02)
        # That FC1 was sent before HA's own; it proves the collector is alive,
        # not that HA's FC1 has been read on its own.
        self.assertEqual(len(writer.writes), 1)
        self._answer_heartbeat(reader, writer, 0)
        await _wait(lambda: len(writer.writes) == 2)
        reply = self._answer_forward(reader, writer.writes[1])
        self.assertEqual(await asyncio.wait_for(request, 1.0), reply)

    async def test_fc1_before_blocked_writer_is_not_its_answer(self):
        c = _CollectorConnection(heartbeat_interval=60, write_timeout=0.5)
        reader = asyncio.StreamReader()
        writer = _Writer(reader)
        async with c._write_lock:
            self._task(c.run(reader, writer, session_id="s1"))
            self.addAsyncCleanup(c.disconnect)
            await _wait(lambda: c.connected and c._request_lock.locked())
            reader.feed_data(_framed(123, FC_HEARTBEAT, _HEARTBEAT_PAYLOAD))
            await _wait(lambda: c._last_heartbeat_monotonic is not None)
            forward = self._send_forward(c, _STATUS_100_10)
            self.assertEqual(writer.writes, [])
        await _wait(lambda: len(writer.writes) >= 1)
        await asyncio.sleep(0.02)
        self.assertEqual(self._fcodes(writer), [FC_HEARTBEAT])
        self._answer_heartbeat(reader, writer, 0)
        await _wait(lambda: len(writer.writes) == 2)
        expected = self._answer_forward(reader, writer.writes[1])
        self.assertEqual(await forward, expected)

    async def test_wifi_write_logs_metadata_only_on_both_servers(self):
        from custom_components.eybond_local.collector.server import EybondServer

        c, reader, writer, _ = await self._open()
        self._answer_heartbeat(reader, writer, 0)
        standalone = EybondServer(host="127.0.0.1", port=0, request_timeout=2, heartbeat_interval=60)
        standalone._writer = _Writer(asyncio.StreamReader())
        secret = b"synthetic-wifi-pass"
        payload = bytes([43]) + secret
        for connection, kwargs in ((c, {"request_timeout": 2.0}), (standalone, {})):
            with self.assertLogs("custom_components.eybond_local.collector", level="DEBUG") as logs:
                request = self._task(connection.async_send_collector(
                    fcode=FC_SET_COLLECTOR, payload=payload,
                    devcode=_DEVCODE, collector_addr=_COLLECTOR_ADDR, **kwargs,
                ))
                await _wait(lambda: any("TX collector" in line for line in logs.output))
                self.assertIn(secret, connection._writer.writes[-1])
                request.cancel()
                await asyncio.gather(request, return_exceptions=True)
            self.assertNotIn(secret.hex(), str(logs.output))
            self.assertNotIn(secret.decode(), str(logs.output))

    async def test_collector_queries_queue_behind_the_heartbeat_in_order(self):
        c, reader, writer, _ = await self._open()
        query = self._task(
            c.async_send_collector(
                fcode=FC_QUERY_COLLECTOR, payload=b"\x02",
                devcode=_DEVCODE, collector_addr=_COLLECTOR_ADDR,
                request_timeout=2.0,
            )
        )
        forward = self._send_forward(c, _STATUS_100_10)
        await asyncio.sleep(0.02)
        self.assertEqual(self._fcodes(writer), [FC_HEARTBEAT])

        self._answer_heartbeat(reader, writer, 0)
        await _wait(lambda: len(writer.writes) == 2)
        self.assertEqual(self._fcodes(writer)[1], FC_QUERY_COLLECTOR)
        reader.feed_data(_framed(
            decode_header(writer.writes[1]).tid, FC_QUERY_COLLECTOR,
            b"\x00\x02E50000200000009777",
        ))
        await asyncio.wait_for(query, 1.0)
        await _wait(lambda: len(writer.writes) == 3)
        reply = self._answer_forward(reader, writer.writes[2])
        self.assertEqual(await asyncio.wait_for(forward, 1.0), reply)

    async def test_logger_with_the_field_trigger_never_sees_a_request_next_to_a_heartbeat(self):
        c, reader, writer, _ = await self._open(
            heartbeat_interval=0.07, writer_cls=_ArrivalWriter,
        )
        model = _LoggerModel(reader, writer)
        self._task(model.run())
        requests = (_STATUS_100_10, _LIVE_198_34, _REG_171_1)

        # About 400 ms of polling, so several periodic heartbeats fall inside
        # it, plus the at-connect one.
        for payload in requests + requests + requests:
            self.assertEqual(
                await c.async_send_forward(
                    payload,
                    devcode=_DEVCODE,
                    collector_addr=_COLLECTOR_ADDR,
                    request_timeout=2.0,
                ),
                _rtu_reply(payload),
            )

        self.assertEqual(model.bare_replies, 0)
        self.assertEqual(model.framed_replies, 9)
        self.assertGreaterEqual(model.heartbeats_answered, 3)
        self.assertTrue(c.connected)
        self.assertEqual(c.collector_info.disconnect_count, 0)

    async def test_disconnect_releases_a_heartbeat_waiting_for_its_answer(self):
        c, reader, writer, _ = await self._open()
        request = self._send_forward(c, _STATUS_100_10)
        await asyncio.sleep(0.01)
        self.assertEqual(len(writer.writes), 1)

        await c.disconnect()
        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(request, 1.0)
        self.assertIsNone(c._heartbeat_task)
        self.assertIsNone(c._heartbeat_answer)
        self.assertFalse(c.connected)
