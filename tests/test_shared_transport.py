from __future__ import annotations

import asyncio
import socket
import sys
import types
from time import monotonic
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from custom_components.eybond_local.collector.transport import (
    CollectorListenerBindError,
    SharedCollectorAtTransport,
    SharedEybondTransport,
    SharedProxyCaptureRoute,
    _BACKGROUND_TASKS,
    _LISTENERS,
    _CollectorAtConnection,
    _CollectorConnection,
    _PendingCollectorSocket,
    _SharedEybondListener,
    _collector_pn_from_initial_chunk,
    _parse_fc2_collector_pn,
)
from custom_components.eybond_local.collector.at import (
    CollectorAtQueryStatus,
    CollectorAtResponse,
)
from custom_components.eybond_local.collector.identity_probe import build_identity_probe_request
from custom_components.eybond_local.collector.protocol import (
    HEADER_SIZE,
    build_collector_request,
    build_heartbeat_request,
    decode_header,
    parse_heartbeat_pn,
)
from custom_components.eybond_local.connection.session_registry import (
    CallbackSessionRegistry,
)
from custom_components.eybond_local.link_models import AtMixedLinkRoute, EybondLinkRoute, RawSerialLinkRoute
from custom_components.eybond_local.models import CollectorInfo
from custom_components.eybond_local.payload.ascii_line import build_ascii_line_request
from custom_components.eybond_local.payload.modbus import (
    build_read_request,
    crc16_modbus,
)
from custom_components.eybond_local.payload.pi30 import build_request, crc16_xmodem
from custom_components.eybond_local.runtime.link import EybondRuntimeLinkManager


def _free_tcp_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


async def _claim_synthetic_pending_session(transport) -> None:
    """Model an explicit onboarding claim for one fixture-owned silent socket.

    These server-first transport tests own the synthetic client; they are not
    passive discovery tests. Preserve the exact-session API instead of granting
    application routing from IP alone. Negative unclaimed/NAT cases live in
    test_pending_route_identity and the real-HA onboarding lifecycle tests.
    """
    deadline = monotonic() + 1.0
    while monotonic() < deadline:
        listener = transport._listener
        pending = tuple(listener._pending_sockets.values()) if listener else ()
        if pending:
            assert len(pending) == 1, "fixture must own exactly one accepted session"
            session_id = pending[0].session_id
            assert session_id
            transport.set_claimed_session_provider(lambda: session_id)
            return
        await asyncio.sleep(.01)
    raise AssertionError("synthetic collector did not reach the pending listener")


class _FakeWriter:
    def __init__(self) -> None:
        self.closed = False
        self.buffer = bytearray()

    def is_closing(self) -> bool:
        return self.closed

    def write(self, data: bytes) -> None:
        self.buffer.extend(data)

    async def drain(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        self.closed = True

    def get_extra_info(self, name: str, default=None):
        if name == "peername":
            return ("203.0.113.10", 41000)
        return default


async def _wait_for_writer_buffer(writer: _FakeWriter, expected: bytes) -> None:
    deadline = monotonic() + 1.0
    while bytes(writer.buffer) != expected:
        if monotonic() >= deadline:
            break
        await asyncio.sleep(0.01)


class SharedTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_pending_identity_liveness_is_correlated_and_keeps_original_age(self):
        """#66: exact-socket probe evidence survives both fresh and parked handoff."""
        pn = "E50000200000000001"
        request = build_identity_probe_request("eybond_framed")
        self.assertIsNotNone(request)
        cases = (
            ("fresh", 1, 2, b"\x00\x02" + pn.encode(), 0, True),
            ("expired", 1, 2, b"\x00\x02" + pn.encode(), 180, False),
            ("wrong_tid", 2, 2, b"\x00\x02" + pn.encode(), 0, False),
            ("wrong_function", 1, 4, b"\x00\x02" + pn.encode(), 0, False),
            ("wrong_parameter", 1, 2, b"\x00\x05" + pn.encode(), 0, False),
            ("invalid_identity", 1, 2, b"\x00\x02!", 0, False),
        )
        for name, tid, function, payload, age, live in cases:
            with self.subTest(case=name):
                listener = _SharedEybondListener(host="127.0.0.1", port=0)
                reader, writer = asyncio.StreamReader(), _FakeWriter()
                frame = build_collector_request(
                    tid, payload, devcode=0x0102, collector_addr=255, fcode=function,
                )
                reader.feed_data(frame)
                pending = _PendingCollectorSocket(
                    remote_ip="127.0.0.1", reader=reader, writer=writer,
                    session_id=f"test-{name}",
                )
                observed_at = monotonic() - age
                with patch(
                    "custom_components.eybond_local.collector.transport.listener.monotonic",
                    return_value=observed_at,
                ):
                    await listener._exchange_identity_probe(pending, request, initial_read=True)
                self.assertEqual(bytes(writer.buffer), request.payload)
                if name in ("fresh", "expired"):
                    self.assertEqual(pending.identity_liveness_monotonic, observed_at)
                else:
                    self.assertIsNone(pending.identity_liveness_monotonic)
                pending.initial_bytes = frame
                connection = await listener.activate_pending_connection(
                    pending, collector_ip="127.0.0.1", collector_pn=pn,
                    heartbeat_interval=60, write_timeout=.5,
                )
                try:
                    self.assertEqual(await connection.wait_until_liveness(.02), live)
                    self.assertFalse(connection.collector_info.heartbeat_fresh)
                    self.assertEqual(
                        connection._last_liveness_monotonic,
                        pending.identity_liveness_monotonic,
                    )
                finally:
                    await connection.disconnect()

    async def test_new_socket_does_not_inherit_previous_connection_liveness(self):
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1", heartbeat_interval=60, write_timeout=.5,
        )
        connection._last_liveness_monotonic = monotonic()
        task = asyncio.create_task(connection.run(
            asyncio.StreamReader(), _FakeWriter(), session_id="replacement",
        ))
        try:
            self.assertTrue(await connection.wait_until_connected(.5))
            self.assertFalse(await connection.wait_until_liveness(.02))
            self.assertIsNone(connection._last_liveness_monotonic)
        finally:
            await connection.disconnect()
            try:
                await task
            except asyncio.CancelledError:
                pass

    def test_scanner_control_payload_is_not_a_heartbeat_identity(self) -> None:
        scanner_payload = b"\x13\x03\x13\x02+/,"
        frame = build_collector_request(
            1,
            scanner_payload,
            devcode=0,
            collector_addr=1,
            fcode=1,
        )

        self.assertEqual(parse_heartbeat_pn(scanner_payload), "")
        self.assertEqual(_collector_pn_from_initial_chunk(frame), ("", ""))

    def test_wire_identity_parsers_accept_real_short_and_full_pns(self) -> None:
        self.assertEqual(
            parse_heartbeat_pn(b"V001020SYN6234"),
            "V001020SYN6234",
        )
        self.assertEqual(
            _parse_fc2_collector_pn(b"\x00\x02V001020SYN62344022"),
            "V001020SYN62344022",
        )

    def test_fc2_identity_rejects_control_non_ascii_and_padded_text(self) -> None:
        for payload in (
            b"\x00\x02\x13\x03\x13\x02+/",
            b"\x00\x02E500002SYN84\xff199645",
            b"\x00\x02 E500002SYN84199645",
            b"\x00\x02E500002SYN84199645 ",
        ):
            with self.subTest(payload=payload):
                self.assertEqual(_parse_fc2_collector_pn(payload), "")

    def test_listener_refuses_non_wire_safe_identity_before_inventory_mutation(
        self,
    ) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(
            session_id="scanner-session",
            remote_ip="69.5.169.178",
            remote_port=41000,
        )

        listener._mark_session_identity(
            "scanner-session",
            "\x13\x03\x13\x02+/ ,",
            "framed_heartbeat",
        )

        entry = listener._session_inventory["scanner-session"]
        self.assertEqual(entry.collector_pn, "")
        self.assertEqual(entry.collector_identity_source, "")

    async def test_proxy_route_rejects_malformed_wire_before_route_lease(
        self,
    ) -> None:
        manager = EybondRuntimeLinkManager(
            server_ip="127.0.0.1",
            collector_ip="192.168.1.55",
            collector_pn="E50000200000000001",
            tcp_port=8899,
            udp_port=58899,
            discovery_target="192.168.1.255",
            discovery_interval=3,
            heartbeat_interval=60,
            collector_configured_session_protocol="eybond_framed",
            collector_identity_strategy="fc2_parameter_2",
        )
        common = {
            "collector_ip": "192.168.1.55",
            "collector_pn": "E50000200000000001",
            "expected_session_protocol": "at_text",
            "listen_port": 8899,
            "upstream_host": "dtu_ess.eybond.com",
            "upstream_port": 18899,
            "output_path": Path("/tmp/proxy-bridge-invalid.jsonl"),
        }

        for overrides in (
            {"proxy_wire_mode": "unknown"},
            {"expected_session_protocol": ""},
            {"expected_session_protocol": " AT_TEXT "},
            {"expected_session_protocol": object()},
        ):
            kwargs = {**common, **overrides}
            with self.assertRaises(ValueError):
                await manager.async_start_proxy_capture_route(
                    **kwargs,
                )
            self.assertIsNone(manager.route_lease)

    async def test_collector_connection_wait_until_heartbeat_requires_fresh_sample(self) -> None:
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        connection._writer = _OpenWriter()  # type: ignore[assignment]
        connection._last_heartbeat_monotonic = monotonic() - 999.0

        self.assertFalse(await connection.wait_until_heartbeat(0.02))
        self.assertFalse(connection.collector_info.heartbeat_fresh)

    async def test_collector_connection_wait_until_heartbeat_accepts_fresh_sample(self) -> None:
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connection._last_heartbeat_monotonic = monotonic()

        self.assertTrue(await connection.wait_until_heartbeat(0.02))
        self.assertTrue(connection.collector_info.heartbeat_fresh)
        self.assertIsNotNone(connection.collector_info.heartbeat_age_seconds)

    async def test_correlated_framed_response_proves_liveness_not_heartbeat(self) -> None:
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connection._writer = _FakeWriter()  # type: ignore[assignment]
        future = asyncio.get_running_loop().create_future()
        connection._pending[23] = future
        connection._pending_fcode[23] = 4
        reader = asyncio.StreamReader()
        reader.feed_data(
            build_collector_request(
                23,
                b"valid-inverter-response",
                devcode=2376,
                collector_addr=1,
                fcode=4,
            )
        )
        reader.feed_eof()

        await connection._read_loop(reader)

        self.assertEqual((await future)[1], b"valid-inverter-response")
        self.assertTrue(await connection.wait_until_liveness(0.02))
        self.assertFalse(await connection.wait_until_heartbeat(0.02))
        self.assertFalse(connection.collector_info.heartbeat_fresh)
        self.assertIsNone(connection.collector_info.heartbeat_age_seconds)

    async def test_unmatched_framed_response_does_not_prove_liveness(self) -> None:
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connection._writer = _FakeWriter()  # type: ignore[assignment]
        reader = asyncio.StreamReader()
        reader.feed_data(
            build_collector_request(
                24,
                b"unsolicited",
                devcode=2376,
                collector_addr=1,
                fcode=4,
            )
        )
        reader.feed_eof()

        await connection._read_loop(reader)

        self.assertFalse(await connection.wait_until_liveness(0.02))

    async def test_correlated_at_response_proves_framed_session_liveness(self) -> None:
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connection._writer = _FakeWriter()  # type: ignore[assignment]
        future = asyncio.get_running_loop().create_future()
        connection._pending_at_response = future
        connection._pending_at_command = "DTUPN"
        reader = asyncio.StreamReader()
        reader.feed_data(b"AT+DTUPN:E50000200000000001\r\n")
        reader.feed_eof()

        await connection._read_loop(reader)

        self.assertEqual((await future).value, "E50000200000000001")
        self.assertTrue(await connection.wait_until_liveness(0.02))
        self.assertFalse(connection.collector_info.heartbeat_fresh)

    async def test_crlf_at_response_between_framed_replies_preserves_boundaries(self) -> None:
        before = build_collector_request(20, b"before", devcode=1, collector_addr=1, fcode=4)
        after = build_collector_request(21, b"after", devcode=1, collector_addr=1, fcode=4)
        wire = before + b"\r\nAT+SYST:20261008000000\r\n" + after
        # Coalesced, split inside the ambiguous prefix, and byte-by-byte TCP.
        splits = [len(before) + offset for offset in range(1, 9)]
        deliveries = [[wire], *[[wire[:cut], wire[cut:]] for cut in splits],
                      [bytes([byte]) for byte in wire]]
        for auxiliary_enabled, chunks in (
            (enabled, chunks) for enabled in (False, True) for chunks in deliveries
        ):
            with self.subTest(auxiliary=auxiliary_enabled, chunks=len(chunks), first=len(chunks[0])):
                connection = _CollectorConnection(heartbeat_interval=60, write_timeout=.5)
                connection._auxiliary_session.enabled = auxiliary_enabled
                at_reply = asyncio.get_running_loop().create_future()
                connection._pending_at_response = at_reply
                connection._pending_at_command = "SYST"
                replies = {}
                for tid in (20, 21):
                    replies[tid] = asyncio.get_running_loop().create_future()
                    connection._pending[tid] = replies[tid]
                    connection._pending_fcode[tid] = 4
                reader = asyncio.StreamReader()
                task = asyncio.create_task(connection._read_loop(reader))
                try:
                    for chunk in chunks:
                        reader.feed_data(chunk)
                        await asyncio.sleep(0)
                    reader.feed_eof()
                    await asyncio.wait_for(task, 1)
                    self.assertTrue(at_reply.done(), connection.collector_info.last_disconnect_reason)
                    self.assertEqual(at_reply.result().command, "SYST")
                    self.assertEqual(at_reply.result().value, "20261008000000")
                    for tid, expected in ((20, b"before"), (21, b"after")):
                        self.assertTrue(replies[tid].done())
                        self.assertEqual(replies[tid].result()[1], expected)
                    self.assertEqual(connection.collector_info.last_disconnect_reason, "collector_eof")
                finally:
                    if not task.done():
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)

    async def test_crlf_like_binary_headers_and_payloads_are_not_stripped(self) -> None:
        # TID CR/LF is legal. The last case starts CR/LF/AT+ but its sixth
        # byte is binary FC4, not the first ASCII letter of an AT command.
        for devcode, address in ((1, 1), (0x4100, 1), (0x4154, 0x2B)):
            with self.subTest(devcode=devcode):
                connection = _CollectorConnection(heartbeat_interval=60, write_timeout=.5)
                reply = asyncio.get_running_loop().create_future()
                connection._pending[0x0D0A] = reply
                connection._pending_fcode[0x0D0A] = 4
                payload = b"\r\nAT+SYST:inside-binary-payload\r\n"
                wire = build_collector_request(
                    0x0D0A, payload, devcode=devcode, collector_addr=address, fcode=4,
                )
                reader = asyncio.StreamReader()
                reader.feed_data(wire)
                reader.feed_eof()
                await connection._read_loop(reader)
                self.assertTrue(reply.done())
                self.assertEqual(reply.result()[1], payload)

    async def test_crlf_at_prefix_has_bounded_header_wait_and_keeps_cancellation(self) -> None:
        for wire in (b"\r\nA", b"\r\nAT+"):
            connection = _CollectorConnection(heartbeat_interval=60, write_timeout=.5)
            reader = asyncio.StreamReader()
            reader.feed_data(wire)
            with patch(
                "custom_components.eybond_local.collector.transport.connections._FRAMED_HEADER_COMPLETION_TIMEOUT",
                .02,
            ):
                await asyncio.wait_for(connection._read_loop(reader), 1)
            self.assertEqual(connection.collector_info.last_disconnect_reason, "collector_frame_header_timeout")

        connection = _CollectorConnection(heartbeat_interval=60, write_timeout=.5)
        reader = asyncio.StreamReader()
        reader.feed_data(b"\r\nAT+")
        task = asyncio.create_task(connection._read_loop(reader))
        await asyncio.sleep(.01)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

    async def test_crlf_does_not_resynchronize_past_unrecognized_bytes(self) -> None:
        connection = _CollectorConnection(heartbeat_interval=60, write_timeout=.5)
        reader = asyncio.StreamReader()
        reader.feed_data(b"\r\nNOT-AT\r\nAT+FWVER:must-not-be-adopted\r\n")
        reader.feed_eof()
        await connection._read_loop(reader)
        self.assertTrue(connection.collector_info.last_disconnect_reason.startswith("collector_frame_"))
        self.assertNotEqual(connection.collector_info.smartess_collector_version, "must-not-be-adopted")

    async def test_eof_in_crlf_at_prefix_does_not_wait_or_adopt_metadata(self) -> None:
        for wire in (b"\r\nA", b"\r\nAT+"):
            connection = _CollectorConnection(heartbeat_interval=60, write_timeout=.5)
            reader = asyncio.StreamReader()
            reader.feed_data(wire)
            reader.feed_eof()
            await asyncio.wait_for(connection._read_loop(reader), .5)
            self.assertEqual(connection.collector_info.last_disconnect_reason, "collector_eof")

    async def test_delimiterless_at_response_preserves_following_framed_response(
        self,
    ) -> None:
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        at_future = asyncio.get_running_loop().create_future()
        framed_future = asyncio.get_running_loop().create_future()
        connection._pending_at_response = at_future
        connection._pending_at_command = "INTPARA"
        # A long-running connection can have a transaction id whose two bytes
        # are printable. The decoder must preserve the complete binary header,
        # not merely the first control byte it happens to encounter later.
        printable_tid = 0x4142
        connection._pending[printable_tid] = framed_future
        connection._pending_fcode[printable_tid] = 4
        reader = asyncio.StreamReader()
        reader.feed_data(
            b"AT+INTPARA:41,GRooVE"
            + build_collector_request(
                printable_tid,
                b"framed-after-delimiterless-at",
                devcode=2376,
                collector_addr=1,
                fcode=4,
            )
        )
        reader.feed_eof()

        await connection._read_loop(reader)

        self.assertEqual((await at_future).command, "INTPARA")
        self.assertEqual((await at_future).value, "41,GRooVE")
        self.assertEqual(
            (await framed_future)[1],
            b"framed-after-delimiterless-at",
        )
        self.assertTrue(await connection.wait_until_liveness(0.02))

    async def test_delimiterless_at_response_completes_after_idle_gap(self) -> None:
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        future = asyncio.get_running_loop().create_future()
        connection._pending_at_response = future
        connection._pending_at_command = "INTPARA"
        reader = asyncio.StreamReader()
        task = asyncio.create_task(connection._read_loop(reader))
        try:
            reader.feed_data(b"AT+INTPARA:41,GRooVE")
            response = await asyncio.wait_for(future, timeout=0.5)
            self.assertEqual(response.value, "41,GRooVE")
        finally:
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_at_transport_delimiterless_response_keeps_mixed_frame_aligned(
        self,
    ) -> None:
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        at_future = asyncio.get_running_loop().create_future()
        framed_future = asyncio.get_running_loop().create_future()
        connection._pending_response = at_future
        connection._pending_at_command = "INTPARA"
        connection._pending_framed_response[32] = framed_future
        connection._pending_framed_fcode[32] = 2
        reader = asyncio.StreamReader()
        reader.feed_data(
            b"AT+INTPARA:41,Home WiFi"
            + build_collector_request(
                32,
                b"\x00\x02E50000253745448949",
                devcode=2376,
                collector_addr=1,
                fcode=2,
            )
        )
        reader.feed_eof()

        await connection._read_loop(reader)

        self.assertEqual((await at_future).value, "41,Home WiFi")
        self.assertEqual(
            (await framed_future)[1],
            b"\x00\x02E50000253745448949",
        )

    async def test_actual_heartbeat_proves_both_heartbeat_and_liveness(self) -> None:
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        reader = asyncio.StreamReader()
        reader.feed_data(
            build_collector_request(
                25,
                b"E5000020000000",
                devcode=2376,
                collector_addr=1,
                fcode=1,
            )
        )
        reader.feed_eof()

        await connection._read_loop(reader)

        self.assertTrue(await connection.wait_until_heartbeat(0.02))
        self.assertTrue(await connection.wait_until_liveness(0.02))

    async def test_collector_connection_passively_reports_at_dtupn_identity(self) -> None:
        seen: list[tuple[str, str, str]] = []
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connection._session_id = "session-1"
        connection._session_identity_callback = lambda session_id, pn, source: seen.append(
            (session_id, pn, source)
        )
        reader = asyncio.StreamReader()
        reader.feed_data(b"AT+DTUPN:E5000020000000\r\n")
        reader.feed_eof()

        await connection._read_loop(reader)

        self.assertEqual(
            seen,
            [("session-1", "E5000020000000", "at_dtupn")],
        )

    async def test_collector_connection_passively_reports_heartbeat_identity(self) -> None:
        seen: list[tuple[str, str, str]] = []
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connection._session_id = "session-2"
        connection._session_identity_callback = lambda session_id, pn, source: seen.append(
            (session_id, pn, source)
        )
        reader = asyncio.StreamReader()
        reader.feed_data(
            build_collector_request(
                7,
                b"E5000020000000",
                devcode=2376,
                collector_addr=1,
                fcode=1,
            )
        )
        reader.feed_eof()

        await connection._read_loop(reader)

        self.assertEqual(
            seen,
            [("session-2", "E5000020000000", "framed_heartbeat")],
        )

    async def test_collector_connection_passively_reports_fc2_parameter_2_identity(self) -> None:
        seen: list[tuple[str, str, str]] = []
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connection._session_id = "session-3"
        connection._session_identity_callback = lambda session_id, pn, source: seen.append(
            (session_id, pn, source)
        )
        reader = asyncio.StreamReader()
        reader.feed_data(
            build_collector_request(
                8,
                b"\x00\x02E50000200000000001",
                devcode=2376,
                collector_addr=1,
                fcode=2,
            )
        )
        reader.feed_eof()

        await connection._read_loop(reader)

        self.assertEqual(
            seen,
            [("session-3", "E50000200000000001", "fc2_parameter_2")],
        )

    async def test_collector_connection_write_timeout_raises_connection_error(self) -> None:
        connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.01,
        )

        class _BlockingWriter:
            def __init__(self) -> None:
                self.frames: list[bytes] = []

            def is_closing(self) -> bool:
                return False

            def write(self, frame: bytes) -> None:
                self.frames.append(frame)

            async def drain(self) -> None:
                await asyncio.Future()

        connection._writer = _BlockingWriter()  # type: ignore[assignment]

        with self.assertRaisesRegex(ConnectionError, "collector_write_timeout"):
            await connection._async_write(b"abc")

    async def test_two_transports_share_one_listener(self) -> None:
        port = _free_tcp_port()
        first = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        second = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )

        await first.start()
        await second.start()

        reader = writer = None
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(
                build_collector_request(
                    1,
                    b"",
                    devcode=0x0994,
                    collector_addr=1,
                    fcode=4,
                )
            )
            await writer.drain()
            self.assertTrue(await first.wait_until_connected(1.0))
            self.assertTrue(await second.wait_until_connected(1.0))
            self.assertTrue(first.connected)
            self.assertTrue(second.connected)
            self.assertEqual(first.collector_info.remote_ip, "127.0.0.1")
            self.assertEqual(second.collector_info.remote_ip, "127.0.0.1")
        finally:
            if writer is not None:
                writer.close()
                await writer.wait_closed()
            await first.stop()
            await second.stop()

    async def test_specific_host_request_reuses_wildcard_listener(self) -> None:
        # The runtime binds its callback listener on 0.0.0.0; options-flow
        # helpers (collector Wi-Fi change, restart) historically request the
        # entry's server IP on the same port. The registry must hand back the
        # wildcard listener instead of binding the specific address — that bind
        # fails with EADDRINUSE while the wildcard socket holds the port
        # (the "collector_listener_bind_failed ... address in use" regression).
        port = _free_tcp_port()
        runtime_like = SharedEybondTransport(
            host="0.0.0.0",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        options_like = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )

        await runtime_like.start()
        try:
            # Must NOT raise CollectorListenerBindError: the wildcard listener
            # already serves this port.
            await options_like.start()
            self.assertIs(options_like._listener, runtime_like._listener)
            self.assertEqual(len(_LISTENERS), 1)
        finally:
            await options_like.stop()
            await runtime_like.stop()
        self.assertEqual(len(_LISTENERS), 0)

    async def test_listener_session_inventory_keeps_multiple_same_ip_pending_sessions(self) -> None:
        port = _free_tcp_port()
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )

        first_writer = None
        second_writer = None
        await transport.start()
        try:
            listener = transport._listener
            self.assertIsNotNone(listener)
            assert listener is not None

            _first_reader, first_writer = await asyncio.open_connection("127.0.0.1", port)
            await asyncio.sleep(0.05)
            _second_reader, second_writer = await asyncio.open_connection("127.0.0.1", port)
            await asyncio.sleep(0.05)

            diagnostics = listener.session_inventory_diagnostics()
            self.assertEqual(diagnostics["pending_session_count"], 2)
            self.assertEqual(diagnostics["recent_session_count"], 2)
            self.assertEqual(diagnostics["duplicate_peer_ip_count"], 1)
            self.assertEqual(diagnostics["duplicate_peer_ips"], ["127.0.0.1"])
            states = {
                item["state"]
                for item in diagnostics["sessions"]
                if isinstance(item, dict)
            }
            self.assertEqual(states, {"pending"})
        finally:
            for writer in (first_writer, second_writer):
                if writer is not None:
                    writer.close()
                    await writer.wait_closed()
            await transport.stop()

    async def test_transport_can_select_connected_session_by_collector_pn(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        first = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        first._writer = _OpenWriter()  # type: ignore[assignment]
        first._collector.remote_ip = "203.0.113.10"
        first._collector.collector_pn = "PN-ONE"

        second = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        second._writer = _OpenWriter()  # type: ignore[assignment]
        second._collector.remote_ip = "203.0.113.10"
        second._collector.collector_pn = "PN-TWO"

        listener._connections["203.0.113.10:first"] = first
        listener._connections["203.0.113.10:second"] = second
        listener._connections_by_pn["PN-ONE"] = first
        listener._connections_by_pn["PN-TWO"] = second

        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=listener._port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
            collector_pn="PN-TWO",
        )
        transport._listener = listener

        self.assertTrue(transport.connected)
        self.assertEqual(transport.collector_info.collector_pn, "PN-TWO")

    async def test_transport_prefers_collector_pn_over_same_nat_ip_index(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        first = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        first._writer = _OpenWriter()  # type: ignore[assignment]
        first._collector.remote_ip = "203.0.113.10"
        first._collector.collector_pn = "PN-ONE"

        second = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        second._writer = _OpenWriter()  # type: ignore[assignment]
        second._collector.remote_ip = "203.0.113.10"
        second._collector.collector_pn = "PN-TWO"

        listener._connections["203.0.113.10"] = first
        listener._connections["203.0.113.10:second"] = second
        listener._connections_by_pn["PN-ONE"] = first
        listener._connections_by_pn["PN-TWO"] = second

        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=listener._port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="203.0.113.10",
            collector_pn="PN-TWO",
        )
        transport._listener = listener

        self.assertTrue(transport.connected)
        self.assertEqual(transport.collector_info.collector_pn, "PN-TWO")

    async def test_at_transport_prefers_collector_pn_over_same_nat_ip_index(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        first = _CollectorAtConnection(remote_ip_hint="203.0.113.10", write_timeout=0.5)
        first._writer = _OpenWriter()  # type: ignore[assignment]
        first._collector.remote_ip = "203.0.113.10"
        first._collector.collector_pn = "PN-ONE"

        second = _CollectorAtConnection(remote_ip_hint="203.0.113.10", write_timeout=0.5)
        second._writer = _OpenWriter()  # type: ignore[assignment]
        second._collector.remote_ip = "203.0.113.10"
        second._collector.collector_pn = "PN-TWO"

        listener._at_connections["203.0.113.10"] = first
        listener._at_connections["203.0.113.10:second"] = second
        listener._at_connections_by_pn["PN-ONE"] = first
        listener._at_connections_by_pn["PN-TWO"] = second

        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=listener._port,
            request_timeout=1.0,
            collector_ip="203.0.113.10",
            collector_pn="PN-TWO",
            collector_session_protocol="at_text",
            collector_identity_strategy="at_dtupn",
        )
        transport._listener = listener

        self.assertTrue(transport.connected)
        self.assertEqual(transport.collector_info.collector_pn, "PN-TWO")

    async def test_transport_prefers_pn_session_over_configured_ip_placeholder(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        connection = _CollectorConnection(
            remote_ip_hint="192.168.1.6",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connection._writer = _OpenWriter()  # type: ignore[assignment]
        connection._collector.remote_ip = "192.168.1.6"
        connection._collector.collector_pn = "A1234567890123"
        listener._connections["192.168.1.6"] = connection
        listener._connections_by_pn["A1234567890123"] = connection

        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=listener._port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="192.168.2.209",
            collector_pn="A1234567890123",
        )
        transport._listener = listener

        self.assertTrue(transport.connected)
        self.assertEqual(transport.collector_info.remote_ip, "192.168.1.6")
        self.assertEqual(transport.collector_info.collector_pn, "A1234567890123")

    async def test_at_transport_prefers_pn_session_over_configured_ip_placeholder(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        connection = _CollectorAtConnection(
            remote_ip_hint="192.168.1.6",
            write_timeout=0.5,
        )
        connection._writer = _OpenWriter()  # type: ignore[assignment]
        connection._collector.remote_ip = "192.168.1.6"
        connection._collector.collector_pn = "A1234567890123"
        listener._at_connections["192.168.1.6"] = connection
        listener._at_connections_by_pn["A1234567890123"] = connection

        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=listener._port,
            request_timeout=1.0,
            collector_ip="192.168.2.209",
            collector_pn="A1234567890123",
            collector_session_protocol="at_text",
            collector_identity_strategy="at_dtupn",
        )
        transport._listener = listener

        self.assertTrue(transport.connected)
        self.assertEqual(transport.collector_info.remote_ip, "192.168.1.6")
        self.assertEqual(transport.collector_info.collector_pn, "A1234567890123")

    async def test_runtime_selection_does_not_pin_remote_ip_when_collector_pn_known(self) -> None:
        manager = EybondRuntimeLinkManager(
            server_ip="192.168.1.98",
            collector_ip="192.168.2.209",
            collector_pn="A1234567890123",
            tcp_port=8899,
            udp_port=58899,
            discovery_target="192.168.1.255",
            discovery_interval=3,
            heartbeat_interval=60,
            collector_configured_session_protocol="at_text",
            collector_identity_strategy="at_dtupn",
        )

        self.assertEqual(manager._selected_connected_remote_ip(), ("", False))

    async def test_listener_indexes_passive_identity_for_pn_routing(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        listener._session_payload_connections["session-1"] = connection

        listener._mark_session_identity("session-1", "E5000020000000", "framed_heartbeat")

        self.assertIs(
            listener.ensure_connection(
                "",
                heartbeat_interval=60.0,
                write_timeout=0.5,
                collector_pn="E5000020000000",
            ),
            connection,
        )

    async def test_heartbeat_does_not_downgrade_strong_identity_evidence(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(
            session_id="session-strong",
            remote_ip="203.0.113.10",
            remote_port=41000,
        )
        listener._pending_sockets["session-strong"] = _PendingCollectorSocket(
            session_id="session-strong",
            remote_ip="203.0.113.10",
            remote_port=41000,
            reader=asyncio.StreamReader(),
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )

        listener._mark_session_identity(
            "session-strong",
            "V001020SYN62344022",
            "at_dtupn",
        )
        listener._mark_session_identity(
            "session-strong",
            "V001020SYN6234",
            "framed_heartbeat",
        )

        session = listener.discovered_collector_sessions()[0]
        self.assertEqual(session["collector_pn"], "V001020SYN62344022")
        self.assertEqual(session["collector_identity_source"], "at_dtupn")

    async def test_release_collector_connections_drops_session_identity_indexes(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connection._writer = _FakeWriter()  # type: ignore[assignment]
        listener._connections["203.0.113.10"] = connection
        listener._connections_by_pn["PN-ONE"] = connection
        listener._session_payload_connections["session-one"] = connection

        await listener.release_collector_connections(
            "",
            "PN-ONE",
            close_payload=True,
        )

        self.assertNotIn("203.0.113.10", listener._connections)
        self.assertNotIn("PN-ONE", listener._connections_by_pn)
        self.assertNotIn("session-one", listener._session_payload_connections)

    async def test_release_collector_connections_closes_target_pn_on_shared_peer_ip(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_payload_owner("203.0.113.10")
        listener.register_payload_pn_owner("PN-TWO")

        removed_connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        removed_writer = _FakeWriter()
        removed_connection._writer = removed_writer  # type: ignore[assignment]
        remaining_connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        remaining_writer = _FakeWriter()
        remaining_connection._writer = remaining_writer  # type: ignore[assignment]
        listener._connections["203.0.113.10:one"] = removed_connection
        listener._connections["203.0.113.10:two"] = remaining_connection
        listener._connections_by_pn["PN-ONE"] = removed_connection
        listener._connections_by_pn["PN-TWO"] = remaining_connection
        listener._session_payload_connections["session-one"] = removed_connection
        listener._session_payload_connections["session-two"] = remaining_connection

        await listener.release_collector_connections(
            "203.0.113.10",
            "PN-ONE",
            close_payload=True,
            close_pending=True,
        )

        self.assertTrue(removed_writer.closed)
        self.assertFalse(remaining_writer.closed)
        self.assertNotIn("203.0.113.10:one", listener._connections)
        self.assertIn("203.0.113.10:two", listener._connections)
        self.assertNotIn("PN-ONE", listener._connections_by_pn)
        self.assertIn("PN-TWO", listener._connections_by_pn)
        self.assertNotIn("session-one", listener._session_payload_connections)
        self.assertIn("session-two", listener._session_payload_connections)

    async def test_release_preserves_only_the_exact_scan_session(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        stale = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        stale_writer = _FakeWriter()
        stale._writer = stale_writer  # type: ignore[assignment]
        observed = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        observed_writer = _FakeWriter()
        observed._writer = observed_writer  # type: ignore[assignment]
        # Both private peers are eligible aliases for the same public trigger
        # route.  The preservation decision must therefore come from session_id,
        # never from peer/route matching.
        listener._connections["192.168.1.1"] = stale
        listener._connections["192.168.1.2"] = observed
        listener._session_payload_connections["session-stale"] = stale
        listener._session_payload_connections["session-observed"] = observed

        await listener.release_collector_connections(
            "8.8.8.8",
            close_payload=True,
            preserve_session_id="session-observed",
        )

        self.assertTrue(stale_writer.closed)
        self.assertFalse(observed_writer.closed)
        self.assertNotIn("session-stale", listener._session_payload_connections)
        self.assertIs(
            listener._session_payload_connections["session-observed"], observed
        )

        await listener.release_collector_connections(
            "8.8.8.8",
            close_payload=True,
        )
        self.assertTrue(observed_writer.closed)
        self.assertNotIn("session-observed", listener._session_payload_connections)

    async def test_release_collector_connections_keeps_connection_when_pn_prefix_owner_remains(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_payload_pn_owner("E5000020000000")
        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        writer = _FakeWriter()
        connection._writer = writer  # type: ignore[assignment]
        listener._connections["203.0.113.10"] = connection
        listener._connections_by_pn["E50000200000009777"] = connection

        await listener.release_collector_connections(
            "",
            "E50000200000009777",
            close_payload=True,
        )

        self.assertFalse(writer.closed)
        self.assertIn("203.0.113.10", listener._connections)
        self.assertIn("E50000200000009777", listener._connections_by_pn)

    async def test_collector_pn_prefix_match_requires_long_stable_prefix(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())

        self.assertTrue(
            listener._collector_pn_matches(
                "V001020SYN",
                "V001020SYN62344022",
            )
        )
        self.assertTrue(
            listener._collector_pn_matches(
                "E5000020000000",
                "E50000200000009777",
            )
        )
        self.assertFalse(
            listener._collector_pn_matches(
                "PN",
                "PN-ONE",
            )
        )

    async def test_disconnected_connection_drops_all_listener_indexes(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        listener._connections["203.0.113.10"] = connection
        listener._connections["192.168.1.50"] = connection
        listener._connections_by_pn["E50000200000009777"] = connection
        listener._session_payload_connections["session-one"] = connection
        listener._remember_session(
            session_id="session-one",
            remote_ip="203.0.113.10",
            remote_port=41000,
        )
        listener._mark_session_state("session-one", "routed_framed")
        listener._mark_session_identity(
            "session-one",
            "E50000200000009777",
            "framed_heartbeat",
        )
        listener._last_connection_ip = "203.0.113.10"

        listener._drop_connection_indexes_for_connection(connection)

        self.assertNotIn("203.0.113.10", listener._connections)
        self.assertNotIn("192.168.1.50", listener._connections)
        self.assertNotIn("E50000200000009777", listener._connections_by_pn)
        self.assertNotIn("session-one", listener._session_payload_connections)
        self.assertEqual(listener._session_inventory["session-one"].state, "closed_disconnected")
        self.assertEqual(listener.discovered_collector_sessions(), ())
        self.assertEqual(listener._last_connection_ip, "")

    async def test_next_session_id_increments_once(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())

        self.assertEqual(
            listener._next_session_id(),
            f"listener-{listener._port}-1",
        )
        self.assertEqual(
            listener._next_session_id(),
            f"listener-{listener._port}-2",
        )

    async def test_release_at_connections_closes_target_pn_on_shared_peer_ip(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_at_owner("203.0.113.10")
        listener.register_at_pn_owner("PN-TWO")

        removed_connection = _CollectorAtConnection(
            remote_ip_hint="203.0.113.10",
            write_timeout=0.5,
        )
        removed_writer = _FakeWriter()
        removed_connection._writer = removed_writer  # type: ignore[assignment]
        remaining_connection = _CollectorAtConnection(
            remote_ip_hint="203.0.113.10",
            write_timeout=0.5,
        )
        remaining_writer = _FakeWriter()
        remaining_connection._writer = remaining_writer  # type: ignore[assignment]
        listener._at_connections["203.0.113.10:one"] = removed_connection
        listener._at_connections["203.0.113.10:two"] = remaining_connection
        listener._at_connections_by_pn["PN-ONE"] = removed_connection
        listener._at_connections_by_pn["PN-TWO"] = remaining_connection

        await listener.release_collector_connections(
            "203.0.113.10",
            "PN-ONE",
            close_at=True,
        )

        self.assertTrue(removed_writer.closed)
        self.assertFalse(remaining_writer.closed)
        self.assertNotIn("203.0.113.10:one", listener._at_connections)
        self.assertIn("203.0.113.10:two", listener._at_connections)
        self.assertNotIn("PN-ONE", listener._at_connections_by_pn)
        self.assertIn("PN-TWO", listener._at_connections_by_pn)

    async def test_listener_routes_initial_framed_identity_to_pn_owner(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(
            session_id="session-1",
            remote_ip="203.0.113.10",
            remote_port=41000,
        )
        reader = asyncio.StreamReader()
        reader.feed_data(
            build_collector_request(
                7,
                b"E5000020000000",
                devcode=2376,
                collector_addr=1,
                fcode=1,
            )
        )
        reader.feed_eof()
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="session-1",
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.remote_ip] = pending

        await listener._sniff_pending_socket(pending)

        diagnostics = listener.session_inventory_diagnostics()
        self.assertEqual(diagnostics["pending_session_count"], 0)
        self.assertEqual(diagnostics["sessions"][0]["collector_identity_source"], "framed_heartbeat")
        self.assertEqual(
            diagnostics["sessions"][0]["collector_identity_masked"],
            "E50********000",
        )
        self.assertNotIn("E5000020000000", listener._connections_by_pn)
        self.assertNotIn("session-1", listener._session_payload_connections)

    async def test_listener_active_probe_routes_silent_at_session_to_pn_owner(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_session_protocol_owner("at_text")
        listener.register_at_pn_owner("E5000020000000")
        listener._remember_session(
            session_id="session-1",
            remote_ip="203.0.113.10",
            remote_port=41000,
        )
        reader = asyncio.StreamReader()

        class _ProbeWriter(_FakeWriter):
            async def drain(self) -> None:
                reader.feed_data(b"AT+DTUPN:E5000020000000\r\n")
                reader.feed_eof()

        writer = _ProbeWriter()
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="session-1",
            reader=reader,
            writer=writer,  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.remote_ip] = pending

        await listener._sniff_pending_socket(pending)

        self.assertEqual(bytes(writer.buffer), b"AT+DTUPN?\r\n")
        diagnostics = listener.session_inventory_diagnostics()
        self.assertEqual(diagnostics["pending_session_count"], 0)
        self.assertEqual(diagnostics["sessions"][0]["collector_identity_source"], "at_dtupn")
        self.assertNotIn("E5000020000000", listener._at_connections_by_pn)
        self.assertNotIn("session-1", listener._session_at_connections)

    async def test_listener_active_probe_routes_silent_framed_session_to_pn_owner(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_session_protocol_owner("eybond_framed")
        listener.register_payload_pn_owner("E5000020000000")
        listener._remember_session(
            session_id="session-1",
            remote_ip="203.0.113.10",
            remote_port=41000,
        )
        reader = asyncio.StreamReader()

        class _ProbeWriter(_FakeWriter):
            async def drain(self) -> None:
                reader.feed_data(
                    build_collector_request(
                        1,
                        b"\x00\x02E5000020000000",
                        devcode=2376,
                        collector_addr=1,
                        fcode=2,
                    )
                )
                reader.feed_eof()

        writer = _ProbeWriter()
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="session-1",
            reader=reader,
            writer=writer,  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.remote_ip] = pending

        await listener._sniff_pending_socket(pending)

        written = bytes(writer.buffer)
        header = decode_header(written[:HEADER_SIZE])
        self.assertEqual(header.fcode, 2)
        self.assertEqual(written[HEADER_SIZE:header.total_len], b"\x02")
        diagnostics = listener.session_inventory_diagnostics()
        self.assertEqual(diagnostics["pending_session_count"], 0)
        self.assertEqual(diagnostics["sessions"][0]["collector_identity_source"], "fc2_parameter_2")
        self.assertNotIn("E5000020000000", listener._connections_by_pn)
        self.assertNotIn("session-1", listener._session_payload_connections)

    async def test_listener_does_not_active_probe_when_registered_protocols_are_mixed(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_session_protocol_owner("at_text")
        listener.register_session_protocol_owner("eybond_framed")
        listener._remember_session(
            session_id="session-1",
            remote_ip="203.0.113.10",
            remote_port=41000,
        )
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="session-1",
            reader=reader,
            writer=writer,  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.remote_ip] = pending

        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff
        await asyncio.sleep(0.4)

        # No active probe was sent (mixed protocols make one ambiguous), and
        # the identityless socket stays registered — parked under a watcher.
        self.assertEqual(bytes(writer.buffer), b"")
        self.assertIn(pending.remote_ip, listener._pending_sockets)
        self.assertEqual(
            listener.session_inventory_diagnostics()["sessions"][0]["state"],
            "parked_waiting_for_identity",
        )

        reader.feed_eof()
        await asyncio.wait_for(sniff, timeout=2.0)

    async def test_listener_routes_two_silent_at_collectors_from_same_peer_ip_by_pn(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_session_protocol_owner("at_text")
        listener.register_at_pn_owner("PN-ONE")
        listener.register_at_pn_owner("PN-TWO")

        async def _run_pending(session_id: str, pn: str, port: int) -> _FakeWriter:
            listener._remember_session(
                session_id=session_id,
                remote_ip="203.0.113.10",
                remote_port=port,
            )
            reader = asyncio.StreamReader()

            class _ProbeWriter(_FakeWriter):
                async def drain(self) -> None:
                    reader.feed_data(f"AT+DTUPN:{pn}\r\n".encode("ascii"))
                    reader.feed_eof()

            writer = _ProbeWriter()
            pending = _PendingCollectorSocket(
                remote_ip="203.0.113.10",
                remote_port=port,
                session_id=session_id,
                reader=reader,
                writer=writer,  # type: ignore[arg-type]
            )
            listener._pending_sockets[session_id] = pending
            await listener._sniff_pending_socket(pending)
            return writer

        first_writer = await _run_pending("session-1", "PN-ONE", 41001)
        second_writer = await _run_pending("session-2", "PN-TWO", 41002)

        self.assertEqual(bytes(first_writer.buffer), b"AT+DTUPN?\r\n")
        self.assertEqual(bytes(second_writer.buffer), b"AT+DTUPN?\r\n")
        self.assertNotIn("PN-ONE", listener._at_connections_by_pn)
        self.assertNotIn("PN-TWO", listener._at_connections_by_pn)
        self.assertFalse(listener._session_at_connections)
        diagnostics = listener.session_inventory_diagnostics()
        self.assertEqual(diagnostics["pending_session_count"], 0)
        self.assertEqual(diagnostics["recent_session_count"], 2)
        self.assertEqual(diagnostics["duplicate_peer_ip_count"], 1)

    async def test_listener_routes_many_simultaneous_at_collectors_from_same_peer_ip_by_pn(self) -> None:
        """Distinct strong PNs on one peer IP stay independent."""

        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_session_protocol_owner("at_text")
        pns = tuple(f"E50000200000{index:02d}" for index in range(8))
        for pn in pns:
            listener.register_at_pn_owner(pn)

        pendings: list[tuple[_PendingCollectorSocket, _FakeWriter]] = []
        for index, pn in enumerate(pns):
            session_id = f"session-{index}"
            listener._remember_session(
                session_id=session_id,
                remote_ip="203.0.113.10",
                remote_port=41000 + index,
            )
            listener._mark_session_identity(session_id, pn, "at_dtupn")
            reader = asyncio.StreamReader()

            class _ProbeWriter(_FakeWriter):
                def __init__(self, probe_reader: asyncio.StreamReader, probe_pn: str) -> None:
                    super().__init__()
                    self._probe_reader = probe_reader
                    self._probe_pn = probe_pn

                async def drain(self) -> None:
                    await asyncio.sleep(0)
                    self._probe_reader.feed_data(
                        f"AT+DTUPN:{self._probe_pn}\r\n".encode("ascii")
                    )
                    self._probe_reader.feed_eof()

            writer = _ProbeWriter(reader, pn)
            pending = _PendingCollectorSocket(
                remote_ip="203.0.113.10",
                remote_port=41000 + index,
                session_id=session_id,
                reader=reader,
                writer=writer,  # type: ignore[arg-type]
            )
            listener._pending_sockets[session_id] = pending
            pendings.append((pending, writer))

        await asyncio.gather(
            *(listener._sniff_pending_socket(pending) for pending, _writer in pendings)
        )

        self.assertTrue(
            all(bytes(writer.buffer) == b"AT+DTUPN?\r\n" for _pending, writer in pendings)
        )
        self.assertFalse(listener._at_connections_by_pn)
        self.assertFalse(listener._session_at_connections)
        diagnostics = listener.session_inventory_diagnostics()
        self.assertEqual(diagnostics["pending_session_count"], 0)
        self.assertEqual(diagnostics["recent_session_count"], len(pns))
        self.assertEqual(diagnostics["duplicate_peer_ip_count"], 1)
        for index in range(len(pns)):
            entry = listener._session_inventory[f"session-{index}"]
            self.assertNotEqual(entry.state, "closed_socket_storm")

    async def test_bind_failure_rolls_back_shared_listener_registry(self) -> None:
        port = 19099
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        key = ("127.0.0.1", port)

        with patch(
            "custom_components.eybond_local.collector.transport.listener.CollectorTcpAcceptor.start",
            new=AsyncMock(side_effect=OSError("could not bind on any address")),
        ):
            with self.assertRaises(CollectorListenerBindError):
                await transport.start()

        self.assertIsNone(transport._listener)
        self.assertNotIn(key, _LISTENERS)

    async def test_transport_stop_releases_listener_even_when_cancelled(self) -> None:
        port = _free_tcp_port()
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )

        await transport.start()
        listener = transport._listener
        self.assertIsNotNone(listener)
        assert listener is not None

        release_started = asyncio.Event()
        original_release = listener.release

        async def _slow_release() -> bool:
            release_started.set()
            await asyncio.sleep(0.01)
            return await original_release()

        key = ("127.0.0.1", port)
        try:
            with patch.object(listener, "release", new=_slow_release):
                stop_task = asyncio.create_task(transport.stop())
                await asyncio.wait_for(release_started.wait(), timeout=1.0)
                stop_task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await stop_task

            self.assertIsNone(listener._server)
            self.assertNotIn(key, _LISTENERS)
            self.assertIsNone(transport._listener)
        finally:
            leaked = _LISTENERS.get(key)
            if leaked is not None:
                await leaked.release()
                _LISTENERS.pop(key, None)

    async def test_transport_routes_by_collector_ip(self) -> None:
        port = _free_tcp_port()
        targeted = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.1",
        )
        other = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.2",
        )

        await targeted.start()
        await other.start()

        writer = None
        try:
            _, writer = await asyncio.open_connection("127.0.0.1", port)
            # This socket presents its own protocol, not an arbitrary byte or
            # the remembered address of a previous collector.
            writer.write(build_collector_request(
                1, b"E5000099990003", devcode=0x0994, collector_addr=1, fcode=1,
            ))
            await writer.drain()
            self.assertTrue(await targeted.wait_until_connected(1.0))
            self.assertFalse(await other.wait_until_connected(0.2))
            self.assertTrue(targeted.connected)
            self.assertFalse(other.connected)
        finally:
            if writer is not None:
                writer.close()
                await writer.wait_closed()
            await targeted.stop()
            await other.stop()

    async def test_targeted_transport_stop_closes_only_own_shared_connection(self) -> None:
        port = _free_tcp_port()
        removed = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.1",
        )
        remaining = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.2",
        )

        await removed.start()
        await remaining.start()
        listener = removed._listener
        self.assertIsNotNone(listener)
        assert listener is not None

        removed_connection = _CollectorConnection(
            remote_ip_hint="127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        removed_writer = _FakeWriter()
        removed_connection._writer = removed_writer  # type: ignore[assignment]
        remaining_connection = _CollectorConnection(
            remote_ip_hint="127.0.0.2",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        remaining_writer = _FakeWriter()
        remaining_connection._writer = remaining_writer  # type: ignore[assignment]
        listener._connections["127.0.0.1"] = removed_connection
        listener._connections["127.0.0.2"] = remaining_connection

        try:
            await removed.stop()

            self.assertTrue(removed_writer.closed)
            self.assertFalse(remaining_writer.closed)
            self.assertNotIn("127.0.0.1", listener._connections)
            self.assertIn("127.0.0.2", listener._connections)
            self.assertIn(("127.0.0.1", port), _LISTENERS)
        finally:
            await remaining.stop()

    async def test_targeted_transport_stop_closes_own_pending_socket(self) -> None:
        port = _free_tcp_port()
        removed = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.1",
        )
        remaining = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.2",
        )

        await removed.start()
        await remaining.start()
        listener = removed._listener
        self.assertIsNotNone(listener)
        assert listener is not None

        pending_writer = _FakeWriter()
        listener._pending_sockets["127.0.0.1"] = _PendingCollectorSocket(
            remote_ip="127.0.0.1",
            reader=asyncio.StreamReader(),
            writer=pending_writer,  # type: ignore[arg-type]
        )

        try:
            await removed.stop()

            self.assertTrue(pending_writer.closed)
            self.assertNotIn("127.0.0.1", listener._pending_sockets)
            self.assertIn(("127.0.0.1", port), _LISTENERS)
        finally:
            await remaining.stop()

    async def test_unowned_callback_does_not_create_orphan_connection_on_targeted_listener(self) -> None:
        port = _free_tcp_port()
        remaining = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.2",
        )

        await remaining.start()
        listener = remaining._listener
        self.assertIsNotNone(listener)
        assert listener is not None

        reader = writer = None
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"\x00")
            await writer.drain()
            await asyncio.sleep(0.6)

            # The unowned callback is parked (held open), never routed into a
            # collector connection and never reported as transport-connected.
            self.assertNotIn("127.0.0.1", listener._connections)
            self.assertFalse(await remaining.wait_until_connected(0.05))
            states = {
                session["session_id"]: session["state"]
                for session in listener.session_inventory_diagnostics()["sessions"]
            }
            self.assertIn("waiting_for_more_initial_bytes", states.values())
            self.assertTrue(listener._server is not None)
        finally:
            if writer is not None:
                writer.close()
                await writer.wait_closed()
            await remaining.stop()

    async def test_targeted_at_transport_stop_closes_only_own_at_connection(self) -> None:
        port = _free_tcp_port()
        removed = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            collector_ip="127.0.0.1",
        )
        remaining = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            collector_ip="127.0.0.2",
        )

        await removed.start()
        await remaining.start()
        listener = removed._listener
        self.assertIsNotNone(listener)
        assert listener is not None

        removed_connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        removed_writer = _FakeWriter()
        removed_connection._writer = removed_writer  # type: ignore[assignment]
        remaining_connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.2",
            write_timeout=0.5,
        )
        remaining_writer = _FakeWriter()
        remaining_connection._writer = remaining_writer  # type: ignore[assignment]
        listener._at_connections["127.0.0.1"] = removed_connection
        listener._at_connections["127.0.0.2"] = remaining_connection

        try:
            await removed.stop()

            self.assertTrue(removed_writer.closed)
            self.assertFalse(remaining_writer.closed)
            self.assertNotIn("127.0.0.1", listener._at_connections)
            self.assertIn("127.0.0.2", listener._at_connections)
            self.assertIn(("127.0.0.1", port), _LISTENERS)
        finally:
            await remaining.stop()

    async def test_targeted_transport_can_disconnect_its_new_shared_connection(self) -> None:
        port = _free_tcp_port()
        owner = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        targeted = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.1",
        )

        connected = asyncio.Event()
        disconnected = asyncio.Event()

        async def _collector_client() -> None:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            connected.set()
            try:
                self.assertEqual(await reader.read(1), b"")
                disconnected.set()
            finally:
                writer.close()
                await writer.wait_closed()

        async def _quiet_heartbeat(self) -> None:
            return None

        client_task: asyncio.Task[None] | None = None
        with patch.object(_CollectorConnection, "_heartbeat_loop", new=_quiet_heartbeat):
            await owner.start()
            snapshot = await targeted.async_snapshot_shared_connection()
            await targeted.start()
            try:
                client_task = asyncio.create_task(_collector_client())
                await asyncio.wait_for(connected.wait(), timeout=1.0)
                await _claim_synthetic_pending_session(targeted)
                self.assertTrue(await targeted.wait_until_connected(0.2))
                self.assertTrue(owner.connected)

                await targeted.async_disconnect_if_new_shared_connection(snapshot)

                await asyncio.wait_for(disconnected.wait(), timeout=0.5)
                self.assertFalse(owner.connected)
                self.assertIsNotNone(owner._listener)
            finally:
                await targeted.stop()
                await owner.stop()
                if client_task is not None:
                    await client_task

    async def test_wait_until_connected_activates_exact_claimed_pending_socket(self) -> None:
        port = _free_tcp_port()
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.1",
        )

        connected = asyncio.Event()
        release_client = asyncio.Event()

        async def _collector_client() -> None:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            connected.set()
            try:
                header = decode_header(await asyncio.wait_for(reader.readexactly(HEADER_SIZE), timeout=1.0))
                payload = await asyncio.wait_for(reader.readexactly(header.payload_len), timeout=1.0)
                self.assertEqual(header.fcode, 2)
                self.assertEqual(payload, b"\x05")
                writer.write(
                    build_collector_request(
                        header.tid,
                        b"\x00\x05OK",
                        devcode=header.devcode,
                        collector_addr=header.devaddr,
                        fcode=header.fcode,
                    )
                )
                await writer.drain()
                await release_client.wait()
            finally:
                writer.close()
                await writer.wait_closed()

        async def _quiet_heartbeat(self) -> None:
            return None

        with patch.object(_CollectorConnection, "_heartbeat_loop", new=_quiet_heartbeat):
            await transport.start()
            client_task = asyncio.create_task(_collector_client())
            try:
                await asyncio.wait_for(connected.wait(), timeout=1.0)
                await _claim_synthetic_pending_session(transport)
                self.assertTrue(await transport.wait_until_connected(0.2))
                self.assertTrue(transport.connected)
                header, payload = await transport.async_send_collector(fcode=2, payload=b"\x05")
                self.assertEqual(header.fcode, 2)
                self.assertEqual(payload, b"\x00\x05OK")
                self.assertTrue(transport.connected)
            finally:
                release_client.set()
                await client_task
                await transport.stop()

    async def test_sniffed_initial_heartbeat_preserves_frame_order_for_follow_up_queries(self) -> None:
        port = _free_tcp_port()
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.1",
        )

        connected = asyncio.Event()
        heartbeat_sent = asyncio.Event()

        async def _collector_client() -> None:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            connected.set()
            try:
                writer.write(
                    build_collector_request(
                        1,
                        b"E5000099990003",
                        devcode=0x0994,
                        collector_addr=1,
                        fcode=1,
                    )
                )
                await writer.drain()
                heartbeat_sent.set()

                header = decode_header(await asyncio.wait_for(reader.readexactly(HEADER_SIZE), timeout=1.0))
                payload = await asyncio.wait_for(reader.readexactly(header.payload_len), timeout=1.0)
                self.assertEqual(header.fcode, 2)
                self.assertEqual(payload, b"\x05")
                writer.write(
                    build_collector_request(
                        header.tid,
                        b"\x01\x05",
                        devcode=header.devcode,
                        collector_addr=header.devaddr,
                        fcode=header.fcode,
                    )
                )
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        async def _quiet_heartbeat(self) -> None:
            return None

        with patch.object(_CollectorConnection, "_heartbeat_loop", new=_quiet_heartbeat):
            await transport.start()
            client_task = asyncio.create_task(_collector_client())
            try:
                await asyncio.wait_for(connected.wait(), timeout=1.0)
                await asyncio.wait_for(heartbeat_sent.wait(), timeout=1.0)
                await asyncio.sleep(0.05)
                self.assertTrue(await transport.wait_until_connected(0.2))
                self.assertTrue(await transport.wait_until_heartbeat(0.2))
                self.assertEqual(transport.collector_info.collector_pn, "E5000099990003")

                header, payload = await transport.async_send_collector(
                    fcode=2,
                    payload=b"\x05",
                    devcode=1,
                    collector_addr=1,
                )
                self.assertEqual(header.fcode, 2)
                self.assertEqual(payload, b"\x01\x05")
            finally:
                await client_task
                await transport.stop()

    async def test_wait_until_heartbeat_activates_exact_claimed_pending_socket(self) -> None:
        port = _free_tcp_port()
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.1",
        )

        connected = asyncio.Event()
        release = asyncio.Event()

        async def _collector_client() -> None:
            _reader, writer = await asyncio.open_connection("127.0.0.1", port)
            connected.set()
            try:
                await asyncio.wait_for(release.wait(), timeout=1.0)
            finally:
                writer.close()
                await writer.wait_closed()

        async def _quiet_heartbeat(self) -> None:
            return None

        with patch.object(_CollectorConnection, "_heartbeat_loop", new=_quiet_heartbeat):
            await transport.start()
            client_task = asyncio.create_task(_collector_client())
            try:
                await asyncio.wait_for(connected.wait(), timeout=1.0)
                await _claim_synthetic_pending_session(transport)
                self.assertTrue(await transport.wait_until_connected(0.2))
                self.assertTrue(transport.connected)
                self.assertFalse(await transport.wait_until_heartbeat(0.02))
                self.assertTrue(transport.connected)
            finally:
                release.set()
                await client_task
                await transport.stop()

    async def test_listener_aliases_single_public_placeholder_for_hairpin_callback(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        placeholder = listener.ensure_connection(
            "93.184.216.34",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )

        aliased = listener._resolve_public_placeholder_alias("192.168.1.1")

        self.assertIs(aliased, placeholder)
        self.assertIs(listener._connections["93.184.216.34"], placeholder)
        self.assertIs(listener._connections["192.168.1.1"], placeholder)

    async def test_listener_skips_hairpin_alias_when_public_placeholders_are_ambiguous(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.ensure_connection(
            "93.184.216.34",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        listener.ensure_connection(
            "1.1.1.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )

        aliased = listener._resolve_public_placeholder_alias("192.168.1.1")

        self.assertIsNone(aliased)
        self.assertNotIn("192.168.1.1", listener._connections)

    async def test_listener_aliases_single_default_broadcast_placeholder_for_callback(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        placeholder = listener.ensure_connection(
            "192.168.1.255",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )

        aliased = listener._resolve_public_placeholder_alias("192.168.1.55")

        self.assertIs(aliased, placeholder)
        self.assertIs(listener._connections["192.168.1.255"], placeholder)
        self.assertIs(listener._connections["192.168.1.55"], placeholder)

    async def test_listener_does_not_alias_private_gateway_callback_to_collector_ip(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.ensure_connection(
            "192.168.1.55",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )

        aliased = listener._resolve_public_placeholder_alias("192.168.1.1")

        self.assertIsNone(aliased)
        self.assertNotIn("192.168.1.1", listener._connections)

    async def test_listener_rejects_ambiguous_pending_sockets_for_default_broadcast_placeholder(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.ensure_connection(
            "192.168.1.255",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        first = _PendingCollectorSocket(
            remote_ip="192.168.1.55",
            reader=asyncio.StreamReader(),
            writer=object(),
        )
        second = _PendingCollectorSocket(
            remote_ip="192.168.1.14",
            reader=asyncio.StreamReader(),
            writer=object(),
        )
        listener._pending_sockets[first.remote_ip] = first
        listener._pending_sockets[second.remote_ip] = second
        listener._last_pending_ip = second.remote_ip

        selected = listener.pop_pending_socket("192.168.1.255")

        self.assertIsNone(selected)
        self.assertIn(first.remote_ip, listener._pending_sockets)
        self.assertIn(second.remote_ip, listener._pending_sockets)

    async def test_listener_matching_callback_ips_returns_connected_and_pending_broadcast_matches(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.ensure_connection(
            "192.168.1.255",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connected = listener.ensure_connection(
            "192.168.1.55",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        connected._writer = _OpenWriter()  # type: ignore[assignment]
        listener._pending_sockets["192.168.1.14"] = _PendingCollectorSocket(
            remote_ip="192.168.1.14",
            reader=asyncio.StreamReader(),
            writer=object(),
        )

        self.assertEqual(
            set(listener.matching_callback_ips("192.168.1.255")),
            {"192.168.1.55", "192.168.1.14"},
        )

    async def test_listener_current_connection_returns_none_when_multiple_active_connections_exist(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        first = listener.ensure_connection(
            "127.0.0.1",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        second = listener.ensure_connection(
            "127.0.0.2",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        first._writer = _OpenWriter()  # type: ignore[assignment]
        second._writer = _OpenWriter()  # type: ignore[assignment]
        listener._last_connection_ip = "127.0.0.2"

        self.assertIsNone(listener.current_connection(heartbeat_interval=60.0, write_timeout=0.5))

    async def test_listener_current_at_connection_returns_none_when_multiple_active_connections_exist(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        first = listener.ensure_at_connection(
            "127.0.0.1",
            write_timeout=0.5,
        )
        second = listener.ensure_at_connection(
            "127.0.0.2",
            write_timeout=0.5,
        )

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        first._writer = _OpenWriter()  # type: ignore[assignment]
        second._writer = _OpenWriter()  # type: ignore[assignment]
        listener._last_at_connection_ip = "127.0.0.2"

        self.assertIsNone(listener.current_at_connection(write_timeout=0.5))

    async def test_listener_current_connection_sees_collector_pn_only_connection(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        connection = listener.ensure_connection(
            "",
            heartbeat_interval=60.0,
            write_timeout=0.5,
            collector_pn="V001020SYN62344022",
        )

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        connection._writer = _OpenWriter()  # type: ignore[assignment]

        self.assertIs(
            listener.current_connection(heartbeat_interval=60.0, write_timeout=0.5),
            connection,
        )

    async def test_listener_current_at_connection_sees_collector_pn_only_connection(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        connection = listener.ensure_at_connection(
            "",
            write_timeout=0.5,
            collector_pn="V001020SYN62344022",
        )

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        connection._writer = _OpenWriter()  # type: ignore[assignment]

        self.assertIs(listener.current_at_connection(write_timeout=0.5), connection)

    def test_shared_heartbeat_alias_cannot_override_a_different_full_pn(self) -> None:
        prefix = "V001020SYN6234"
        own, other = prefix + "4022", prefix + "5099"
        for wire in ("framed", "at"):
            with self.subTest(wire=wire):
                listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
                listener._remember_session(session_id="other", remote_ip="127.0.0.1", remote_port=1)
                active = types.SimpleNamespace(
                    connected=True, _session_id="other", collector_info=CollectorInfo(remote_ip="127.0.0.1"),
                )
                if wire == "framed":
                    index = listener._connections_by_pn
                    listener._session_payload_connections["other"] = active
                    source = "fc2_parameter_2"
                else:
                    index = listener._at_connections_by_pn
                    listener._session_at_connections["other"] = active
                    source = "at_dtupn"
                lookup = listener._connection_by_collector_pn
                listener._mark_session_identity("other", prefix, "framed_heartbeat")
                listener._mark_session_identity("other", other, source)
                self.assertIs(lookup(other, index), active)
                self.assertIsNone(lookup(own, index))
                # The old socket may outlive its full index key on reconnect.
                index[other] = types.SimpleNamespace(connected=False)
                self.assertIsNone(lookup(own, index))
                index[own] = types.SimpleNamespace(connected=True)
                self.assertIsNone(lookup(prefix, index))
                self.assertIs(lookup(own, index), index[own])

    async def test_listener_collector_pn_lookup_prefers_connected_short_alias_over_disconnected_exact_placeholder(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        full_pn = "V001020SYN62344022"
        short_pn = "V001020SYN6234"
        placeholder = listener.ensure_at_connection(
            "",
            write_timeout=0.5,
            collector_pn=full_pn,
        )
        active = _CollectorAtConnection(
            remote_ip_hint="195.138.86.175",
            write_timeout=0.5,
        )

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        active._writer = _OpenWriter()  # type: ignore[assignment]
        listener._at_connections_by_pn[short_pn] = active

        self.assertIsNot(placeholder, active)
        self.assertIs(
            listener.ensure_at_connection(
                "",
                write_timeout=0.5,
                collector_pn=full_pn,
            ),
            active,
        )

    async def test_listener_payload_pn_lookup_prefers_connected_short_alias_over_disconnected_exact_placeholder(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        full_pn = "V001020SYN62344022"
        short_pn = "V001020SYN6234"
        placeholder = listener.ensure_connection(
            "",
            heartbeat_interval=60.0,
            write_timeout=0.5,
            collector_pn=full_pn,
        )
        active = _CollectorConnection(
            remote_ip_hint="195.138.86.175",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )

        class _OpenWriter:
            def is_closing(self) -> bool:
                return False

        active._writer = _OpenWriter()  # type: ignore[assignment]
        listener._connections_by_pn[short_pn] = active

        self.assertIsNot(placeholder, active)
        self.assertIs(
            listener.ensure_connection(
                "",
                heartbeat_interval=60.0,
                write_timeout=0.5,
                collector_pn=full_pn,
            ),
            active,
        )

    async def test_listener_pop_pending_socket_without_collector_ip_returns_none_when_multiple_pending_exist(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._pending_sockets["127.0.0.1"] = _PendingCollectorSocket(
            remote_ip="127.0.0.1",
            reader=asyncio.StreamReader(),
            writer=object(),
        )
        listener._pending_sockets["127.0.0.2"] = _PendingCollectorSocket(
            remote_ip="127.0.0.2",
            reader=asyncio.StreamReader(),
            writer=object(),
        )
        listener._last_pending_ip = "127.0.0.2"

        self.assertIsNone(listener.pop_pending_socket(""))

    async def test_transport_without_collector_ip_rejects_ambiguous_pending_send(self) -> None:
        port = _free_tcp_port()
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )

        class _IdleWriter:
            def close(self) -> None:
                return None

            async def wait_closed(self) -> None:
                return None

        await transport.start()
        try:
            listener = transport._listener
            assert listener is not None
            listener._pending_sockets["127.0.0.1"] = _PendingCollectorSocket(
                remote_ip="127.0.0.1",
                reader=asyncio.StreamReader(),
                writer=_IdleWriter(),
            )
            listener._pending_sockets["127.0.0.2"] = _PendingCollectorSocket(
                remote_ip="127.0.0.2",
                reader=asyncio.StreamReader(),
                writer=_IdleWriter(),
            )

            with self.assertRaisesRegex(ConnectionError, "collector_not_connected"):
                await transport.async_send_collector(fcode=2, payload=b"\x05")
        finally:
            await transport.stop()

    async def test_at_transport_without_collector_ip_rejects_ambiguous_pending_query(self) -> None:
        port = _free_tcp_port()
        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            collector_ip="",
        )

        class _IdleWriter:
            def close(self) -> None:
                return None

            async def wait_closed(self) -> None:
                return None

        await transport.start()
        try:
            listener = transport._listener
            assert listener is not None
            listener._pending_sockets["127.0.0.1"] = _PendingCollectorSocket(
                remote_ip="127.0.0.1",
                reader=asyncio.StreamReader(),
                writer=_IdleWriter(),
            )
            listener._pending_sockets["127.0.0.2"] = _PendingCollectorSocket(
                remote_ip="127.0.0.2",
                reader=asyncio.StreamReader(),
                writer=_IdleWriter(),
            )

            with self.assertRaisesRegex(ConnectionError, "collector_not_connected"):
                await transport.async_query("WFSS")
        finally:
            await transport.stop()

    async def test_at_text_transport_ignores_connected_framed_connection(self) -> None:
        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=_free_tcp_port(),
            request_timeout=1.0,
            collector_ip="",
            collector_session_protocol="at_text",
        )
        framed = types.SimpleNamespace(
            connected=True,
            collector_info=CollectorInfo(remote_ip="framed"),
            async_query=AsyncMock(
                return_value=CollectorAtResponse(command="DTUPN", value="framed", raw="")
            ),
        )
        at = types.SimpleNamespace(
            connected=True,
            collector_info=CollectorInfo(remote_ip="at"),
            async_query=AsyncMock(
                return_value=CollectorAtResponse(command="DTUPN", value="at", raw="")
            ),
        )
        transport._framed_connection = lambda create_placeholder: framed  # type: ignore[method-assign]
        transport._at_connection = lambda create_placeholder: at  # type: ignore[method-assign]

        self.assertTrue(transport.connected)
        self.assertEqual(transport.collector_info.remote_ip, "at")
        response = await transport.async_query("DTUPN")

        self.assertEqual(response.value, "at")
        framed.async_query.assert_not_awaited()
        at.async_query.assert_awaited_once()

    async def test_listener_uses_hairpin_alias_during_connection_handling(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        placeholder = listener.ensure_connection(
            "93.184.216.34",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )

        class _FakeWriter:
            def get_extra_info(self, name: str):
                if name == "peername":
                    return ("192.168.1.1", 12345)
                return None

            def close(self) -> None:
                return None

            async def wait_closed(self) -> None:
                return None

        reader = asyncio.StreamReader()

        with patch.object(placeholder, "run", new=AsyncMock()) as run_mock:
            await listener._handle_connection(reader, _FakeWriter())
            # The synthetic onboarding scope owns this exact accepted socket.
            self.assertEqual(len(listener._pending_sockets), 1)
            pending = await listener.pop_pending_socket_for_route(
                collector_ip="93.184.216.34",
                session_id=next(iter(listener._pending_sockets.values())).session_id,
            )
            self.assertIsNotNone(pending)
            assert pending is not None
            await listener.activate_pending_connection(
                pending,
                collector_ip="93.184.216.34",
                heartbeat_interval=60.0,
                write_timeout=0.5,
            )
            await asyncio.sleep(0)

        run_mock.assert_awaited_once()
        self.assertEqual(listener._last_connection_ip, "192.168.1.1")
        self.assertIs(listener._connections["192.168.1.1"], placeholder)

    async def test_listener_uses_default_broadcast_alias_during_connection_handling(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        placeholder = listener.ensure_connection(
            "192.168.1.255",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )

        class _FakeWriter:
            def get_extra_info(self, name: str):
                if name == "peername":
                    return ("192.168.1.55", 12345)
                return None

            def close(self) -> None:
                return None

            async def wait_closed(self) -> None:
                return None

        reader = asyncio.StreamReader()

        with patch.object(placeholder, "run", new=AsyncMock()) as run_mock:
            await listener._handle_connection(reader, _FakeWriter())
            self.assertEqual(len(listener._pending_sockets), 1)
            pending = await listener.pop_pending_socket_for_route(
                collector_ip="192.168.1.255",
                session_id=next(iter(listener._pending_sockets.values())).session_id,
            )
            self.assertIsNotNone(pending)
            assert pending is not None
            await listener.activate_pending_connection(
                pending,
                collector_ip="192.168.1.255",
                heartbeat_interval=60.0,
                write_timeout=0.5,
            )
            await asyncio.sleep(0)

        run_mock.assert_awaited_once()
        self.assertEqual(listener._last_connection_ip, "192.168.1.55")
        self.assertIs(listener._connections["192.168.1.55"], placeholder)

    async def test_proxy_capture_route_passes_matching_pending_socket_to_handler(self) -> None:
        handled_chunks: list[bytes] = []

        class _FakeWriter:
            def __init__(self) -> None:
                self.buffer = bytearray()
                self.closed = False

            def write(self, data: bytes) -> None:
                self.buffer.extend(data)

            async def drain(self) -> None:
                return None

            def close(self) -> None:
                self.closed = True

            async def wait_closed(self) -> None:
                return None

        class _FakeListener:
            def __init__(self, pending: _PendingCollectorSocket) -> None:
                self._pending = pending
                self.calls: list[tuple[str, str, str]] = []

            async def pop_pending_socket_for_route(
                self,
                *,
                collector_ip: str = "",
                collector_pn: str = "",
                session_protocol: str = "",
            ) -> _PendingCollectorSocket | None:
                self.calls.append((collector_ip, collector_pn, session_protocol))
                pending = self._pending
                self._pending = None  # type: ignore[assignment]
                return pending

        reader = asyncio.StreamReader()
        reader.feed_data(b"ping")
        reader.feed_eof()
        writer = _FakeWriter()
        pending = _PendingCollectorSocket(
            remote_ip="127.0.0.1",
            reader=reader,
            writer=writer,  # type: ignore[arg-type]
        )

        async def _handler(
            pending_reader: asyncio.StreamReader,
            pending_writer: asyncio.StreamWriter,
        ) -> None:
            handled_chunks.append(await pending_reader.readexactly(4))
            pending_writer.write(b"pong")
            await pending_writer.drain()
            route._running = False
            pending_writer.close()
            await pending_writer.wait_closed()

        route = SharedProxyCaptureRoute(
            host="127.0.0.1",
            port=8899,
            collector_ip="127.0.0.1",
            expected_session_protocol="at_text",
            handler=_handler,
        )
        route._listener = _FakeListener(pending)  # type: ignore[assignment]
        route._running = True

        await route._route_loop()

        self.assertEqual(handled_chunks, [b"ping"])
        self.assertEqual(bytes(writer.buffer), b"pong")
        self.assertTrue(writer.closed)

    async def test_proxy_capture_route_owns_listener_reservation_for_its_lifetime(
        self,
    ) -> None:
        port = _free_tcp_port()

        async def _handler(
            _reader: asyncio.StreamReader,
            _writer: asyncio.StreamWriter,
        ) -> None:
            return None

        route = SharedProxyCaptureRoute(
            host="127.0.0.1",
            port=port,
            collector_ip="192.168.1.55",
            collector_pn="E50000200000000001",
            expected_session_protocol="at_text",
            handler=_handler,
        )
        await route.start()
        listener = route._listener
        assert listener is not None
        self.assertEqual(len(listener._exclusive_routes), 1)
        self.assertIsNotNone(route._reservation_token)

        await route.stop()

        self.assertEqual(listener._exclusive_routes, {})
        self.assertIsNone(route._reservation_token)
        self.assertNotIn(("127.0.0.1", port), _LISTENERS)

    async def test_transparent_route_claims_fresh_silent_socket_without_probe(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=8899)
        old_reader = asyncio.StreamReader()
        old_pending = _PendingCollectorSocket(
            session_id="baseline-session",
            remote_ip="192.168.1.1",
            reader=old_reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets[old_pending.session_id] = old_pending
        token = listener.register_exclusive_collector_route(
            collector_ip="192.168.1.55",
            collector_pn="E50000200000000001",
            transparent=True,
            expected_session_protocol="at_text",
        )

        new_reader = asyncio.StreamReader()
        new_writer = _FakeWriter()
        new_pending = _PendingCollectorSocket(
            session_id="fresh-session",
            remote_ip="192.168.1.1",
            reader=new_reader,
            writer=new_writer,  # type: ignore[arg-type]
        )
        listener._remember_session(
            session_id=new_pending.session_id,
            remote_ip=new_pending.remote_ip,
            remote_port=41000,
        )
        listener._pending_sockets[new_pending.session_id] = new_pending
        sniff = asyncio.create_task(listener._sniff_pending_socket(new_pending))
        new_pending.sniff_task = sniff

        # The passive sniffer stays live while the route reservation exists;
        # this lets an initially ambiguous framed socket reveal itself later.
        await asyncio.sleep(0.35)
        self.assertEqual(bytes(new_writer.buffer), b"")
        self.assertFalse(sniff.done())

        claimed = await listener.pop_pending_socket_for_transparent_route(token)

        self.assertIs(claimed, new_pending)
        self.assertEqual(claimed.initial_bytes, b"")
        self.assertIn("baseline-session", listener._pending_sockets)
        self.assertNotIn("fresh-session", listener._pending_sockets)
        with self.assertRaises(asyncio.CancelledError):
            await sniff

    async def test_runtime_cannot_probe_fresh_transparent_route_socket(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=8899)
        collector_pn = "E50000200000000001"
        token = listener.register_exclusive_collector_route(
            collector_ip="192.168.1.55",
            collector_pn=collector_pn,
            transparent=True,
            expected_session_protocol="at_text",
        )

        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        pending = _PendingCollectorSocket(
            session_id="fresh-cloud-session",
            remote_ip="192.168.1.1",
            reader=reader,
            writer=writer,  # type: ignore[arg-type]
        )
        listener._remember_session(
            session_id=pending.session_id,
            remote_ip=pending.remote_ip,
            remote_port=41000,
        )
        listener._pending_sockets[pending.session_id] = pending
        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff

        await asyncio.sleep(0.35)
        claimed_by_runtime = await listener.pop_pending_socket_for_route(
            collector_ip="192.168.1.55",
            collector_pn=collector_pn,
            session_protocol="eybond_framed",
        )

        self.assertIsNone(claimed_by_runtime)
        for protocol in ("at_text", "eybond_framed"):
            self.assertEqual(await listener.async_identify_pending_session(
                pending.session_id, session_protocol=protocol,
            ), "")
        self.assertIs(pending.sniff_task, sniff)
        self.assertFalse(sniff.done())
        self.assertEqual(bytes(writer.buffer), b"")
        claimed_by_proxy = await listener.pop_pending_socket_for_transparent_route(
            token
        )
        self.assertIs(claimed_by_proxy, pending)
        with self.assertRaises(asyncio.CancelledError):
            await sniff

    async def test_transparent_route_refuses_ambiguous_or_strong_foreign_socket(
        self,
    ) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=8899)
        token = listener.register_exclusive_collector_route(
            collector_ip="192.168.1.55",
            collector_pn="E50000200000000001",
            transparent=True,
            expected_session_protocol="at_text",
        )
        for session_id in ("fresh-one", "fresh-two"):
            listener._remember_session(
                session_id=session_id,
                remote_ip="192.168.1.1",
                remote_port=41000,
            )
            listener._pending_sockets[session_id] = _PendingCollectorSocket(
                session_id=session_id,
                remote_ip="192.168.1.1",
                reader=asyncio.StreamReader(),
                writer=_FakeWriter(),  # type: ignore[arg-type]
            )

        self.assertIsNone(
            await listener.pop_pending_socket_for_transparent_route(token)
        )

        listener._pending_sockets.pop("fresh-two")
        listener._mark_session_identity(
            "fresh-one",
            "V001020SYN62344022",
            "fc2_parameter_2",
        )
        self.assertIsNone(
            await listener.pop_pending_socket_for_transparent_route(token)
        )

    async def test_transparent_at_route_ignores_fresh_framed_ha_session(
        self,
    ) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=8899)
        collector_pn = "E50000200000000001"
        token = listener.register_exclusive_collector_route(
            collector_ip="192.168.1.55",
            collector_pn=collector_pn,
            transparent=True,
            expected_session_protocol="at_text",
        )

        framed = _PendingCollectorSocket(
            session_id="fresh-framed-ha",
            remote_ip="192.168.1.1",
            reader=asyncio.StreamReader(),
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._remember_session(
            session_id=framed.session_id,
            remote_ip=framed.remote_ip,
            remote_port=41001,
        )
        listener._mark_session_first_bytes(
            framed.session_id,
            build_collector_request(
                1,
                collector_pn[:16].encode("ascii"),
                devcode=2376,
                collector_addr=1,
                fcode=1,
            ),
        )
        listener._mark_session_identity(
            framed.session_id,
            collector_pn,
            "fc2_parameter_2",
        )
        listener._pending_sockets[framed.session_id] = framed

        cloud = _PendingCollectorSocket(
            session_id="fresh-at-cloud",
            remote_ip="192.168.1.1",
            reader=asyncio.StreamReader(),
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._remember_session(
            session_id=cloud.session_id,
            remote_ip=cloud.remote_ip,
            remote_port=41002,
        )
        listener._mark_session_first_bytes(
            cloud.session_id,
            f"AT+DTUPN:{collector_pn}\r\n".encode("ascii"),
        )
        listener._mark_session_identity(
            cloud.session_id,
            collector_pn,
            "at_dtupn",
        )
        listener._pending_sockets[cloud.session_id] = cloud

        claimed = await listener.pop_pending_socket_for_transparent_route(token)

        self.assertIs(claimed, cloud)
        self.assertIn(framed.session_id, listener._pending_sockets)
        self.assertNotIn(cloud.session_id, listener._pending_sockets)

    async def test_ambiguous_silent_pair_resolves_when_framed_socket_heartbeats(
        self,
    ) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=8899)
        collector_pn = "E50000200000000001"
        token = listener.register_exclusive_collector_route(
            collector_ip="192.168.1.55",
            collector_pn=collector_pn,
            transparent=True,
            expected_session_protocol="at_text",
        )

        framed_reader = asyncio.StreamReader()
        framed_writer = _FakeWriter()
        framed = _PendingCollectorSocket(
            session_id="fresh-framed-ha",
            remote_ip="192.168.1.1",
            reader=framed_reader,
            writer=framed_writer,  # type: ignore[arg-type]
        )
        cloud_writer = _FakeWriter()
        cloud = _PendingCollectorSocket(
            session_id="fresh-silent-cloud",
            remote_ip="192.168.1.1",
            reader=asyncio.StreamReader(),
            writer=cloud_writer,  # type: ignore[arg-type]
        )
        for port, pending in ((41001, framed), (41002, cloud)):
            listener._remember_session(
                session_id=pending.session_id,
                remote_ip=pending.remote_ip,
                remote_port=port,
            )
            listener._pending_sockets[pending.session_id] = pending
            pending.sniff_task = asyncio.create_task(
                listener._sniff_pending_socket(pending)
            )

        await asyncio.sleep(0.35)
        self.assertIsNone(
            await listener.pop_pending_socket_for_transparent_route(token)
        )
        self.assertFalse(framed.sniff_task.done())
        self.assertFalse(cloud.sniff_task.done())
        self.assertEqual(bytes(framed_writer.buffer), b"")
        self.assertEqual(bytes(cloud_writer.buffer), b"")

        framed_reader.feed_data(
            build_collector_request(
                1,
                collector_pn[:16].encode("ascii"),
                devcode=2376,
                collector_addr=1,
                fcode=1,
            )
        )
        deadline = asyncio.get_running_loop().time() + 1.0
        while asyncio.get_running_loop().time() < deadline:
            entry = listener._session_inventory[framed.session_id]
            if entry.protocol_shape == "eybond_framed":
                break
            await asyncio.sleep(0.01)
        self.assertEqual(
            listener._session_inventory[framed.session_id].protocol_shape,
            "eybond_framed",
        )

        claimed = await listener.pop_pending_socket_for_transparent_route(token)

        self.assertIs(claimed, cloud)
        self.assertEqual(bytes(cloud_writer.buffer), b"")
        self.assertNotIn(cloud.session_id, listener._pending_sockets)
        self.assertIn(framed.session_id, listener._pending_sockets)
        framed.sniff_task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await framed.sniff_task

    async def test_proxy_capture_route_selects_same_peer_pending_by_collector_pn(self) -> None:
        """Pending sockets on one IP stay selectable until one is a live route."""

        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(
            session_id="session-one",
            remote_ip="203.0.113.10",
            remote_port=41001,
        )
        listener._remember_session(
            session_id="session-two",
            remote_ip="203.0.113.10",
            remote_port=41002,
        )

        first_reader = asyncio.StreamReader()
        second_reader = asyncio.StreamReader()

        class _ProbeWriter(_FakeWriter):
            def __init__(self, reader: asyncio.StreamReader, pn: str) -> None:
                super().__init__()
                self._reader = reader
                self._pn = pn

            async def drain(self) -> None:
                # The peer answers the identity probe but keeps the socket
                # open, like a real collector between frames.
                self._reader.feed_data(f"AT+DTUPN:{self._pn}\r\n".encode("ascii"))

        first_pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41001,
            session_id="session-one",
            reader=first_reader,
            writer=_ProbeWriter(first_reader, "PN-ONE"),  # type: ignore[arg-type]
        )
        second_pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41002,
            session_id="session-two",
            reader=second_reader,
            writer=_ProbeWriter(second_reader, "PN-TWO"),  # type: ignore[arg-type]
        )
        listener._pending_sockets["session-one"] = first_pending
        listener._pending_sockets["session-two"] = second_pending

        handled = asyncio.Event()
        handled_writer: _FakeWriter | None = None

        async def _handler(
            pending_reader: asyncio.StreamReader,
            pending_writer: asyncio.StreamWriter,
        ) -> None:
            nonlocal handled_writer
            handled_writer = pending_writer  # type: ignore[assignment]
            route._running = False
            handled.set()

        route = SharedProxyCaptureRoute(
            host="127.0.0.1",
            port=8899,
            collector_ip="203.0.113.10",
            collector_pn="PN-TWO",
            expected_session_protocol="at_text",
            handler=_handler,
        )
        route._listener = listener
        route._running = True

        await route._route_loop()

        self.assertTrue(handled.is_set())
        self.assertIs(handled_writer, second_pending.writer)
        self.assertIn("session-one", listener._pending_sockets)
        self.assertNotIn("session-two", listener._pending_sockets)
        self.assertEqual(first_pending.initial_bytes, b"")
        self.assertEqual(second_pending.initial_bytes, b"")
        self.assertEqual(
            listener.session_inventory_diagnostics()["pending_session_count"],
            1,
        )

        watch = first_pending.sniff_task
        self.assertIsNotNone(watch)
        self.assertFalse(watch.done())
        first_reader.feed_eof()
        await asyncio.wait_for(watch, timeout=2.0)
        self.assertNotIn("session-one", listener._pending_sockets)

    async def test_exclusive_route_reservation_wins_over_runtime_pn_owner(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        full_pn = "E50000200000000001"
        heartbeat_pn = full_pn[:16]
        runtime_connection = listener.ensure_connection(
            "",
            heartbeat_interval=60.0,
            write_timeout=0.5,
            collector_pn=full_pn,
        )
        listener.register_payload_pn_owner(full_pn)
        token = listener.register_exclusive_collector_route(
            collector_ip="192.168.1.55",
            collector_pn=full_pn,
        )
        listener._remember_session(
            session_id="exclusive-s1",
            remote_ip="192.168.1.55",
            remote_port=41000,
        )
        reader = asyncio.StreamReader()
        reader.feed_data(
            build_collector_request(
                1,
                heartbeat_pn.encode("ascii"),
                devcode=2376,
                collector_addr=1,
                fcode=1,
            )
        )
        pending = _PendingCollectorSocket(
            session_id="exclusive-s1",
            remote_ip="192.168.1.55",
            remote_port=41000,
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.session_id] = pending

        with patch.object(runtime_connection, "run", new=AsyncMock()) as runtime_run:
            sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
            pending.sniff_task = sniff
            await asyncio.sleep(0.05)

            states = {
                item["session_id"]: item["state"]
                for item in listener.session_inventory_diagnostics()["sessions"]
            }
            self.assertEqual(states["exclusive-s1"], "waiting_for_exclusive_route")
            runtime_run.assert_not_awaited()

            claimed = await listener.pop_pending_socket_for_route(
                collector_ip="192.168.1.55",
                collector_pn=full_pn,
                session_protocol="eybond_framed",
            )
            self.assertIs(claimed, pending)
            self.assertIn(heartbeat_pn.encode("ascii"), claimed.initial_bytes)
            with self.assertRaises(asyncio.CancelledError):
                await sniff

        await listener.unregister_exclusive_collector_route(token)

    async def test_exclusive_route_never_steals_observed_foreign_pn_by_ip(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        target_pn = "E50000200000000001"
        foreign_pn = "V001020SYN62344022"
        runtime_connection = listener.ensure_connection(
            "",
            heartbeat_interval=60.0,
            write_timeout=0.5,
            collector_pn=foreign_pn,
        )
        listener.register_payload_pn_owner(foreign_pn)
        token = listener.register_exclusive_collector_route(
            collector_ip="192.168.1.1",
            collector_pn=target_pn,
        )
        listener._remember_session(
            session_id="foreign-s1",
            remote_ip="192.168.1.1",
            remote_port=41001,
        )
        reader = asyncio.StreamReader()
        reader.feed_data(
            build_collector_request(
                1,
                b"\x00\x02" + foreign_pn.encode("ascii"),
                devcode=2376,
                collector_addr=1,
                fcode=2,
            )
        )
        pending = _PendingCollectorSocket(
            session_id="foreign-s1",
            remote_ip="192.168.1.1",
            remote_port=41001,
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.session_id] = pending

        with patch.object(runtime_connection, "run", new=AsyncMock()) as runtime_run:
            await listener._sniff_pending_socket(pending)

        runtime_run.assert_awaited_once()
        self.assertFalse(listener._pending_socket_still_registered(pending))
        await listener.unregister_exclusive_collector_route(token)

    async def test_at_transport_wait_until_connected_activates_exact_claimed_pending_socket(self) -> None:
        port = _free_tcp_port()
        at_transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            collector_ip="127.0.0.1",
        )

        connected = asyncio.Event()
        release = asyncio.Event()

        async def _collector_client() -> None:
            _reader, writer = await asyncio.open_connection("127.0.0.1", port)
            connected.set()
            try:
                await asyncio.wait_for(release.wait(), timeout=1.0)
            finally:
                writer.close()
                await writer.wait_closed()

        async def _quiet_heartbeat(self) -> None:
            return None

        with patch.object(_CollectorConnection, "_heartbeat_loop", new=_quiet_heartbeat):
            await at_transport.start()
            client_task = asyncio.create_task(_collector_client())
            try:
                await asyncio.wait_for(connected.wait(), timeout=1.0)
                await _claim_synthetic_pending_session(at_transport)
                self.assertTrue(await at_transport.wait_until_connected(0.2))
                self.assertTrue(at_transport.connected)
            finally:
                release.set()
                await client_task
                await at_transport.stop()

    async def test_at_transport_queries_server_first_session_on_shared_listener(self) -> None:
        port = _free_tcp_port()
        framed = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="127.0.0.1",
        )
        at_transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            collector_ip="127.0.0.1",
        )

        connected = asyncio.Event()
        release = asyncio.Event()

        async def _collector_client() -> None:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            connected.set()
            try:
                query = await asyncio.wait_for(reader.readuntil(b"\n"), timeout=1.0)
                self.assertEqual(query, b"AT+WFSS?\r\n")
                writer.write(b"AT+WFSS:-55\r\n")
                await writer.drain()
                await asyncio.wait_for(release.wait(), timeout=1.0)
            finally:
                writer.close()
                await writer.wait_closed()

        async def _quiet_heartbeat(self) -> None:
            return None

        with patch.object(_CollectorConnection, "_heartbeat_loop", new=_quiet_heartbeat):
            await framed.start()
            await at_transport.start()
            client_task = asyncio.create_task(_collector_client())
            try:
                await asyncio.wait_for(connected.wait(), timeout=1.0)
                listener = at_transport._listener
                for _ in range(50):
                    if listener is not None and listener._pending_sockets:
                        break
                    await asyncio.sleep(0.01)
                await _claim_synthetic_pending_session(at_transport)
                response = await at_transport.async_query("WFSS")
                self.assertEqual(response.command, "WFSS")
                self.assertEqual(response.value, "-55")
                self.assertTrue(framed.connected)
                self.assertTrue(at_transport.connected)
                self.assertTrue(await at_transport.wait_until_connected(0.2))
            finally:
                release.set()
                await client_task
                await at_transport.stop()
                await framed.stop()

    async def test_completed_at_command_records_exchange_time(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        self.assertIsNone(connection.last_framed_exchange_monotonic)
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_completed_at_command_records_exchange_time",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            query_task = asyncio.create_task(
                connection.async_query("WFSS", request_timeout=1.0)
            )
            await asyncio.sleep(0)
            reader.feed_data(b"AT+WFSS:-56\r\n")
            response = await query_task
            self.assertEqual(response.command, "WFSS")
            self.assertEqual(response.value, "-56")
            self.assertIsInstance(connection.last_framed_exchange_monotonic, float)
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_query_status_and_fragments_do_not_record_exchange_time(self) -> None:
        status_reader = asyncio.StreamReader()
        status_writer = _FakeWriter()
        status_connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        status_task = asyncio.create_task(
            status_connection.run(status_reader, status_writer),
            name="test_at_query_status_does_not_record_exchange_time",
        )
        fragment_reader = asyncio.StreamReader()
        fragment_writer = _FakeWriter()
        fragment_connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        fragment_task = asyncio.create_task(
            fragment_connection.run(fragment_reader, fragment_writer),
            name="test_at_fragment_does_not_record_exchange_time",
        )
        metadata_reader = asyncio.StreamReader()
        metadata_writer = _FakeWriter()
        metadata_connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        metadata_exchanges: list[str] = []
        metadata_task = asyncio.create_task(
            metadata_connection.run(
                metadata_reader,
                metadata_writer,
                session_id="metadata-1",
                session_exchange_callback=metadata_exchanges.append,
            ),
            name="test_at_first_identity_line_does_not_record_exchange_time",
        )
        try:
            self.assertTrue(await status_connection.wait_until_connected(0.2))
            query_task = asyncio.create_task(
                status_connection.async_query("HTBT", request_timeout=1.0)
            )
            await asyncio.sleep(0)
            status_reader.feed_data(b"AT+HTBT?\r\n:R001\r\n")
            with self.assertRaises(CollectorAtQueryStatus):
                await query_task
            self.assertIsNone(status_connection.last_framed_exchange_monotonic)

            self.assertTrue(await fragment_connection.wait_until_connected(0.2))
            fragment_reader.feed_data(b"not-an-at-reply\r\n")
            await asyncio.sleep(0.05)
            self.assertIsNone(fragment_connection.last_framed_exchange_monotonic)

            self.assertTrue(await metadata_connection.wait_until_connected(0.2))
            metadata_reader.feed_data(b"AT+DTUPN:E5000020000000\r\n")
            deadline = monotonic() + 1.0
            while metadata_connection.collector_info.collector_pn != "E5000020000000":
                if monotonic() >= deadline:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(
                metadata_connection.collector_info.collector_pn,
                "E5000020000000",
            )
            self.assertIsNone(metadata_connection.last_framed_exchange_monotonic)
            self.assertEqual(metadata_exchanges, [])

            metadata_reader.feed_data(b"AT+FWVER:1.2.3\r\n")
            deadline = monotonic() + 1.0
            while (
                metadata_connection.collector_info.smartess_collector_version
                != "1.2.3"
            ):
                if monotonic() >= deadline:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(
                metadata_connection.collector_info.smartess_collector_version,
                "1.2.3",
            )
            self.assertIsInstance(
                metadata_connection.last_framed_exchange_monotonic,
                float,
            )
            self.assertEqual(metadata_exchanges, ["metadata-1"])

            metadata_connection.last_framed_exchange_monotonic = None
            metadata_exchanges.clear()
            metadata_reader.feed_data(b"AT+DTUPN:E5000020000000\r\n")
            deadline = monotonic() + 1.0
            while metadata_connection.last_framed_exchange_monotonic is None:
                if monotonic() >= deadline:
                    break
                await asyncio.sleep(0.01)
            self.assertIsInstance(
                metadata_connection.last_framed_exchange_monotonic,
                float,
            )
            self.assertEqual(metadata_exchanges, ["metadata-1"])
        finally:
            await status_connection.disconnect()
            await fragment_connection.disconnect()
            await metadata_connection.disconnect()
            status_task.cancel()
            fragment_task.cancel()
            metadata_task.cancel()

    async def test_reused_at_connection_resets_dtupn_identity_on_run(self) -> None:
        """The next socket first DTUPN stays identity after the same object runs again."""
        pn = "E5000020000000"
        recorded: list[tuple[str, str, str]] = []
        exchanges: list[str] = []
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )

        def _record_identity(session_id: str, collector_pn: str, source: str) -> None:
            recorded.append((session_id, collector_pn, source))

        async def _wait_until(ready) -> None:
            deadline = monotonic() + 1.0
            while not ready():
                if monotonic() >= deadline:
                    break
                await asyncio.sleep(0.01)

        first_reader = asyncio.StreamReader()
        first_writer = _FakeWriter()
        first_task = asyncio.create_task(
            connection.run(
                first_reader,
                first_writer,
                session_id="session-1",
                session_identity_callback=_record_identity,
                session_exchange_callback=exchanges.append,
            ),
            name="test_reused_at_connection_resets_dtupn_identity_on_run",
        )
        second_task: asyncio.Task[None] | None = None
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            first_reader.feed_data(f"AT+DTUPN:{pn}\r\n".encode("ascii"))
            await _wait_until(lambda: bool(recorded))
            self.assertEqual(recorded, [("session-1", pn, "at_dtupn")])
            self.assertEqual(connection.collector_info.collector_pn, pn)
            self.assertIsNone(connection.last_framed_exchange_monotonic)
            self.assertEqual(exchanges, [])

            await connection.disconnect()
            await asyncio.wait({first_task}, timeout=1.0)
            self.assertTrue(first_task.done())
            recorded.clear()

            second_reader = asyncio.StreamReader()
            second_writer = _FakeWriter()
            second_task = asyncio.create_task(
                connection.run(
                    second_reader,
                    second_writer,
                    session_id="session-2",
                    session_identity_callback=_record_identity,
                    session_exchange_callback=exchanges.append,
                ),
                name="test_reused_at_connection_resets_dtupn_identity_on_run_second",
            )
            self.assertTrue(await connection.wait_until_connected(0.2))
            second_reader.feed_data(f"AT+DTUPN:{pn}\r\n".encode("ascii"))
            await _wait_until(lambda: bool(recorded))
            self.assertEqual(recorded, [("session-2", pn, "at_dtupn")])
            self.assertEqual(connection.collector_info.collector_pn, pn)
            self.assertIsNone(connection.last_framed_exchange_monotonic)
            self.assertEqual(exchanges, [])

            second_reader.feed_data(b"AT+FWVER:1.2.3\r\n")
            await _wait_until(
                lambda: connection.last_framed_exchange_monotonic is not None
            )
            self.assertIsInstance(connection.last_framed_exchange_monotonic, float)
            self.assertEqual(exchanges, ["session-2"])
            self.assertEqual(
                connection.collector_info.smartess_collector_version,
                "1.2.3",
            )
        finally:
            await connection.disconnect()
            tasks = [first_task]
            if second_task is not None:
                tasks.append(second_task)
            for task in tasks:
                task.cancel()
            await asyncio.wait(set(tasks), timeout=1.0)

    async def test_at_connection_skips_binary_heartbeat_before_at_response(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_mixed_heartbeat",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            query_task = asyncio.create_task(connection.async_query("VDTU", request_timeout=1.0))
            await asyncio.sleep(0)
            self.assertEqual(bytes(writer.buffer), b"AT+VDTU?\r\n")

            reader.feed_data(build_heartbeat_request(7, 60))
            reader.feed_data(
                b"AT+VDTU:esp-collector,0.1.2;features=local_only,no_cloud;"
                b"uart=2400,8,1,NONE\r\n"
            )

            response = await query_task

            self.assertEqual(response.command, "VDTU")
            self.assertTrue(response.value.startswith("esp-collector,0.1.2"))
            self.assertEqual(connection.collector_info.heartbeat_devcode, 0)
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_connection_can_query_framed_collector_metadata(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_framed_metadata",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            query_task = asyncio.create_task(
                connection.async_send_bridge_identity_probe(
                    fcode=2,
                    payload=b"\x06",
                    request_timeout=1.0,
                )
            )
            deadline = monotonic() + 1.0
            while len(writer.buffer) < HEADER_SIZE + 1:
                if monotonic() >= deadline:
                    self.fail(f"timed out waiting for framed request, got {writer.buffer!r}")
                await asyncio.sleep(0)
            request = bytes(writer.buffer)
            self.assertGreaterEqual(len(request), HEADER_SIZE)
            request_header = decode_header(request[:HEADER_SIZE])
            self.assertEqual(request_header.fcode, 2)
            self.assertEqual(request[HEADER_SIZE:], b"\x06")

            response_payload = b"\x00\x06esp-collector/0.1.8/ESP8266"
            reader.feed_data(
                build_collector_request(
                    request_header.tid,
                    response_payload,
                    devcode=0,
                    collector_addr=1,
                    fcode=2,
                )
            )

            header, payload = await query_task

            self.assertEqual(header.tid, request_header.tid)
            self.assertEqual(header.fcode, 2)
            self.assertEqual(payload, response_payload)
            self.assertTrue(connection.mixed_frame_observed)
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_primary_session_prefers_fc4_after_exact_framed_observation(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_fc4_observation_order",
        )
        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=18899,
            request_timeout=0.2,
            collector_ip="127.0.0.1",
        )
        transport.set_negotiated_wire("at_text")
        route = AtMixedLinkRoute(
            devcode=0x0001,
            collector_addr=0x01,
            protocol="modbus_rtu",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            identity_task = asyncio.create_task(
                connection.async_send_bridge_identity_probe(
                    fcode=2,
                    payload=b"\x06",
                    request_timeout=0.2,
                )
            )
            deadline = monotonic() + 1.0
            while len(writer.buffer) < HEADER_SIZE + 1:
                if monotonic() >= deadline:
                    self.fail("timed out waiting for framed identity request")
                await asyncio.sleep(0.005)
            identity_frame = bytes(writer.buffer)
            identity_header = decode_header(identity_frame[:HEADER_SIZE])
            reader.feed_data(
                build_collector_request(
                    identity_header.tid,
                    b"\x00\x06esp-collector/0.1.8/ESP8266",
                    devcode=0,
                    collector_addr=1,
                    fcode=2,
                )
            )
            await identity_task
            identity_len = len(writer.buffer)

            request = build_read_request(1, 2, 6)
            payload_task = asyncio.create_task(
                transport._async_send_payload_on_connection(
                    connection,
                    request,
                    route=route,
                    request_timeout=0.2,
                )
            )
            deadline = monotonic() + 1.0
            while len(writer.buffer) < identity_len + HEADER_SIZE + len(request):
                if monotonic() >= deadline:
                    self.fail("timed out waiting for preferred FC4 request")
                await asyncio.sleep(0.005)
            forwarded = bytes(writer.buffer[identity_len:])
            forward_header = decode_header(forwarded[:HEADER_SIZE])
            self.assertEqual(forward_header.fcode, 4)
            self.assertEqual(forwarded[HEADER_SIZE:], request)

            response = bytearray((1, 3, 12, 1, 4))
            response.extend(b"2407260015")
            response.extend(crc16_modbus(response).to_bytes(2, "little"))
            reader.feed_data(
                build_collector_request(
                    forward_header.tid,
                    bytes(response),
                    devcode=forward_header.devcode,
                    collector_addr=forward_header.devaddr,
                    fcode=4,
                )
            )

            self.assertEqual(await payload_task, bytes(response))
            self.assertEqual(
                connection.collector_info.inverter_forward_mode,
                "eybond_fc4",
            )
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_primary_rtu_read_tries_fc4_first_and_pins_exact_socket(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_fc4_data_plane",
        )
        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=18899,
            request_timeout=0.05,
            collector_ip="127.0.0.1",
        )
        transport.set_negotiated_wire("at_text")
        logical_route = EybondLinkRoute(devcode=0x0001, collector_addr=0x01)
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            with patch.object(transport, "_at_connection", return_value=connection):
                selected = transport.select_payload_route(
                    logical_route,
                    payload_family="modbus_rtu",
                )
            self.assertEqual(
                selected,
                AtMixedLinkRoute(
                    devcode=0x0001,
                    collector_addr=0x01,
                    protocol="modbus_rtu",
                ),
            )

            request = build_read_request(1, 2, 6)
            query_task = asyncio.create_task(
                transport._async_send_payload_on_connection(
                    connection,
                    request,
                    route=selected,
                    request_timeout=0.05,
                )
            )
            deadline = monotonic() + 1.0
            while len(writer.buffer) < HEADER_SIZE + len(request):
                if monotonic() >= deadline:
                    self.fail("FC4 read was not written")
                await asyncio.sleep(0.005)
            framed = bytes(writer.buffer)
            header = decode_header(framed[:HEADER_SIZE])
            self.assertEqual(header.fcode, 4)
            self.assertEqual(framed[HEADER_SIZE:], request)
            response = bytearray((1, 3, 12, 1, 4))
            response.extend(b"2407260015")
            response.extend(crc16_modbus(response).to_bytes(2, "little"))
            reader.feed_data(build_collector_request(
                header.tid, bytes(response), devcode=header.devcode,
                collector_addr=header.devaddr, fcode=4,
            ))
            self.assertEqual(await query_task, bytes(response))
            self.assertEqual(connection.collector_info.inverter_forward_mode, "eybond_fc4")
            with patch.object(transport, "_at_connection", return_value=connection):
                self.assertEqual(
                    transport.select_payload_route(
                        logical_route,
                        payload_family="modbus_rtu",
                    ),
                    logical_route,
                )
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_connection_supports_raw_pi30_payload_response(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_pi30_raw_payload",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            request = build_request("QPI")
            query_task = asyncio.create_task(
                connection.async_send_raw_payload(request, request_timeout=1.0)
            )
            await asyncio.sleep(0)
            self.assertEqual(bytes(writer.buffer), b"AT+UART?\r\n")

            reader.feed_data(b"AT+UART:2400,8,1,NONE\r\n")
            await _wait_for_writer_buffer(
                writer,
                b"AT+UART?\r\nAT+UART=2400,8,1,NONE\r\n",
            )
            self.assertEqual(
                bytes(writer.buffer),
                b"AT+UART?\r\nAT+UART=2400,8,1,NONE\r\n",
            )

            reader.feed_data(b"AT+UART:W000\r\n")
            await _wait_for_writer_buffer(
                writer,
                b"AT+UART?\r\nAT+UART=2400,8,1,NONE\r\n" + request,
            )
            self.assertEqual(
                bytes(writer.buffer),
                b"AT+UART?\r\nAT+UART=2400,8,1,NONE\r\n" + request,
            )

            reader.feed_data(b"(PI30\x8f\x0b\r")
            response = await query_task

            self.assertEqual(response, b"(PI30\x8f\x0b\r")
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_connection_supports_typed_raw_modbus_response(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
            raw_passthrough_frame_format="transparent",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_modbus_raw_payload",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            request = build_read_request(1, 171, 1)
            query_task = asyncio.create_task(
                connection.async_send_raw_payload(
                    request,
                    request_timeout=1.0,
                    payload_protocol="modbus_rtu",
                )
            )
            await _wait_for_writer_buffer(writer, request)

            response = bytearray((1, 3, 2, 0x73, 0x00))
            response.extend(crc16_modbus(response).to_bytes(2, "little"))
            reader.feed_data(bytes(response))

            self.assertEqual(await query_task, bytes(response))
            self.assertEqual(
                connection.collector_info.raw_last_parser,
                "raw_modbus_rtu",
            )
            self.assertEqual(
                connection.collector_info.inverter_forward_mode,
                "raw_serial",
            )
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_connection_supports_eybond_g_ascii_raw_payload_response(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_eybond_g_ascii_raw_payload",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            request = build_ascii_line_request("GPV")
            query_task = asyncio.create_task(
                connection.async_send_raw_payload(request, request_timeout=1.0)
            )
            await _wait_for_writer_buffer(writer, b"GPV\r")
            self.assertEqual(bytes(writer.buffer), b"GPV\r")

            reader.feed_data(b"(040.6 026.0\r")
            response = await query_task
            self.assertEqual(response, b"(040.6 026.0\r")
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_connection_does_not_merge_short_eybond_g_ascii_response(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_eybond_g_ascii_short_raw_response",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))

            gmod_task = asyncio.create_task(
                connection.async_send_raw_payload(
                    build_ascii_line_request("GMOD"),
                    request_timeout=1.0,
                )
            )
            await _wait_for_writer_buffer(writer, b"GMOD\r")
            reader.feed_data(b"(B\r")
            gmod_response = await gmod_task
            self.assertEqual(gmod_response, b"(B\r")

            gdat0_task = asyncio.create_task(
                connection.async_send_raw_payload(
                    build_ascii_line_request("GPDAT0"),
                    request_timeout=1.0,
                )
            )
            await _wait_for_writer_buffer(writer, b"GMOD\rGPDAT0\r")
            reader.feed_data(b"(0 5 4003 0 00 220.4 50.02\r")
            gdat0_response = await gdat0_task
            self.assertEqual(gdat0_response, b"(0 5 4003 0 00 220.4 50.02\r")
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_connection_supports_valuecloud_plain_line_raw_payload_response(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
            raw_passthrough_frame_format="plain_line",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_valuecloud_plain_line_raw_payload",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))

            gmod_task = asyncio.create_task(
                connection.async_send_raw_payload(
                    build_ascii_line_request("GMOD"),
                    request_timeout=1.0,
                )
            )
            await _wait_for_writer_buffer(writer, b"GMOD\r")
            reader.feed_data(b"B\r")
            gmod_response = await gmod_task
            self.assertEqual(gmod_response, b"B\r")

            gpv_task = asyncio.create_task(
                connection.async_send_raw_payload(
                    build_ascii_line_request("GPV"),
                    request_timeout=1.0,
                )
            )
            await _wait_for_writer_buffer(writer, b"GMOD\rGPV\r")
            reader.feed_data(b"176.3 027.6 25.64 06.90 01216\r")
            gpv_response = await gpv_task
            self.assertEqual(gpv_response, b"176.3 027.6 25.64 06.90 01216\r")
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_valuecloud_plain_line_mode_keeps_printable_binary_frame_prefixes(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
            raw_passthrough_frame_format="plain_line",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_valuecloud_printable_binary_prefix",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            query_task = asyncio.create_task(connection.async_query("VDTU", request_timeout=1.0))
            await _wait_for_writer_buffer(writer, b"AT+VDTU?\r\n")

            reader.feed_data(
                build_collector_request(
                    0x4142,
                    b"\x00\x00",
                    devcode=0,
                    collector_addr=1,
                    fcode=1,
                )
            )
            reader.feed_data(b"AT+VDTU:valuecloud-at-test\r\n")

            response = await query_task
            self.assertEqual(response.command, "VDTU")
            self.assertEqual(response.value, "valuecloud-at-test")
            self.assertEqual(connection.collector_info.heartbeat_devcode, 0)
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_valuecloud_plain_line_unhandled_bare_token_does_not_desync_reader(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
            raw_passthrough_frame_format="plain_line",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_valuecloud_unhandled_bare_token",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))

            reader.feed_data(b"BL050\r")
            deadline = monotonic() + 1.0
            while connection.collector_info.raw_unhandled_line_count != 1:
                if monotonic() >= deadline:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(connection.collector_info.raw_unhandled_line_count, 1)
            self.assertEqual(connection.collector_info.raw_last_response_ascii, "BL050.")

            gmod_task = asyncio.create_task(
                connection.async_send_raw_payload(
                    build_ascii_line_request("GMOD"),
                    request_timeout=1.0,
                )
            )
            await _wait_for_writer_buffer(writer, b"GMOD\r")
            reader.feed_data(b"(B\r")
            self.assertEqual(await gmod_task, b"(B\r")
            self.assertEqual(connection.collector_info.raw_response_count, 1)
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_valuecloud_plain_line_unhandled_numeric_line_does_not_desync_reader(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
            raw_passthrough_frame_format="plain_line",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_valuecloud_unhandled_numeric_line",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))

            reader.feed_data(b"229.9 49.98 264.0 185.0\r")
            deadline = monotonic() + 1.0
            while connection.collector_info.raw_unhandled_line_count != 1:
                if monotonic() >= deadline:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(connection.collector_info.raw_unhandled_line_count, 1)
            self.assertEqual(
                connection.collector_info.raw_last_parser,
                "raw_plain_line_stale_unhandled",
            )
            self.assertEqual(
                connection.collector_info.raw_last_response_ascii,
                "229.9 49.98 264.0 185.0.",
            )

            gmod_task = asyncio.create_task(
                connection.async_send_raw_payload(
                    build_ascii_line_request("GMOD"),
                    request_timeout=1.0,
                )
            )
            await _wait_for_writer_buffer(writer, b"GMOD\r")
            reader.feed_data(b"B\r")
            self.assertEqual(await gmod_task, b"B\r")
            self.assertEqual(connection.collector_info.raw_response_count, 1)
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_valuecloud_plain_line_partial_unknown_fragment_retires_reader(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
            raw_passthrough_frame_format="plain_line",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_valuecloud_partial_unknown_fragment",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))

            with patch(
                "custom_components.eybond_local.collector.transport.connections."
                "_FRAMED_HEADER_COMPLETION_TIMEOUT", .02,
            ):
                reader.feed_data(b"#22")
                await asyncio.wait_for(run_task, .5)
            self.assertEqual(
                connection.collector_info.last_disconnect_reason,
                "collector_frame_header_timeout",
            )
            self.assertFalse(connection.connected)
            self.assertTrue(writer.closed)
            with self.assertRaises(ConnectionError):
                await connection.async_send_raw_payload(b"GMOD\r", request_timeout=.1)
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_connection_handles_valuecloud_metadata_nak_before_raw_payload(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
            raw_passthrough_frame_format="plain_line",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_valuecloud_nak_before_raw",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))

            query_task = asyncio.create_task(connection.async_query("VDTU", request_timeout=0.3))
            await _wait_for_writer_buffer(writer, b"AT+VDTU?\r\n")
            reader.feed_data(b"NAK\r")
            with self.assertRaises(asyncio.TimeoutError):
                await query_task

            gmod_task = asyncio.create_task(
                connection.async_send_raw_payload(
                    build_ascii_line_request("GMOD"),
                    request_timeout=1.0,
                )
            )
            await _wait_for_writer_buffer(writer, b"AT+VDTU?\r\nGMOD\r")
            reader.feed_data(b"(B\r")
            self.assertEqual(await gmod_task, b"(B\r")
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_connection_with_finished_reader_task_is_not_connected(self) -> None:
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )

        async def _done() -> None:
            return None

        task = asyncio.create_task(_done())
        await task
        connection._writer = _FakeWriter()
        connection._reader_task = task

        self.assertFalse(connection.connected)

    async def test_at_connection_disconnect_fails_pending_raw_response(self) -> None:
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        future: asyncio.Future[bytes] = asyncio.get_running_loop().create_future()
        connection._pending_raw_response = future

        await connection.disconnect()

        self.assertTrue(future.done())
        with self.assertRaisesRegex(ConnectionError, "collector_disconnected"):
            future.result()

    async def test_at_connection_returns_eybond_g_ascii_negative_response_unchanged(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
            raw_passthrough_bootstrap="none",
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_eybond_g_ascii_negative_response",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            query_task = asyncio.create_task(
                connection.async_send_raw_payload(
                    build_ascii_line_request("QPI"),
                    request_timeout=1.0,
                )
            )
            await _wait_for_writer_buffer(writer, b"QPI\r")

            reader.feed_data(b"NAK\r")
            response = await query_task
            self.assertEqual(response, b"NAK\r")
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_connection_supports_raw_pi18_payload_response(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_pi18_raw_payload",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            request = b"^P005PI\xde\xad\r"
            query_task = asyncio.create_task(
                connection.async_send_raw_payload(request, request_timeout=1.0)
            )
            await asyncio.sleep(0)
            self.assertEqual(bytes(writer.buffer), b"AT+UART?\r\n")

            reader.feed_data(b"AT+UART:2400,8,1,NONE\r\n")
            await _wait_for_writer_buffer(
                writer,
                b"AT+UART?\r\nAT+UART=2400,8,1,NONE\r\n",
            )
            self.assertEqual(
                bytes(writer.buffer),
                b"AT+UART?\r\nAT+UART=2400,8,1,NONE\r\n",
            )

            reader.feed_data(b"AT+UART:W000\r\n")
            await _wait_for_writer_buffer(
                writer,
                b"AT+UART?\r\nAT+UART=2400,8,1,NONE\r\n" + request,
            )
            self.assertEqual(
                bytes(writer.buffer),
                b"AT+UART?\r\nAT+UART=2400,8,1,NONE\r\n" + request,
            )

            body = b"^D00518"
            crc = crc16_xmodem(body)
            response_frame = body + bytes(((crc >> 8) & 0xFF, crc & 0xFF)) + b"\r"
            reader.feed_data(response_frame)
            response = await query_task

            self.assertEqual(response, response_frame)
        finally:
            await connection.disconnect()
            run_task.cancel()

    async def test_at_transport_sends_payload_as_raw_ascii(self) -> None:
        port = _free_tcp_port()
        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            collector_ip="127.0.0.1",
            collector_session_protocol="at_text",
            collector_identity_strategy="at_dtupn",
        )
        connected = asyncio.Event()
        release = asyncio.Event()

        async def _collector_client() -> None:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            try:
                connected.set()
                data = await asyncio.wait_for(reader.readuntil(b"\n"), timeout=1.0)
                self.assertEqual(data, b"AT+UART?\r\n")
                writer.write(b"AT+UART:2400,8,1,NONE\r\n")
                await writer.drain()
                data = await asyncio.wait_for(reader.readuntil(b"\n"), timeout=1.0)
                self.assertEqual(data, b"AT+UART=2400,8,1,NONE\r\n")
                writer.write(b"AT+UART:W000\r\n")
                await writer.drain()
                data = await asyncio.wait_for(reader.readuntil(b"\r"), timeout=1.0)
                self.assertEqual(data, build_request("QPI"))
                writer.write(b"(PI30\x8f\x0b\r")
                await writer.drain()
                await asyncio.wait_for(release.wait(), timeout=1.0)
            finally:
                writer.close()
                await writer.wait_closed()

        await transport.start()
        client_task = asyncio.create_task(_collector_client())
        try:
            await asyncio.wait_for(connected.wait(), timeout=1.0)
            await _claim_synthetic_pending_session(transport)
            self.assertTrue(await transport.wait_until_connected(1.0))
            selected_route = transport.select_payload_route(
                EybondLinkRoute(devcode=0x0994, collector_addr=0xFF),
                payload_family="pi30_ascii",
            )
            self.assertEqual(
                selected_route,
                AtMixedLinkRoute(
                    devcode=0x0994,
                    collector_addr=0xFF,
                    protocol="pi30_ascii",
                ),
            )
            response = await transport.async_send_payload(
                build_request("QPI"),
                route=selected_route,
            )
            self.assertEqual(response, b"(PI30\x8f\x0b\r")
        finally:
            release.set()
            await client_task
            await transport.stop()

    async def test_at_connection_records_valuecloud_endpoint_metadata(self) -> None:
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        connection = _CollectorAtConnection(
            remote_ip_hint="127.0.0.1",
            write_timeout=0.5,
        )
        run_task = asyncio.create_task(
            connection.run(reader, writer),
            name="test_at_connection_valuecloud_endpoint",
        )
        try:
            self.assertTrue(await connection.wait_until_connected(0.2))
            query_task = asyncio.create_task(
                connection.async_query("CLDSRVHOST1", request_timeout=1.0)
            )
            await asyncio.sleep(0)
            self.assertEqual(bytes(writer.buffer), b"AT+CLDSRVHOST1?\r\n")

            reader.feed_data(b"AT+CLDSRVHOST1:iot.eybond.com,18899,TCP\r\n")
            response = await query_task

            self.assertEqual(response.command, "CLDSRVHOST1")
            collector = connection.collector_info
            self.assertEqual(collector.collector_server_endpoint, "iot.eybond.com,18899,TCP")
            self.assertEqual(collector.collector_cloud_family, "valuecloud_at")
            self.assertEqual(collector.collector_cloud_family_source, "endpoint_host")
            self.assertEqual(collector.collector_cloud_family_confidence, "high")
        finally:
            await connection.disconnect()
            run_task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await run_task


class ParkedUnclaimedCallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_exact_parked_claim_never_falls_back_to_live_same_pn(self) -> None:
        """A configured PN/IP cannot replace a new-session claim with its sibling."""
        from unittest.mock import Mock

        for cls, wire in ((SharedEybondTransport, "eybond_framed"),
                          (SharedCollectorAtTransport, "eybond_framed"),
                          (SharedCollectorAtTransport, "at_text")):
            with self.subTest(transport=cls.__name__, wire=wire):
                transport = cls(host="127.0.0.1", port=8899, request_timeout=.1,
                                collector_ip="192.0.2.1", collector_pn="E50000200000000001",
                                collector_session_protocol=wire,
                                **({"heartbeat_interval": 3600} if cls is SharedEybondTransport else {}))
                listener = Mock()
                listener.payload_connection_for_session.return_value = None
                listener.at_connection_for_session.return_value = None
                sibling = Mock(connected=True)
                listener.ensure_connection.return_value = sibling
                listener.ensure_at_connection.return_value = sibling
                transport._listener = listener
                transport.set_claimed_session_provider(lambda: "new-parked")
                self.assertFalse(transport.connected)
                listener.ensure_connection.assert_not_called()
                listener.ensure_at_connection.assert_not_called()

    def _heartbeat_frame(self) -> bytes:
        return build_collector_request(
            7,
            b"E5000020000000",
            devcode=2376,
            collector_addr=1,
            fcode=1,
        )

    def _pending(
        self,
        listener,
        *,
        session_id: str,
        remote_ip: str,
        eof: bool = False,
        strong_identity: bool = False,
    ):
        listener._remember_session(
            session_id=session_id,
            remote_ip=remote_ip,
            remote_port=41000,
        )
        reader = asyncio.StreamReader()
        reader.feed_data(
            build_collector_request(
                7,
                b"\x00\x02E5000020000000",
                devcode=2376,
                collector_addr=1,
                fcode=2,
            )
            if strong_identity
            else self._heartbeat_frame()
        )
        if eof:
            reader.feed_eof()
        pending = _PendingCollectorSocket(
            remote_ip=remote_ip,
            remote_port=41000,
            session_id=session_id,
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets[session_id] = pending
        return pending

    async def test_activate_pending_payload_reuses_collector_pn_placeholder(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        collector_pn = "V001020SYN62344022"
        public_ip = "195.138.86.175"
        placeholder = listener.ensure_connection(
            "",
            heartbeat_interval=60.0,
            write_timeout=0.5,
            collector_pn=collector_pn,
        )
        pending = self._pending(listener, session_id="s1", remote_ip=public_ip)

        with patch.object(placeholder, "run", new=AsyncMock()) as run_mock:
            connection = await listener.activate_pending_connection(
                pending,
                collector_ip="",
                collector_pn=collector_pn,
                heartbeat_interval=60.0,
                write_timeout=0.5,
            )
            await asyncio.sleep(0)

        self.assertIs(connection, placeholder)
        self.assertIs(listener._connections_by_pn[collector_pn], placeholder)
        self.assertNotIn(public_ip, listener._connections)
        self.assertIs(listener._session_payload_connections["s1"], placeholder)
        run_mock.assert_awaited_once()

    async def test_activate_pending_at_reuses_collector_pn_placeholder(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        collector_pn = "V001020SYN62344022"
        public_ip = "195.138.86.175"
        placeholder = listener.ensure_at_connection(
            "",
            write_timeout=0.5,
            collector_pn=collector_pn,
        )
        pending = self._pending(listener, session_id="s1", remote_ip=public_ip)

        with patch.object(placeholder, "run", new=AsyncMock()) as run_mock:
            connection = await listener.activate_pending_at_connection(
                pending,
                collector_ip="",
                collector_pn=collector_pn,
                write_timeout=0.5,
            )
            await asyncio.sleep(0)

        self.assertIs(connection, placeholder)
        self.assertIs(listener._at_connections_by_pn[collector_pn], placeholder)
        self.assertNotIn(public_ip, listener._at_connections)
        self.assertIs(listener._session_at_connections["s1"], placeholder)
        run_mock.assert_awaited_once()

    async def test_two_live_sessions_never_share_one_mutable_connection(self) -> None:
        """Exact session-pinned I/O stays on the socket the registry selected."""

        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        collector_pn = "E50000200000000001"
        placeholder = listener.ensure_connection(
            "",
            heartbeat_interval=3600.0,
            write_timeout=0.5,
            collector_pn=collector_pn,
        )
        first_pending = listener._claim_pending_socket(
            self._pending(
                listener,
                session_id="session-first",
                remote_ip="192.168.1.55",
            )
        )
        first = await listener.activate_pending_connection(
            first_pending,
            collector_ip="",
            collector_pn=collector_pn,
            heartbeat_interval=3600.0,
            write_timeout=0.5,
        )
        self.assertIs(first, placeholder)
        self.assertTrue(first.connected)

        self._pending(listener, session_id="session-second", remote_ip="192.168.1.55")
        transport = SharedEybondTransport(
            host="127.0.0.1", port=listener._port, request_timeout=.5, heartbeat_interval=3600,
            collector_ip="192.168.1.55", collector_pn=collector_pn,
        )
        transport._listener = listener
        transport.set_claimed_session_provider(lambda: "session-second")
        self.assertFalse(transport.connected)  # Older same-PN socket is still live.
        self.assertTrue(await transport.wait_until_connected(timeout=.5))
        second = listener.payload_connection_for_session("session-second")

        self.assertIsNot(second, first)
        self.assertIs(
            listener.payload_connection_for_session("session-first"), first
        )
        self.assertIs(
            listener.payload_connection_for_session("session-second"), second
        )
        self.assertTrue(first.connected)
        self.assertTrue(second.connected)

        # Closing the newer sibling cannot close, replace or retarget the exact
        # older session a recovery transaction pinned before sending restart.
        await second.disconnect()
        for _ in range(20):
            if not second.connected:
                break
            await asyncio.sleep(0.01)
        self.assertFalse(second.connected)
        self.assertTrue(first.connected)
        self.assertIs(
            listener.payload_connection_for_session("session-first"), first
        )

        await first.disconnect()

    async def test_two_automatically_routed_sessions_keep_exact_transports(self) -> None:
        """Same strong PN keeps one survivor when the first framed after the second accept."""

        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        collector_pn = "E5000020000000"
        listener.register_payload_pn_owner(collector_pn)
        first_pending = self._pending(
            listener,
            session_id="session-first",
            remote_ip="192.168.1.55",
            strong_identity=True,
        )
        first_task = asyncio.create_task(listener._sniff_pending_socket(first_pending))
        for _ in range(20):
            if listener.payload_connection_for_session("session-first") is not None:
                break
            await asyncio.sleep(0.01)

        second_pending = self._pending(
            listener,
            session_id="session-second",
            remote_ip="192.168.1.55",
            strong_identity=True,
        )
        first = listener.payload_connection_for_session("session-first")
        self.assertIsNotNone(first)
        # The second socket is already accepted. This exchange is after that
        # accept, so the extra is reset. A quiet first socket would not be.
        first.last_framed_exchange_monotonic = monotonic()
        second_task = asyncio.create_task(listener._sniff_pending_socket(second_pending))
        await asyncio.wait_for(second_task, timeout=2.0)
        self.assertNotEqual(
            listener._session_inventory["session-first"].state,
            "closed_socket_storm",
        )
        self.assertEqual(
            listener._session_inventory["session-second"].state,
            "closed_socket_storm",
        )
        first = listener.payload_connection_for_session("session-first")
        second = listener.payload_connection_for_session("session-second")
        self.assertIsNotNone(first)
        self.assertTrue(first.connected)
        self.assertTrue(second is None or not second.connected)
        first_task.cancel()
        try:
            await first_task
        except (asyncio.CancelledError, ConnectionResetError):
            pass
        listener.unregister_payload_pn_owner(collector_pn)

    async def test_storm_reset_drops_discarded_connection_indexes(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        collector_pn = "E5000020000000"
        peer_ip = "203.0.113.10"
        listener._remember_session(
            session_id="kept",
            remote_ip=peer_ip,
            remote_port=41001,
        )
        listener._remember_session(
            session_id="discarded",
            remote_ip=peer_ip,
            remote_port=41002,
        )
        listener._mark_session_identity("kept", collector_pn, "fc2_parameter_2")
        listener._mark_session_identity("discarded", collector_pn, "fc2_parameter_2")

        def _connection(session_id: str, healthy: bool) -> types.SimpleNamespace:
            return types.SimpleNamespace(
                _writer=_FakeWriter(),
                _reader=asyncio.StreamReader(),
                _session_id=session_id,
                last_framed_exchange_monotonic=monotonic() if healthy else None,
                collector_info=types.SimpleNamespace(remote_ip=peer_ip),
            )

        kept = _connection("kept", True)
        discarded = _connection("discarded", False)
        listener._session_payload_connections["kept"] = kept
        listener._session_payload_connections["discarded"] = discarded
        listener._connections[peer_ip] = discarded
        listener._connections_by_pn[collector_pn] = discarded

        listener._apply_socket_storm("discarded")

        self.assertNotEqual(
            listener._session_inventory["kept"].state,
            "closed_socket_storm",
        )
        self.assertEqual(
            listener._session_inventory["discarded"].state,
            "closed_socket_storm",
        )
        self.assertIs(listener._session_payload_connections.get("kept"), kept)
        self.assertNotIn("discarded", listener._session_payload_connections)
        self.assertIs(listener._connections.get(peer_ip), kept)
        self.assertIs(listener._connections_by_pn.get(collector_pn), kept)
        self.assertNotIn(discarded, listener._connections.values())
        self.assertNotIn(discarded, listener._connections_by_pn.values())
        self.assertNotIn(discarded, listener._session_payload_connections.values())

    async def test_unclaimed_callback_is_parked_instead_of_closed(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        pending = self._pending(listener, session_id="s1", remote_ip="203.0.113.10")

        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff
        await asyncio.sleep(0.4)

        self.assertFalse(pending.writer.closed)
        self.assertTrue(pending.parked)
        self.assertTrue(listener._pending_socket_still_registered(pending))
        states = {
            session["session_id"]: session["state"]
            for session in listener.session_inventory_diagnostics()["sessions"]
        }
        self.assertEqual(states["s1"], "parked_no_payload_owner")

        # Peer close releases the parked socket.
        pending.reader.feed_eof()
        await asyncio.wait_for(sniff, timeout=2.0)
        self.assertTrue(pending.writer.closed)
        self.assertFalse(listener._pending_socket_still_registered(pending))

    async def test_parked_callback_stays_claimable_with_buffered_identity(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        pending = self._pending(listener, session_id="s1", remote_ip="203.0.113.10")

        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff
        await asyncio.sleep(0.4)
        self.assertTrue(pending.parked)

        claimed = listener._claim_pending_socket(pending)

        self.assertIs(claimed, pending)
        # The sniffed heartbeat is preserved for the claiming transport.
        self.assertIn(b"E5000020000000", claimed.initial_bytes)
        self.assertFalse(pending.writer.closed)
        with self.assertRaises(asyncio.CancelledError):
            await sniff

    async def test_activated_parked_socket_replays_buffered_identity(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        pending = self._pending(listener, session_id="s1", remote_ip="203.0.113.10")
        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff
        await asyncio.sleep(0.4)
        self.assertTrue(pending.parked)

        claimed = listener._claim_pending_socket(pending)
        try:
            await sniff
        except asyncio.CancelledError:
            pass

        connection = await listener.activate_pending_connection(
            claimed,
            collector_ip="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=1.5,
        )

        # The heartbeat buffered while parked must be replayed on activation:
        # identity is learned without waiting for the next heartbeat.
        for _ in range(40):
            if connection.collector_info.collector_pn:
                break
            await asyncio.sleep(0.05)
        self.assertEqual(connection.collector_info.collector_pn, "E5000020000000")
        self.assertEqual(claimed.initial_bytes, b"")

        pending.reader.feed_eof()
        await asyncio.sleep(0.1)

    async def test_same_ip_parked_sockets_coexist_by_session_id(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        first = self._pending(listener, session_id="s1", remote_ip="203.0.113.10")
        sniff_first = asyncio.create_task(listener._sniff_pending_socket(first))
        first.sniff_task = sniff_first
        await asyncio.sleep(0.4)
        self.assertTrue(first.parked)

        second = self._pending(listener, session_id="s2", remote_ip="203.0.113.10")
        sniff_second = asyncio.create_task(listener._sniff_pending_socket(second))
        second.sniff_task = sniff_second
        await asyncio.sleep(0.4)

        self.assertTrue(second.parked)
        self.assertFalse(first.writer.closed)
        self.assertTrue(listener._pending_socket_still_registered(first))
        self.assertTrue(listener._pending_socket_still_registered(second))

        first.reader.feed_eof()
        second.reader.feed_eof()
        await asyncio.wait_for(sniff_first, timeout=2.0)
        await asyncio.wait_for(sniff_second, timeout=2.0)


class TransportLifecycleHardeningTests(unittest.IsolatedAsyncioTestCase):
    async def test_released_pending_socket_cannot_remain_a_registry_live_session(
        self,
    ) -> None:
        """Closing the physical pending socket terminalizes its inventory row."""

        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        collector_pn = "E50000200000009777"
        listener._remember_session(
            session_id="listener-8899-2",
            remote_ip="192.168.0.102",
            remote_port=58197,
        )
        listener._mark_session_identity(
            "listener-8899-2",
            collector_pn,
            "fc2_parameter_2",
        )
        listener._mark_session_state(
            "listener-8899-2",
            "probing_route_identity_framed_fc2",
        )
        pending = _PendingCollectorSocket(
            remote_ip="192.168.0.102",
            remote_port=58197,
            session_id="listener-8899-2",
            reader=asyncio.StreamReader(),
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.session_id] = pending

        await listener.release_collector_connections(
            "192.168.0.102",
            collector_pn,
            close_payload=True,
            close_pending=True,
        )

        self.assertTrue(pending.writer.closed)
        self.assertEqual(
            listener._session_inventory[pending.session_id].state,
            "closed_disconnected",
        )
        self.assertEqual(listener.discovered_collector_sessions(), ())
        registry = CallbackSessionRegistry(
            sessions_source=listener.discovered_collector_sessions
        )
        registry.claim_identity("entry-sandisolar", collector_pn)
        self.assertIsNone(registry.owned_session_location("entry-sandisolar"))

    def test_unbacked_probe_inventory_is_diagnostic_history_not_live_authority(
        self,
    ) -> None:
        """The exact issue-13 ghost shape cannot suppress a future callback."""

        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        collector_pn = "E50000200000009777"
        listener._remember_session(
            session_id="listener-8899-2",
            remote_ip="192.168.0.102",
            remote_port=58197,
        )
        listener._mark_session_identity(
            "listener-8899-2",
            collector_pn,
            "fc2_parameter_2",
        )
        listener._mark_session_state(
            "listener-8899-2",
            "probing_route_identity_framed_fc2",
        )

        # The support archive had exactly this contradiction: no pending socket
        # and no activated exact-session connection, but a non-terminal inventory
        # row. Keep it in diagnostics, never in the live registry projection.
        self.assertEqual(
            listener.session_inventory_diagnostics()["recent_session_count"],
            1,
        )
        self.assertEqual(listener.discovered_collector_sessions(), ())
        registry = CallbackSessionRegistry(
            sessions_source=listener.discovered_collector_sessions
        )
        registry.claim_identity("entry-sandisolar", collector_pn)
        self.assertEqual(registry.claimed_session_id("entry-sandisolar"), "")
        self.assertIsNone(registry.owned_session_location("entry-sandisolar"))

    async def test_exact_identity_probe_settles_state_and_rearms_close_watch(
        self,
    ) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(
            session_id="listener-8899-2",
            remote_ip="192.168.0.102",
            remote_port=58197,
        )
        reader = asyncio.StreamReader()

        class _ProbeWriter(_FakeWriter):
            async def drain(self) -> None:
                reader.feed_data(
                    build_collector_request(
                        1,
                        b"\x00\x02E50000200000009777",
                        devcode=2376,
                        collector_addr=1,
                        fcode=2,
                    )
                )

        pending = _PendingCollectorSocket(
            remote_ip="192.168.0.102",
            remote_port=58197,
            session_id="listener-8899-2",
            reader=reader,
            writer=_ProbeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.session_id] = pending

        identified = await listener.async_identify_pending_session(
            pending.session_id,
            session_protocol="eybond_framed",
        )

        self.assertEqual(identified, "E50000200000009777")
        self.assertEqual(
            listener._session_inventory[pending.session_id].state,
            "parked_identified_strong",
        )
        self.assertIsNotNone(pending.sniff_task)
        self.assertFalse(pending.sniff_task.done())

        reader.feed_eof()
        await asyncio.wait_for(pending.sniff_task, timeout=2.0)
        self.assertTrue(pending.writer.closed)
        self.assertEqual(listener.discovered_collector_sessions(), ())

    async def test_cancelled_exact_identity_probe_rearms_close_watch(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(
            session_id="listener-8899-2",
            remote_ip="192.168.0.102",
            remote_port=58197,
        )
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        pending = _PendingCollectorSocket(
            remote_ip="192.168.0.102",
            remote_port=58197,
            session_id="listener-8899-2",
            reader=reader,
            writer=writer,  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.session_id] = pending

        probe = asyncio.create_task(
            listener.async_identify_pending_session(
                pending.session_id,
                session_protocol="eybond_framed",
            )
        )
        deadline = monotonic() + 1.0
        while not writer.buffer and monotonic() < deadline:
            await asyncio.sleep(0.01)
        self.assertTrue(writer.buffer)

        probe.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await probe

        self.assertTrue(listener._pending_socket_still_registered(pending))
        self.assertEqual(
            listener._session_inventory[pending.session_id].state,
            "waiting_for_route_identity",
        )
        self.assertIsNotNone(pending.sniff_task)
        self.assertFalse(pending.sniff_task.done())

        reader.feed_eof()
        await asyncio.wait_for(pending.sniff_task, timeout=2.0)
        self.assertTrue(writer.closed)
        self.assertEqual(listener.discovered_collector_sessions(), ())

    async def test_cancel_during_sniff_pause_drains_child_then_propagates(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(
            session_id="listener-8899-2",
            remote_ip="192.168.0.102",
            remote_port=58197,
        )
        reader = asyncio.StreamReader()
        pending = _PendingCollectorSocket(
            remote_ip="192.168.0.102",
            remote_port=58197,
            session_id="listener-8899-2",
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.session_id] = pending
        sniff_cancelled = asyncio.Event()
        release_sniff = asyncio.Event()

        async def _slow_sniff_cleanup() -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                sniff_cancelled.set()
                await release_sniff.wait()
                raise

        pending.sniff_task = asyncio.create_task(_slow_sniff_cleanup())
        probe = asyncio.create_task(
            listener.async_identify_pending_session(
                pending.session_id,
                session_protocol="eybond_framed",
            )
        )
        await asyncio.wait_for(sniff_cancelled.wait(), timeout=1.0)

        probe.cancel()
        await asyncio.sleep(0)
        self.assertFalse(probe.done())
        release_sniff.set()
        with self.assertRaises(asyncio.CancelledError):
            await probe
        self.assertTrue(probe.cancelled())

        # The public probe boundary re-arms the physical close watcher even
        # though cancellation arrived while its previous watcher was draining.
        self.assertTrue(listener._pending_socket_still_registered(pending))
        self.assertIsNotNone(pending.sniff_task)
        self.assertFalse(pending.sniff_task.done())
        reader.feed_eof()
        await asyncio.wait_for(pending.sniff_task, timeout=2.0)
        self.assertTrue(pending.writer.closed)

    async def test_callback_storm_is_bounded_and_releases_process_descriptors(self) -> None:
        """Repeated ownerless accepts never accumulate sockets after teardown."""

        fd_dir = Path("/proc/self/fd")
        if not fd_dir.is_dir():
            self.skipTest("process descriptor accounting requires procfs")

        baseline_fd_count = len(tuple(fd_dir.iterdir()))
        port = _free_tcp_port()
        key = ("127.0.0.1", port)
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        client_writers: list[asyncio.StreamWriter] = []

        await transport.start()
        listener = transport._listener
        self.assertIsNotNone(listener)
        assert listener is not None
        try:
            # Model repeated callback redials with no initial payload. Every
            # accepted stream is initially independent, but the listener must
            # converge to its explicit parked-socket cap instead of retaining
            # one descriptor per historical callback.
            for _ in range(listener._MAX_PARKED_SOCKETS * 4):
                _reader, writer = await asyncio.open_connection("127.0.0.1", port)
                client_writers.append(writer)

            deadline = monotonic() + 2.0
            while (
                len(listener._pending_sockets) > listener._MAX_PARKED_SOCKETS
                and monotonic() < deadline
            ):
                await asyncio.sleep(0.01)

            self.assertLessEqual(
                len(listener._pending_sockets),
                listener._MAX_PARKED_SOCKETS,
            )
        finally:
            for writer in client_writers:
                writer.close()
            await asyncio.gather(
                *(writer.wait_closed() for writer in client_writers),
                return_exceptions=True,
            )
            await transport.stop()

        await asyncio.sleep(0)
        self.assertNotIn(key, _LISTENERS)
        self.assertFalse(
            [
                task
                for task in _BACKGROUND_TASKS
                if not task.done()
                and task.get_name().startswith(
                    ("collector_pending_sniff_", "collector_parked_watch_")
                )
            ]
        )
        self.assertLessEqual(
            len(tuple(fd_dir.iterdir())),
            baseline_fd_count + 1,
        )

    """Session-epoch, bounded teardown, and pending-socket ownership rules."""

    async def test_replaced_run_finally_does_not_tear_down_successor(self) -> None:
        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        drops: list[object] = []
        closed_sessions: list[str] = []

        def _session_closed(session_id: str, _connection: object) -> None:
            closed_sessions.append(session_id)

        reader1 = asyncio.StreamReader()
        writer1 = _FakeWriter()
        run1 = asyncio.create_task(
            connection.run(
                reader1,
                writer1,
                session_id="session-old",
                session_closed_callback=_session_closed,
                disconnect_callback=drops.append,
            )  # type: ignore[arg-type]
        )
        self.assertTrue(await connection.wait_until_connected(1.0))

        reader2 = asyncio.StreamReader()
        writer2 = _FakeWriter()
        run2 = asyncio.create_task(
            connection.run(
                reader2,
                writer2,
                session_id="session-new",
                session_closed_callback=_session_closed,
                disconnect_callback=drops.append,
            )  # type: ignore[arg-type]
        )
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(run1, timeout=2.0)

        # By the time the replaced session finishes, its writer must already
        # be closed — the reader cancellation that wakes it fires only after
        # the old session was detached and its writer torn down.
        self.assertTrue(writer1.closed)

        # The replaced session's finally must leave the successor alone: no
        # index drop (the field symptom was a live collector "vanishing"),
        # no closed writer, connection still up.
        self.assertTrue(await connection.wait_until_connected(1.0))
        self.assertEqual(drops, [])
        self.assertEqual(closed_sessions, ["session-old"])
        self.assertFalse(writer2.closed)
        self.assertTrue(connection.connected)

        # A normal end still runs the teardown + unindex exactly once.
        reader2.feed_eof()
        await asyncio.wait_for(run2, timeout=2.0)
        self.assertEqual(drops, [connection])
        self.assertEqual(closed_sessions, ["session-old", "session-new"])
        self.assertTrue(writer2.closed)

    async def test_unwrapped_rtu_response_closes_only_corrupted_framed_session(
        self,
    ) -> None:
        """Bare RTU read + wrapped duplicate keeps active session healthy; unowned bytes fail closed."""

        async def _quiet_heartbeat(self) -> None:
            return None

        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        connection._tid._value = 0x6AED
        reader1 = asyncio.StreamReader()
        writer1 = _FakeWriter()

        with patch.object(
            _CollectorConnection,
            "_heartbeat_loop",
            new=_quiet_heartbeat,
        ):
            run1 = asyncio.create_task(
                connection.run(reader1, writer1)  # type: ignore[arg-type]
            )
            self.assertTrue(await connection.wait_until_connected(1.0))
            request1 = asyncio.create_task(
                connection.async_send_forward(
                    b"\x01\x03\x00\xAB\x00\x01\xF5\xEA",
                    devcode=0x0200,
                    collector_addr=1,
                    request_timeout=1.0,
                )
            )
            await _wait_for_writer_buffer(
                writer1,
                build_collector_request(
                    0x6AEE,
                    b"\x01\x03\x00\xAB\x00\x01\xF5\xEA",
                    devcode=0x0200,
                    collector_addr=1,
                    fcode=4,
                ),
            )

            # An active read accepts its bare CRC-valid RTU reply; the trailing
            # wrapped duplicate for the same TID is ignored without poisoning
            # or tearing down the healthy connection.
            raw_rtu = bytes.fromhex("01030235016ed4")
            valid_later = build_collector_request(
                0x6AEE,
                b"\x01\x03\x02\x35\x01\x6E\xD4",
                devcode=0x0200,
                collector_addr=1,
                fcode=4,
            )
            reader1.feed_data(raw_rtu + valid_later)

            self.assertEqual(await asyncio.wait_for(request1, timeout=1.0), raw_rtu)
            self.assertTrue(connection.connected)
            self.assertFalse(writer1.closed)

            # Follow-up request on the SAME healthy connection succeeds.
            writer1.buffer.clear()
            request2 = asyncio.create_task(
                connection.async_send_forward(
                    b"\x01\x03\x00\xAC\x00\x01\x44\x2A",
                    devcode=0x0200,
                    collector_addr=1,
                    request_timeout=1.0,
                )
            )
            expected_request2 = build_collector_request(
                0x6AEF,
                b"\x01\x03\x00\xAC\x00\x01\x44\x2A",
                devcode=0x0200,
                collector_addr=1,
                fcode=4,
            )
            await _wait_for_writer_buffer(writer1, expected_request2)
            response_payload = b"\x01\x03\x02\x12\x34\xB5\x33"
            response2 = build_collector_request(
                0x6AEF,
                response_payload,
                devcode=0x0200,
                collector_addr=1,
                fcode=4,
            )
            reader1.feed_data(response2[:1])
            await asyncio.sleep(0.01)
            reader1.feed_data(response2[1:HEADER_SIZE])
            await asyncio.sleep(0.01)
            reader1.feed_data(response2[HEADER_SIZE:])
            self.assertEqual(await asyncio.wait_for(request2, timeout=1.0), response_payload)
            self.assertTrue(connection.connected)
            self.assertFalse(writer1.closed)

            # Unowned bare RTU bytes on the framed stream still fail closed
            # promptly rather than stalling on a misaligned pseudo-frame.
            reader1.feed_data(raw_rtu + valid_later)
            await asyncio.wait_for(run1, timeout=1.0)

            first_snapshot = connection.collector_info
            self.assertEqual(
                first_snapshot.last_disconnect_reason,
                "collector_frame_function_invalid",
            )
            self.assertTrue(writer1.closed)

            # A fresh callback session on the same connection facade accepts a
            # normally fragmented frame and resumes request dispatch.
            reader2 = asyncio.StreamReader()
            writer2 = _FakeWriter()
            run2 = asyncio.create_task(
                connection.run(reader2, writer2)  # type: ignore[arg-type]
            )
            self.assertTrue(await connection.wait_until_connected(1.0))
            request3 = asyncio.create_task(
                connection.async_send_forward(
                    b"\x01\x03\x00\xAC\x00\x01\x44\x2A",
                    devcode=0x0200,
                    collector_addr=1,
                    request_timeout=1.0,
                )
            )
            expected_request3 = build_collector_request(
                0x6AF0,
                b"\x01\x03\x00\xAC\x00\x01\x44\x2A",
                devcode=0x0200,
                collector_addr=1,
                fcode=4,
            )
            await _wait_for_writer_buffer(writer2, expected_request3)
            response3 = build_collector_request(
                0x6AF0,
                response_payload,
                devcode=0x0200,
                collector_addr=1,
                fcode=4,
            )
            reader2.feed_data(response3[:1])
            await asyncio.sleep(0.01)
            reader2.feed_data(response3[1:HEADER_SIZE])
            await asyncio.sleep(0.01)
            reader2.feed_data(response3[HEADER_SIZE:])
            self.assertEqual(await asyncio.wait_for(request3, timeout=1.0), response_payload)
            reader2.feed_eof()
            await asyncio.wait_for(run2, timeout=1.0)

    async def test_raw_rtu_length_overlap_closes_payload_too_large(self) -> None:
        """0103021234b533 must close now, not stall on a misaligned FC1 header."""

        async def _quiet_heartbeat(self) -> None:
            return None

        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        reader = asyncio.StreamReader()
        writer = _FakeWriter()
        raw_rtu = bytes.fromhex("0103021234b533")
        valid_later = build_collector_request(
            0x6AEE,
            raw_rtu,
            devcode=0x0200,
            collector_addr=1,
            fcode=4,
        )
        with patch.object(
            _CollectorConnection,
            "_heartbeat_loop",
            new=_quiet_heartbeat,
        ):
            run = asyncio.create_task(
                connection.run(reader, writer)  # type: ignore[arg-type]
            )
            self.assertTrue(await connection.wait_until_connected(1.0))
            reader.feed_data(raw_rtu + valid_later)
            try:
                await asyncio.wait_for(run, timeout=1.0)
            except TimeoutError:
                self.fail("raw RTU prefix stalled the framed reader")
        self.assertEqual(
            connection.collector_info.last_disconnect_reason,
            "collector_frame_payload_too_large",
        )
        self.assertTrue(writer.closed)

    async def test_framed_reader_bounds_partial_header_and_payload(self) -> None:
        async def _quiet_heartbeat(self) -> None:
            return None

        async def _run_failure(
            wire: bytes,
            *,
            expected_reason: str,
            header_timeout: float = 2.0,
            payload_timeout: float = 5.0,
        ) -> None:
            connection = _CollectorConnection(
                remote_ip_hint="203.0.113.10",
                heartbeat_interval=60.0,
                write_timeout=0.5,
            )
            reader = asyncio.StreamReader()
            writer = _FakeWriter()
            with (
                patch.object(
                    _CollectorConnection,
                    "_heartbeat_loop",
                    new=_quiet_heartbeat,
                ),
                patch(
                    "custom_components.eybond_local.collector.transport.connections._FRAMED_HEADER_COMPLETION_TIMEOUT",
                    header_timeout,
                ),
                patch(
                    "custom_components.eybond_local.collector.transport.connections._FRAMED_PAYLOAD_COMPLETION_TIMEOUT",
                    payload_timeout,
                ),
            ):
                run = asyncio.create_task(
                    connection.run(reader, writer)  # type: ignore[arg-type]
                )
                self.assertTrue(await connection.wait_until_connected(1.0))
                reader.feed_data(wire)
                await asyncio.wait_for(run, timeout=1.0)
            self.assertEqual(
                connection.collector_info.last_disconnect_reason,
                expected_reason,
            )
            self.assertTrue(writer.closed)

        await _run_failure(
            b"\x00",
            expected_reason="collector_frame_header_timeout",
            header_timeout=0.05,
        )
        # Own-bench protected retry: this raw-looking prefix on a framed
        # primary socket must fail promptly, not wait for a guessed payload
        # or silently authorize a different wire/session for learning.
        await _run_failure(
            bytes.fromhex("01030a0000000000"),
            expected_reason="collector_frame_length_invalid",
        )
        await _run_failure(
            build_collector_request(
                1,
                b"\x00" * 8,
                devcode=0x0200,
                collector_addr=1,
                fcode=4,
            )[: HEADER_SIZE + 2],
            expected_reason="collector_frame_payload_timeout",
            payload_timeout=0.05,
        )
        await _run_failure(
            build_collector_request(
                1,
                b"\x00" * 4097,
                devcode=0x0200,
                collector_addr=1,
                fcode=4,
            )[:HEADER_SIZE],
            expected_reason="collector_frame_payload_too_large",
        )

    async def test_replaced_socket_closes_only_its_session_inventory(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        listener._remember_session(
            session_id="session-old", remote_ip="203.0.113.10", remote_port=41000
        )
        listener._remember_session(
            session_id="session-new", remote_ip="203.0.113.10", remote_port=41001
        )
        listener._mark_session_state("session-old", "routed_framed")
        listener._mark_session_state("session-new", "routed_framed")
        listener._session_payload_connections["session-old"] = connection
        listener._session_payload_connections["session-new"] = connection
        connection._collector.last_disconnect_reason = (
            "collector_frame_function_invalid"
        )

        listener._mark_socket_session_closed("session-old", connection)

        inventory = {
            item["session_id"]: item
            for item in listener.session_inventory_diagnostics()["sessions"]
        }
        self.assertEqual(inventory["session-old"]["state"], "closed_disconnected")
        self.assertEqual(
            inventory["session-old"]["close_reason"],
            "collector_frame_function_invalid",
        )
        self.assertEqual(inventory["session-new"]["state"], "routed_framed")
        self.assertNotIn("session-old", listener._session_payload_connections)
        self.assertIs(
            listener._session_payload_connections["session-new"], connection
        )

    async def test_late_route_result_cannot_resurrect_closed_socket(self) -> None:
        """A stale async route result cannot make a dead session live again."""

        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        listener._remember_session(
            session_id="session-rebooted",
            remote_ip="203.0.113.10",
            remote_port=41000,
        )
        listener._mark_session_identity(
            "session-rebooted",
            "E50000200000009777",
            "fc2_parameter_2",
        )
        listener._mark_session_state("session-rebooted", "routed_framed")
        listener._session_payload_connections["session-rebooted"] = connection

        # Physical EOF wins.  These are representative late writes from the
        # route and identity coroutines that can still be unwinding while an
        # E500 replacement socket is accepted.
        listener._mark_socket_session_closed("session-rebooted", connection)
        listener._mark_session_state("session-rebooted", "route_identity_mismatch")
        listener._mark_session_state("session-rebooted", "routed_framed")

        inventory = {
            item["session_id"]: item
            for item in listener.session_inventory_diagnostics()["sessions"]
        }
        self.assertEqual(
            inventory["session-rebooted"]["state"], "closed_disconnected"
        )
        self.assertEqual(listener.discovered_collector_sessions(), ())
        self.assertNotIn("session-rebooted", listener._session_payload_connections)

    async def test_disconnect_does_not_wait_for_dead_peer_tcp_timeout(self) -> None:
        class _HangingCloseWriter(_FakeWriter):
            async def wait_closed(self) -> None:
                await asyncio.Event().wait()

        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        reader = asyncio.StreamReader()
        writer = _HangingCloseWriter()
        run = asyncio.create_task(connection.run(reader, writer))  # type: ignore[arg-type]
        self.assertTrue(await connection.wait_until_connected(1.0))

        with patch(
            "custom_components.eybond_local.collector.transport.common._WRITER_CLOSE_TIMEOUT",
            0.05,
        ):
            reader.feed_eof()
            await asyncio.wait_for(run, timeout=2.0)
        self.assertTrue(writer.closed)

    async def test_physical_disconnect_closes_inventory_before_writer_cleanup(self) -> None:
        """EOF is visible to recovery without inheriting wait_closed latency."""

        class _DelayedCloseWriter(_FakeWriter):
            def __init__(self) -> None:
                super().__init__()
                self.cleanup_started = asyncio.Event()
                self.release_cleanup = asyncio.Event()

            async def wait_closed(self) -> None:
                self.cleanup_started.set()
                await self.release_cleanup.wait()

        connection = _CollectorConnection(
            remote_ip_hint="203.0.113.10",
            heartbeat_interval=60.0,
            write_timeout=0.5,
        )
        reader = asyncio.StreamReader()
        writer = _DelayedCloseWriter()
        session_closed = asyncio.Event()
        closed_sessions: list[str] = []

        def _closed(session_id: str, _connection: object) -> None:
            closed_sessions.append(session_id)
            session_closed.set()

        run = asyncio.create_task(
            connection.run(
                reader,
                writer,
                session_id="session-rebooted",
                session_closed_callback=_closed,
            )  # type: ignore[arg-type]
        )
        self.assertTrue(await connection.wait_until_connected(1.0))

        reader.feed_eof()
        await asyncio.wait_for(writer.cleanup_started.wait(), timeout=1.0)
        await asyncio.wait_for(session_closed.wait(), timeout=0.1)
        self.assertEqual(closed_sessions, ["session-rebooted"])
        self.assertFalse(run.done())

        writer.release_cleanup.set()
        await asyncio.wait_for(run, timeout=1.0)
        self.assertEqual(closed_sessions, ["session-rebooted"])

    async def test_identityless_pending_socket_is_parked_and_watched(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(
            session_id="s1", remote_ip="203.0.113.10", remote_port=41000
        )
        reader = asyncio.StreamReader()
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="s1",
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets["s1"] = pending
        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff

        await asyncio.sleep(0.4)
        self.assertTrue(pending.parked)
        self.assertTrue(listener._pending_socket_still_registered(pending))
        states = {
            session["session_id"]: session["state"]
            for session in listener.session_inventory_diagnostics()["sessions"]
        }
        self.assertEqual(states["s1"], "parked_waiting_for_identity")

        # The watcher notices the peer close and releases the socket — an
        # unwatched dead socket would block same-IP routing as a duplicate.
        reader.feed_eof()
        await asyncio.wait_for(sniff, timeout=2.0)
        self.assertTrue(pending.writer.closed)
        self.assertFalse(listener._pending_socket_still_registered(pending))

    async def test_route_identity_mismatch_rearms_the_pending_watch(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(
            session_id="s1", remote_ip="203.0.113.10", remote_port=41000
        )
        listener._mark_session_identity("s1", "V0000000000001", "framed_heartbeat")
        reader = asyncio.StreamReader()
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="s1",
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets["s1"] = pending

        claimed = await listener.pop_pending_socket_for_route(
            collector_ip="203.0.113.10",
            collector_pn="Z9999999999999",
        )

        self.assertIsNone(claimed)
        self.assertTrue(listener._pending_socket_still_registered(pending))
        self.assertIsNotNone(pending.sniff_task)
        self.assertFalse(pending.sniff_task.done())

        reader.feed_eof()
        await asyncio.wait_for(pending.sniff_task, timeout=2.0)
        self.assertTrue(pending.writer.closed)
        self.assertFalse(listener._pending_socket_still_registered(pending))

    async def test_weak_route_identity_is_probed_before_strong_mismatch(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_session_protocol_owner("eybond_framed")
        listener._remember_session(
            session_id="s-weak", remote_ip="203.0.113.10", remote_port=41000
        )
        listener._mark_session_identity(
            "s-weak", "V001020SYN6234", "framed_heartbeat"
        )
        reader = asyncio.StreamReader()

        class _ProbeWriter(_FakeWriter):
            async def drain(self) -> None:
                reader.feed_data(
                    build_collector_request(
                        1,
                        b"\x00\x02V001020SYN62344022",
                        devcode=2376,
                        collector_addr=1,
                        fcode=2,
                    )
                )

        writer = _ProbeWriter()
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="s-weak",
            reader=reader,
            writer=writer,  # type: ignore[arg-type]
        )
        listener._pending_sockets["s-weak"] = pending

        claimed = await listener.pop_pending_socket_for_route(
            collector_ip="203.0.113.10",
            collector_pn="V000405SYN94677058",
            session_protocol="eybond_framed",
        )

        self.assertIsNone(claimed)
        session = listener.discovered_collector_sessions()[0]
        self.assertEqual(session["collector_pn"], "V001020SYN62344022")
        self.assertEqual(session["collector_identity_source"], "fc2_parameter_2")
        self.assertEqual(session["state"], "identified")
        self.assertTrue(listener._pending_socket_still_registered(pending))

        # A different entry asking first must not invalidate the newly learned
        # identity for its actual permanent owner on the same shared port/NAT.
        from custom_components.eybond_local.connection.session_registry import CallbackSessionRegistry
        registry = CallbackSessionRegistry(
            sessions_source=listener.discovered_collector_sessions,
        )
        registry.claim("actual-owner", collector_pn="V001020SYN62344022")
        self.assertEqual(
            registry.pin_owner_claim_to_current_observed_session("actual-owner"),
            "s-weak",
        )
        self.assertIsNotNone(registry.certify_permanent_owned_session("actual-owner", "s-weak"))

        reader.feed_eof()
        await asyncio.wait_for(pending.sniff_task, timeout=2.0)

    async def test_sniff_does_not_route_at_shaped_bytes_framed_for_framed_owner(
        self,
    ) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_payload_pn_owner("E5000020000000")
        listener._remember_session(
            session_id="s1", remote_ip="203.0.113.10", remote_port=41000
        )
        reader = asyncio.StreamReader()
        reader.feed_data(b"AT+DTUPN:E5000020000000\r\n")
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="s1",
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets["s1"] = pending
        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff

        await asyncio.sleep(0.3)
        self.assertNotIn("203.0.113.10", listener._connections)
        self.assertNotIn("203.0.113.10", listener._at_connections)
        self.assertTrue(listener._pending_socket_still_registered(pending))
        self.assertEqual(
            listener._session_inventory["s1"].state,
            "parked_no_at_owner",
        )

        reader.feed_eof()
        await asyncio.wait_for(sniff, timeout=2.0)

    async def test_sniff_routes_raw_bytes_to_at_for_registered_at_owner(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_at_owner("203.0.113.10")
        listener._remember_session(
            session_id="s1", remote_ip="203.0.113.10", remote_port=41000
        )
        reader = asyncio.StreamReader()
        reader.feed_data(b"(230.0 50.0 230.0 50.0\r")
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="s1",
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets["s1"] = pending
        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff

        await asyncio.sleep(0.3)
        self.assertIn("203.0.113.10", listener._at_connections)
        self.assertNotIn("203.0.113.10", listener._connections)

        reader.feed_eof()
        await asyncio.wait_for(sniff, timeout=2.0)

    async def test_short_non_at_prefix_waits_for_more_bytes_not_raw_tcp(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_payload_owner("203.0.113.10")
        listener._remember_session(
            session_id="s1", remote_ip="203.0.113.10", remote_port=41000
        )
        frame = build_collector_request(
            1,
            b"",
            devcode=0x0994,
            collector_addr=1,
            fcode=4,
        )
        reader = asyncio.StreamReader()
        reader.feed_data(frame[:2])
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="s1",
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets["s1"] = pending
        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff

        await asyncio.sleep(0.3)
        self.assertTrue(listener._pending_socket_still_registered(pending))
        self.assertNotIn("203.0.113.10", listener._at_connections)
        self.assertNotIn("203.0.113.10", listener._connections)
        entry = listener._session_inventory["s1"]
        self.assertEqual(entry.protocol_shape, "unknown")
        self.assertEqual(entry.state, "waiting_for_more_initial_bytes")

        reader.feed_data(frame[2:])
        await asyncio.sleep(0.3)
        self.assertIn("203.0.113.10", listener._connections)
        self.assertNotIn("203.0.113.10", listener._at_connections)
        self.assertEqual(listener._session_inventory["s1"].protocol_shape, "eybond_framed")

        reader.feed_eof()
        await asyncio.wait_for(sniff, timeout=2.0)

    async def test_partial_heartbeat_payload_is_completed_before_owner_lookup(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(
            session_id="s-partial-payload",
            remote_ip="203.0.113.10",
            remote_port=41000,
        )
        frame = build_collector_request(
            7,
            b"E5000020000000",
            devcode=0,
            collector_addr=1,
            fcode=1,
        )
        reader = asyncio.StreamReader()
        # A complete header plus only part of the PN payload reproduces the
        # real TCP split that previously parked the socket without identity
        # until the next 60-second heartbeat.
        split = 12
        reader.feed_data(frame[:split])
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="s-partial-payload",
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets[pending.session_id] = pending
        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff

        await asyncio.sleep(0.05)
        reader.feed_data(frame[split:])
        await asyncio.sleep(0.15)

        session = listener.discovered_collector_sessions()[0]
        self.assertEqual(session["collector_pn"], "E5000020000000")
        self.assertEqual(session["collector_identity_source"], "framed_heartbeat")
        self.assertEqual(session["state"], "parked_no_payload_owner")

        reader.feed_eof()
        await asyncio.wait_for(sniff, timeout=2.0)

    async def test_partial_raw_passthrough_waits_then_routes_to_at_owner(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_at_owner("203.0.113.10")
        listener._remember_session(
            session_id="s1", remote_ip="203.0.113.10", remote_port=41000
        )
        reader = asyncio.StreamReader()
        reader.feed_data(b"(")
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="s1",
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets["s1"] = pending
        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff

        await asyncio.sleep(0.3)
        self.assertTrue(listener._pending_socket_still_registered(pending))
        self.assertNotIn("203.0.113.10", listener._at_connections)
        self.assertEqual(
            listener._session_inventory["s1"].state,
            "waiting_for_more_initial_bytes",
        )

        reader.feed_data(b"230.0 50.0 230.0 50.0\r")
        await asyncio.sleep(0.3)
        self.assertIn("203.0.113.10", listener._at_connections)
        self.assertNotIn("203.0.113.10", listener._connections)
        self.assertEqual(listener._session_inventory["s1"].protocol_shape, "raw_tcp")

        reader.feed_eof()
        await asyncio.wait_for(sniff, timeout=2.0)

    async def test_sniff_shape_decides_when_both_owner_kinds_registered(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener.register_payload_pn_owner("E5000020000000")
        listener.register_at_pn_owner("E5000020000000")
        listener._remember_session(
            session_id="s1", remote_ip="203.0.113.10", remote_port=41000
        )
        reader = asyncio.StreamReader()
        reader.feed_data(b"AT+DTUPN:E5000020000000\r\n")
        pending = _PendingCollectorSocket(
            remote_ip="203.0.113.10",
            remote_port=41000,
            session_id="s1",
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets["s1"] = pending
        sniff = asyncio.create_task(listener._sniff_pending_socket(pending))
        pending.sniff_task = sniff

        await asyncio.sleep(0.3)
        # AT text selects the AT connection. A strong PN is not also published
        # under the peer IP, or an IP-only entry would send on this socket.
        self.assertEqual(listener._session_inventory["s1"].state, "routed_at_text")
        self.assertIn("s1", listener._session_at_connections)
        self.assertNotIn("s1", listener._session_payload_connections)
        self.assertNotIn("203.0.113.10", listener._at_connections)
        self.assertNotIn("203.0.113.10", listener._connections)
        self.assertIs(
            listener._at_connections_by_pn["E5000020000000"],
            listener._session_at_connections["s1"],
        )

        reader.feed_eof()
        await asyncio.wait_for(sniff, timeout=2.0)


class Phase2TransportOwnershipCloseTests(unittest.IsolatedAsyncioTestCase):
    """Phase 2 completion: registry-mediated claim + wire authority + PN stability."""

    _PN_A = "V00AAA1111111111"
    _PN_B = "V00BBB2222222222"
    _SHORT_A = "V00AAA11111"  # a >=10-char prefix of _PN_A

    def _pending(self, listener, *, session_id, remote_ip, port):
        reader = asyncio.StreamReader()
        pending = _PendingCollectorSocket(
            remote_ip=remote_ip,
            remote_port=port,
            session_id=session_id,
            reader=reader,
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._pending_sockets[session_id] = pending
        return pending, reader

    async def test_pop_by_session_id_claims_exactly_that_socket(self) -> None:
        # Registry-mediated claim: the runtime passes the registry-chosen
        # session id and the listener claims exactly that socket.
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        listener._remember_session(session_id="s1", remote_ip="203.0.113.10", remote_port=41000)
        pending, _reader = self._pending(listener, session_id="s1", remote_ip="203.0.113.10", port=41000)

        self.assertIsNone(
            await listener.pop_pending_socket_for_route(session_id="does-not-exist")
        )
        self.assertTrue(listener._pending_socket_still_registered(pending))

        claimed = await listener.pop_pending_socket_for_route(session_id="s1")
        self.assertIs(claimed, pending)
        self.assertFalse(listener._pending_socket_still_registered(pending))

    async def test_pn_present_never_touches_other_collector_on_shared_ip(self) -> None:
        # Two collectors behind one NAT/public IP. Claiming by PN-A must not
        # probe, mark, or claim the PN-B socket -- peer IP is not ownership.
        listener = _SharedEybondListener(host="127.0.0.1", port=_free_tcp_port())
        for sid, pn in (("sa", self._PN_A), ("sb", self._PN_B)):
            listener._remember_session(session_id=sid, remote_ip="203.0.113.10", remote_port=41000)
            listener._mark_session_identity(sid, pn, "at_dtupn")
        pending_a, _ra = self._pending(listener, session_id="sa", remote_ip="203.0.113.10", port=41000)
        pending_b, _rb = self._pending(listener, session_id="sb", remote_ip="203.0.113.10", port=41000)

        claimed = await listener.pop_pending_socket_for_route(
            collector_ip="203.0.113.10",
            collector_pn=self._PN_A,
        )
        self.assertIs(claimed, pending_a)
        # PN-B's socket is untouched: still registered, not marked mismatch.
        self.assertTrue(listener._pending_socket_still_registered(pending_b))
        entry_b = listener._session_inventory.get("sb")
        self.assertNotEqual(getattr(entry_b, "state", ""), "route_identity_mismatch")

    async def test_at_transport_wire_prefers_negotiated_over_persisted(self) -> None:
        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=_free_tcp_port(),
            request_timeout=1.0,
            collector_ip="",
            collector_pn=self._PN_A,
            collector_session_protocol="at_text",  # persisted (stale)
        )
        # Persisted says at_text, but the live negotiated wire is framed.
        transport.set_negotiated_wire("framed")
        self.assertFalse(transport._uses_at_text_session())
        transport.set_negotiated_wire("at_text")
        self.assertTrue(transport._uses_at_text_session())
        # Cleared -> falls back to the persisted hint.
        transport.set_negotiated_wire("")
        self.assertTrue(transport._uses_at_text_session())

    def test_listener_key_is_stable_public_identity(self) -> None:
        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=18899,
            request_timeout=1.0,
            collector_ip="",
            collector_pn=self._PN_A,
            collector_session_protocol="at_text",
        )
        # Public, stable, and hashable -- runtime dedups listeners with this
        # instead of id(transport._listener).
        self.assertNotIn("object at 0x", transport.listener_key)


class DynamicConfirmedProtocolOwnerTests(unittest.IsolatedAsyncioTestCase):
    """set_confirmed_session_protocol dynamically (un)registers the listener owner.

    This is the durable-probe-permission channel: the runtime hands the CONFIRMED
    wire down after a live observation so the listener may identity-probe a later
    SILENT same-PN reconnect -- WITHOUT an HA restart and WITHOUT rebuilding the
    TCP listener. It is distinct from the live-wire activation (set_negotiated_wire)
    and must NEVER carry the inferred/expected cloud-family protocol.
    """

    def _owner_counts(self, transport: SharedEybondTransport) -> dict[str, int]:
        listener = transport._listener
        assert listener is not None
        return dict(listener._session_protocol_owner_counts)

    async def test_not_started_only_stores_then_applies_on_start(self) -> None:
        port = _free_tcp_port()
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        # Before start there is no listener: the value is only stored, nothing is
        # registered, and nothing raises.
        transport.set_confirmed_session_protocol("eybond_framed")
        self.assertIsNone(transport._listener)
        self.assertEqual(transport._collector_session_protocol, "eybond_framed")

        await transport.start()
        try:
            # start() applies the stored confirmed protocol as the listener owner.
            self.assertEqual(
                self._owner_counts(transport), {"eybond_framed": 1}
            )
            self.assertEqual(
                transport._listener._single_registered_session_protocol(),
                "eybond_framed",
            )
        finally:
            await transport.stop()

    async def test_live_protocol_change_replaces_owner_without_rebuild(self) -> None:
        port = _free_tcp_port()
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        await transport.start()
        try:
            listener_before = transport._listener
            transport.set_confirmed_session_protocol("eybond_framed")
            self.assertEqual(self._owner_counts(transport), {"eybond_framed": 1})

            # A genuine framed->at_text change: old owner gone, new owner in, and
            # the SAME listener object -- no rebuild.
            transport.set_confirmed_session_protocol("at_text")
            self.assertEqual(self._owner_counts(transport), {"at_text": 1})
            self.assertIs(transport._listener, listener_before)

            # Re-setting the same value is a pure no-op (no churn in the counts).
            transport.set_confirmed_session_protocol("at_text")
            self.assertEqual(self._owner_counts(transport), {"at_text": 1})
            self.assertIs(transport._listener, listener_before)
        finally:
            await transport.stop()

    async def test_clear_removes_owner(self) -> None:
        port = _free_tcp_port()
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        await transport.start()
        try:
            transport.set_confirmed_session_protocol("at_text")
            self.assertEqual(self._owner_counts(transport), {"at_text": 1})

            # A dropped binding (durable-PN change) clears the owner entirely.
            transport.set_confirmed_session_protocol("")
            self.assertEqual(self._owner_counts(transport), {})
            self.assertEqual(
                transport._listener._single_registered_session_protocol(), ""
            )
        finally:
            await transport.stop()

    async def test_inferred_protocol_value_never_becomes_owner(self) -> None:
        port = _free_tcp_port()
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        await transport.start()
        try:
            # Anything that is not a confirmed wire (an expected/cloud-family
            # label, junk, whitespace) can never register an owner.
            for value in ("smartess_at", "unknown", "at", "framed", "  ", "PI30"):
                transport.set_confirmed_session_protocol(value)
                self.assertEqual(
                    self._owner_counts(transport), {}, msg=f"value={value!r}"
                )
                self.assertEqual(transport._collector_session_protocol, "")
        finally:
            await transport.stop()

    async def test_stop_unregisters_exactly_once_no_leak(self) -> None:
        # Two transports sharing ONE listener. Each owns a distinct confirmed
        # protocol; stopping one must not steal or leak the other's owner, and a
        # second stop must not double-unregister.
        port = _free_tcp_port()
        first = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        second = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        await first.start()
        await second.start()
        try:
            first.set_confirmed_session_protocol("eybond_framed")
            second.set_confirmed_session_protocol("at_text")
            self.assertIs(first._listener, second._listener)
            self.assertEqual(
                dict(first._listener._session_protocol_owner_counts),
                {"eybond_framed": 1, "at_text": 1},
            )

            listener = second._listener
            await first.stop()
            # first's owner removed; second's owner untouched (no steal).
            self.assertEqual(
                dict(listener._session_protocol_owner_counts), {"at_text": 1}
            )

            # Idempotent stop: no double-unregister of an already-released owner.
            await first.stop()
            self.assertEqual(
                dict(listener._session_protocol_owner_counts), {"at_text": 1}
            )
        finally:
            await second.stop()
            self.assertEqual(dict(listener._session_protocol_owner_counts), {})

    async def test_two_entries_same_confirmed_protocol_do_not_steal_ownership(self) -> None:
        # Two entries confirming the SAME wire on one listener are ref-counted:
        # one stopping leaves the owner registered for the other (mixed/ambiguous
        # is avoided, but a shared single protocol survives a partial teardown).
        port = _free_tcp_port()
        first = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        second = SharedEybondTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        await first.start()
        await second.start()
        try:
            first.set_confirmed_session_protocol("at_text")
            second.set_confirmed_session_protocol("at_text")
            listener = first._listener
            self.assertEqual(
                dict(listener._session_protocol_owner_counts), {"at_text": 1 + 1}
            )
            self.assertEqual(listener._single_registered_session_protocol(), "at_text")

            await first.stop()
            # Still one owner left for the surviving entry: probe permission holds.
            self.assertEqual(
                dict(listener._session_protocol_owner_counts), {"at_text": 1}
            )
            self.assertEqual(listener._single_registered_session_protocol(), "at_text")
        finally:
            await second.stop()

    async def test_at_transport_dynamic_owner_registration(self) -> None:
        # The AT transport exposes the same durable-probe-permission surface.
        port = _free_tcp_port()
        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=port,
            request_timeout=1.0,
            collector_ip="",
        )
        await transport.start()
        try:
            transport.set_confirmed_session_protocol("at_text")
            listener = transport._listener
            assert listener is not None
            self.assertEqual(
                dict(listener._session_protocol_owner_counts), {"at_text": 1}
            )
            transport.set_confirmed_session_protocol("")
            self.assertEqual(dict(listener._session_protocol_owner_counts), {})
        finally:
            await transport.stop()

    async def test_confirmed_framed_enables_silent_reconnect_probe_no_rebuild(self) -> None:
        # End-to-end (framed): a confirmed framed wire pushed down via
        # set_confirmed_session_protocol lets the SAME listener actively identity-
        # probe a later SILENT same-PN reconnect -- no rebuild, no HA restart.
        pn = b"E5000020000000"
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=_free_tcp_port(),
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
            collector_pn=pn.decode("ascii"),
        )
        await transport.start()
        try:
            listener = transport._listener
            assert listener is not None
            # No confirmed evidence yet: no session-protocol owner.
            self.assertEqual(listener._single_registered_session_protocol(), "")

            # The runtime adopts the live framed wire and hands it down.
            transport.set_confirmed_session_protocol("eybond_framed")
            self.assertEqual(
                listener._single_registered_session_protocol(), "eybond_framed"
            )
            self.assertIs(transport._listener, listener)  # no rebuild

            # A later SILENT same-PN socket (no identity bytes until probed).
            listener._remember_session(
                session_id="reconnect-1",
                remote_ip="203.0.113.10",
                remote_port=41000,
            )
            reader = asyncio.StreamReader()

            class _ProbeWriter(_FakeWriter):
                async def drain(self) -> None:
                    reader.feed_data(
                        build_collector_request(
                            1,
                            b"\x00\x02" + pn,
                            devcode=2376,
                            collector_addr=1,
                            fcode=2,
                        )
                    )
                    reader.feed_eof()

            writer = _ProbeWriter()
            pending = _PendingCollectorSocket(
                remote_ip="203.0.113.10",
                remote_port=41000,
                session_id="reconnect-1",
                reader=reader,
                writer=writer,  # type: ignore[arg-type]
            )
            listener._pending_sockets[pending.remote_ip] = pending

            await listener._sniff_pending_socket(pending)

            # The confirmed owner drove an active framed identity probe (fc=2).
            header = decode_header(bytes(writer.buffer)[:HEADER_SIZE])
            self.assertEqual(header.fcode, 2)
            sessions = listener.session_inventory_diagnostics()["sessions"]
            self.assertEqual(sessions[0]["collector_identity_source"], "fc2_parameter_2")
            self.assertIs(transport._listener, listener)  # still no rebuild
        finally:
            await transport.stop()

    async def test_confirmed_at_enables_silent_reconnect_probe_no_rebuild(self) -> None:
        # End-to-end (AT): the identical chain for an at_text collector.
        pn = "E5000020000000"
        transport = SharedCollectorAtTransport(
            host="127.0.0.1",
            port=_free_tcp_port(),
            request_timeout=1.0,
            collector_ip="",
            collector_pn=pn,
        )
        await transport.start()
        try:
            listener = transport._listener
            assert listener is not None
            self.assertEqual(listener._single_registered_session_protocol(), "")

            transport.set_confirmed_session_protocol("at_text")
            self.assertEqual(
                listener._single_registered_session_protocol(), "at_text"
            )
            self.assertIs(transport._listener, listener)

            listener._remember_session(
                session_id="reconnect-at-1",
                remote_ip="203.0.113.11",
                remote_port=41010,
            )
            reader = asyncio.StreamReader()

            class _ProbeWriter(_FakeWriter):
                async def drain(self) -> None:
                    reader.feed_data(f"AT+DTUPN:{pn}\r\n".encode("ascii"))
                    reader.feed_eof()

            writer = _ProbeWriter()
            pending = _PendingCollectorSocket(
                remote_ip="203.0.113.11",
                remote_port=41010,
                session_id="reconnect-at-1",
                reader=reader,
                writer=writer,  # type: ignore[arg-type]
            )
            listener._pending_sockets[pending.remote_ip] = pending

            await listener._sniff_pending_socket(pending)

            # The confirmed owner drove an active AT identity probe.
            self.assertEqual(bytes(writer.buffer), b"AT+DTUPN?\r\n")
            sessions = listener.session_inventory_diagnostics()["sessions"]
            self.assertEqual(sessions[0]["collector_identity_source"], "at_dtupn")
            self.assertIs(transport._listener, listener)
        finally:
            await transport.stop()


class OnboardingTransportNoConfirmedOwnerTests(unittest.IsolatedAsyncioTestCase):
    """Onboarding never registers a durable confirmed protocol owner.

    An onboarding transport is created WITHOUT a session protocol, so an
    inferred/expected/cloud-family hint can never register a confirmed owner and
    can never arm an active identity probe. Active protocol-owner authority is the
    runtime's validated confirmed evidence alone.
    """

    async def test_transport_without_session_protocol_registers_no_owner(self) -> None:
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=_free_tcp_port(),
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
            collector_pn="PN-ONBOARD-1",
        )
        await transport.start()
        try:
            listener = transport._listener
            assert listener is not None
            # No confirmed owner from onboarding -> no active-probe authority.
            self.assertEqual(dict(listener._session_protocol_owner_counts), {})
            self.assertEqual(listener._single_registered_session_protocol(), "")
        finally:
            await transport.stop()

    async def test_expected_hint_string_does_not_survive_as_owner(self) -> None:
        # Even if a caller were to pass an inferred hint as the (runtime-only)
        # session protocol, it is the ONLY confirmed-owner channel and onboarding
        # does not use it; the runtime path validates confirmed evidence before
        # ever calling this. Constructing a transport with no protocol leaves the
        # owner counter empty, and a silent socket is therefore never actively
        # probed from a hint.
        transport = SharedEybondTransport(
            host="127.0.0.1",
            port=_free_tcp_port(),
            request_timeout=1.0,
            heartbeat_interval=60.0,
            collector_ip="",
        )
        await transport.start()
        try:
            listener = transport._listener
            assert listener is not None
            listener._remember_session(
                session_id="silent-1", remote_ip="203.0.113.10", remote_port=41000
            )
            pending = _PendingCollectorSocket(
                remote_ip="203.0.113.10",
                remote_port=41000,
                session_id="silent-1",
                reader=asyncio.StreamReader(),
                writer=_FakeWriter(),  # type: ignore[arg-type]
            )
            # With no confirmed owner, the probe selector yields no wire.
            self.assertEqual(listener._single_registered_session_protocol(), "")
        finally:
            await transport.stop()


class SessionCapabilityInventoryTests(unittest.TestCase):
    def test_later_at_identity_is_supplemental_and_never_rewrites_framed_primary(self) -> None:
        listener = _SharedEybondListener(host="127.0.0.1", port=8899)
        session_id = "hybrid-e500"
        pn = "E50000200000000001"
        listener._remember_session(
            session_id=session_id,
            remote_ip="192.0.2.55",
            remote_port=41000,
        )
        listener._pending_sockets[session_id] = _PendingCollectorSocket(
            session_id=session_id,
            remote_ip="192.0.2.55",
            remote_port=41000,
            reader=object(),  # type: ignore[arg-type]
            writer=_FakeWriter(),  # type: ignore[arg-type]
        )
        listener._mark_session_first_bytes(
            session_id,
            build_collector_request(
                1,
                pn[:16].encode("ascii"),
                devcode=2376,
                collector_addr=1,
                fcode=1,
            ),
        )
        listener._mark_session_identity(session_id, pn, "framed_heartbeat")
        first_prefix = listener._session_inventory[session_id].first_bytes_prefix_hex
        listener._mark_session_first_bytes(
            session_id,
            f"AT+DTUPN:{pn}\r\n".encode("ascii"),
        )
        listener._mark_session_identity(session_id, pn, "at_dtupn")

        entry = listener._session_inventory[session_id]
        self.assertEqual(entry.protocol_shape, "eybond_framed")
        self.assertEqual(entry.first_bytes_prefix_hex, first_prefix)
        self.assertEqual(
            entry.observed_protocol_shapes,
            {"eybond_framed", "at_text"},
        )
        self.assertEqual(
            entry.collector_identity_sources,
            {"framed_heartbeat", "at_dtupn"},
        )
        observed = listener.discovered_collector_sessions()[0]
        self.assertEqual(observed["protocol_shape"], "eybond_framed")
        self.assertEqual(
            set(observed["collector_identity_sources"]),
            {"framed_heartbeat", "at_dtupn"},
        )


if __name__ == "__main__":
    unittest.main()
