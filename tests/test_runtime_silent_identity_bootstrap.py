from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
import socket
import sys
import types
import unittest
from unittest.mock import AsyncMock, patch


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
HELPERS_DIR = REPO_ROOT / "tests" / "helpers"
if str(HELPERS_DIR) not in sys.path:
    sys.path.insert(0, str(HELPERS_DIR))

from custom_components.eybond_local.connection.session_registry import (
    CallbackSessionRegistry,
)
from custom_components.eybond_local.connection.confirmed_session_protocol import (
    ConfirmedSessionProtocolEvidence,
)
from custom_components.eybond_local.connection.spec_factory import (
    build_connection_spec,
)
from custom_components.eybond_local.collector.discovery import (
    async_send_callback_trigger,
)
from custom_components.eybond_local.collector.session_identity_reader import SessionPinnedIdentityReader
from custom_components.eybond_local.collector.protocol import (
    FC_HEARTBEAT,
    HEADER_SIZE,
    decode_header,
    encode_header,
)
from custom_components.eybond_local.collector.transport import (
    _acquire_shared_listener,
    _release_shared_listener,
)
from custom_components.eybond_local.const import (
    CONF_COLLECTOR_CLOUD_FAMILY,
    CONF_COLLECTOR_IP,
    CONF_COLLECTOR_PN,
    CONF_DISCOVERY_TARGET,
    CONF_HEARTBEAT_INTERVAL,
    CONF_SERVER_IP,
    CONF_TCP_PORT,
    CONF_UDP_PORT,
)
from custom_components.eybond_local.runtime.factory import create_runtime_manager
from custom_components.eybond_local.runtime.link import EybondRuntimeLinkManager
from custom_components.eybond_local.runtime.managed_callback import ManagedCallbackTarget
from custom_components.eybond_local.drivers.catalog_identity import (
    async_probe_catalog_identity,
)
from custom_components.eybond_local.models import ProbeTarget
from custom_components.eybond_local.payload.modbus import ModbusSession, crc16_modbus, decode_read_request
from fake_collector import FakeCollectorService
from fake_collector_lib import (
    CollectorProfile,
    QUERY_MODE_FAIL,
    resolve_scenario,
)


FULL_PN = "E50000200000000001"
FOREIGN_PN = "E50000200000009777"
ISSUE37_SHORT_PN = FULL_PN[:14]
ISSUE37_FULL_PN = FULL_PN
ISSUE37_FOREIGN_FULL_PN = FOREIGN_PN


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _weak_framed_collector(
    *,
    udp_port: int,
    pn: str,
    answer_fc2: bool = True,
) -> FakeCollectorService:
    """Return a real framed collector that volunteers only a weak heartbeat PN."""

    scenario = resolve_scenario(
        preset="collector_only",
        profile=CollectorProfile(pn=pn),
        first_heartbeat_delay=0.05,
    )
    if not answer_fc2:
        scenario = replace(
            scenario,
            fc2_query_modes={**dict(scenario.fc2_query_modes), 2: QUERY_MODE_FAIL},
        )
    return FakeCollectorService(
        listen_ip="127.0.0.1",
        udp_port=udp_port,
        tcp_bind_ip="127.0.0.1",
        heartbeat_interval=30.0,
        connect_timeout=2.0,
        udp_reply="rsp>server=1;",
        scenario=scenario,
    )


class _SilentAtCollector:
    """Fully silent callback socket that answers only the read-only DTUPN."""

    def __init__(self, pn: str, *, answer: bool = True) -> None:
        self._pn = pn
        self._answer = answer
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._task: asyncio.Task[None] | None = None
        self.dtupn_queries = 0
        self.query_seen = asyncio.Event()

    async def connect(self, port: int) -> None:
        self._reader, self._writer = await asyncio.open_connection(
            "127.0.0.1", port
        )
        self._task = asyncio.create_task(self._serve())

    async def _serve(self) -> None:
        assert self._reader is not None
        assert self._writer is not None
        try:
            while True:
                line = await self._reader.readuntil(b"\n")
                if line.decode("ascii", errors="replace").strip().upper().startswith(
                    "AT+DTUPN"
                ):
                    self.dtupn_queries += 1
                    self.query_seen.set()
                    if not self._answer:
                        continue
                    self._writer.write(
                        f"AT+DTUPN:{self._pn}\r\n".encode("ascii")
                    )
                    await self._writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, OSError):
            return

    async def stop(self) -> None:
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass


class _SilentFramedFc1Collector:
    """Issue #37 collector: silent until HA sends the server FC=1 request."""

    def __init__(self, pn: str, *, short_fc1: bool = False) -> None:
        self._pn = pn
        self._short_fc1 = short_fc1
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._task: asyncio.Task[None] | None = None
        self.fc1_queries = 0
        self.other_queries = 0

    async def connect(self, port: int) -> None:
        self._reader, self._writer = await asyncio.open_connection(
            "127.0.0.1", port
        )
        self._task = asyncio.create_task(self._serve())

    async def _serve(self) -> None:
        assert self._reader is not None
        assert self._writer is not None
        try:
            while True:
                header_bytes = await self._reader.readexactly(HEADER_SIZE)
                header = decode_header(header_bytes)
                payload = await self._reader.readexactly(header.payload_len)
                if header.fcode != FC_HEARTBEAT:
                    self.other_queries += 1
                    if self._short_fc1 and header.fcode == 2 and payload == b"\x02":
                        response = b"\x00\x02" + self._pn.encode("ascii")
                        self._writer.write(encode_header(
                            header.tid, 1, HEADER_SIZE + len(response), 1, 2,
                        ) + response)
                        await self._writer.drain()
                    continue
                self.fc1_queries += 1
                pn = self._pn[:14] if self._short_fc1 else self._pn
                response = (
                    encode_header(
                        header.tid,
                        0x0102,
                        HEADER_SIZE + len(pn),
                        0xFF,
                        FC_HEARTBEAT,
                    )
                    + pn.encode("ascii")
                )
                self._writer.write(response)
                await self._writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, OSError):
            return

    async def stop(self) -> None:
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass


class _SilentAtModbusCollector(_SilentAtCollector):
    """AT identity/management plus raw Modbus RTU on the same TCP stream."""

    def __init__(self, pn: str, *, registers: dict[int, int]) -> None:
        super().__init__(pn)
        self._registers = dict(registers)
        self.modbus_queries = 0
        self.fc4_queries = 0

    async def _serve(self) -> None:
        assert self._reader is not None
        assert self._writer is not None
        try:
            while True:
                first = await self._reader.readexactly(1)
                if first == b"A":
                    line = first + await self._reader.readuntil(b"\n")
                    normalized = line.decode("ascii", errors="replace").strip().upper()
                    if normalized.startswith("AT+DTUPN"):
                        self.dtupn_queries += 1
                        self.query_seen.set()
                        self._writer.write(
                            f"AT+DTUPN:{self._pn}\r\n".encode("ascii")
                        )
                    elif normalized == "AT+UART?":
                        self._writer.write(b"AT+UART:9600,8,1,NONE\r\n")
                    elif normalized.startswith("AT+UART="):
                        self._writer.write(b"AT+UART:W000\r\n")
                    await self._writer.drain()
                    continue

                request = first + await self._reader.readexactly(7)
                if decode_read_request(request) is None:
                    # A raw-only simulated collector ignores a complete FC4
                    # attempt. Never manufacture a reply to an invalid RTU
                    # request by treating a framed header as register fields.
                    header = decode_header(request)
                    assert header.fcode == 4
                    await self._reader.readexactly(header.payload_len)
                    self.fc4_queries += 1
                    continue
                function = request[1]
                address = int.from_bytes(request[2:4], "big")
                count = int.from_bytes(request[4:6], "big")
                self.modbus_queries += 1
                response = bytearray((request[0], function, count * 2))
                for register in range(address, address + count):
                    response.extend(
                        int(self._registers.get(register, 0)).to_bytes(2, "big")
                    )
                response.extend(crc16_modbus(response).to_bytes(2, "little"))
                self._writer.write(response)
                await self._writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, OSError):
            return


class _Fc2OnlyCollector(_SilentFramedFc1Collector):
    """Identify over FC2, answer FC4 and normally ignore FC1."""

    def __init__(self, pn: str, *, answer_heartbeat: bool = False) -> None:
        super().__init__(pn)
        self.answer_heartbeat = answer_heartbeat
        self.fc2_seen = asyncio.Event()
        self.allow_reply = asyncio.Event()
        self.allow_reply.set()

    async def _serve(self) -> None:
        assert self._reader is not None
        assert self._writer is not None
        try:
            while True:
                header = decode_header(await self._reader.readexactly(HEADER_SIZE))
                payload = await self._reader.readexactly(header.payload_len)
                if header.fcode != FC_HEARTBEAT:
                    self.other_queries += 1
                if header.fcode == FC_HEARTBEAT:
                    self.fc1_queries += 1
                    if not self.answer_heartbeat:
                        continue
                    response = self._pn.encode("ascii")
                elif header.fcode == 2 and payload == b"\x02":
                    self.fc2_seen.set()
                    await self.allow_reply.wait()
                    response = b"\x00\x02" + self._pn.encode("ascii")
                elif header.fcode == 4:
                    response = b"inverter-reply"
                else:
                    continue
                self._writer.write(encode_header(
                    header.tid, 0x0102, HEADER_SIZE + len(response),
                    0xFF, header.fcode,
                ) + response)
                await self._writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, OSError):
            return


class RuntimeSilentIdentityBootstrapTests(unittest.IsolatedAsyncioTestCase):
    async def test_slow_udp_does_not_spend_real_silent_socket_identity_window(self):
        """Borrow the real listener and identify/route a socket arriving during UDP."""
        for wire, collector_type in (
            ("at_text", _SilentAtCollector),
            ("eybond_framed", _SilentFramedFc1Collector),
        ):
            with self.subTest(wire=wire):
                port = _free_port()
                manager = self._manager(port=port, challenge=wire)
                collector = collector_type(FULL_PN)
                await manager.async_start()

                async def slow_udp(**kwargs):
                    await collector.connect(port)
                    await asyncio.sleep(0.4)  # Exceeds the caller's 0.2s budget.
                    return types.SimpleNamespace(reply="", reply_from="")

                try:
                    with patch(
                        "custom_components.eybond_local.runtime.link.callback."
                        "async_send_callback_trigger", side_effect=slow_udp,
                    ) as trigger:
                        self.assertTrue(await manager.async_try_connect(timeout=0.2))
                    trigger.assert_awaited_once()
                    self.assertEqual(manager.session_handle.collector_pn, FULL_PN)
                    attempt = manager.callback_trigger_diagnostics()["collector_callback_last_attempt"]
                    self.assertEqual(attempt["identity_result"], "identified")
                    self.assertEqual(attempt["outcome"], "connected")
                    self.assertEqual(attempt["baseline_sessions"], 0)
                    self.assertGreaterEqual(attempt["trigger_elapsed_ms"], 350)
                finally:
                    await collector.stop()
                    await manager.async_stop()

    async def _confirmed_listener(self, wire="eybond_framed"):
        port = _free_port()
        evidence = ConfirmedSessionProtocolEvidence.from_record({
            "collector_confirmed_session_protocol": wire,
            "collector_confirmed_session_protocol_pn": FULL_PN,
            "collector_confirmed_session_protocol_source": "live_session",
        }, entry_pn=FULL_PN)
        manager = self._manager(port=port, challenge=wire, confirmed_evidence=evidence)
        await manager.async_start()
        self.addAsyncCleanup(manager.async_stop)
        listener = await _acquire_shared_listener("0.0.0.0", port)
        self.addAsyncCleanup(
            _release_shared_listener, listener,
            close_pending=True, close_payload=True, close_at=True,
        )
        registry = CallbackSessionRegistry(sessions_source=lambda: tuple(
            {**row, "listener_port": port}
            for row in listener.discovered_collector_sessions()
        ))
        registry.claim("issue66-fc2-entry", collector_pn=FULL_PN)
        manager.set_callback_ownership(registry, "issue66-fc2-entry")
        accepted = asyncio.Event()
        manager.set_collector_connection_watcher(lambda ip: accepted.set())
        self.addCleanup(manager.set_collector_connection_watcher, None)
        return manager, port, listener, accepted

    async def test_diagnostic_reconnect_replaces_only_selected_same_ip_socket(self):
        manager, port, _, _ = await self._confirmed_listener()
        registry = manager._callback_ownership_registry
        sibling = self._manager(port=port, collector_pn=FOREIGN_PN, challenge="eybond_framed")
        registry.claim("sibling", collector_pn=FOREIGN_PN)
        sibling.set_callback_ownership(registry, "sibling")
        await sibling.async_start()
        self.addAsyncCleanup(sibling.async_stop)
        old, foreign, new = (
            _Fc2OnlyCollector(pn, answer_heartbeat=True) for pn in (FULL_PN, FOREIGN_PN, FULL_PN)
        )
        for peer in (old, foreign, new):
            self.addAsyncCleanup(peer.stop)
        for link, peer in ((manager, old), (sibling, foreign)):
            await peer.connect(port)
            self.assertTrue(await link.async_try_connect(timeout=3, passive=True))
        before = manager.owned_session_identity
        untouched = sibling.owned_session_identity
        self.assertEqual(await manager.transport.async_send_forward(
            b"read-only-test", devcode=1, collector_addr=255,
        ), b"inverter-reply")
        with patch.object(manager, "_send_callback_trigger", new=AsyncMock()) as trigger:
            task = asyncio.create_task(manager.async_diagnostic_reconnect_tcp(
                expected_session=before, timeout=3,
            ))
            self.addCleanup(task.cancel)
            await asyncio.wait_for(asyncio.shield(old._task), 1)
            self.assertFalse(task.done())
            await new.connect(port)
            self.assertEqual(await task, "reconnected")
            self.assertNotEqual(manager.owned_session_identity, before)
            self.assertEqual(manager.session_handle.collector_pn, FULL_PN)
            # A request queued for the old socket must never drop its successor.
            self.assertEqual(await manager.async_diagnostic_reconnect_tcp(
                expected_session=before, timeout=.2,
            ), "session_unverified")
            trigger.assert_not_awaited()
        self.assertEqual(sibling.owned_session_identity, untouched)
        for link in (manager, sibling):
            self.assertEqual(await link.transport.async_send_forward(
                b"read-only-test", devcode=1, collector_addr=255,
            ), b"inverter-reply")

    async def test_diagnostic_reconnect_refuses_weak_or_ambiguous_identity(self):
        manager, port, _, _ = await self._confirmed_listener()
        peer = _Fc2OnlyCollector(FULL_PN, answer_heartbeat=True)
        self.addAsyncCleanup(peer.stop)
        await peer.connect(port)
        self.assertTrue(await manager.async_try_connect(timeout=3, passive=True))
        before = manager.owned_session_identity
        registry = manager._callback_ownership_registry
        session, handle = registry.observe_owned_runtime_session(manager._callback_entry_id)
        weak = replace(session, identity_source="framed_heartbeat")
        self.assertFalse(weak.has_strong_identity)
        with patch.object(CallbackSessionRegistry, "observe_owned_runtime_session", return_value=(weak, handle)):
            self.assertEqual(await manager.async_diagnostic_reconnect_tcp(
                expected_session=before, timeout=.2,
            ), "session_unverified")
        duplicate = replace(session, session_id="another-open-socket")
        with patch.object(CallbackSessionRegistry, "observed_sessions_per_socket", return_value=(session, duplicate)):
            self.assertEqual(await manager.async_diagnostic_reconnect_tcp(
                expected_session=before, timeout=.2,
            ), "session_ambiguous")
        self.assertTrue(manager.connected)
        self.assertEqual(manager.owned_session_identity, before)
        self.assertFalse(peer._task.done())

    async def test_diagnostic_reconnect_requires_owned_idle_socket_and_never_triggers(self):
        manager, port, listener, _ = await self._confirmed_listener()
        peer = _Fc2OnlyCollector(FULL_PN, answer_heartbeat=True)
        self.addAsyncCleanup(peer.stop)
        await peer.connect(port)
        self.assertTrue(await manager.async_try_connect(timeout=3, passive=True))
        before = manager.owned_session_identity
        connection = listener.payload_connection_for_session(before[0])
        with patch.object(manager, "_send_callback_trigger", new=AsyncMock()) as trigger:
            async with connection._request_lock:
                self.assertEqual(await manager.async_diagnostic_reconnect_tcp(
                    expected_session=before, timeout=.2,
                ), "session_busy_or_changed")
            with patch.object(manager, "_route_lease", object()):
                self.assertEqual(await manager.async_diagnostic_reconnect_tcp(
                    expected_session=before, timeout=.2,
                ), "session_unavailable")
            self.assertTrue(manager.connected)
            self.assertEqual(await manager.async_diagnostic_reconnect_tcp(
                expected_session=before, timeout=.15,
            ), "reconnect_timeout")
            self.assertFalse(manager.connected)
            trigger.assert_not_awaited()

    async def test_fc2_identity_handoff_proves_liveness_without_heartbeat(self):
        """#66: the listener's successful identity read must survive activation."""
        manager, port, listener, _ = await self._confirmed_listener()
        previous_session_id = ""
        for _ in range(2):
            collector = _Fc2OnlyCollector(FULL_PN)
            self.addAsyncCleanup(collector.stop)
            await collector.connect(port)
            await asyncio.sleep(.35)
            with patch.object(manager, "_send_callback_trigger", new=AsyncMock()) as trigger:
                self.assertTrue(await manager.async_try_connect(timeout=2))
                trigger.reset_mock()
                self.assertTrue(await manager.async_try_connect(
                    timeout=.3, require_heartbeat=True,
                ))
                trigger.assert_not_awaited()
            self.assertNotEqual(manager._claimed_session_id(), previous_session_id)
            previous_session_id = manager._claimed_session_id()
            self.assertFalse(manager.collector_info.heartbeat_fresh)
            self.assertEqual(collector.other_queries, 1)  # Only listener FC2.
            self.assertEqual(await manager._transport.async_send_forward(
                b"read-only-test", devcode=1, collector_addr=255,
            ), b"inverter-reply")
            await collector.stop()
            deadline = asyncio.get_running_loop().time() + 2
            while any(row["session_id"] == previous_session_id
                      for row in listener.discovered_collector_sessions()):
                self.assertLess(asyncio.get_running_loop().time(), deadline)
                await asyncio.sleep(.01)

    async def test_immediate_reconnect_uses_the_incoming_identity_without_udp(self):
        """#70: the TCP watcher fires before the listener has read the PN."""
        for wire, factory in (("eybond_framed", _Fc2OnlyCollector), ("at_text", _SilentAtCollector)):
            with self.subTest(wire=wire):
                manager, port, listener, accepted = await self._confirmed_listener(wire)
                collector = factory(FULL_PN)
                self.addAsyncCleanup(collector.stop)
                await collector.connect(port)
                await asyncio.wait_for(accepted.wait(), 1)
                incoming = listener.silent_pending_collector_sessions()[0]["session_id"]
                with patch.object(manager, "_send_callback_trigger", return_value="no_reply") as udp:
                    connected = await manager.async_try_connect(timeout=2, require_heartbeat=True)
                udp.assert_not_awaited()
                self.assertTrue(connected)
                self.assertEqual(manager._claimed_session_id(), incoming)
                self.assertEqual(manager.session_handle.collector_pn, FULL_PN)
                diag = manager.callback_trigger_diagnostics()
                self.assertTrue(diag["collector_callback_on_demand"])
                self.assertEqual(diag["collector_callback_trigger_count"], 0)
                attempt = diag["collector_callback_last_attempt"]
                self.assertNotIn("trigger_phase_started_at", attempt)
                self.assertEqual(attempt["trigger_result"], "not_sent")
                self.assertEqual(attempt["outcome"], "connected")
                if wire == "eybond_framed":
                    self.assertTrue(collector.fc2_seen.is_set())
                    self.assertEqual(collector.other_queries, 1)
                    self.assertEqual(await manager._transport.async_send_forward(
                        b"read-only-test", devcode=1, collector_addr=255,
                    ), b"inverter-reply")
                    # One ordinary heartbeat starts on activation, not a second
                    # speculative FC1 identity probe before the handoff.
                    self.assertEqual(collector.fc1_queries, 1)
                else:
                    self.assertEqual(collector.dtupn_queries, 1)

    async def test_slow_initial_read_survives_a_short_poll_and_cancellation(self):
        manager, port, _, _ = await self._confirmed_listener()
        collector = _Fc2OnlyCollector(FULL_PN)
        collector.allow_reply.clear()
        self.addAsyncCleanup(collector.stop)
        await collector.connect(port)
        await asyncio.wait_for(collector.fc2_seen.wait(), 1)
        with patch.object(manager, "_send_callback_trigger", return_value="no_reply") as udp:
            self.assertFalse(await asyncio.wait_for(manager.async_try_connect(timeout=.03), .5))
            attempt = manager.callback_trigger_diagnostics()["collector_callback_last_attempt"]
            self.assertEqual(attempt["outcome"], "identity_pending")
            task = asyncio.create_task(manager.async_try_connect(timeout=2))
            await asyncio.sleep(.02)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            collector.allow_reply.set()
            self.assertTrue(await manager.async_try_connect(timeout=1, require_heartbeat=True))
        udp.assert_not_awaited()
        self.assertEqual(collector.other_queries, 1)
        self.assertLessEqual(collector.fc1_queries, 1)  # Post-activation heartbeat only.

    async def test_unresolved_same_ip_peer_does_not_block_a_confirmed_session(self):
        manager, port, listener, accepted = await self._confirmed_listener()
        foreign = _Fc2OnlyCollector(FOREIGN_PN)
        foreign.allow_reply.clear()
        ours = _Fc2OnlyCollector(FULL_PN)
        self.addAsyncCleanup(foreign.stop)
        self.addAsyncCleanup(ours.stop)
        await foreign.connect(port)
        await asyncio.wait_for(foreign.fc2_seen.wait(), 1)
        foreign_id = listener.silent_pending_collector_sessions()[0]["session_id"]
        accepted.clear()
        await ours.connect(port)
        await asyncio.wait_for(accepted.wait(), 1)
        with patch.object(manager, "_send_callback_trigger", return_value="no_reply") as udp:
            self.assertTrue(await manager.async_try_connect(timeout=1))
        udp.assert_not_awaited()
        self.assertEqual(manager.session_handle.collector_pn, FULL_PN)
        self.assertNotEqual(manager._claimed_session_id(), foreign_id)
        self.assertTrue(any(
            row["session_id"] == foreign_id for row in listener.silent_pending_collector_sessions()
        ))

    async def test_same_ip_foreign_incoming_does_not_suppress_our_callback(self):
        manager, port, listener, accepted = await self._confirmed_listener()
        foreign = _Fc2OnlyCollector(FOREIGN_PN)
        ours = _SilentFramedFc1Collector(FULL_PN)
        self.addAsyncCleanup(foreign.stop)
        self.addAsyncCleanup(ours.stop)
        await foreign.connect(port)
        await asyncio.wait_for(accepted.wait(), 1)
        foreign_id = listener.silent_pending_collector_sessions()[0]["session_id"]

        async def trigger():
            self.assertTrue(foreign.fc2_seen.is_set())
            self.assertFalse(manager._claimed_session_id())
            await ours.connect(port)
            return "no_reply"

        with patch.object(manager, "_send_callback_trigger", side_effect=trigger) as udp:
            self.assertTrue(await manager.async_try_connect(timeout=2))
        udp.assert_awaited_once()
        self.assertEqual(manager.session_handle.collector_pn, FULL_PN)
        self.assertNotEqual(manager._claimed_session_id(), foreign_id)
        self.assertEqual((foreign.fc1_queries, foreign.other_queries), (0, 1))
        attempt = manager.callback_trigger_diagnostics()["collector_callback_last_attempt"]
        self.assertIs(attempt["identified_session_in_baseline"], False)

    async def test_strong_passive_session_from_different_ip_is_adopted_without_udp(self):
        """Issue #66 shape: full PN, working FC2/FC4, stale configured peer IP."""
        await self._exercise_different_peer_recovery(arrive_during_trigger=False)

    async def test_session_from_different_ip_recovers_even_if_udp_send_fails(self):
        await self._exercise_different_peer_recovery(arrive_during_trigger=True)

    async def _exercise_different_peer_recovery(self, *, arrive_during_trigger):
        port = _free_port()
        listener = await _acquire_shared_listener("0.0.0.0", port)
        self.addAsyncCleanup(
            _release_shared_listener, listener,
            close_pending=True, close_payload=True, close_at=True,
        )
        manager = self._manager(port=port, challenge="eybond_framed")
        registry = CallbackSessionRegistry(sessions_source=lambda: tuple(
            {**row, "listener_port": port}
            for row in listener.discovered_collector_sessions()
        ))
        registry.claim("issue66-entry", collector_pn=FULL_PN)
        manager.set_callback_ownership(registry, "issue66-entry")
        await manager.async_start()
        self.addAsyncCleanup(manager.async_stop)
        scenario = resolve_scenario(
            preset="modbus_smg_readonly", profile=CollectorProfile(pn=FULL_PN),
        )
        collector = FakeCollectorService(
            listen_ip="127.0.0.1", udp_port=_free_udp_port(),
            tcp_bind_ip="127.0.0.2", heartbeat_interval=30,
            connect_timeout=2, udp_reply="rsp>server=1;", scenario=scenario,
        )
        self.addAsyncCleanup(collector.stop)
        session_id = ""
        if not arrive_during_trigger:
            await collector._ensure_reverse_tcp("127.0.0.1", port)
            deadline = asyncio.get_running_loop().time() + 2
            while not listener.discovered_collector_sessions():
                self.assertLess(asyncio.get_running_loop().time(), deadline)
                await asyncio.sleep(0.02)
            session_id = listener.discovered_collector_sessions()[0]["session_id"]
            pn, source = await SessionPinnedIdentityReader(host="0.0.0.0").async_read_full_pn(
                session_id=session_id, session_protocol="eybond_framed", listener_port=port,
            )
            self.assertEqual((pn, source), (FULL_PN, "fc2_parameter_2"))

        async def failed_trigger(**kwargs):
            if arrive_during_trigger:
                # The inbound connection is independent of whether sending to
                # the stale configured UDP target succeeds.
                await collector._ensure_reverse_tcp("127.0.0.1", port)
            raise OSError(101, "Network unreachable")

        with patch(
            "custom_components.eybond_local.runtime.link.callback.async_send_callback_trigger",
            new=AsyncMock(side_effect=failed_trigger),
        ) as trigger:
            self.assertTrue(await manager.async_try_connect(timeout=2))
        self.assertEqual(trigger.await_count, int(arrive_during_trigger))
        if session_id:
            self.assertEqual(manager._claimed_session_id(), session_id)
        self.assertEqual(manager.session_handle.collector_pn, FULL_PN)
        self.assertIn("fc2_parameter_2", manager.session_handle.identity_sources)
        self.assertEqual(manager.collector_info.remote_ip, "127.0.0.2")
        self.assertEqual(manager._collector_ip, "127.0.0.1")
        session = ModbusSession(
            manager._transport, devcode=1, collector_addr=scenario.collector_addr,
            slave_id=scenario.device_addr,
        )
        self.assertEqual(
            await session.read_holding(338, 1), [scenario.modbus_registers[338]],
        )

    async def test_silent_fc1_short_heartbeat_upgrades_on_same_socket(self) -> None:
        """A late short heartbeat proves the dialect, not the full identity."""
        port = _free_port()
        manager = self._manager(port=port, challenge="eybond_framed")
        collector = _SilentFramedFc1Collector(FULL_PN, short_fc1=True)
        await manager.async_start()
        self.addAsyncCleanup(manager.async_stop)
        await collector.connect(port)
        self.addAsyncCleanup(collector.stop)
        await asyncio.sleep(0.35)
        with patch(
            "custom_components.eybond_local.runtime.link.callback.async_send_callback_trigger",
            new=AsyncMock(return_value=types.SimpleNamespace(reply="", reply_from="")),
        ) as trigger:
            connected = await manager.async_try_connect(timeout=4.0)
        self.assertTrue(connected)
        self.assertEqual(trigger.await_count, 1)
        self.assertEqual(collector.other_queries, 1)
        self.assertEqual(manager.session_handle.collector_pn, FULL_PN)
        self.assertIn("fc2_parameter_2", manager.session_handle.identity_sources)

    def _manager(
        self,
        *,
        port: int,
        challenge: str = "at_text",
        collector_pn: str = FULL_PN,
        confirmed_evidence=None,
    ):
        return EybondRuntimeLinkManager(
            server_ip="127.0.0.1",
            collector_ip="127.0.0.1",
            collector_pn=collector_pn,
            collector_identity_challenge_protocol=challenge,
            confirmed_session_protocol_evidence=confirmed_evidence,
            tcp_port=port,
            udp_port=58899,
            discovery_target="127.0.0.1",
            discovery_interval=30,
            heartbeat_interval=60,
        )

    async def _exercise(self, *, response_pn: str, challenge: str = "at_text"):
        port = _free_port()
        manager = self._manager(port=port, challenge=challenge)
        collector = _SilentAtCollector(response_pn)
        await manager.async_start()
        await collector.connect(port)
        # Let the listener park the socket as fully silent before the runtime
        # attempt. This proves that no new TCP connection is required.
        await asyncio.sleep(0.35)
        fake_probe = types.SimpleNamespace(reply="", reply_from="")
        try:
            with patch(
                "custom_components.eybond_local.runtime.link.callback."
                "async_send_callback_trigger",
                new=AsyncMock(return_value=fake_probe),
            ):
                connected = await manager.async_try_connect(timeout=2.5)
            return (
                connected,
                collector.dtupn_queries,
                manager.session_handle,
                manager.listener_diagnostics(),
            )
        finally:
            # Assertions inspect the live manager before this cleanup.
            await collector.stop()
            await manager.async_stop()

    async def test_existing_silent_at_socket_is_identified_and_routed(self) -> None:
        connected, queries, handle, diagnostics = await self._exercise(
            response_pn=FULL_PN
        )

        self.assertTrue(connected)
        self.assertEqual(queries, 1)
        self.assertEqual(handle.collector_pn, FULL_PN)
        self.assertTrue(handle.uses_at_text_wire)
        self.assertIs(
            diagnostics["collector_callback_last_attempt"]["identified_session_in_baseline"], True
        )
        self.assertEqual(diagnostics["collector_identity_challenge_protocol"], "at_text")
        self.assertEqual(diagnostics["collector_identity_challenge_active"], "")

    async def test_foreign_strong_pn_never_becomes_the_entry_wire(self) -> None:
        connected, queries, handle, diagnostics = await self._exercise(
            response_pn=FOREIGN_PN
        )

        self.assertFalse(connected)
        self.assertEqual(queries, 1)
        self.assertFalse(handle.observed)
        # Identifying an old silent socket does not prove it called back.
        self.assertEqual(diagnostics["collector_callback_state"], "callback_timeout")
        self.assertEqual(
            diagnostics["collector_identity_challenge_active"],
            "",
        )

    async def test_foreign_callback_is_not_evidence_for_the_next_attempt(self) -> None:
        port = _free_port()
        manager = self._manager(port=port)
        collector = _SilentAtCollector(FOREIGN_PN)
        await manager.async_start()
        self.addAsyncCleanup(manager.async_stop)
        self.addAsyncCleanup(collector.stop)

        async def trigger(**kwargs):
            if not collector.query_seen.is_set():
                await collector.connect(port)
            return types.SimpleNamespace(reply="", reply_from="")

        with patch(
            "custom_components.eybond_local.runtime.link.callback.async_send_callback_trigger",
            side_effect=trigger,
        ) as udp:
            self.assertFalse(await manager.async_try_connect(timeout=2.5))
            first = manager.callback_trigger_diagnostics()
            self.assertEqual(first["collector_callback_state"], "callback_identity_mismatch")
            self.assertFalse(await manager.async_try_connect(timeout=0.1))
            second = manager.callback_trigger_diagnostics()
            self.assertEqual(udp.await_count, 2)

        attempt = second["collector_callback_last_attempt"]
        self.assertEqual(attempt["baseline_sessions"], 1)
        self.assertEqual(attempt["trigger_result"], "no_reply")
        self.assertEqual(attempt["identity_result"], "no_session")
        self.assertEqual(second["collector_callback_state"], "callback_timeout")
        self.assertEqual(collector.dtupn_queries, 1)
        self.assertFalse(manager.session_handle.observed)

    async def test_unknown_wire_never_sends_at_after_fc1_on_same_socket(self) -> None:
        connected, queries, handle, _diagnostics = await self._exercise(
            response_pn=FULL_PN,
            challenge="",
        )

        self.assertFalse(connected)
        # The first unknown-wire candidate is framed FC1. This AT-only fake
        # therefore sees no DTUPN; the negotiator retires the socket rather than
        # appending AT bytes to the same stream.
        self.assertEqual(queries, 0)
        self.assertFalse(handle.observed)

    async def test_issue37_fully_silent_unknown_wire_is_identified_by_fc1(self) -> None:
        await self._assert_fc1_runtime_identity(announce=False)

    async def test_fc1_only_weak_heartbeat_uses_known_wire_identity_policy(self) -> None:
        await self._assert_fc1_runtime_identity(announce=True)

    async def _assert_fc1_runtime_identity(self, *, announce: bool) -> None:
        port = _free_port()
        # Exact issue #37 shape: the durable entry has only the shortened PN,
        # while the fully silent collector returns its full PN to the bounded
        # FC=1 identity challenge on that same physical session.
        manager = self._manager(
            port=port,
            challenge="",
            collector_pn=ISSUE37_SHORT_PN,
        )
        collector = _SilentFramedFc1Collector(ISSUE37_FULL_PN)
        await manager.async_start()
        await collector.connect(port)
        if announce:
            payload = ISSUE37_FULL_PN.encode("ascii")
            collector._writer.write(
                encode_header(0x8001, 0x0102, HEADER_SIZE + len(payload), 255, FC_HEARTBEAT)
                + payload
            )
            await collector._writer.drain()
        await asyncio.sleep(0.35)
        fake_probe = types.SimpleNamespace(reply="", reply_from="")
        try:
            with patch(
                "custom_components.eybond_local.runtime.link.callback."
                "async_send_callback_trigger",
                new=AsyncMock(return_value=fake_probe),
            ) as trigger:
                connected = await manager.async_try_connect(timeout=2.5)

            self.assertTrue(connected)
            self.assertEqual(trigger.await_count, 1)
            # One FC1 is the exact-session identity challenge.  Once that
            # succeeds, normal framed activation may immediately send its own
            # heartbeat request on the now-owned socket.
            self.assertGreaterEqual(collector.fc1_queries, 1)
            self.assertEqual(collector.other_queries, 1 if announce else 0)
            handle = manager.session_handle
            self.assertTrue(handle.observed)
            self.assertTrue(handle.uses_framed_wire)
            self.assertEqual(handle.collector_pn, ISSUE37_FULL_PN)
            self.assertIn("fc1_identity_challenge", handle.identity_sources)
        finally:
            await collector.stop()
            await manager.async_stop()

    async def test_cancellation_releases_probe_lease_and_clears_active_state(self) -> None:
        port = _free_port()
        manager = self._manager(port=port)
        collector = _SilentAtCollector(FULL_PN, answer=False)
        await manager.async_start()
        await collector.connect(port)
        await asyncio.sleep(0.35)
        listener = manager._transport._listener
        assert listener is not None
        baseline_ref_count = listener._ref_count
        fake_probe = types.SimpleNamespace(reply="", reply_from="")
        try:
            with patch(
                "custom_components.eybond_local.runtime.link.callback."
                "async_send_callback_trigger",
                new=AsyncMock(return_value=fake_probe),
            ):
                task = asyncio.create_task(manager.async_try_connect(timeout=10.0))
                await asyncio.wait_for(collector.query_seen.wait(), timeout=2.0)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

            self.assertEqual(
                manager.listener_diagnostics()["collector_identity_challenge_active"],
                "",
            )
            self.assertEqual(listener._ref_count, baseline_ref_count)
            self.assertFalse(manager.session_handle.observed)
        finally:
            await collector.stop()
            await manager.async_stop()


class ManagedCallbackReconnectTests(unittest.IsolatedAsyncioTestCase):
    async def test_background_retry_waits_for_own_socket_without_blocking_other_collector(self):
        """Two PNs, same peer and listener. B must finish before A connects."""
        host, port = "127.0.0.1", _free_port()
        listener = await _acquire_shared_listener("0.0.0.0", port)
        self.addAsyncCleanup(
            _release_shared_listener, listener,
            close_pending=True, close_payload=True, close_at=True,
        )
        registry = CallbackSessionRegistry(sessions_source=lambda: tuple(
            {**row, "listener_port": port} for row in listener.discovered_collector_sessions()
        ))

        async def start(pn, label):
            registry.claim(label, collector_pn=pn)
            udp = _free_udp_port()
            spec = build_connection_spec({
                CONF_SERVER_IP: host, CONF_TCP_PORT: port, CONF_UDP_PORT: udp,
                CONF_COLLECTOR_IP: host, CONF_COLLECTOR_PN: pn,
                CONF_DISCOVERY_TARGET: host, CONF_HEARTBEAT_INTERVAL: 60,
            }, {})
            hub = create_runtime_manager(spec, driver_hint="modbus_smg")
            hub.set_callback_ownership(registry, label)
            service = FakeCollectorService(
                listen_ip=host, udp_port=udp, tcp_bind_ip=host, heartbeat_interval=30,
                connect_timeout=2, udp_reply="rsp>server=1;",
                persistent_endpoint=label + ".invalid,18899,TCP",
                scenario=resolve_scenario(
                    preset="modbus_smg_readonly", profile=CollectorProfile(pn=pn),
                    framed_endpoint_management=True,
                ),
            )
            await service.start()
            self.addAsyncCleanup(service.stop)
            await hub.async_start()
            self.addAsyncCleanup(hub.async_stop)
            return hub, service

        first, a = await start(FULL_PN, "first")
        second, b = await start(FOREIGN_PN, "second")
        dial = a._ensure_reverse_tcp
        arrival, release = asyncio.Event(), asyncio.Event()

        async def slow(*args, **kwargs):
            arrival.set()
            await release.wait()
            await dial(*args, **kwargs)

        a._ensure_reverse_tcp = slow
        task = asyncio.create_task(first.async_get_collector_server_endpoint_state(
            timeout=60, require_heartbeat=False, background_retry=True,
        ))
        try:
            async with asyncio.timeout(8):
                await arrival.wait()
                state = await second.async_get_collector_server_endpoint_state(
                    timeout=2, require_heartbeat=False,
                )
                self.assertEqual(state["current_endpoint"], "second.invalid,18899,TCP")
                self.assertFalse(first._link_manager.connected)
                self.assertFalse(task.done())
                release.set()
                self.assertEqual((await task)["current_endpoint"], "first.invalid,18899,TCP")
            self.assertEqual(first._link_manager.session_handle.collector_pn, FULL_PN)
            self.assertEqual(second._link_manager.session_handle.collector_pn, FOREIGN_PN)
            self.assertEqual((a.discovery_rx_count, b.discovery_rx_count), (1, 1))
        finally:
            release.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_late_same_pn_redial_and_missing_redial_on_real_sockets(self):
        """Only the collector knows why it dialled; we can count actual UDP."""
        host, port, udp = "127.0.0.1", _free_port(), _free_udp_port()
        listener = await _acquire_shared_listener("0.0.0.0", port)
        self.addAsyncCleanup(
            _release_shared_listener, listener,
            close_pending=True, close_payload=True, close_at=True,
        )
        registry = CallbackSessionRegistry(sessions_source=lambda: tuple(
            {**row, "listener_port": port} for row in listener.discovered_collector_sessions()
        ))
        registry.claim("managed-retry", collector_pn=FULL_PN)
        spec = build_connection_spec({
            CONF_SERVER_IP: host, CONF_TCP_PORT: port, CONF_UDP_PORT: udp,
            CONF_COLLECTOR_IP: host, CONF_COLLECTOR_PN: FULL_PN,
            CONF_DISCOVERY_TARGET: host, CONF_HEARTBEAT_INTERVAL: 60,
        }, {})
        hub = create_runtime_manager(spec, driver_hint="modbus_smg")
        hub.set_callback_ownership(registry, "managed-retry")
        target = ManagedCallbackTarget(FULL_PN, (host, port, "TCP"), "", "2026-01-01T00:00:00Z")
        collector = FakeCollectorService(
            listen_ip=host, udp_port=udp, tcp_bind_ip=host, heartbeat_interval=30,
            connect_timeout=2, udp_reply="rsp>server=1;",
            scenario=resolve_scenario(
                preset="modbus_smg_readonly", profile=CollectorProfile(pn=FULL_PN),
                framed_endpoint_management=True,
            ),
        )
        await collector.start()
        self.addAsyncCleanup(collector.stop)
        await hub.async_start()
        self.addAsyncCleanup(hub.async_stop)

        async def poll():
            return await hub.async_refresh(poll_interval=60, managed_callback_target=target)

        async def lose_connection():
            await collector._close_tcp_only()
            async with asyncio.timeout(3):
                while listener.discovered_collector_sessions() or hub._link_manager.connected:
                    await asyncio.sleep(0.01)
            self.assertFalse((await poll()).connected)

        with patch("custom_components.eybond_local.runtime.managed_callback.monotonic") as now:
            now.return_value = 0
            self.assertTrue((await poll()).connected)
            self.assertEqual(collector.discovery_rx_count, 1)  # Cold start, no read yet.
            await hub.async_get_collector_server_endpoint_state()
            await lose_connection()
            now.return_value = 119
            self.assertFalse((await poll()).connected)
            self.assertEqual(collector.discovery_rx_count, 1)

            await collector._ensure_reverse_tcp(host, port)
            async with asyncio.timeout(3):
                while not listener.discovered_collector_sessions():
                    await asyncio.sleep(0.01)
            recovered = await poll()
            self.assertTrue(recovered.connected)
            self.assertGreater(recovered.values["runtime_measurement_fresh_count"], 0)
            self.assertEqual(collector.discovery_rx_count, 1)
            await hub.async_get_collector_server_endpoint_state()
            await lose_connection()
            self.assertEqual(collector.discovery_rx_count, 1)
            now.return_value = 239
            self.assertTrue((await poll()).connected)
            self.assertEqual(collector.discovery_rx_count, 2)


class Issue37WeakHeartbeatRuntimeRegressionTests(
    unittest.IsolatedAsyncioTestCase
):
    """Issue #37: a weak heartbeat is a candidate, never a runtime claim proof."""

    @staticmethod
    async def _wait_for_weak_session(
        registry: CallbackSessionRegistry,
    ) -> str:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2.0
        while loop.time() < deadline:
            for session in registry.observed_sessions_per_socket():
                if (
                    session.collector_pn == ISSUE37_SHORT_PN
                    and session.identity_source == "framed_heartbeat"
                ):
                    return session.session_id
            await asyncio.sleep(0.02)
        raise AssertionError("weak framed-heartbeat session did not appear")

    async def _exercise(
        self,
        *,
        durable_pn: str,
        collector_pn: str,
        answer_fc2: bool,
        session_on_primary: bool = False,
        callback_on_demand: bool = True,
    ) -> tuple[bool, tuple, str, int]:
        session_port = _free_port()
        listener = await _acquire_shared_listener("0.0.0.0", session_port)
        primary_port = session_port if session_on_primary else _free_port()
        udp_port = _free_udp_port()
        manager = EybondRuntimeLinkManager(
            server_ip="127.0.0.1",
            collector_ip="127.0.0.1",
            collector_pn=durable_pn,
            collector_identity_challenge_protocol="eybond_framed",
            tcp_port=primary_port,
            advertised_tcp_port=session_port,
            udp_port=udp_port,
            discovery_target="127.0.0.1",
            discovery_interval=30,
            heartbeat_interval=60,
        )
        registry = CallbackSessionRegistry(
            sessions_source=lambda: tuple(
                {**row, "listener_port": session_port}
                for row in listener.discovered_collector_sessions()
            )
        )
        registry.claim("issue-37-entry", collector_pn=durable_pn)
        manager.set_callback_ownership(registry, "issue-37-entry")
        manager.set_reverse_discovery_enabled(callback_on_demand)
        collector = _weak_framed_collector(
            udp_port=udp_port,
            pn=collector_pn,
            answer_fc2=answer_fc2,
        )
        primary_listener = None
        try:
            if primary_port != session_port:
                # Reserve the primary listener before any fake collector TCP
                # connect can claim this ephemeral port. No runtime owner is
                # registered yet, so the weak session below remains parked.
                primary_listener = await _acquire_shared_listener(
                    "0.0.0.0", primary_port,
                )
            await collector.start()
            # Reproduce the support archive faithfully: the callback session is
            # already open and the listener has learned only the 14-character
            # heartbeat prefix before the entry runtime starts and registers
            # its route. It therefore remains parked instead of being routed
            # opportunistically by an already-running transport owner.
            await async_send_callback_trigger(
                bind_ip="127.0.0.1",
                advertised_server_ip="127.0.0.1",
                advertised_server_port=session_port,
                target_ip="127.0.0.1",
                udp_port=udp_port,
                timeout=0.2,
                source="issue37_preexisting_session",
            )
            await manager.async_start()
            weak_session_id = await self._wait_for_weak_session(registry)
            trigger = AsyncMock(
                return_value=types.SimpleNamespace(reply="", reply_from="")
            )
            with patch(
                "custom_components.eybond_local.runtime.link.callback."
                "async_send_callback_trigger",
                new=trigger,
            ):
                connected = await manager.async_try_connect(timeout=2.5)
            return (
                connected,
                registry.observed_sessions_per_socket(),
                weak_session_id,
                trigger.await_count,
            )
        finally:
            await collector.stop()
            await manager.async_stop()
            if primary_listener is not None:
                await _release_shared_listener(
                    primary_listener,
                    close_pending=True,
                    close_payload=True,
                    close_at=True,
                )
            await _release_shared_listener(
                listener,
                close_pending=True,
                close_payload=True,
                close_at=True,
            )

    async def test_primary_port_is_reserved_before_fake_collector_connects(self) -> None:
        acquired_ports = []
        original_acquire = _acquire_shared_listener
        original_callback = async_send_callback_trigger

        async def acquire(host, port):
            listener = await original_acquire(host, port)
            acquired_ports.append(port)
            return listener

        async def callback(**kwargs):
            # Both physical listeners must exist before the fake collector opens
            # an outbound TCP socket. Otherwise its ephemeral source port can
            # consume the runtime's selected-but-not-yet-bound primary port.
            self.assertEqual(len(set(acquired_ports)), 2)
            return await original_callback(**kwargs)

        with (
            patch(f"{__name__}._acquire_shared_listener", side_effect=acquire),
            patch(f"{__name__}.async_send_callback_trigger", side_effect=callback),
        ):
            connected, _, _, _ = await self._exercise(
                durable_pn=ISSUE37_SHORT_PN,
                collector_pn=ISSUE37_FULL_PN,
                answer_fc2=True,
            )
        self.assertTrue(connected)

    async def test_weak_heartbeat_is_upgraded_on_the_exact_session(self) -> None:
        connected, sessions, weak_session_id, trigger_count = await self._exercise(
            durable_pn=ISSUE37_SHORT_PN,
            collector_pn=ISSUE37_FULL_PN,
            answer_fc2=True,
        )

        self.assertTrue(connected)
        strong = next(
            session for session in sessions if session.session_id == weak_session_id
        )
        self.assertTrue(strong.has_strong_identity)
        self.assertEqual(strong.identity_source, "fc2_parameter_2")
        self.assertEqual(strong.collector_pn, ISSUE37_FULL_PN)
        self.assertEqual(trigger_count, 1)

    async def test_weak_heartbeat_on_primary_listener_is_not_routed_early(
        self,
    ) -> None:
        connected, sessions, weak_session_id, trigger_count = await self._exercise(
            durable_pn=ISSUE37_SHORT_PN,
            collector_pn=ISSUE37_FULL_PN,
            answer_fc2=True,
            session_on_primary=True,
        )

        self.assertTrue(connected)
        strong = next(
            session for session in sessions if session.session_id == weak_session_id
        )
        self.assertTrue(strong.has_strong_identity)
        self.assertEqual(strong.identity_source, "fc2_parameter_2")
        self.assertEqual(strong.collector_pn, ISSUE37_FULL_PN)
        self.assertEqual(trigger_count, 1)

    async def test_weak_heartbeat_with_failed_fc2_is_not_claimed(self) -> None:
        connected, sessions, weak_session_id, trigger_count = await self._exercise(
            durable_pn=ISSUE37_SHORT_PN,
            collector_pn=ISSUE37_FULL_PN,
            answer_fc2=False,
        )

        self.assertFalse(connected)
        weak = next(
            session for session in sessions if session.session_id == weak_session_id
        )
        self.assertFalse(weak.has_strong_identity)
        self.assertEqual(weak.identity_source, "framed_heartbeat")
        self.assertEqual(weak.collector_pn, ISSUE37_SHORT_PN)
        self.assertEqual(trigger_count, 1)

    async def test_matching_weak_prefix_cannot_hide_foreign_full_pn(self) -> None:
        connected, sessions, weak_session_id, trigger_count = await self._exercise(
            durable_pn=ISSUE37_FULL_PN,
            collector_pn=ISSUE37_FOREIGN_FULL_PN,
            answer_fc2=True,
        )

        self.assertFalse(connected)
        foreign = next(
            session for session in sessions if session.session_id == weak_session_id
        )
        self.assertTrue(foreign.has_strong_identity)
        self.assertEqual(foreign.identity_source, "fc2_parameter_2")
        self.assertEqual(foreign.collector_pn, ISSUE37_FOREIGN_FULL_PN)
        self.assertEqual(trigger_count, 1)

    async def test_inbound_weak_heartbeat_is_upgraded_without_udp(self) -> None:
        connected, sessions, weak_session_id, trigger_count = await self._exercise(
            durable_pn=ISSUE37_SHORT_PN,
            collector_pn=ISSUE37_FULL_PN,
            answer_fc2=True,
            callback_on_demand=False,
        )

        self.assertTrue(connected)
        strong = next(
            session for session in sessions if session.session_id == weak_session_id
        )
        self.assertTrue(strong.has_strong_identity)
        self.assertEqual(strong.identity_source, "fc2_parameter_2")
        self.assertEqual(strong.collector_pn, ISSUE37_FULL_PN)
        self.assertEqual(trigger_count, 0)

    async def test_inbound_failed_fc2_stays_parked_without_udp(self) -> None:
        connected, sessions, weak_session_id, trigger_count = await self._exercise(
            durable_pn=ISSUE37_SHORT_PN,
            collector_pn=ISSUE37_FULL_PN,
            answer_fc2=False,
            callback_on_demand=False,
        )

        self.assertFalse(connected)
        weak = next(
            session for session in sessions if session.session_id == weak_session_id
        )
        self.assertFalse(weak.has_strong_identity)
        self.assertEqual(weak.identity_source, "framed_heartbeat")
        self.assertEqual(weak.collector_pn, ISSUE37_SHORT_PN)
        self.assertEqual(trigger_count, 0)


class Issue13RuntimeRegressionTests(unittest.IsolatedAsyncioTestCase):
    """Load-bearing entry-to-runtime regression for the issue #13 failure.

    The entry deliberately contains cloud-family metadata and a durable PN, but
    no persisted/confirmed session protocol.  The test must therefore derive a
    read-only identity challenge through every production composition layer;
    it must not inject a wire or challenge directly into the runtime link.
    """

    async def test_legacy_entry_recovers_existing_silent_same_pn_session(self) -> None:
        port = _free_port()
        spec = build_connection_spec(
            {
                CONF_SERVER_IP: "127.0.0.1",
                CONF_TCP_PORT: port,
                CONF_UDP_PORT: 58899,
                CONF_COLLECTOR_IP: "127.0.0.1",
                CONF_COLLECTOR_PN: FULL_PN,
                CONF_COLLECTOR_CLOUD_FAMILY: "smartess_at",
                CONF_DISCOVERY_TARGET: "127.0.0.1",
                CONF_HEARTBEAT_INTERVAL: 60,
            },
            {},
        )
        self.assertIsNotNone(spec)
        assert spec is not None
        # Metadata may select one read-only query format, but it must not forge
        # either a confirmed wire or persisted live-session evidence.
        self.assertEqual(spec.collector_identity_challenge_protocol, "at_text")
        self.assertEqual(spec.collector_configured_session_protocol, "")
        self.assertIsNone(spec.confirmed_session_protocol_evidence)

        runtime = create_runtime_manager(spec, driver_hint="auto")
        collector = _SilentAtModbusCollector(
            FULL_PN,
            registers={171: 32768, 184: 4},
        )
        await runtime.async_start()
        await collector.connect(port)
        # Reproduce the support archive: the TCP session already exists and is
        # completely silent before runtime attempts a callback connection.
        await asyncio.sleep(0.35)
        fake_probe = types.SimpleNamespace(reply="", reply_from="")
        try:
            with patch(
                "custom_components.eybond_local.runtime.link.callback."
                "async_send_callback_trigger",
                new=AsyncMock(return_value=fake_probe),
            ):
                connected = await runtime._link_manager.async_try_connect(
                    timeout=2.5
                )

            self.assertTrue(connected)
            self.assertEqual(collector.dtupn_queries, 1)
            protocol, pn = runtime.confirmed_session_protocol_evidence()
            self.assertEqual((protocol, pn), ("at_text", FULL_PN))
            handle = runtime._link_manager.session_handle
            self.assertTrue(handle.observed)
            self.assertEqual(handle.collector_pn, FULL_PN)
            self.assertTrue(handle.uses_at_text_wire)
            diagnostics = runtime.listener_diagnostics()
            self.assertEqual(
                diagnostics["collector_identity_challenge_protocol"],
                "at_text",
            )
            self.assertEqual(
                diagnostics["collector_identity_challenge_active"],
                "",
            )

            target = ProbeTarget(
                devcode=1,
                collector_addr=255,
                device_addr=1,
            )
            identity = await async_probe_catalog_identity(
                ModbusSession(
                    runtime._link_manager.transport,
                    route=target.link_route,
                    slave_id=target.payload_address,
                )
            )
            self.assertIsNotNone(identity)
            assert identity is not None
            self.assertEqual(identity.match.entry.entry_key, "anenji_anj_11kw")
            self.assertEqual(identity.layout_code, 4)
            self.assertEqual(identity.model_code, 32768)
            self.assertEqual(collector.modbus_queries, 2)
            self.assertEqual(collector.fc4_queries, 1)
        finally:
            await collector.stop()
            await runtime.async_stop()


if __name__ == "__main__":
    unittest.main()
