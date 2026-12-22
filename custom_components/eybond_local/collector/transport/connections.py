"""Framed and AT collector socket connection implementations."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import replace
from time import monotonic
from typing import Any, Callable

from ..at import (
    CollectorAtQueryStatus, CollectorAtResponse, build_at_query, build_at_write,
    normalize_at_command, parse_at_command, parse_at_response,
)
from ..collector_wire import is_reboot_or_apply_ack
from ..identity_probe import build_identity_probe_request, parse_identity_probe_response
from ..cloud_family import (
    apply_collector_cloud_family_observation,
    collector_cloud_family_observation_from_endpoint,
)
from ...collector_identity import reconcile_pn
from ...link_transport import RetiredReadTimeout
from ...models import CollectorInfo
from ...payload.modbus import decode_read_request, decode_write_request
from ..protocol import (
    EybondHeader,
    FC_FORWARD_TO_DEVICE,
    FC_HEARTBEAT,
    FC_QUERY_COLLECTOR,
    FC_SET_COLLECTOR,
    HEADER_SIZE,
    TIDCounter,
    build_collector_request,
    build_heartbeat_request,
    decode_header,
    encode_header,
    parse_heartbeat_pn,
)
from .auxiliary_session import AuxiliaryReadSession
from .diagnostic_modbus import (
    DiagnosticModbusSession,
    FramedModbusFallbackClaim,
    ModbusDiagnosticClaim,
)
from .diagnostic_pi30 import DiagnosticPi30Session
from .send_ownership import SocketSendOwner, finish_request_future
from .request_trace import SocketRequestTrace
from .empty_forward_reply import EmptyForwardReplyWindow
from .binary_framing import (
    BinaryFramingError,
    BinaryGrammar,
    async_read_binary_frame,
    is_resyncable_header_error,
)
from .common import (
    _AT_TEXT_MIXED_FRAME_READ_TIMEOUT,
    _PrefixedAsyncReader,
    _cancel_and_join_task,
    _close_writer_bounded,
    _copy_collector_info,
    _disconnect_reason_from_exception,
    _looks_like_plain_raw_response_start,
    _looks_like_uart_passthrough_value,
    _parse_fc2_collector_pn,
    _runtime_eybond_header_error,
    _short_ascii,
)

logger = logging.getLogger(__name__)


# An idle connection may remain silent indefinitely. Once the collector has
# started a frame, however, every remaining structural part is bounded. This
# prevents a truncated header or a false payload length from pinning the one
# reader task and swallowing later valid responses on the same TCP socket.
_FRAMED_HEADER_COMPLETION_TIMEOUT = 2.0
_FRAMED_PAYLOAD_COMPLETION_TIMEOUT = 5.0
# A collector answers an FC1 heartbeat itself, with no inverter round trip
# (27-504 ms observed on Wi-Fi loggers). The heartbeat holds the request lock
# only until an FC1 has come back, or this long.
_HEARTBEAT_REPLY_TIMEOUT = 2.0


class _CollectorConnection:
    def __init__(
        self,
        *,
        remote_ip_hint: str = "",
        heartbeat_interval: float,
        write_timeout: float,
    ) -> None:
        self._heartbeat_interval = float(heartbeat_interval)
        self._write_timeout = float(write_timeout)
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._reader: asyncio.StreamReader | None = None
        self._prefixed_reader: _PrefixedAsyncReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._connected = asyncio.Event()
        self._pending: dict[int, asyncio.Future[tuple[EybondHeader, bytes]]] = {}
        self._pending_fcode: dict[int, int] = {}
        self._pending_parameter: dict[int, int] = {}
        self._pending_at_response: asyncio.Future[CollectorAtResponse] | None = None
        self._pending_at_command = ""
        self._request_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()
        self._tid = TIDCounter()
        self._collector = CollectorInfo(remote_ip=remote_ip_hint)
        self._last_heartbeat_monotonic: float | None = None
        self._last_liveness_monotonic: float | None = None
        self.last_framed_exchange_monotonic: float | None = None
        self._heartbeat_answer: tuple[asyncio.Future[None], int] | None = None
        self._session_id = ""
        self._session_identity_callback: Callable[[str, str, str], None] | None = None
        self._session_exchange_callback: Callable[[str], None] | None = None
        self._run_epoch = 0
        self._empty_forward_replies = EmptyForwardReplyWindow()
        self._auxiliary_session = AuxiliaryReadSession()
        self._diagnostic_modbus = DiagnosticModbusSession()
        self._diagnostic_pi30 = DiagnosticPi30Session()
        self._runtime_modbus = DiagnosticModbusSession(
            strict_write_echo=False,
            reason_prefix="raw_modbus",
        )

    @property
    def connected(self) -> bool:
        writer = self._writer
        if writer is None or writer.is_closing():
            return False
        reader_task = self._reader_task
        return reader_task is None or not reader_task.done()

    @property
    def collector_info(self) -> CollectorInfo:
        self._collector.heartbeat_age_seconds = self._heartbeat_age_seconds()
        self._collector.heartbeat_fresh = self._has_fresh_heartbeat()
        return _copy_collector_info(self._collector)

    def peek_mppt_framing_failure_latch(self) -> str:
        """Read the live MIXED framing-kill latch without clearing it."""

        return self._collector.mppt_framing_failure_latch or ""

    def take_mppt_framing_failure_latch(self) -> str:
        """Return and clear the live MIXED framing-kill latch (not a snapshot)."""

        reason = self._collector.mppt_framing_failure_latch
        self._collector.mppt_framing_failure_latch = ""
        return reason

    def set_heartbeat_interval(self, interval: float) -> None:
        self._heartbeat_interval = float(interval)

    def set_write_timeout(self, timeout: float) -> None:
        self._write_timeout = float(timeout)

    def _heartbeat_age_seconds(self) -> float | None:
        if self._last_heartbeat_monotonic is None:
            return None
        return max(0.0, monotonic() - self._last_heartbeat_monotonic)

    def _heartbeat_freshness_window(self) -> float:
        return max(self._heartbeat_interval * 2.0, 5.0)

    def _has_fresh_heartbeat(self) -> bool:
        age = self._heartbeat_age_seconds()
        return age is not None and age <= self._heartbeat_freshness_window()

    def _liveness_age_seconds(self) -> float | None:
        if self._last_liveness_monotonic is None:
            return None
        return max(0.0, monotonic() - self._last_liveness_monotonic)

    def _has_fresh_liveness(self) -> bool:
        age = self._liveness_age_seconds()
        return age is not None and age <= self._heartbeat_freshness_window()

    async def wait_until_connected(self, timeout: float) -> bool:
        if self.connected:
            return True
        try:
            await asyncio.wait_for(self._connected.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            return False
        return self.connected

    async def wait_until_heartbeat(self, timeout: float) -> bool:
        if self._has_fresh_heartbeat():
            return True

        deadline = monotonic() + max(timeout, 0.0)
        while True:
            if self._has_fresh_heartbeat():
                return True
            if not self.connected:
                return False
            remaining = deadline - monotonic()
            if remaining <= 0:
                return False
            await asyncio.sleep(min(0.1, remaining))

    async def wait_until_liveness(self, timeout: float) -> bool:
        """Wait for recent correlated traffic on this exact framed session."""

        if self._has_fresh_liveness():
            return True

        deadline = monotonic() + max(timeout, 0.0)
        while True:
            if self._has_fresh_liveness():
                return True
            if not self.connected:
                return False
            remaining = deadline - monotonic()
            if remaining <= 0:
                return False
            await asyncio.sleep(min(0.1, remaining))

    async def async_send_forward(
        self,
        payload: bytes,
        *,
        devcode: int,
        collector_addr: int,
        request_timeout: float,
    ) -> bytes:
        _, response_payload = await self.async_send_collector(
            fcode=FC_FORWARD_TO_DEVICE,
            payload=payload,
            devcode=devcode,
            collector_addr=collector_addr,
            request_timeout=request_timeout,
        )
        return response_payload

    async def async_send_collector(
        self,
        *,
        fcode: int,
        payload: bytes = b"",
        devcode: int = 0,
        collector_addr: int = 1,
        request_timeout: float,
        trace: SocketRequestTrace | None = None,
    ) -> tuple[EybondHeader, bytes]:
        owner = SocketSendOwner.capture(self)

        if trace is not None:
            trace.phase = "waiting_request_lock"
        async with self._request_lock:
            owner.check(self)

            tid = self._tid.next()
            if trace is not None:
                trace.tid = tid
            frame = build_collector_request(
                tid,
                payload,
                devcode=devcode,
                collector_addr=collector_addr,
                fcode=fcode,
            )

            loop = asyncio.get_running_loop()
            future: asyncio.Future[tuple[EybondHeader, bytes]] = loop.create_future()
            self._pending[tid] = future
            self._pending_fcode[tid] = fcode
            if (fcode == FC_QUERY_COLLECTOR and len(payload) == 1) or (fcode == FC_SET_COLLECTOR and payload):
                self._pending_parameter[tid] = payload[0]

            try:
                empty_replies = self._empty_forward_replies
                runtime_modbus = self._runtime_modbus
                empty_replies.record(decode_header(frame), payload)
                fallback_claim: FramedModbusFallbackClaim | None = None
                written = False
                replied = False

                def _arm_before_write() -> None:
                    nonlocal written, fallback_claim
                    written = True
                    if fcode != FC_FORWARD_TO_DEVICE or runtime_modbus.closed:
                        return
                    allow_data, allow_exception = runtime_modbus.register_framed_read(payload)
                    if runtime_modbus.fallback_fenced or not (allow_data or allow_exception):
                        return
                    prefixed_reader = self._prefixed_reader
                    min_reply_pos = (
                        prefixed_reader.buffered_end_position
                        if prefixed_reader is not None
                        else 0
                    )
                    fallback_claim = FramedModbusFallbackClaim(
                        request=bytes(payload),
                        future=future,
                        deadline=loop.time() + request_timeout,
                        tid=tid,
                        devcode=devcode,
                        devaddr=collector_addr,
                        min_reply_pos=min_reply_pos,
                        allow_data=allow_data,
                        allow_exception=allow_exception,
                    )
                    runtime_modbus.framed_fallback = fallback_claim

                try:
                    await self._async_write(
                        frame,
                        owner=owner,
                        trace=trace,
                        before_write=_arm_before_write,
                    )
                except BaseException:
                    empty_replies.forget(tid)
                    if fallback_claim is not None and runtime_modbus.framed_fallback is fallback_claim:
                        runtime_modbus.framed_fallback = None
                    raise
                logger.debug(
                    "TX collector remote=%s tid=%d fc=%d devcode=0x%04X devaddr=0x%02X payload=%s",
                    self._collector.remote_ip,
                    tid,
                    fcode,
                    devcode,
                    collector_addr,
                    payload.hex(),
                )
                response = await asyncio.wait_for(future, timeout=request_timeout)
                owner.check_reply(self)
                replied = True
                if trace is not None:
                    trace.phase = "response_received"
                    trace.response_received = True
                return response
            finally:
                if fallback_claim is not None and runtime_modbus.framed_fallback is fallback_claim:
                    runtime_modbus.framed_fallback = None
                if fcode == FC_FORWARD_TO_DEVICE and written and not replied:
                    runtime_modbus.fence_framed_fallback()
                if self._pending.get(tid) is future:
                    self._pending.pop(tid, None)
                    self._pending_fcode.pop(tid, None)
                    self._pending_parameter.pop(tid, None)
                finish_request_future(future)

    async def async_probe_identity(self, probe_kind: str, *, request_timeout: float) -> tuple[str, str]:
        """One correlated identity challenge on this exact physical connection."""
        request = build_identity_probe_request("eybond_framed", probe_kind=probe_kind)
        if request is None:
            return "", ""
        spec = decode_header(request.payload[:HEADER_SIZE])
        owner = SocketSendOwner.capture(self)
        header, payload = await self.async_send_collector(
            fcode=spec.fcode, payload=request.payload[HEADER_SIZE:],
            devcode=spec.devcode, collector_addr=spec.devaddr,
            request_timeout=request_timeout,
        )
        owner.check_reply(self)
        # async_send_collector matched BOTH allocated TID and function before
        # resolving its future. Use that allocated TID, not the probe template's.
        request = replace(request, transaction_id=header.tid)
        pn, source = parse_identity_probe_response(
            request,
            encode_header(header.tid, header.devcode, header.total_len, header.devaddr, header.fcode) + payload,
        )
        if pn:
            self._record_session_identity(pn, source)
        return pn, source

    async def async_send_auxiliary_read(
        self, payload: bytes, *, request_timeout: float,
    ) -> bytes:
        """Internal read-only side channel; never inferred by device discovery."""

        owner = SocketSendOwner.capture(self)
        try:
            response = await self._auxiliary_session.send(
                payload, writer=owner.writer, reader_task=self._reader_task,
                request_lock=self._request_lock, write_lock=self._write_lock,
                write_timeout=self._write_timeout, request_timeout=request_timeout,
            )
        except Exception:
            owner.check_reply(self)
            raise
        owner.check_reply(self)
        return response

    async def async_query(self, command: str, *, request_timeout: float) -> CollectorAtResponse:
        command = normalize_at_command(command)
        owner = SocketSendOwner.capture(self)

        async with self._request_lock:
            owner.check(self)
            loop = asyncio.get_running_loop()
            future: asyncio.Future[CollectorAtResponse] = loop.create_future()
            self._pending_at_response = future
            self._pending_at_command = command
            try:
                await self._async_write(build_at_query(command), owner=owner)
                response = await asyncio.wait_for(future, timeout=request_timeout)
                owner.check_reply(self)
            finally:
                if self._pending_at_response is future:
                    self._pending_at_response = None
                    self._pending_at_command = ""
                finish_request_future(future)
            self._apply_at_response_metadata(response)
            return response

    async def async_write(
        self,
        command: str,
        value: str,
        *,
        request_timeout: float,
    ) -> CollectorAtResponse:
        command = normalize_at_command(command)
        owner = SocketSendOwner.capture(self)

        async with self._request_lock:
            owner.check(self)
            loop = asyncio.get_running_loop()
            future: asyncio.Future[CollectorAtResponse] = loop.create_future()
            self._pending_at_response = future
            self._pending_at_command = command
            try:
                await self._async_write(build_at_write(command, value), owner=owner)
                response = await asyncio.wait_for(future, timeout=request_timeout)
                owner.check_reply(self)
            finally:
                if self._pending_at_response is future:
                    self._pending_at_response = None
                    self._pending_at_command = ""
                finish_request_future(future)
            self._apply_at_response_metadata(response)
            return response

    async def run(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        initial_bytes: bytes = b"",
        initial_liveness_monotonic: float | None = None,
        session_id: str = "",
        session_identity_callback: Callable[[str, str, str], None] | None = None,
        session_exchange_callback: Callable[[str], None] | None = None,
        session_closed_callback: Callable[[str, object], None] | None = None,
        disconnect_callback: Callable[[object], None] | None = None,
    ) -> None:
        # The epoch marks THIS session as the connection's current owner.  A
        # replacing run() bumps it before tearing the old session down, so the
        # replaced session's ``finally`` below sees a stale epoch and must not
        # touch shared state: its writer/tasks/pending futures were already
        # torn down by the replacement, and running its disconnect_callback
        # would drop the listener indexes the new session just registered
        # (observed in the field as a live collector "vanishing" until redial).
        self._run_epoch += 1
        epoch = self._run_epoch
        if self.connected:
            self._collector.connection_replace_count += 1
            logger.warning("Replacing active collector connection for %s", self._collector.remote_ip)
            await self._disconnect(reason="replaced_active_connection")

        peer = writer.get_extra_info("peername") or ("", None)
        self._collector.remote_ip = peer[0] or self._collector.remote_ip
        self._collector.remote_port = peer[1]
        self._collector.connection_count += 1
        self._collector.last_disconnect_reason = ""
        self._last_heartbeat_monotonic = None
        # The shared listener may already have completed an identity request on
        # this physical socket. Its correlated reply is transport liveness, not
        # an FC1 heartbeat; replaying its bytes cannot correlate it a second time
        # after the runtime's request table is created. Never inherit the old
        # connection's timestamp or replace the supplied observation time by now.
        self._last_liveness_monotonic = initial_liveness_monotonic
        self.last_framed_exchange_monotonic = None
        self._auxiliary_session = AuxiliaryReadSession()
        self._empty_forward_replies = EmptyForwardReplyWindow()
        self._diagnostic_modbus = DiagnosticModbusSession()
        self._diagnostic_pi30 = DiagnosticPi30Session()
        self._runtime_modbus = DiagnosticModbusSession(
            strict_write_echo=False,
            reason_prefix="raw_modbus",
        )
        self._reader = reader
        self._writer = writer
        self._session_id = str(session_id or "").strip()
        self._session_identity_callback = session_identity_callback
        self._session_exchange_callback = session_exchange_callback
        self._heartbeat_answer = None

        current_task = asyncio.current_task()
        # Queued before the session becomes visible: the heartbeat then owns
        # the request lock first, so no request is written next to the
        # at-connect FC1.
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop(), name=f"eybond_heartbeat_{self._collector.remote_ip}")
        prefixed_reader = _PrefixedAsyncReader(reader, initial_bytes)
        self._prefixed_reader = prefixed_reader
        self._reader_task = asyncio.create_task(self._read_loop(prefixed_reader), name=f"eybond_reader_{self._collector.remote_ip}")
        self._connected.set()

        logger.info("Collector connected from %s:%s", self._collector.remote_ip, self._collector.remote_port)
        try:
            await self._reader_task
        finally:
            # EOF/reset is the physical session-lifetime boundary. Publish it
            # before bounded writer/task cleanup: wait_closed() may legitimately
            # consume another five seconds on a rebooting collector, but recovery
            # must not misreport that already-observed disconnect as a timeout.
            # Session ids are socket-scoped, and the listener callback removes
            # only this exact id, so an overlapping successor remains untouched.
            if session_id and session_closed_callback is not None:
                session_closed_callback(session_id, self)
            if self._run_epoch == epoch:
                await self._disconnect(skip_task=current_task)
            # Re-check: a replacement may have started while the disconnect
            # above was awaiting; the callback must not fire for it then.
            if self._run_epoch == epoch and disconnect_callback is not None:
                disconnect_callback(self)

    async def _heartbeat_loop(self) -> None:
        try:
            while self.connected:
                tid = self._tid.next()
                self._empty_forward_replies.forget(tid)
                await self._async_send_heartbeat(tid)
                await asyncio.sleep(self._heartbeat_interval)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("Heartbeat loop stopped for %s: %s", self._collector.remote_ip, exc)

    async def _async_send_heartbeat(self, tid: int) -> None:
        """Send one FC1 through the request queue and wait for any FC1 back.

        Every other frame on this socket already waits for ``_request_lock``.
        The heartbeat did not, so a collector could read an FC1 together with
        an FC4 request; EyeBond/SmartESS firmware 8.50.x then answers that
        request without the EyeBond envelope (#39). Holding the lock until an
        FC1 has arrived keeps exactly one unanswered HA frame on the wire.

        The answer is any FC1 that starts after this write: a collector may
        reply with its own TID, or with a heartbeat of its own.
        """
        interval = int(self._heartbeat_interval)
        frame = build_heartbeat_request(tid, interval)
        owner = SocketSendOwner.capture(self)
        loop = asyncio.get_running_loop()
        async with self._request_lock:
            owner.check(self)
            answer: asyncio.Future[None] = loop.create_future()
            def arm_answer() -> None:
                # A peer heartbeat received while waiting for the write lock
                # precedes this request. Arm at the actual writer.write boundary.
                reader = self._prefixed_reader
                self._heartbeat_answer = (answer, reader.buffered_end_position if reader is not None else 0)

            try:
                await self._async_write(frame, owner=owner, before_write=arm_answer)
                logger.debug("TX FC=1 remote=%s tid=%d interval=%d", self._collector.remote_ip, tid, interval)
                await asyncio.wait_for(answer, timeout=_HEARTBEAT_REPLY_TIMEOUT)
            except asyncio.TimeoutError:
                logger.debug(
                    "Heartbeat unanswered remote=%s tid=%d waited=%.1f",
                    self._collector.remote_ip,
                    tid,
                    _HEARTBEAT_REPLY_TIMEOUT,
                )
            finally:
                if self._heartbeat_answer is not None and self._heartbeat_answer[0] is answer:
                    self._heartbeat_answer = None
                finish_request_future(answer)

    async def _async_write(
        self, frame: bytes, *, owner: SocketSendOwner | None = None,
        trace: SocketRequestTrace | None = None,
        before_write: Callable[[], None] | None = None,
    ) -> None:
        owner = owner or SocketSendOwner.capture(self)
        if trace is not None:
            trace.phase = "waiting_write_lock"
        async with self._write_lock:
            owner.check(self)
            if before_write is not None:
                before_write()
            writer = owner.writer
            if trace is not None:
                trace.phase = "writing"
                trace.write_started = True
            writer.write(frame)
            if trace is not None:
                trace.write_returned = True
                trace.phase = "draining"
            try:
                await asyncio.wait_for(writer.drain(), timeout=self._write_timeout)
                owner.check_reply(self)
                if trace is not None:
                    trace.drain_completed = True
                    trace.phase = "waiting_response"
            except asyncio.TimeoutError as exc:
                owner.check_reply(self)
                raise ConnectionError("collector_write_timeout") from exc

    def _apply_at_response_metadata(self, response: CollectorAtResponse) -> None:
        if response.command == "DTUPN" and response.value:
            self._collector.collector_pn = reconcile_pn(
                self._collector.collector_pn,
                response.value,
            )
            self._record_session_identity(response.value, "at_dtupn")
        elif response.command == "FWVER" and response.value:
            self._collector.smartess_collector_version = response.value
        elif response.command == "CLDSRVHOST1" and response.value:
            self._collector.collector_server_endpoint = response.value
            apply_collector_cloud_family_observation(
                self._collector,
                collector_cloud_family_observation_from_endpoint(response.value),
            )

    def _record_session_identity(self, collector_pn: str, source: str) -> None:
        callback = self._session_identity_callback
        session_id = self._session_id
        if callback is None or not session_id or not collector_pn:
            return
        callback(session_id, collector_pn, source)

    def _record_session_exchange(self, observed_at: float | None = None) -> None:
        self.last_framed_exchange_monotonic = (
            monotonic() if observed_at is None else observed_at
        )
        exchange_callback = self._session_exchange_callback
        if exchange_callback is not None and self._session_id:
            exchange_callback(self._session_id)

    def _answer_heartbeat(self, first_pos: int) -> None:
        """Release a heartbeat waiting for the first FC1 after its own write."""

        pending = self._heartbeat_answer
        if pending is None:
            return
        answer, min_reply_pos = pending
        if first_pos >= min_reply_pos and not answer.done():
            answer.set_result(None)

    def _handle_at_response(self, payload: bytes) -> None:
        try:
            response = parse_at_response(payload)
        except CollectorAtQueryStatus as exc:
            future = self._pending_at_response
            if future is not None and not future.done() and exc.command == self._pending_at_command:
                # An explicit, correlated failure proves channel activity, not
                # a setting value or a fresh heartbeat.
                self._last_liveness_monotonic = monotonic()
                future.set_exception(exc)
            logger.debug("Collector AT query status remote=%s command=%s status=%s",
                         self._collector.remote_ip, exc.command, exc.status)
            return
        except Exception:
            logger.debug(
                "Unhandled collector mixed payload remote=%s payload=%r",
                self._collector.remote_ip,
                payload,
            )
            return

        future = self._pending_at_response
        if future is not None and not future.done() and response.command == self._pending_at_command:
            self._last_liveness_monotonic = monotonic()
            self._record_session_exchange()
            future.set_result(response)
            return

        self._apply_at_response_metadata(response)
        logger.debug(
            "Unsolicited collector AT response remote=%s command=%s value=%s",
            self._collector.remote_ip,
            response.command,
            response.value,
        )

    async def _read_loop(
        self,
        reader: asyncio.StreamReader | _PrefixedAsyncReader,
    ) -> None:
        if not isinstance(reader, _PrefixedAsyncReader):
            reader = _PrefixedAsyncReader(reader)
        self._prefixed_reader = reader
        auxiliary = self._auxiliary_session
        diagnostic = self._diagnostic_modbus
        pi30_diagnostic = self._diagnostic_pi30
        runtime_modbus = self._runtime_modbus
        read = auxiliary.read

        def _deliver_unframed_modbus(
            fb: FramedModbusFallbackClaim, rtu_frame: bytes,
        ) -> None:
            observed_at = monotonic()
            self._last_liveness_monotonic = observed_at
            self._empty_forward_replies.forget(fb.tid)
            self._record_session_exchange()
            synthetic_header = EybondHeader(
                tid=fb.tid,
                devcode=fb.devcode,
                wire_len=len(rtu_frame) + 2,
                devaddr=fb.devaddr,
                fcode=FC_FORWARD_TO_DEVICE,
            )
            logger.debug(
                "Accepted unframed Modbus RTU reply for pending FC4 "
                "remote=%s tid=%d slave=%d fc=%d bytes=%d",
                self._collector.remote_ip,
                fb.tid,
                rtu_frame[0],
                rtu_frame[1],
                len(rtu_frame),
            )
            if not fb.future.done():
                fb.future.set_result((synthetic_header, rtu_frame))

        try:
            while not auxiliary.closed:
                padding_boundary = self._empty_forward_replies.take_padding_boundary()
                auxiliary.at_boundary = True
                first = await read(reader.readexactly(1))
                first_pos = reader.position - len(first)
                auxiliary.at_boundary = False
                frame_started = asyncio.get_running_loop().time()
                auxiliary_claim = auxiliary.claim
                status = await read(reader.read_at_query_status(first))
                if status is not None:
                    self._handle_at_response(status)
                    continue
                if await diagnostic.consume(
                    reader, first, auxiliary, self._record_session_exchange,
                ):
                    continue
                if await pi30_diagnostic.consume(
                    reader, first, auxiliary, self._record_session_exchange,
                ):
                    continue
                if not auxiliary.enabled and await runtime_modbus.consume_framed_fallback(
                    reader,
                    first,
                    auxiliary,
                    first_pos=first_pos,
                    header_timeout=_FRAMED_HEADER_COMPLETION_TIMEOUT,
                    payload_timeout=_FRAMED_PAYLOAD_COMPLETION_TIMEOUT,
                    on_delivery=_deliver_unframed_modbus,
                ):
                    continue
                try:
                    prefix = await read(asyncio.wait_for(
                        reader.read_framed_prefix(first),
                        timeout=_FRAMED_HEADER_COMPLETION_TIMEOUT,
                    ))
                except asyncio.TimeoutError:
                    self._collector.last_disconnect_reason = (
                        "collector_frame_header_timeout"
                    )
                    logger.warning(
                        "Closing collector session after partial frame prefix "
                        "remote=%s prefix=%s",
                        self._collector.remote_ip,
                        first.hex(),
                    )
                    return
                if prefix.startswith(b"AT+"):
                    line = prefix + await read(reader.read_at_response(prefix=prefix))
                    self._handle_at_response(line)
                    continue

                if auxiliary.enabled:
                    frame = await read(async_read_binary_frame(
                        reader, prefix=prefix, grammar=BinaryGrammar.MIXED,
                        started_at=frame_started,
                        timeout=_FRAMED_PAYLOAD_COMPLETION_TIMEOUT,
                    ))
                    if frame.grammar is BinaryGrammar.AABB:
                        auxiliary.accept(
                            frame, auxiliary_claim, self._record_session_exchange,
                        )
                        continue
                    assert frame.header is not None
                    header = frame.header
                    payload = frame.wire[HEADER_SIZE:]
                else:
                    if padding_boundary is not None:
                        prefix = await read(self._empty_forward_replies.read_padding_prefix(
                            prefix, padding_boundary, reader.readexactly,
                            timeout=_FRAMED_HEADER_COMPLETION_TIMEOUT,
                        ))
                        if not prefix:
                            continue
                    try:
                        header_bytes = prefix + await read(asyncio.wait_for(
                            reader.readexactly(HEADER_SIZE - len(prefix)),
                            timeout=_FRAMED_HEADER_COMPLETION_TIMEOUT,
                        ))
                    except asyncio.TimeoutError:
                        self._collector.last_disconnect_reason = (
                            "collector_frame_header_timeout"
                        )
                        logger.warning(
                            "Closing collector session after incomplete frame header "
                            "remote=%s prefix=%s",
                            self._collector.remote_ip,
                            prefix.hex(),
                        )
                        return
                    if await read(self._empty_forward_replies.async_consume_padding(
                        header_bytes, padding_boundary, reader.readexactly,
                        timeout=_FRAMED_PAYLOAD_COMPLETION_TIMEOUT,
                        peek_buffered=reader.peek_buffered,
                    )):
                        continue
                    header = decode_header(header_bytes)
                    if self._empty_forward_replies.consume(header, self._pending):
                        continue
                    header_error = _runtime_eybond_header_error(header)
                    if header_error:
                        # function_invalid stays fatal here. A 7-byte raw RTU
                        # prefix plus the next frame's first byte is often
                        # payload-too-large, and discarding that window invents
                        # a second header that stalls on a huge payload (#39).
                        # Length and payload-size errors may discard one window
                        # only when the whole next frame is already buffered.
                        inner = getattr(reader, "_reader", None)
                        follow = bytes(getattr(reader, "_buffer", b""))
                        if inner is not None:
                            follow += bytes(getattr(inner, "_buffer", b""))
                        next_header = (
                            decode_header(follow) if len(follow) >= HEADER_SIZE else None
                        )
                        resync = (
                            # An accepted negative-response suffix is a strict
                            # boundary, not permission to discard another window.
                            (padding_boundary is None or not padding_boundary.consumed_bytes)
                            and is_resyncable_header_error(header_error)
                            and next_header is not None
                            and not _runtime_eybond_header_error(next_header)
                            and len(follow) >= next_header.total_len
                        )
                        if not resync:
                            self._collector.last_disconnect_reason = header_error
                            logger.warning(
                                "Closing collector session after malformed frame header "
                                "remote=%s reason=%s header=%s tid=%d devcode=0x%04X "
                                "devaddr=0x%02X fc=%d payload=%d",
                                self._collector.remote_ip,
                                header_error,
                                header_bytes.hex(),
                                header.tid,
                                header.devcode,
                                header.devaddr,
                                header.fcode,
                                header.payload_len,
                            )
                            return
                        # One whole-window discard: ignore the illegal 8 bytes and
                        # read a fresh header. Never keep a tail or one-byte slide
                        # (that forms false-legal headers such as ff0000ff04aabb02).
                        # payload_too_large stays a header check — never
                        # readexactly of that huge length.
                        discarded_header_hex = header_bytes.hex()
                        try:
                            header_bytes = await read(asyncio.wait_for(
                                reader.readexactly(HEADER_SIZE),
                                timeout=_FRAMED_HEADER_COMPLETION_TIMEOUT,
                            ))
                        except (asyncio.TimeoutError, asyncio.IncompleteReadError):
                            self._collector.last_disconnect_reason = header_error
                            logger.warning(
                                "Closing collector session after malformed frame header "
                                "remote=%s reason=%s header=%s tid=%d devcode=0x%04X "
                                "devaddr=0x%02X fc=%d payload=%d",
                                self._collector.remote_ip,
                                header_error,
                                header_bytes.hex(),
                                header.tid,
                                header.devcode,
                                header.devaddr,
                                header.fcode,
                                header.payload_len,
                            )
                            return
                        header = decode_header(header_bytes)
                        header_error = _runtime_eybond_header_error(header)
                        if header_error:
                            self._collector.last_disconnect_reason = header_error
                            logger.warning(
                                "Closing collector session after malformed frame header "
                                "remote=%s reason=%s discarded=%s header=%s tid=%d "
                                "devcode=0x%04X devaddr=0x%02X fc=%d payload=%d",
                                self._collector.remote_ip,
                                header_error,
                                discarded_header_hex,
                                header_bytes.hex(),
                                header.tid,
                                header.devcode,
                                header.devaddr,
                                header.fcode,
                                header.payload_len,
                            )
                            return
                        logger.warning(
                            "Discarded illegal EyeBond header remote=%s discarded=%s "
                            "next_tid=%d next_fc=%d next_payload=%d",
                            self._collector.remote_ip,
                            discarded_header_hex,
                            header.tid,
                            header.fcode,
                            header.payload_len,
                        )
                    payload = b""
                    if header.payload_len > 0:
                        try:
                            payload = await read(asyncio.wait_for(
                                reader.readexactly(header.payload_len),
                                timeout=_FRAMED_PAYLOAD_COMPLETION_TIMEOUT,
                            ))
                        except asyncio.TimeoutError:
                            self._collector.last_disconnect_reason = (
                                "collector_frame_payload_timeout"
                            )
                            logger.warning(
                                "Closing collector session after incomplete frame payload "
                                "remote=%s tid=%d fc=%d expected=%d",
                                self._collector.remote_ip,
                                header.tid,
                                header.fcode,
                                header.payload_len,
                            )
                            return

                self._collector.last_devcode = header.devcode
                logger.debug(
                    "RX header remote=%s tid=%d devcode=0x%04X devaddr=0x%02X fc=%d payload=%d",
                    self._collector.remote_ip,
                    header.tid,
                    header.devcode,
                    header.devaddr,
                    header.fcode,
                    header.payload_len,
                )

                observed_at = monotonic()
                if header.fcode == FC_HEARTBEAT:
                    pn = parse_heartbeat_pn(payload)
                    if pn:
                        self._collector.collector_pn = reconcile_pn(
                            self._collector.collector_pn,
                            pn,
                        )
                        self._record_session_identity(pn, "framed_heartbeat")
                    self._collector.heartbeat_devcode = header.devcode
                    self._collector.heartbeat_payload_hex = payload.hex()
                    self._last_heartbeat_monotonic = observed_at
                    self._answer_heartbeat(first_pos)
                elif header.fcode == FC_QUERY_COLLECTOR:
                    pn = _parse_fc2_collector_pn(payload)
                    if pn:
                        self._collector.collector_pn = reconcile_pn(
                            self._collector.collector_pn,
                            pn,
                        )
                        self._record_session_identity(pn, "fc2_parameter_2")
                future = self._pending.get(header.tid)
                expected_fcode = self._pending_fcode.get(header.tid)
                expected_parameter = self._pending_parameter.get(header.tid)
                correlated = (
                    future is not None and not future.done()
                    and header.fcode == expected_fcode
                    # A replayed identity reply can reuse a freshly allocated
                    # TID after socket handoff. It is still PN evidence, not an
                    # endpoint read/write acknowledgement. Malformed responses
                    # remain visible to the command decoder.
                    and (expected_parameter is None or len(payload) < 2
                         or payload[1] == expected_parameter)
                )
                if header.fcode == FC_HEARTBEAT or correlated:
                    self._last_liveness_monotonic = observed_at
                # A collector-initiated heartbeat can reuse a local request's
                # TID. It remains a heartbeat, never an FC2/FC3/FC4 reply. Do not
                # compare devcode/address: firmware legitimately rewrites those.
                if correlated:
                    self._empty_forward_replies.forget(header.tid)
                    # A reboot ACK can race the collector's next dial-in. It
                    # completes this request but says nothing about whether
                    # this socket can still carry traffic after the restart.
                    if not is_reboot_or_apply_ack(header.fcode, expected_parameter, payload):
                        self._record_session_exchange(observed_at)
                    future.set_result((header, payload))
                    continue

                if header.fcode == FC_HEARTBEAT:
                    continue

                logger.debug(
                    "Unhandled collector frame remote=%s fc=%d payload=%s",
                    self._collector.remote_ip,
                    header.fcode,
                    payload.hex(),
                )
        except BinaryFramingError as exc:
            reason = str(exc)
            diagnostic.close(reason)
            runtime_modbus.close(reason)
            self._collector.last_disconnect_reason = reason
            if reason in ("binary_frame_ambiguous", "aabb_checksum_invalid"):
                # Latch survives run() clearing last_disconnect_reason on
                # reconnect; the MPPT poller take-clears after reading.
                self._collector.mppt_framing_failure_latch = reason
            logger.warning("Closing collector binary session remote=%s reason=%s",
                           self._collector.remote_ip, exc)
        except asyncio.IncompleteReadError:
            self._collector.last_disconnect_reason = "collector_eof"
            logger.info("Collector disconnected: %s", self._collector.remote_ip)
        except (ConnectionResetError, BrokenPipeError, OSError) as exc:
            self._collector.last_disconnect_reason = _disconnect_reason_from_exception(exc)
            logger.info("Collector disconnected %s: %s", self._collector.remote_ip, exc)
        except asyncio.CancelledError:
            raise

    async def disconnect(self) -> None:
        await self._disconnect(reason="manual_disconnect")

    async def _disconnect(
        self,
        skip_task: asyncio.Task[Any] | None = None,
        *,
        reason: str = "",
    ) -> None:
        pending_drop_count = sum(1 for future in self._pending.values() if not future.done())
        had_session = (
            self._reader is not None
            or self._writer is not None
            or self._connected.is_set()
            or pending_drop_count > 0
        )
        if pending_drop_count:
            self._collector.pending_request_drop_count += pending_drop_count
        if had_session:
            self._collector.disconnect_count += 1
            self._collector.last_disconnect_reason = (
                reason
                or self._collector.last_disconnect_reason
                or "collector_disconnected"
            )

        # Detach the session from shared state and close the writer BEFORE
        # cancelling the reader: cancelling the reader wakes the session's
        # run() coroutine, and anything observing the connection at that
        # moment (the replaced run's finally, a concurrent waiter) must
        # already see the old session fully torn down — not a half-open
        # writer that only closes a few event-loop steps later.
        heartbeat_task = self._heartbeat_task
        self._heartbeat_task = None
        reader_task = self._reader_task
        self._reader_task = None
        writer = self._writer
        self._auxiliary_session.close()
        self._diagnostic_modbus.close()
        self._diagnostic_pi30.close()
        self._runtime_modbus.close()
        self._reader = None
        self._prefixed_reader = None
        self._writer = None
        self._connected.clear()
        self._last_heartbeat_monotonic = None
        self._last_liveness_monotonic = None
        self.last_framed_exchange_monotonic = None
        self._heartbeat_answer = None
        self._session_id = ""
        self._session_identity_callback = None
        self._session_exchange_callback = None

        # Request ownership ends synchronously with this physical session.
        # After the first await a successor may already own these shared fields.
        for future in self._pending.values():
            if not future.done():
                future.set_exception(ConnectionError("collector_disconnected"))
        self._pending.clear()
        self._pending_fcode.clear()
        self._pending_parameter.clear()

        at_future = self._pending_at_response
        self._pending_at_response = None
        self._pending_at_command = ""
        if at_future is not None and not at_future.done():
            at_future.set_exception(ConnectionError("collector_disconnected"))

        # Fence all old I/O before the first cleanup await; wait_closed() can
        # be slow. The reader's session guard also rejects a completed read
        # that wins the race with cancellation.
        if writer:
            try:
                writer.close()
            except Exception:
                pass
        if reader_task and reader_task is not skip_task:
            reader_task.cancel()
        if heartbeat_task and heartbeat_task is not skip_task:
            heartbeat_task.cancel()

        if heartbeat_task and heartbeat_task is not skip_task:
            await _cancel_and_join_task(heartbeat_task)

        if writer:
            await _close_writer_bounded(writer)

        if reader_task and reader_task is not skip_task:
            await _cancel_and_join_task(reader_task)


class _CollectorAtConnection:
    def __init__(
        self,
        *,
        remote_ip_hint: str = "",
        write_timeout: float,
        raw_passthrough_bootstrap: str = "",
        raw_passthrough_frame_format: str = "",
        raw_passthrough_min_interval_ms: int = 0,
    ) -> None:
        self._write_timeout = float(write_timeout)
        self._reader_task: asyncio.Task[None] | None = None
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._connected = asyncio.Event()
        self._request_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()
        self._pending_response: asyncio.Future[CollectorAtResponse] | None = None
        self._pending_at_command = ""
        self._pending_raw_response: asyncio.Future[bytes] | None = None
        self._pending_raw_protocol = ""
        self._pending_framed_response: dict[int, asyncio.Future[tuple[EybondHeader, bytes]]] = {}
        self._pending_framed_fcode: dict[int, int] = {}
        self._pending_framed_parameter: dict[int, int] = {}
        self._tid = TIDCounter()
        self._collector = CollectorInfo(remote_ip=remote_ip_hint)
        self.last_framed_exchange_monotonic: float | None = None
        # Set once the read loop has applied the DTUPN line that records the PN.
        self._at_dtupn_identity_recorded = False
        self._session_id = ""
        self._session_identity_callback: Callable[[str, str, str], None] | None = None
        self._session_exchange_callback: Callable[[str], None] | None = None
        self._raw_passthrough_bootstrap = str(raw_passthrough_bootstrap or "").strip().lower()
        self._raw_passthrough_frame_format = (
            str(raw_passthrough_frame_format or "").strip().lower()
        )
        self._raw_passthrough_min_interval = max(
            0.0,
            float(raw_passthrough_min_interval_ms or 0) / 1000.0,
        )
        self._raw_passthrough_last_write_monotonic = 0.0
        self._raw_passthrough_bootstrapped = False
        self._mixed_frame_observed = False
        self._run_epoch = 0
        self._empty_forward_replies = EmptyForwardReplyWindow()
        self._auxiliary_session = AuxiliaryReadSession()
        self._diagnostic_modbus = DiagnosticModbusSession()
        self._diagnostic_pi30 = DiagnosticPi30Session()
        self._runtime_modbus = DiagnosticModbusSession(
            strict_write_echo=False, reason_prefix="raw_modbus",
        )

    @property
    def connected(self) -> bool:
        writer = self._writer
        if writer is None or writer.is_closing():
            return False
        reader_task = self._reader_task
        return reader_task is None or not reader_task.done()

    @property
    def collector_info(self) -> CollectorInfo:
        return _copy_collector_info(self._collector)

    def peek_mppt_framing_failure_latch(self) -> str:
        """Read the live MIXED framing-kill latch without clearing it."""

        return self._collector.mppt_framing_failure_latch or ""

    def take_mppt_framing_failure_latch(self) -> str:
        """Return and clear the live MIXED framing-kill latch (not a snapshot)."""

        reason = self._collector.mppt_framing_failure_latch
        self._collector.mppt_framing_failure_latch = ""
        return reason

    @property
    def mixed_frame_observed(self) -> bool:
        """Return whether this exact AT session answered a framed request."""

        return self._mixed_frame_observed

    def set_write_timeout(self, timeout: float) -> None:
        self._write_timeout = float(timeout)

    def set_raw_passthrough_bootstrap(self, mode: str) -> None:
        normalized = str(mode or "").strip().lower()
        if normalized == self._raw_passthrough_bootstrap:
            return
        self._raw_passthrough_bootstrap = normalized
        self._raw_passthrough_bootstrapped = False

    def set_raw_passthrough_frame_format(self, mode: str) -> None:
        self._raw_passthrough_frame_format = str(mode or "").strip().lower()

    def set_raw_passthrough_min_interval_ms(self, value: int) -> None:
        self._raw_passthrough_min_interval = max(0.0, float(value or 0) / 1000.0)

    async def wait_until_connected(self, timeout: float) -> bool:
        if self.connected:
            return True
        try:
            await asyncio.wait_for(self._connected.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            return False
        return self.connected

    async def async_send_auxiliary_read(
        self, payload: bytes, *, request_timeout: float,
    ) -> bytes:
        """Internal read-only side channel; never inferred by device discovery."""

        owner = SocketSendOwner.capture(self)
        try:
            response = await self._auxiliary_session.send(
                payload, writer=owner.writer, reader_task=self._reader_task,
                request_lock=self._request_lock, write_lock=self._write_lock,
                write_timeout=self._write_timeout, request_timeout=request_timeout,
            )
        except Exception:
            owner.check_reply(self)
            raise
        owner.check_reply(self)
        return response

    async def async_query(self, command: str, *, request_timeout: float) -> CollectorAtResponse:
        owner = SocketSendOwner.capture(self)

        async with self._request_lock:
            owner.check(self)
            return await self._async_query_locked(
                build_at_query(command),
                request_timeout=request_timeout,
                owner=owner,
            )

    async def async_send_raw_payload(
        self,
        payload: bytes,
        *,
        request_timeout: float,
        payload_protocol: str = "",
    ) -> bytes:
        """Send one raw inverter payload over a plain AT callback stream.

        Some DTU/AT collectors do not wrap inverter traffic in the legacy EyeBond
        FC=4 tunnel. The cloud writes typed raw payloads (for example PI ASCII or
        Modbus RTU) directly to the same TCP stream after the AT bootstrap.
        """

        owner = SocketSendOwner.capture(self)
        is_modbus = str(payload_protocol or "").strip().lower() == "modbus_rtu"
        # Pin all physical-session state before any await, including bootstrap
        # and pacing. Old cleanup must never cancel a replacement reader.
        runtime_modbus = self._runtime_modbus
        guard = self._auxiliary_session
        reader_task = self._reader_task

        async with self._request_lock:
            owner.check(self)
            if self._auxiliary_session.enabled:
                raise ConnectionError("auxiliary_session_raw_route_conflict")
            if (
                is_modbus
                and decode_read_request(payload) is None
                and decode_write_request(payload) is None
            ):
                raise ValueError("raw_modbus_request_invalid")
            total_started = asyncio.get_running_loop().time()
            await self._async_bootstrap_raw_passthrough_locked(
                request_timeout=min(float(request_timeout), 2.0),
                owner=owner,
            )
            owner.check(self)
            loop = asyncio.get_running_loop()
            future: asyncio.Future[bytes] = loop.create_future()
            if not is_modbus:
                self._pending_raw_response = future
                self._pending_raw_protocol = str(payload_protocol or "").strip().lower()
            trace = SocketRequestTrace() if is_modbus else None

            def claim_modbus() -> None:
                # Called under the write lock, immediately before dispatch.
                # Neither queued nor paced requests may claim incoming bytes.
                runtime_modbus.claim = ModbusDiagnosticClaim(
                    bytes(payload), future,
                    loop.time() + self._write_timeout + request_timeout,
                )

            completed = False
            self._collector.raw_request_count += 1
            self._collector.raw_last_request_hex = payload.hex()
            self._collector.raw_last_request_ascii = _short_ascii(payload)
            self._collector.raw_last_frame_format = self._raw_passthrough_frame_format
            spacing_wait_ms = 0
            try:
                logger.debug(
                    "EyeBond raw passthrough write remote=%s frame=%s payload=%r",
                    self._collector.remote_ip,
                    self._raw_passthrough_frame_format or "default",
                    payload,
                )
                spacing_wait_ms = await self._async_wait_raw_passthrough_spacing_locked()
                owner.check(self)
                response_started = asyncio.get_running_loop().time()
                await self._async_write(
                    payload, owner=owner, trace=trace,
                    before_write=claim_modbus if is_modbus else None,
                )
                self._raw_passthrough_last_write_monotonic = (
                    asyncio.get_running_loop().time()
                )
                response = await asyncio.wait_for(future, timeout=request_timeout)
                owner.check_reply(self)
                completed = True
                finished = asyncio.get_running_loop().time()
                self._collector.raw_response_count += 1
                self._collector.inverter_forward_mode = "raw_serial"
                self._collector.raw_last_response_hex = response.hex()
                self._collector.raw_last_response_ascii = _short_ascii(response)
                self._collector.raw_last_spacing_wait_ms = spacing_wait_ms
                self._collector.raw_last_response_duration_ms = int(
                    round((finished - response_started) * 1000.0)
                )
                self._collector.raw_last_total_duration_ms = int(
                    round((finished - total_started) * 1000.0)
                )
                logger.debug(
                    "EyeBond raw passthrough response remote=%s parser=%s payload=%r",
                    self._collector.remote_ip,
                    self._collector.raw_last_parser or "unknown",
                    response,
                )
                return response
            except asyncio.TimeoutError as exc:
                finished = asyncio.get_running_loop().time()
                self._collector.raw_timeout_count += 1
                self._collector.raw_last_timeout_request_ascii = _short_ascii(payload)
                self._collector.raw_last_spacing_wait_ms = spacing_wait_ms
                self._collector.raw_last_total_duration_ms = int(
                    round((finished - total_started) * 1000.0)
                )
                logger.debug(
                    "EyeBond raw passthrough timeout remote=%s frame=%s payload=%r last_parser=%s last_response=%r",
                    self._collector.remote_ip,
                    self._raw_passthrough_frame_format or "default",
                    payload,
                    self._collector.raw_last_parser or "",
                    self._collector.raw_last_response_ascii,
                )
                if (
                    trace is not None and trace.drain_completed
                    and decode_read_request(payload) is not None
                    and self._writer is owner.writer and self._run_epoch == owner.epoch
                    and not self._collector.last_disconnect_reason
                ):
                    # Only the reply timeout for a sent read justifies moving
                    # on to other probes. The finally block fences this socket.
                    raise RetiredReadTimeout(*exc.args) from exc
                raise
            finally:
                if is_modbus:
                    if not completed and trace is not None and trace.write_started:
                        # RTU has no transaction ID. Once dispatched, an
                        # uncertain reply cannot safely be reused by any later
                        # request. Fence synchronously before releasing the lock.
                        if (
                            self._writer is owner.writer
                            and self._run_epoch == owner.epoch
                            and not self._collector.last_disconnect_reason
                        ):
                            self._collector.last_disconnect_reason = "raw_modbus_request_unresolved"
                        runtime_modbus.close()
                        guard.close()
                        owner.writer.close()
                        if reader_task is not None:
                            reader_task.cancel()
                    claim = runtime_modbus.claim
                    if claim is not None and claim.future is future:
                        runtime_modbus.claim = None
                if self._pending_raw_response is future:
                    self._pending_raw_response = None
                    self._pending_raw_protocol = ""
                finish_request_future(future)

    async def async_send_bridge_identity_probe(
        self,
        *,
        fcode: int,
        payload: bytes = b"",
        devcode: int = 0,
        collector_addr: int = 1,
        request_timeout: float,
    ) -> tuple[EybondHeader, bytes]:
        """Send one narrow framed collector identity request on a mixed AT stream.

        ESP EyeBond Collector bridges can expose the SmartESS AT callback shape
        before their bridge identity has been confirmed. Their positive bridge
        token, however, is intentionally stored in FC=2 parameter 6. Supporting
        this narrow framed request path lets runtime bootstrap that token without
        reintroducing legacy PN or AT fallbacks.
        """

        return await self._async_send_mixed_frame(
            fcode=fcode,
            payload=payload,
            devcode=devcode,
            collector_addr=collector_addr,
            request_timeout=request_timeout,
        )

    async def async_send_framed_inverter_payload(
        self,
        payload: bytes,
        *,
        devcode: int,
        collector_addr: int,
        request_timeout: float,
        learn_wire: bool = True,
        trace: SocketRequestTrace | None = None,
    ) -> bytes:
        """Forward one inverter payload as FC=4 on this exact AT socket."""

        owner = SocketSendOwner.capture(self)
        _header, response = await self._async_send_mixed_frame(
            fcode=FC_FORWARD_TO_DEVICE,
            payload=payload,
            devcode=devcode,
            collector_addr=collector_addr,
            request_timeout=request_timeout,
            learn_wire=learn_wire,
            trace=trace,
        )
        owner.check_reply(self)
        if response and learn_wire:
            self._collector.inverter_forward_mode = "eybond_fc4"
        return response

    async def _async_send_mixed_frame(
        self,
        *,
        fcode: int,
        payload: bytes,
        devcode: int,
        collector_addr: int,
        request_timeout: float,
        learn_wire: bool = True,
        trace: SocketRequestTrace | None = None,
    ) -> tuple[EybondHeader, bytes]:
        """Send one TID-correlated EyeBond frame on the AT-primary stream."""

        owner = SocketSendOwner.capture(self)

        if trace is not None:
            trace.phase = "waiting_request_lock"
        async with self._request_lock:
            owner.check(self)

            tid = self._tid.next()
            if trace is not None:
                trace.tid = tid
            frame = build_collector_request(
                tid,
                payload,
                devcode=devcode,
                collector_addr=collector_addr,
                fcode=fcode,
            )
            loop = asyncio.get_running_loop()
            future: asyncio.Future[tuple[EybondHeader, bytes]] = loop.create_future()
            self._pending_framed_response[tid] = future
            self._pending_framed_fcode[tid] = int(fcode)
            if (fcode == FC_QUERY_COLLECTOR and len(payload) == 1) or (fcode == FC_SET_COLLECTOR and payload):
                self._pending_framed_parameter[tid] = payload[0]
            try:
                empty_replies = self._empty_forward_replies
                empty_replies.record(decode_header(frame), payload)
                try:
                    await self._async_write(frame, owner=owner, trace=trace)
                except BaseException:
                    empty_replies.forget(tid)
                    raise
                response = await asyncio.wait_for(future, timeout=request_timeout)
                owner.check_reply(self)
                if trace is not None:
                    trace.phase = "response_received"
                    trace.response_received = True
                if learn_wire:
                    self._mixed_frame_observed = True
                return response
            finally:
                if self._pending_framed_response.get(tid) is future:
                    self._pending_framed_response.pop(tid, None)
                    self._pending_framed_fcode.pop(tid, None)
                    self._pending_framed_parameter.pop(tid, None)
                finish_request_future(future)

    async def _async_wait_raw_passthrough_spacing_locked(self) -> int:
        interval = self._raw_passthrough_min_interval
        if interval <= 0:
            return 0
        elapsed = asyncio.get_running_loop().time() - self._raw_passthrough_last_write_monotonic
        remaining = interval - elapsed
        if remaining > 0:
            started = asyncio.get_running_loop().time()
            await asyncio.sleep(remaining)
            return int(round((asyncio.get_running_loop().time() - started) * 1000.0))
        return 0

    async def _async_query_locked(
        self,
        payload: bytes,
        *,
        request_timeout: float,
        owner: SocketSendOwner | None = None,
    ) -> CollectorAtResponse:
        owner = owner or SocketSendOwner.capture(self)
        owner.check(self)
        command = parse_at_command(payload).command
        loop = asyncio.get_running_loop()
        future: asyncio.Future[CollectorAtResponse] = loop.create_future()
        self._pending_response = future
        self._pending_at_command = command
        try:
            await self._async_write(payload, owner=owner)
            response = await asyncio.wait_for(future, timeout=request_timeout)
            owner.check_reply(self)
        finally:
            if self._pending_response is future:
                self._pending_response = None
                self._pending_at_command = ""
            finish_request_future(future)
        self._apply_response_metadata(response)
        return response

    async def async_write(
        self,
        command: str,
        value: str,
        *,
        request_timeout: float,
    ) -> CollectorAtResponse:
        owner = SocketSendOwner.capture(self)

        async with self._request_lock:
            owner.check(self)
            return await self._async_query_locked(
                build_at_write(command, value),
                request_timeout=request_timeout,
                owner=owner,
            )

    async def _async_bootstrap_raw_passthrough_locked(
        self, *, request_timeout: float, owner: SocketSendOwner | None = None,
    ) -> None:
        """Mirror SmartESS AT bootstrap before direct inverter ASCII traffic.

        Legacy dtu_ess collectors send PI30 traffic as raw serial bytes on the
        AT callback stream, but the cloud first confirms the current UART mode
        with an ``AT+UART=<same value>`` write. Some older collectors appear not
        to forward raw inverter bytes reliably until this step is performed.
        """

        owner = owner or SocketSendOwner.capture(self)
        owner.check(self)
        if self._raw_passthrough_bootstrapped:
            return
        if self._raw_passthrough_bootstrap == "none":
            self._raw_passthrough_bootstrapped = True
            return

        try:
            response = await self._async_query_locked(
                build_at_query("UART"),
                request_timeout=request_timeout,
                owner=owner,
            )
            uart_value = str(response.value or "").strip()
            if not _looks_like_uart_passthrough_value(uart_value):
                logger.debug(
                    "Skipping raw passthrough UART bootstrap remote=%s value=%r",
                    self._collector.remote_ip,
                    uart_value,
                )
                self._raw_passthrough_bootstrapped = True
                return
            await self._async_query_locked(
                build_at_write("UART", uart_value),
                request_timeout=request_timeout,
                owner=owner,
            )
        except Exception as exc:
            logger.debug(
                "Raw passthrough UART bootstrap failed remote=%s error=%s",
                self._collector.remote_ip,
                exc,
            )
        # A failed bootstrap may be optional, but its result can never qualify
        # a replacement session or allow the old raw payload to migrate there.
        owner.check(self)
        self._raw_passthrough_bootstrapped = True

    async def run(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        initial_bytes: bytes = b"",
        session_id: str = "",
        session_identity_callback: Callable[[str, str, str], None] | None = None,
        session_exchange_callback: Callable[[str], None] | None = None,
        session_closed_callback: Callable[[str, object], None] | None = None,
        disconnect_callback: Callable[[object], None] | None = None,
    ) -> None:
        # Same epoch discipline as _CollectorConnection.run: a replaced
        # session's ``finally`` must not tear down or unindex its successor.
        self._run_epoch += 1
        epoch = self._run_epoch
        if self.connected:
            self._collector.connection_replace_count += 1
            logger.warning("Replacing active AT collector connection for %s", self._collector.remote_ip)
            await self._disconnect(reason="replaced_active_connection")

        peer = writer.get_extra_info("peername") or ("", None)
        self._collector.remote_ip = peer[0] or self._collector.remote_ip
        self._collector.remote_port = peer[1]
        self._collector.connection_count += 1
        self._collector.last_disconnect_reason = ""
        self._auxiliary_session = AuxiliaryReadSession()
        self._empty_forward_replies = EmptyForwardReplyWindow()
        self._diagnostic_modbus = DiagnosticModbusSession()
        self._diagnostic_pi30 = DiagnosticPi30Session()
        self._runtime_modbus = DiagnosticModbusSession(
            strict_write_echo=False, reason_prefix="raw_modbus",
        )
        self._reader = reader
        self._writer = writer
        self._session_id = str(session_id or "").strip()
        self._session_identity_callback = session_identity_callback
        self._session_exchange_callback = session_exchange_callback
        self.last_framed_exchange_monotonic = None
        self._at_dtupn_identity_recorded = False
        self._raw_passthrough_bootstrapped = False
        # Data-plane evidence belongs to this physical session only. A reconnect
        # must positively negotiate raw serial vs FC4 again.
        self._collector.inverter_forward_mode = ""
        self._mixed_frame_observed = False
        self._connected.set()

        logger.info(
            "Collector AT connection from %s:%s session=%s",
            self._collector.remote_ip,
            self._collector.remote_port,
            self._session_id or "unknown",
        )

        current_task = asyncio.current_task()
        prefixed_reader = _PrefixedAsyncReader(reader, initial_bytes)
        self._reader_task = asyncio.create_task(
            self._read_loop(prefixed_reader),
            name=f"collector_at_reader_{self._collector.remote_ip}",
        )
        try:
            await self._reader_task
        finally:
            # Same physical-session boundary as the framed connection: publish
            # EOF/reset before bounded writer cleanup, never after it.
            if session_id and session_closed_callback is not None:
                session_closed_callback(session_id, self)
            if self._run_epoch == epoch:
                await self._disconnect(skip_task=current_task)
            if self._run_epoch == epoch and disconnect_callback is not None:
                disconnect_callback(self)

    async def disconnect(self) -> None:
        await self._disconnect(reason="manual_disconnect")

    async def _async_write(
        self, payload: bytes, *, owner: SocketSendOwner | None = None,
        trace: SocketRequestTrace | None = None,
        before_write: Callable[[], None] | None = None,
    ) -> None:
        owner = owner or SocketSendOwner.capture(self)
        if trace is not None:
            trace.phase = "waiting_write_lock"
        async with self._write_lock:
            owner.check(self)
            writer = owner.writer
            if before_write is not None:
                before_write()
            if trace is not None:
                trace.phase = "writing"
                trace.write_started = True
            writer.write(payload)
            if trace is not None:
                trace.write_returned = True
                trace.phase = "draining"
            try:
                await asyncio.wait_for(writer.drain(), timeout=self._write_timeout)
                owner.check_reply(self)
                if trace is not None:
                    trace.drain_completed = True
                    trace.phase = "waiting_response"
            except asyncio.TimeoutError as exc:
                owner.check_reply(self)
                raise ConnectionError("collector_write_timeout") from exc

    async def _read_loop(
        self,
        reader: asyncio.StreamReader | _PrefixedAsyncReader,
    ) -> None:
        if not isinstance(reader, _PrefixedAsyncReader):
            reader = _PrefixedAsyncReader(reader)
        auxiliary = self._auxiliary_session
        read = auxiliary.read
        try:
            buffered_prefix = b""
            diagnostic = self._diagnostic_modbus
            pi30_diagnostic = self._diagnostic_pi30
            runtime_modbus = self._runtime_modbus
            while not auxiliary.closed:
                padding_boundary = self._empty_forward_replies.take_padding_boundary()
                auxiliary.at_boundary = not buffered_prefix
                if buffered_prefix:
                    first = buffered_prefix[:1]
                    buffered_prefix = buffered_prefix[1:]
                else:
                    # A fresh line can still be the accept prefix. Bytes carried
                    # in ``initial_bytes`` are identification, not a later reply.
                    reader.begin_line()
                    first = await read(reader.readexactly(1))

                auxiliary.at_boundary = False
                frame_started = asyncio.get_running_loop().time()
                auxiliary_claim = auxiliary.claim
                if not buffered_prefix:
                    status = await read(reader.read_at_query_status(first))
                    if status is not None:
                        self._handle_at_response_line(
                            status,
                            record_exchange=not reader.line_from_prefix_only(),
                        )
                        continue
                # Each delivery hook runs after the guarded read that proves this
                # physical session still owns the pending reply.
                if not buffered_prefix and await diagnostic.consume(
                    reader, first, auxiliary, self._record_session_exchange,
                ):
                    continue
                if not buffered_prefix and await pi30_diagnostic.consume(
                    reader, first, auxiliary, self._record_session_exchange,
                ):
                    continue
                if not buffered_prefix and await runtime_modbus.consume(
                    reader, first, auxiliary, self._record_session_exchange,
                ):
                    self._collector.raw_last_parser = "raw_modbus_rtu"
                    continue
                if first == b"A":
                    prefix = first + await read(self._read_mixed_frame_tail(reader, 2))
                    if prefix == b"AT+":
                        line = prefix + await read(reader.read_at_response(prefix=prefix))
                        self._handle_at_response_line(
                            line,
                            record_exchange=not reader.line_from_prefix_only(),
                        )
                        continue
                    buffered_prefix = prefix + buffered_prefix

                raw_future = self._pending_raw_response

                if (
                    raw_future is not None
                    and not raw_future.done()
                    and (
                        _looks_like_plain_raw_response_start(first)
                        or (
                            buffered_prefix
                            and _looks_like_plain_raw_response_start(buffered_prefix[:1])
                        )
                    )
                ):
                    if buffered_prefix:
                        line = buffered_prefix + await read(reader.readuntil(b"\r"))
                        buffered_prefix = b""
                    else:
                        line = first + await read(reader.readuntil(b"\r"))
                    self._handle_raw_ascii_line(line, parser="raw_pending_or_plain_line")
                    continue

                if not buffered_prefix:
                    buffered_prefix = first + buffered_prefix

                if len(buffered_prefix) >= 3:
                    prefix = buffered_prefix[:3]
                    buffered_prefix = buffered_prefix[3:]
                else:
                    prefix = buffered_prefix + await read(self._read_mixed_frame_tail(
                        reader, 3 - len(buffered_prefix),
                    ))
                    buffered_prefix = b""
                if (not auxiliary.enabled and prefix.startswith((b"(", b"^"))
                        and not pi30_diagnostic.framed_header_pending):
                    terminator = prefix.find(b"\r")
                    if terminator >= 0:
                        line = prefix[: terminator + 1]
                        buffered_prefix = prefix[terminator + 1 :] + buffered_prefix
                    else:
                        line = prefix + await read(reader.readuntil(b"\r"))
                    self._handle_raw_ascii_line(line, parser="raw_prefix_ascii")
                    continue

                if not auxiliary.enabled and prefix in {b"NAK", b"NOA", b"ERC"}:
                    line = prefix + await read(reader.readuntil(b"\r"))
                    self._handle_raw_ascii_line(line, parser="raw_negative")
                    continue

                if (
                    not auxiliary.enabled
                    and self._raw_passthrough_frame_format == "plain_line"
                    and prefix.startswith(b"BL")
                ):
                    line = prefix + await read(reader.readuntil(b"\r"))
                    self._handle_raw_ascii_line(line, parser="raw_plain_line_bare_token")
                    continue

                if prefix != b"AT+":
                    if auxiliary.enabled:
                        frame = await read(async_read_binary_frame(
                            reader, prefix=prefix, grammar=BinaryGrammar.MIXED,
                            started_at=frame_started,
                            timeout=_FRAMED_PAYLOAD_COMPLETION_TIMEOUT,
                        ))
                        if frame.grammar is BinaryGrammar.AABB:
                            auxiliary.accept(
                                frame, auxiliary_claim, self._record_session_exchange,
                            )
                            continue
                        assert frame.header is not None
                        header = frame.header
                        payload = frame.wire[HEADER_SIZE:]
                    else:
                        if padding_boundary is not None:
                            prefix = await read(self._empty_forward_replies.read_padding_prefix(
                                prefix, padding_boundary, reader.readexactly,
                                timeout=_FRAMED_HEADER_COMPLETION_TIMEOUT,
                            ))
                            if not prefix:
                                continue
                        header_tail = await read(self._read_mixed_frame_tail(
                            reader,
                            HEADER_SIZE - len(prefix),
                        ))
                        header_bytes = prefix + header_tail
                        if await read(self._empty_forward_replies.async_consume_padding(
                            header_bytes, padding_boundary, reader.readexactly,
                            timeout=_FRAMED_PAYLOAD_COMPLETION_TIMEOUT,
                            peek_buffered=reader.peek_buffered,
                        )):
                            continue
                        header = decode_header(header_bytes)
                        if self._empty_forward_replies.consume(
                            header, self._pending_framed_response,
                        ):
                            continue
                        if not self._looks_like_mixed_frame_header(header):
                            header_error = _runtime_eybond_header_error(header)
                            if (
                                self._raw_passthrough_frame_format == "plain_line"
                                and _looks_like_plain_raw_response_start(header_bytes[:1])
                            ):
                                try:
                                    line = header_bytes + await read(asyncio.wait_for(
                                        reader.readuntil(b"\r"),
                                        timeout=_AT_TEXT_MIXED_FRAME_READ_TIMEOUT,
                                    ))
                                except asyncio.TimeoutError as exc:
                                    self._record_unhandled_raw_fragment(
                                        header_bytes,
                                        parser="raw_plain_line_stale_timeout",
                                    )
                                    raise BinaryFramingError("raw_plain_line_stale_timeout") from exc
                                self._handle_raw_ascii_line(line, parser="raw_plain_line_stale")
                                continue
                            self._record_unhandled_raw_fragment(
                                header_bytes,
                                parser="mixed_frame_header_invalid",
                            )
                            # No boundary remains after an invalid header. In
                            # #89, discarding eight bytes repeatedly swallowed
                            # subsequent CRC-valid FC4 replies at shifted offsets.
                            # Retire this physical stream; never scan for a TID
                            # or infer a frame from a pending request.
                            raise BinaryFramingError(header_error)
                        payload = b""
                        if header.payload_len > 0:
                            payload = await read(self._read_mixed_frame_tail(
                                reader,
                                header.payload_len,
                                timeout=_FRAMED_PAYLOAD_COMPLETION_TIMEOUT,
                                reason="collector_frame_payload_timeout",
                            ))
                    if header.fcode == FC_HEARTBEAT:
                        pn = parse_heartbeat_pn(payload)
                        if pn:
                            self._collector.collector_pn = reconcile_pn(
                                self._collector.collector_pn,
                                pn,
                            )
                            self._record_session_identity(pn, "framed_heartbeat")
                        self._collector.heartbeat_devcode = header.devcode
                        self._collector.heartbeat_payload_hex = payload.hex()
                    else:
                        future = self._pending_framed_response.get(header.tid)
                        expected_fcode = self._pending_framed_fcode.get(header.tid)
                        expected_parameter = self._pending_framed_parameter.get(header.tid)
                        if (
                            future is not None
                            and not future.done()
                            and expected_fcode == header.fcode
                            and (expected_parameter is None or len(payload) < 2
                                 or payload[1] == expected_parameter)
                        ):
                            self._empty_forward_replies.forget(header.tid)
                            self.last_framed_exchange_monotonic = monotonic()
                            exchange_callback = self._session_exchange_callback
                            if exchange_callback is not None and self._session_id:
                                exchange_callback(self._session_id)
                            future.set_result((header, payload))
                            continue
                    if header.fcode == FC_QUERY_COLLECTOR:
                        pn = _parse_fc2_collector_pn(payload)
                        if pn:
                            self._collector.collector_pn = reconcile_pn(
                                self._collector.collector_pn,
                                pn,
                            )
                            self._record_session_identity(pn, "fc2_parameter_2")
                    elif header.fcode != FC_HEARTBEAT:
                        logger.debug(
                            "Unhandled collector mixed frame on AT connection remote=%s fc=%d payload=%s",
                            self._collector.remote_ip,
                            header.fcode,
                            payload.hex(),
                        )
                    continue

                line = prefix + await read(reader.readuntil(b"\n"))
                self._handle_at_response_line(
                    line,
                    record_exchange=not reader.line_from_prefix_only(),
                )
        except BinaryFramingError as exc:
            reason = str(exc)
            diagnostic.close(reason)
            runtime_modbus.close(reason)
            self._collector.last_disconnect_reason = reason
            if reason in ("binary_frame_ambiguous", "aabb_checksum_invalid"):
                # Latch survives run() clearing last_disconnect_reason on
                # reconnect; the MPPT poller take-clears after reading.
                self._collector.mppt_framing_failure_latch = reason
            logger.warning("Closing collector binary session remote=%s reason=%s",
                           self._collector.remote_ip, exc)
        except asyncio.IncompleteReadError:
            self._collector.last_disconnect_reason = "collector_eof"
            logger.info("Collector AT disconnected: %s", self._collector.remote_ip)
        except asyncio.TimeoutError:
            self._collector.last_disconnect_reason = "binary_frame_timeout"
            logger.warning("Closing stalled collector binary session remote=%s",
                           self._collector.remote_ip)
        except (ConnectionResetError, BrokenPipeError, OSError) as exc:
            self._collector.last_disconnect_reason = _disconnect_reason_from_exception(exc)
            logger.info("Collector AT disconnected %s: %s", self._collector.remote_ip, exc)
        except asyncio.CancelledError:
            raise

    async def _read_mixed_frame_tail(
        self,
        reader: _PrefixedAsyncReader,
        size: int,
        *,
        timeout: float | None = None,
        reason: str = "collector_frame_header_timeout",
    ) -> bytes:
        """Complete one structural part or retire the stream, for every AT mode.

        Idle silence is unlimited; a started binary prefix/header/payload is
        not. Use the framed transport's budgets, not the plain-text idle gap.
        The caller wraps this entire wait in the physical-session read guard.
        """
        if size <= 0:
            return b""
        try:
            return await asyncio.wait_for(
                reader.readexactly(size),
                timeout=(_FRAMED_HEADER_COMPLETION_TIMEOUT if timeout is None else timeout),
            )
        except asyncio.TimeoutError as exc:
            raise BinaryFramingError(reason) from exc

    def _looks_like_mixed_frame_header(self, header: EybondHeader) -> bool:
        return _runtime_eybond_header_error(header) == ""

    def _record_unhandled_raw_fragment(self, payload: bytes, *, parser: str) -> None:
        self._collector.raw_unhandled_line_count += 1
        self._collector.raw_last_parser = parser
        self._collector.raw_last_response_hex = payload.hex()
        self._collector.raw_last_response_ascii = _short_ascii(payload)
        logger.debug(
            "Unhandled collector mixed/raw fragment remote=%s parser=%s payload=%r",
            self._collector.remote_ip,
            parser,
            payload,
        )

    def _handle_raw_ascii_line(self, line: bytes, *, parser: str) -> None:
        future = self._pending_raw_response
        if future is not None and not future.done():
            self._collector.raw_last_parser = parser
            self._record_session_exchange()
            future.set_result(line)
            return

        self._collector.raw_unhandled_line_count += 1
        self._collector.raw_last_parser = f"{parser}_unhandled"
        self._collector.raw_last_response_hex = line.hex()
        self._collector.raw_last_response_ascii = _short_ascii(line)
        logger.debug(
            "Unhandled collector raw ASCII payload remote=%s parser=%s payload=%r",
            self._collector.remote_ip,
            parser,
            line,
        )

    def _handle_at_response_line(
        self,
        line: bytes,
        *,
        record_exchange: bool = True,
    ) -> None:
        try:
            response = parse_at_response(line)
        except CollectorAtQueryStatus as exc:
            future = self._pending_response
            if future is not None and not future.done() and exc.command == self._pending_at_command:
                future.set_exception(exc)
            logger.debug("Collector AT query status remote=%s command=%s status=%s",
                         self._collector.remote_ip, exc.command, exc.status)
            return
        except Exception:
            logger.debug(
                "Unhandled collector AT payload remote=%s payload=%r",
                self._collector.remote_ip,
                line,
            )
            return
        future = self._pending_response
        if future is not None and not future.done() and response.command == self._pending_at_command:
            if record_exchange:
                self._record_session_exchange()
            future.set_result(response)
            return

        first_session_pn = self._apply_response_metadata(response)
        # The DTUPN line that first records this session PN is identification,
        # including when that line is split across reads. A later unsolicited
        # line is still an exchange. Prefix-only suppression stays as well.
        if record_exchange and not first_session_pn:
            self._record_session_exchange()
        logger.debug(
            "Unsolicited collector AT response remote=%s command=%s value=%s",
            self._collector.remote_ip,
            response.command,
            response.value,
        )

    def _record_session_exchange(self) -> None:
        self.last_framed_exchange_monotonic = monotonic()
        exchange_callback = self._session_exchange_callback
        if exchange_callback is not None and self._session_id:
            exchange_callback(self._session_id)

    def _apply_response_metadata(self, response: CollectorAtResponse) -> bool:
        """Apply unsolicited AT metadata.

        Return True when this line is the one that first records the session
        PN from AT+DTUPN. That recording is not a storm exchange.
        """

        if response.command == "DTUPN" and response.value:
            first_identity = not self._at_dtupn_identity_recorded
            self._collector.collector_pn = reconcile_pn(
                self._collector.collector_pn,
                response.value,
            )
            self._record_session_identity(response.value, "at_dtupn")
            self._at_dtupn_identity_recorded = True
            return first_identity
        elif response.command == "FWVER" and response.value:
            self._collector.smartess_collector_version = response.value
        elif response.command == "CLDSRVHOST1" and response.value:
            self._collector.collector_server_endpoint = response.value
            apply_collector_cloud_family_observation(
                self._collector,
                collector_cloud_family_observation_from_endpoint(response.value),
            )
        return False

    def _record_session_identity(self, collector_pn: str, source: str) -> None:
        callback = self._session_identity_callback
        session_id = self._session_id
        if callback is None or not session_id or not collector_pn:
            return
        callback(session_id, collector_pn, source)

    async def _disconnect(
        self,
        skip_task: asyncio.Task[Any] | None = None,
        *,
        reason: str = "",
    ) -> None:
        had_session = self._reader is not None or self._writer is not None or self._connected.is_set()
        if had_session:
            self._collector.disconnect_count += 1
            self._collector.last_disconnect_reason = (
                reason
                or self._collector.last_disconnect_reason
                or "collector_disconnected"
            )

        # Same ordering rule as _CollectorConnection._disconnect: detach and
        # close the writer before the reader cancellation wakes the session.
        reader_task = self._reader_task
        self._reader_task = None
        writer = self._writer
        self._auxiliary_session.close()
        self._diagnostic_modbus.close()
        self._diagnostic_pi30.close()
        self._runtime_modbus.close()
        self._reader = None
        self._writer = None
        self._connected.clear()
        self._session_id = ""
        self._session_identity_callback = None
        self._session_exchange_callback = None
        self.last_framed_exchange_monotonic = None

        # Do not let old wait_closed()/reader cleanup cancel a newer session.
        future = self._pending_response
        self._pending_response = None
        self._pending_at_command = ""
        if future is not None and not future.done():
            future.set_exception(ConnectionError("collector_disconnected"))

        raw_future = self._pending_raw_response
        self._pending_raw_response = None
        self._pending_raw_protocol = ""
        if raw_future is not None and not raw_future.done():
            raw_future.set_exception(ConnectionError("collector_disconnected"))

        for framed_future in self._pending_framed_response.values():
            if not framed_future.done():
                framed_future.set_exception(ConnectionError("collector_disconnected"))
        self._pending_framed_response.clear()
        self._pending_framed_fcode.clear()
        self._pending_framed_parameter.clear()

        if writer:
            try:
                writer.close()
            except Exception:
                pass
        if reader_task and reader_task is not skip_task:
            reader_task.cancel()

        if writer:
            await _close_writer_bounded(writer)

        if reader_task and reader_task is not skip_task:
            await _cancel_and_join_task(reader_task)
