"""Request-bound RTU replies and explicit diagnostics on a mixed stream.

The decoder is shared with typed runtime raw Modbus requests; diagnostic
dispatch is never inferred by discovery or a permanent wire/profile choice. The
normal reader remains the ONLY reader. An uncertain transaction fences its
physical socket because RTU has no transaction id with which to reject a late
reply. No endpoint, UART/bootstrap or reconnect command is sent here.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from ...payload.modbus import crc16_modbus, decode_read_request, decode_write_request
from ..protocol import FC_FORWARD_TO_DEVICE, FC_HEARTBEAT, HEADER_SIZE, decode_header
from .binary_framing import BinaryFramingError, runtime_eybond_header_error
from .diagnostic_raw import RawDiagnosticClaim as ModbusDiagnosticClaim, RawDiagnosticSession


_UNSEEN = object()


@dataclass(frozen=True)
class FramedModbusFallbackClaim:
    request: bytes
    future: asyncio.Future[Any]
    deadline: float
    tid: int
    devcode: int
    devaddr: int
    min_reply_pos: int = 0
    allow_data: bool = True
    allow_exception: bool = True


def is_valid_framed_fallback_request(payload: bytes) -> bool:
    """True when payload is a valid addressed Modbus RTU read (FC03/FC04)."""
    read = decode_read_request(payload)
    if read is None:
        return False
    return 1 <= read.slave_id <= 247 and 1 <= read.count <= 125


def _could_be_eybond(prefix: bytes) -> bool:
    """Reject an actual overlapping header, without reading past an RTU reply.

    Short RTU replies (5/7 bytes) are admitted by the explicitly requested
    raw grammar, exact slave/function/length and CRC. Reading an eighth byte
    would consume the NEXT message or deadlock a legitimate short reply.
    This requires a dispatched, typed request, never a wire-detection heuristic.
    """
    if len(prefix) >= 8:
        return not runtime_eybond_header_error(decode_header(prefix[:8]))
    return False


class DiagnosticModbusSession(RawDiagnosticSession):
    """Lifetime belongs to one run() generation, not to a reusable facade."""

    def __init__(
        self, *, strict_write_echo: bool = True,
        reason_prefix: str = "diagnostic_raw",
    ) -> None:
        super().__init__()
        # Runtime raw RTU shares this request-bound decoder, but legacy FC06
        # acknowledgements may return a status value instead of the written one.
        # Explicit diagnostics retain their stricter echo requirement.
        self.strict_write_echo = strict_write_echo
        self.reason_prefix = reason_prefix
        self.framed_fallback: FramedModbusFallbackClaim | None = None
        self.fallback_fenced: bool = False
        self._read_address_by_shape: dict[tuple[int, int, int], int | None] = {}
        self._read_range_by_function: dict[tuple[int, int], tuple[int, int] | None] = {}

    def register_framed_read(self, payload: bytes) -> tuple[bool, bool]:
        """Record a written FC03/FC04 read and return (allow_data, allow_exception).

        A bare RTU data reply carries only (slave, fc, byte_count) and a bare
        exception carries only (slave, fc) — neither identifies the register
        address or TID. Allow bare attribution on this physical socket only while
        this exact register range is the sole one ever read for that wire shape.
        """
        read = decode_read_request(payload)
        if read is None or not (1 <= read.slave_id <= 247 and 1 <= read.count <= 125):
            return (False, False)

        shape = (read.slave_id, read.function_code, read.count)
        seen_addr = self._read_address_by_shape.get(shape, _UNSEEN)
        if seen_addr is _UNSEEN:
            self._read_address_by_shape[shape] = read.address
            allow_data = True
        elif seen_addr == read.address:
            allow_data = True
        else:
            self._read_address_by_shape[shape] = None
            allow_data = False

        fn_key = (read.slave_id, read.function_code)
        read_range = (read.address, read.count)
        seen_range = self._read_range_by_function.get(fn_key, _UNSEEN)
        if seen_range is _UNSEEN:
            self._read_range_by_function[fn_key] = read_range
            allow_exception = True
        elif seen_range == read_range:
            allow_exception = True
        else:
            self._read_range_by_function[fn_key] = None
            allow_exception = False

        return (allow_data, allow_exception)

    def fence_framed_fallback(self) -> None:
        """Decline further unframed read fallbacks on this physical socket."""
        self.fallback_fenced = True
        self.framed_fallback = None

    def close(self, reason: str = "") -> None:
        super().close(reason)
        fb = self.framed_fallback
        self.framed_fallback = None
        if fb is not None and not fb.future.done():
            fb.future.set_exception(ConnectionError("collector_disconnected"))

    def _error(self, reason: str) -> BinaryFramingError:
        return BinaryFramingError(f"{self.reason_prefix}_{reason}")

    async def consume(self, reader, first: bytes, guard, on_delivery=None) -> bool:
        """Consume a matching RTU boundary; return all lookahead otherwise.

        ``on_delivery`` runs only for an owned reply that passed CRC and echo
        checks, immediately before the waiter is resolved.
        """
        claim = self.claim
        if claim is None or claim.future.done() or self.closed:
            return False
        request = claim.request
        if first != request[:1]:
            return False

        async def take(size):
            remaining = claim.deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise self._error("frame_timeout")
            try:
                data = await guard.read(asyncio.wait_for(reader.readexactly(size), remaining))
            except asyncio.TimeoutError as exc:
                raise self._error("frame_timeout") from exc
            if self.closed or self.claim is not claim or claim.future.done():
                raise self._error("response_unowned")
            return data

        function = await take(1)
        if function[0] not in (request[1], request[1] | 0x80):
            reader.unread(function)
            return False
        prefix = first + function + await take(1)
        self.received = prefix
        if function[0] & 0x80:
            size = 5
        elif function[0] in (3, 4):
            if prefix[2] != 2 * int.from_bytes(request[4:6], "big"):
                # A framed management message can share the slave/function
                # prefix. Give all lookahead back to the ordinary reader.
                reader.unread(prefix[1:])
                return False
            size = 5 + prefix[2]
        else:
            size = 8
        prefix += await take(min(size, 8) - len(prefix))
        self.received = prefix
        if _could_be_eybond(prefix):
            raise self._error("eybond_ambiguous")
        if len(prefix) < size:
            prefix += await take(size - len(prefix))
        self.received = prefix
        if crc16_modbus(prefix[:-2]) != int.from_bytes(prefix[-2:], "little"):
            raise self._error("crc_mismatch")
        if not function[0] & 0x80 and function[0] in (6, 16):
            echo_size = 4 if function[0] == 6 and not self.strict_write_echo else 6
            if prefix[:echo_size] != request[:echo_size]:
                raise self._error("write_echo_mismatch")
        if on_delivery is not None:
            on_delivery()
        claim.future.set_result(prefix)
        return True

    async def consume_framed_fallback(
        self,
        reader,
        first: bytes,
        guard,
        *,
        first_pos: int = 0,
        header_timeout: float,
        payload_timeout: float,
        on_delivery: Callable[[FramedModbusFallbackClaim, bytes], None],
    ) -> bool:
        """Accept a validated unframed Modbus RTU read reply for an in-flight FC4 request.

        Unlike ``consume``, this never fails a mismatched or non-CRC lookahead
        directly: any non-matching or invalid candidate is pushed back via
        ``reader.unread(...)`` so normal EyeBond framing (and its fail-closed
        header/empty-reply rules) remains authoritative.
        """
        fb = self.framed_fallback
        if fb is None or fb.future.done() or self.closed:
            return False
        if self.fallback_fenced or first_pos < fb.min_reply_pos:
            return False
        request = fb.request
        if first != request[:1]:
            return False

        async def take(size: int, phase_timeout: float) -> bytes:
            remaining = min(phase_timeout, fb.deadline - asyncio.get_running_loop().time())
            if remaining <= 0:
                raise self._error("frame_timeout")
            try:
                data = await guard.read(asyncio.wait_for(reader.readexactly(size), remaining))
            except asyncio.TimeoutError as exc:
                raise self._error("frame_timeout") from exc
            if self.closed or self.framed_fallback is not fb or fb.future.done():
                raise self._error("response_unowned")
            return data

        function = await take(1, header_timeout)
        is_data = function[0] == request[1]
        is_exception = function[0] == (request[1] | 0x80)
        if not ((is_data and fb.allow_data) or (is_exception and fb.allow_exception)):
            reader.unread(function)
            return False
        third = await take(1, header_timeout)
        prefix = first + function + third
        self.received = prefix
        if function[0] & 0x80:
            size = 5
        else:
            expected_bytes = 2 * int.from_bytes(request[4:6], "big")
            if third[0] != expected_bytes:
                reader.unread(prefix[1:])
                return False
            size = 5 + expected_bytes

        if size < HEADER_SIZE:
            candidate = prefix + await take(size - len(prefix), header_timeout)
            self.received = candidate
            if crc16_modbus(candidate[:-2]) != int.from_bytes(candidate[-2:], "little"):
                reader.unread(candidate[1:])
                return False
            if int.from_bytes(candidate[:2], "big") == fb.tid:
                need = HEADER_SIZE - len(candidate)
                peeked = reader.peek_buffered(need)
                if len(peeked) >= need:
                    hdr = decode_header(candidate + peeked[:need])
                    if (
                        not runtime_eybond_header_error(hdr)
                        and hdr.fcode == FC_FORWARD_TO_DEVICE
                    ):
                        reader.unread(candidate[1:])
                        return False
            on_delivery(fb, candidate)
            return True

        header_candidate = prefix + await take(HEADER_SIZE - len(prefix), header_timeout)
        self.received = header_candidate
        hdr = decode_header(header_candidate)
        hdr_err = runtime_eybond_header_error(hdr)
        is_correlated_fc4 = hdr.tid == fb.tid and hdr.fcode == FC_FORWARD_TO_DEVICE
        if (
            (not hdr_err and (hdr.fcode == FC_HEARTBEAT or is_correlated_fc4))
            or (is_correlated_fc4 and hdr.payload_len == -2)
        ):
            reader.unread(header_candidate[1:])
            return False

        if size > HEADER_SIZE:
            candidate = header_candidate + await take(size - HEADER_SIZE, payload_timeout)
        else:
            candidate = header_candidate
        self.received = candidate

        if crc16_modbus(candidate[:-2]) != int.from_bytes(candidate[-2:], "little"):
            reader.unread(candidate[1:])
            return False

        on_delivery(fb, candidate)
        return True

    def validate_request(self, payload: bytes) -> None:
        """Accept one addressed RTU read or write before acquiring the socket."""
        read = decode_read_request(payload)
        write = decode_write_request(payload)
        if (read is None and write is None) or not 1 <= payload[0] <= 247:
            raise ValueError("diagnostic_raw_modbus_request_invalid")
