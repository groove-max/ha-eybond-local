"""Liveness check for one framed socket after an unacknowledged reboot."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

from ..identity_probe import PROBE_FRAMED_FC2
from .send_ownership import SocketSendOwner
from .shared_framed import SharedEybondTransport


async def check_stalled_restart(
    transport: SharedEybondTransport,
    *,
    session_id: str,
    started: float,
    still_owned: Callable[[], bool],
) -> str:
    """Retire a silent baseline only; this is never evidence of a reboot."""

    listener = transport._listener
    if listener is None or not session_id or not still_owned():
        return "unavailable"
    connection = listener.payload_connection_for_session(session_id)
    if connection is None or not connection.connected or connection._session_id != session_id:
        return "gone"
    owner = SocketSendOwner.capture(connection)
    if (connection._last_liveness_monotonic or 0) >= started:
        return "active"
    # A rejected restart can leave a perfectly usable socket. Only a second
    # timeout, on a correlated read, is grounds to retire that exact socket.
    budget = asyncio.timeout(transport._request_timeout + 0.5)
    try:
        async with budget:
            await connection.async_probe_identity(
                PROBE_FRAMED_FC2, request_timeout=transport._request_timeout
            )
    except TimeoutError:
        # An outer timeout (waiting for the writer/lock) is not a missing reply.
        if budget.expired():
            return "busy"
    else:
        return "responsive"
    owner.check(connection)
    if (
        listener.payload_connection_for_session(session_id) is not connection
        or connection._session_id != session_id
        or not still_owned()
        or connection._request_lock.locked()
        or (connection._last_liveness_monotonic or 0) >= started
    ):
        return "preserved"
    await connection.disconnect()
    return "retired"
