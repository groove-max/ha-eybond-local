"""Bounded, read-first reconciliation of a saved collector endpoint.

The caller owns the endpoint transaction and excludes polling. All observations
come from live PN-owned runtime management, never a metadata cache. This proves
collector configuration, not the availability of the manufacturer's cloud.
"""

from __future__ import annotations

import asyncio
import logging

from ..collector.management import CollectorManagementTransportError
from ..collector_endpoint import resolve_collector_server_endpoint


_TRANSPORT_ERRORS = (CollectorManagementTransportError, TimeoutError, OSError, EOFError)
_RESTORE_RECONNECT_SECONDS = 75.0
_RESTORE_RETRY_DELAY = 1.0
_RETRY_ACTIVE_SECONDS = 2.0
_LOGGER = logging.getLogger(__name__)


async def async_wait_for_retry_session(link, *, timeout: float, require_heartbeat: bool) -> bool:
    """Give an old failed return one ordinary callback, then wait passively.

    Only the active attempt owns the process-wide callback lease. A late
    arrival must go through normal inbound ownership, never become proof
    that this trigger caused a connection, and never trigger another send.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    if await link.async_try_connect(
        timeout=min(timeout, _RETRY_ACTIVE_SECONDS), require_heartbeat=require_heartbeat,
    ):
        return True
    remaining = deadline - loop.time()
    if remaining <= 0:
        return False
    return await link.async_try_connect(
        timeout=remaining, require_heartbeat=require_heartbeat, passive=True,
    )


async def restore_collector_endpoint(
    runtime, endpoint: str, *, timeout: float, cloud_family: str = "",
    expected_temporary: str | None = None,
    background_retry: bool = False,
) -> str:
    """Reconcile once; never blindly resend a possibly delivered endpoint write."""

    def resolve(value: str):
        return resolve_collector_server_endpoint(
            value, cloud_family=cloud_family,
            require_explicit_port=False, require_explicit_protocol=False,
        )

    expected = resolve(endpoint)
    # Reads may wait for a late owned connection. If it disappears between
    # read and apply, limit reacquisition; the existing readback loop handles
    # an uncertain delivery without ever repeating the write.
    action_timeout = min(timeout, _RETRY_ACTIVE_SECONDS) if background_retry else timeout

    async def reconnect():
        await runtime.async_disconnect_collector_connections(
            reason="collector_endpoint_restore_verification",
        )

    async def read():
        state = await runtime.async_get_collector_server_endpoint_state(
            timeout=timeout, require_heartbeat=False,
            **({"background_retry": True} if background_retry else {}),
        )
        observed = state.get("current_endpoint") if type(state) is dict else None
        if type(observed) is not str or not observed or observed != observed.strip():
            raise RuntimeError("restore_live_endpoint_unavailable")
        route = resolve(observed)
        pending = state.get("reboot_required", "")
        if type(pending) is not str or pending not in {"", "0", "1"}:
            raise RuntimeError("restore_apply_state_invalid")
        return observed, route == expected, pending

    async def read_after_apply():
        # Applying settings can reboot the collector and change its wire dialect.
        # A failed short callback attempt is not the deadline for that reboot.
        # Reuse the normal exact-PN management path on EACH attempt, which selects
        # the adapter from the current owned session. Never retry the write/apply.
        loop = asyncio.get_running_loop()
        started = loop.time()
        attempt = 0
        try:
            async with asyncio.timeout(_RESTORE_RECONNECT_SECONDS):
                while True:
                    attempt += 1
                    try:
                        return await read()
                    except _TRANSPORT_ERRORS as exc:
                        _LOGGER.debug(
                            "Endpoint restore awaiting live readback attempt=%s elapsed=%.1fs error=%s",
                            attempt, loop.time() - started, type(exc).__name__,
                        )
                        await asyncio.sleep(_RESTORE_RETRY_DELAY)
        except TimeoutError as exc:
            raise TimeoutError("collector_endpoint_restore_reconnect_timeout") from exc

    try:
        observed, matches, pending = await read()
    except _TRANSPORT_ERRORS:
        # One new session/read is safe; no setting has been sent at this point.
        await reconnect()
        observed, matches, pending = await read()

    if matches and pending == "0":
        return observed

    if not matches and expected_temporary is not None and (
        not expected_temporary or resolve(observed) != resolve(expected_temporary)
    ):
        raise RuntimeError("restore_live_endpoint_changed")

    apply_confirmed = False
    try:
        if matches:
            # Already staged or no apply-status facility (e.g. AT): apply the
            # existing endpoint without repeating its write.
            result = await runtime.async_apply_collector_changes(
                timeout=action_timeout, require_heartbeat=False,
            )
            apply_confirmed = type(result) is dict and result.get("status") == "applied"
        else:
            result = await runtime.async_set_collector_server_endpoint(
                endpoint, apply_changes=True, timeout=action_timeout, require_heartbeat=False,
                **({"expected_previous": observed} if expected_temporary is not None else {}),
            )
            apply_confirmed = type(result) is dict and result.get("apply_performed") is True
    except _TRANSPORT_ERRORS:
        # A lost acknowledgement/readback is an unknown outcome, not permission
        # to resend. Independent readback may prove the operation completed.
        pass

    await reconnect()
    observed, matches, pending = await read_after_apply()
    if not matches:
        raise RuntimeError("restore_live_endpoint_mismatch")
    if pending == "1" or (pending == "" and not apply_confirmed):
        raise RuntimeError("restore_apply_unconfirmed")
    return observed
