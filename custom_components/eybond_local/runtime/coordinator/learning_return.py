"""Passive return of a previously failed, pre-command learning session.

An offline journal owns the endpoint, not a callback/UDP slot. Only a normal
poll on a new, certified socket may trigger one inspection. Explicit retry
remains available for devices that cannot come back on their own.
"""

from __future__ import annotations

from dataclasses import replace
import logging
from pathlib import Path
from typing import TYPE_CHECKING

from ...connection import collector_endpoint_operation as ops
from ...connection.connection_policy import is_callback_on_demand
from ...connection.recovery.verification import ObservedSessionRestartChannel
from ...support.owned_worker import async_run_owned_worker
from ...support.shadow_learning.session import (
    save_shadow_learning_session_state,
    shadow_learning_session_timestamp,
)
from .learning_route import learning_listener_port, learning_target_endpoint

if TYPE_CHECKING:
    from ...support.shadow_learning.session import ShadowLearningSessionState

_LOGGER = logging.getLogger(__name__)
_AWAITING_READBACK = "restore_awaiting_readback"


def is_failed_return(state: ShadowLearningSessionState | None) -> bool:
    """A cancelled retry may say restoring, but a first stop has no prior failure."""
    if (getattr(state, "protection_version", None) != 1
            or state.cloud_commands_possible is not False or not getattr(state, "restore_required", False)):
        return False
    status = getattr(state, "status", "")
    return status == "restore_failed" or (
        status == "restoring" and state.restore_attempt_count > 0 and bool(state.last_restore_error)
    )


def _idle(c) -> bool:
    completion = getattr(c._runtime, "shadow_learning_completion", None)
    return (getattr(c, "_protected_learning_run", None) is None
            and not (callable(completion) and completion() is not None)
            and not c._shadow_learning_process_running()
            and not c._proxy_capture_process_running())


def _matches(c, state) -> bool:
    return (bool(state.collector_pn) and state.collector_pn == c.smartess_collector_pn
            and state.entry_id == c.config_entry.entry_id
            and state.route_owner_id.startswith("shadow_learning:"))


def _adopt(state):
    return ops.COLLECTOR_ENDPOINT_OPERATION_AUTHORITY.adopt(
        state.entry_id, ops.OPERATION_SHADOW_LEARNING, state.route_owner_id,
    )


async def async_defer_failed_return(c, state) -> bool:
    """Reclaim the durable obligation before the first refresh, without I/O to the collector."""
    if not is_failed_return(state) or await c._async_cloud_learning_hold_reason() or not _idle(c):
        return False
    if not _matches(c, state) or _adopt(state) is None:
        _LOGGER.warning("Cannot reclaim historical shadow-learning return: owner mismatch")
    else:
        c._deferred_learning_return = state
        _LOGGER.info("Deferring shadow-learning return until a verified collector connection for entry %s",
                     state.entry_id)
    return True


async def async_discard_candidate(c):
    """Only explicitly unprotected failed returns may be forgotten."""
    state = await c._async_active_shadow_learning_state(require_process=False)
    if (not is_failed_return(state) or not _matches(c, state) or not _idle(c)
            or c._shutdown_complete or await c._async_cloud_learning_hold_reason()):
        return None
    return state


async def _finish(c, state, token, outcome):
    async def clear():
        if (not ops.COLLECTOR_ENDPOINT_OPERATION_AUTHORITY.owns(token)
                or await c._async_active_shadow_learning_state(require_process=False) is not state):
            raise RuntimeError("shadow_learning_recovery_record_changed")
        # Disk compare-and-clear and a durable outcome precede lease release.
        await c._async_clear_shadow_learning_session_state(outcome=outcome)
        ops.COLLECTOR_ENDPOINT_OPERATION_AUTHORITY.release(state.entry_id, token)
        c._deferred_learning_return = None
        c._publish_tooling_values(
            shadow_learning_session_status="stopped", shadow_learning_session_ready=False,
        )

    _, cancelled = await c._run_finalization_shielded(clear)
    if cancelled is not None:
        raise cancelled


async def async_discard_failed_return(c, expected) -> bool:
    """Forget this exact failed return. Never stop a route or touch the device."""
    if expected is None:
        return False
    try:
        async with c._async_cloud_tool_preparation():
            if await async_discard_candidate(c) is not expected:
                return False
            token = _adopt(expected)
            if token is None:
                return False
            await _finish(c, expected, token, "explicit_discard")
            return True
    except (OSError, RuntimeError, ValueError) as exc:
        _LOGGER.warning("Cannot discard shadow-learning return: %s", type(exc).__name__)
        return False


def schedule_connected_return(c, state) -> None:
    """No discovery, callback trigger, reconnect or registry wait on this path."""
    from ...passive_discovery import get_callback_session_registry

    if (getattr(c, "_deferred_learning_return", None) is not state
            or c._shutdown_complete or not _idle(c) or not _matches(c, state)):
        return
    registry = get_callback_session_registry(c.hass)
    if registry is None:
        return
    entry = state.entry_id
    sid = registry.pin_owner_claim_to_current_observed_session(entry)
    if not sid or getattr(c, "_learning_return_session", None) == (state.route_owner_id, sid):
        return
    cert = registry.certify_permanent_owned_session(entry, sid)
    handle = registry.session_handle_for_owned_session(entry, sid)
    if (cert is None or cert.collector_pn != state.collector_pn or handle is None
            or handle.listener_port != learning_listener_port(c)):
        return
    c._learning_return_session = (state.route_owner_id, sid)
    c.config_entry.async_create_background_task(
        c.hass, _inspect(c, state, registry, cert, sid, handle.listener_port),
        f"eybond_return_{entry}", eager_start=False,
    )


def _may_return(c, state) -> bool:
    """A later HA-only switch, changed callback/NAT mapping or cloud wins."""
    parts = c._endpoint_effective_parts
    original = parts(state.original_endpoint)
    return (c.collector_actions_enabled and is_callback_on_demand(c.connection_strategy)
            and original[0] and original == parts(state.upstream_endpoint)
            and original == parts(c._normalized_remembered_collector_server_endpoint())
            and parts(state.proxy_endpoint) == parts(learning_target_endpoint(c))
            and state.last_restore_error != _AWAITING_READBACK)


async def _inspect(c, state, registry, cert, sid, port):
    def current():
        return (not c._shutdown_complete and _matches(c, state) and _idle(c)
                and registry.reverify_permanent_owned_session(cert))

    channel = ObservedSessionRestartChannel(
        host=c._runtime.listener_bind_host or "0.0.0.0", port=port,
        collector_pn=state.collector_pn, session_id=sid,
        session_id_provider=lambda: sid if current() else "",
        handle_provider=lambda: registry.session_handle_for_owned_session(state.entry_id, sid),
    )
    try:
        async with c._async_cloud_tool_preparation():
            if await async_discard_candidate(c) is not state or not current():
                return
            token = _adopt(state)
            if token is None:
                return
            live = await channel.async_read_endpoint_state()
            parts = c._endpoint_effective_parts
            observed = parts(live.current_endpoint)
            if (not observed[0] or live.reboot_required != "0"
                    or await async_discard_candidate(c) is not state or not current()
                    or not ops.COLLECTOR_ENDPOINT_OPERATION_AUTHORITY.owns(token)):
                return
            if observed == parts(state.original_endpoint):
                await _finish(c, state, token, "endpoint_verified")
                return
            if observed != parts(state.proxy_endpoint) or not _may_return(c, state):
                return

            # Persist a one-shot fence BEFORE sending anything. Even a lost ACK
            # or restart permits only readback, never a second automatic write.
            now = shadow_learning_session_timestamp()
            pending = replace(state, status="restore_failed", updated_at=now,
                              last_restore_attempt_at=now, last_restore_error=_AWAITING_READBACK,
                              restore_attempt_count=state.restore_attempt_count + 1)
            try:
                await async_run_owned_worker(
                    save_shadow_learning_session_state, config_dir=Path(c.hass.config.config_dir),
                    state=pending, entry_id=state.entry_id, expected_state=state,
                )
            except BaseException:
                c._shadow_learning_session_state_loaded = False
                c._deferred_learning_return = None
                raise
            c._cached_shadow_learning_session_state = c._deferred_learning_return = pending
            if (await async_discard_candidate(c) is pending and current() and _may_return(c, state)
                    and ops.COLLECTOR_ENDPOINT_OPERATION_AUTHORITY.owns(token)):
                # The adapter reads again just before writing. Refuse a
                # different value even if the same socket is still connected.
                await channel.async_write_endpoint(
                    state.original_endpoint, apply_changes=True, expected_previous=live.current_endpoint,
                )
    except Exception as exc:
        _LOGGER.info("Shadow-learning return still pending for entry %s: %s",
                     state.entry_id, type(exc).__name__)
    finally:
        await channel.async_close()
