"""Cold learning returns on the real HA entry lifecycle, with simulated collector I/O."""

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from custom_components.eybond_local.connection import collector_endpoint_operation as ops
from custom_components.eybond_local import passive_discovery
from custom_components.eybond_local.models import RuntimeSnapshot
from custom_components.eybond_local.runtime.coordinator import learning_return as recovery
from custom_components.eybond_local.runtime.coordinator.learning_route import learning_listener_port
from custom_components.eybond_local.support.shadow_learning.session import (
    build_shadow_learning_session_state,
    inspect_shadow_learning_recovery,
    load_shadow_learning_session_state,
    save_shadow_learning_session_state,
)
from synthetic import SYNTHETIC_SERVER_IP
from test_ha_config_flow import collector_entry

ORIGINAL = "cloud.invalid,18899,TCP"
LOCAL = f"{SYNTHETIC_SERVER_IP},8899,TCP"
OTHER = "other.invalid,18899,TCP"


async def seed(hass, entry, monkeypatch, *, status="restore_failed", strategy="callback_on_demand"):
    authority = ops.CollectorEndpointOperationAuthority()
    monkeypatch.setattr(ops, "COLLECTOR_ENDPOINT_OPERATION_AUTHORITY", authority)
    hass.config_entries.async_update_entry(entry, data={
        **entry.data, "control_mode": "auto", "connection_strategy": strategy,
    }, options={**entry.options, "collector_original_server_endpoint": ORIGINAL})
    state = build_shadow_learning_session_state(
        entry_id=entry.entry_id, route_owner_id=f"shadow_learning:{entry.entry_id}:test",
        collector_pn=entry.data["collector_pn"], trace_path="",
        original_endpoint=ORIGINAL, proxy_endpoint=LOCAL,
        upstream_endpoint=ORIGINAL, restore_required=True,
        started_at="2026-10-15T12:00:00Z", updated_at="2026-10-15T12:01:00Z",
        status=status, restore_attempt_count=26, last_restore_error="collector_not_connected",
        protection_version=1, cloud_commands_possible=False, cloud_source="smartess",
    )
    await save(hass, state)
    return state, authority


async def save(hass, state):
    await hass.async_add_executor_job(lambda: save_shadow_learning_session_state(
        config_dir=Path(hass.config.config_dir), state=state, entry_id=state.entry_id,
    ))


async def load(hass, state):
    return await hass.async_add_executor_job(lambda: load_shadow_learning_session_state(
        Path(hass.config.config_dir), entry_id=state.entry_id,
    ))


@pytest.mark.parametrize("status,strategy", [
    ("restore_failed", "callback_on_demand"), ("restoring", "callback_on_demand"),
    ("restore_failed", "inbound"),
])
async def test_offline_return_never_takes_bus_on_setup_poll_reload_or_unload(
    hass, collector_entry, fake_runtime, monkeypatch, status, strategy,
):
    from custom_components.eybond_local.runtime.coordinator.cloud_tools import CoordinatorCloudToolsMixin

    state, authority = await seed(hass, collector_entry, monkeypatch, status=status, strategy=strategy)
    restore = AsyncMock(side_effect=AssertionError("no active retry"))
    monkeypatch.setattr(CoordinatorCloudToolsMixin, "_async_restore_proxy_capture_endpoint", restore)
    entry = state.entry_id
    assert await hass.config_entries.async_setup(entry)
    await hass.async_block_till_done()
    c = collector_entry.runtime_data
    assert await c.async_shadow_learning_start_blocker() == "shadow_learning_restore_pending"
    assert await c._async_shadow_learning_owns_endpoint()
    await c._async_reconcile_shadow_learning_session(RuntimeSnapshot())
    assert not getattr(c, "_cloud_tool_preparation_task", None)
    assert await hass.config_entries.async_reload(entry)
    await hass.async_block_till_done()
    assert await hass.config_entries.async_unload(entry)
    restore.assert_not_awaited()
    assert await load(hass, state) == state
    assert authority.active_operation(entry) == ops.OPERATION_SHADOW_LEARNING


def live_session(c, state, monkeypatch, endpoint):
    registry = Mock()
    registry.pin_owner_claim_to_current_observed_session.return_value = "first"
    registry.certify_permanent_owned_session.return_value = SimpleNamespace(collector_pn=state.collector_pn)
    registry.session_handle_for_owned_session.return_value = SimpleNamespace(listener_port=learning_listener_port(c))
    registry.reverify_permanent_owned_session.return_value = True
    channel = AsyncMock()
    channel.async_read_endpoint_state.return_value = SimpleNamespace(current_endpoint=endpoint, reboot_required="0")
    monkeypatch.setattr(recovery, "ObservedSessionRestartChannel", lambda **kwargs: channel)
    return registry, channel


async def poll(c, registry):
    # Keep real HA setup, unload and reload independent of the simulated wire.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(passive_discovery, "get_callback_session_registry", lambda hass: registry)
        await c._async_reconcile_shadow_learning_session(RuntimeSnapshot(connected=True))
        await c.hass.async_block_till_done(wait_background_tasks=True)


@pytest.mark.parametrize("scenario", [
    "original", "temporary", "different", "foreign", "lost", "hold", "other_config",
    "record_changed", "apply_pending", "inbound",
])
async def test_connected_return_is_pinned_read_first_and_never_replays(
    hass, collector_entry, fake_runtime, monkeypatch, scenario,
):
    strategy = "inbound" if scenario == "inbound" else "callback_on_demand"
    state, authority = await seed(hass, collector_entry, monkeypatch, strategy=strategy)
    assert await hass.config_entries.async_setup(state.entry_id)
    await hass.async_block_till_done()
    c = collector_entry.runtime_data
    endpoint = {"original": ORIGINAL, "different": OTHER}.get(scenario, LOCAL)
    registry, channel = live_session(c, state, monkeypatch, endpoint)
    if scenario == "foreign":
        registry.certify_permanent_owned_session.return_value = None
    if scenario == "lost":
        registry.reverify_permanent_owned_session.side_effect = [True, False]
    if scenario == "hold":
        monkeypatch.setattr(c, "_async_cloud_learning_hold_reason", AsyncMock(return_value="cloud_learning_hold_pending"))
    if scenario == "other_config":
        c._remembered_collector_server_endpoint = OTHER
    if scenario == "record_changed":
        await save(hass, replace(state, restore_attempt_count=27))
    if scenario == "apply_pending":
        channel.async_read_endpoint_state.return_value.reboot_required = "1"
    if scenario == "temporary":
        assert recovery._may_return(c, state), (
            c.collector_actions_enabled, c.connection_strategy, c._normalized_remembered_collector_server_endpoint(),
            recovery.learning_target_endpoint(c), c._endpoint_effective_parts(LOCAL),
        )
        channel.async_write_endpoint.side_effect = TimeoutError()
    await poll(c, registry)
    await poll(c, registry)
    if scenario == "temporary":
        channel.async_write_endpoint.assert_awaited_once_with(ORIGINAL, apply_changes=True, expected_previous=LOCAL)
        assert (await load(hass, state)).restore_attempt_count == 27
        channel.async_read_endpoint_state.assert_awaited_once()
        assert await hass.config_entries.async_reload(state.entry_id)
        await hass.async_block_till_done()
        c = collector_entry.runtime_data
        registry.pin_owner_claim_to_current_observed_session.return_value = "second"
        await poll(c, registry)
        channel.async_write_endpoint.assert_awaited_once()
        registry.pin_owner_claim_to_current_observed_session.return_value = "third"
        channel.async_read_endpoint_state.return_value.current_endpoint = ORIGINAL
        await poll(c, registry)
    else:
        channel.async_write_endpoint.assert_not_awaited()
    if scenario in {"foreign", "hold"}:
        channel.async_read_endpoint_state.assert_not_awaited()
    if scenario in {"temporary", "original"}:
        assert not c.shadow_learning_restore_pending
        assert await load(hass, state) is None
        assert not authority.active_operation(state.entry_id)
    else:
        assert await load(hass, state) is not None
        assert authority.active_operation(state.entry_id)
    if scenario == "hold":
        monkeypatch.setattr(c, "_async_cloud_learning_hold_reason", AsyncMock(return_value=""))
    assert await hass.config_entries.async_unload(state.entry_id)


async def test_queued_inspection_does_not_touch_a_new_study(
    hass, collector_entry, fake_runtime, monkeypatch,
):
    state, authority = await seed(hass, collector_entry, monkeypatch)
    assert await hass.config_entries.async_setup(state.entry_id)
    await hass.async_block_till_done()
    c = collector_entry.runtime_data
    registry, channel = live_session(c, state, monkeypatch, LOCAL)
    async with c._runtime_operation_lock:
        with monkeypatch.context() as patch:
            patch.setattr(passive_discovery, "get_callback_session_registry", lambda hass: registry)
            await c._async_reconcile_shadow_learning_session(RuntimeSnapshot(connected=True))
        assert c._learning_return_session == (state.route_owner_id, "first")
        c._cached_shadow_learning_session_state = replace(state, status="ready")
    await hass.async_block_till_done(wait_background_tasks=True)
    assert c._cached_shadow_learning_session_state.status == "ready"
    assert authority.active_operation(state.entry_id)
    channel.async_read_endpoint_state.assert_not_awaited()
    channel.async_write_endpoint.assert_not_awaited()
    c._cached_shadow_learning_session_state = state
    assert await hass.config_entries.async_unload(state.entry_id)


async def test_discard_needs_fresh_confirmation_and_never_contacts_collector(
    hass, collector_entry, fake_runtime, monkeypatch,
):
    state, authority = await seed(hass, collector_entry, monkeypatch)
    assert await hass.config_entries.async_setup(state.entry_id)
    await hass.async_block_till_done()
    c = collector_entry.runtime_data
    stop = AsyncMock()
    monkeypatch.setattr(c, "async_stop_shadow_learning", stop)
    first = await hass.config_entries.options.async_init(state.entry_id)
    flow = hass.config_entries.options._progress[first["flow_id"]]
    step = flow.async_step_shadow_learning_result
    try:
        assert (await step({"result_action": "confirm_discard"}))["errors"]
        result = await step({"result_action": "discard_restore"})
        actions = result["data_schema"].schema["result_action"].config["options"]
        assert [action["value"] for action in actions] == ["done", "confirm_discard"]
        assert await load(hass, state) == state
        changed = replace(state, restore_attempt_count=27)
        await save(hass, changed)
        assert (await step({"result_action": "confirm_discard"}))["errors"]
        assert await load(hass, state) == changed
        assert authority.active_operation(state.entry_id)
        await step({"result_action": "discard_restore"})
        await step({"result_action": "confirm_discard"})
        assert await load(hass, state) is None
        assert not c.shadow_learning_restore_pending
        assert not authority.active_operation(state.entry_id)
        report = await hass.async_add_executor_job(lambda: inspect_shadow_learning_recovery(
            Path(hass.config.config_dir), entry_id=state.entry_id, collector_pn=state.collector_pn,
        ))
        assert "explicit_discard" in report.values()
        stop.assert_not_awaited()
    finally:
        hass.config_entries.options.async_abort(first["flow_id"])
        await hass.config_entries.async_unload(state.entry_id)
