"""A second poll must not see a hole in the shared profile/schema cache."""

import asyncio
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest

from custom_components.eybond_local import services
from custom_components.eybond_local.metadata import local_metadata as local
from custom_components.eybond_local.metadata import profile_loader as profiles
from custom_components.eybond_local.metadata import register_schema_loader as schemas
from custom_components.eybond_local.metadata.effective_metadata import resolve_effective_metadata_selection
from custom_components.eybond_local.metadata.effective_metadata_snapshot import EffectiveMetadataSnapshot
from custom_components.eybond_local.runtime.coordinator.support import CoordinatorSupportMixin


PROFILE = "modbus_catalog/fgi_5ku.json"
SCHEMA = "fgi_5ku/base.json"


def _poll(profile, schema):
    snapshot = EffectiveMetadataSnapshot(
        effective_owner_key="modbus_catalog", profile_name=profile,
        register_schema_name=schema, confidence="confirmed",
    )
    inverter = SimpleNamespace(
        driver_key=snapshot.effective_owner_key, profile_name=profile, register_schema_name=schema,
    )
    selection = resolve_effective_metadata_selection(inverter=inverter, persisted_snapshot=snapshot)
    assert selection.profile_metadata and selection.register_schema_metadata
    return selection.profile_metadata.title


@pytest.mark.parametrize("operation", ["entry", "service", "activate", "rollback"])
async def test_peer_poll_during_metadata_reload(hass, tmp_path, monkeypatch, operation):
    old_profiles = profiles._EXTERNAL_PROFILE_ROOTS
    old_schemas = schemas._EXTERNAL_REGISTER_SCHEMA_ROOTS

    def seed():
        local.create_local_profile_draft(
            config_dir=tmp_path, source_profile_name=PROFILE, output_profile_name="peer.json",
        )
        local.create_local_schema_draft(
            config_dir=tmp_path, source_schema_name=SCHEMA, output_schema_name="peer.json",
        )
        profiles.set_external_profile_roots([local.local_profiles_root(tmp_path)])
        schemas.set_external_register_schema_roots([local.local_register_schemas_root(tmp_path)])
        _poll(PROFILE, SCHEMA)
        _poll("peer.json", "peer.json")
        # The explicit reload must pick up new overrides, not merely keep old hits.
        local.create_local_profile_draft(config_dir=tmp_path, source_profile_name=PROFILE)

    def restore():
        profiles.set_external_profile_roots(old_profiles)
        schemas.set_external_register_schema_roots(old_schemas)

    def poll_peers():
        assert "Local Draft" in _poll("peer.json", "peer.json")
        return _poll(PROFILE, SCHEMA)

    reloads = []

    async def reload(entry_id):
        # At HA's first yield after invalidation other entries can still be polling.
        reloads.append((entry_id, poll_peers()))
        return True

    entry = SimpleNamespace(entry_id="target", data={}, options={})
    runtime = SimpleNamespace(
        config=SimpleNamespace(config_dir=str(tmp_path)),
        async_add_executor_job=hass.async_add_executor_job,
        config_entries=SimpleNamespace(async_reload=reload, async_entries=lambda domain: [entry]),
    )
    c = SimpleNamespace(
        hass=runtime, config_entry=entry, effective_profile_name=PROFILE,
        effective_register_schema_name=SCHEMA, effective_owner_key="modbus_catalog",
        data=SimpleNamespace(collector=None), identified_inverter=None,
        _publish_tooling_values=lambda **values: None, _write_exposure_context=lambda: {},
        _async_update_entry_without_reload=lambda **values: None,
        effective_profile_metadata=SimpleNamespace(source_scope="external"),
        effective_register_schema_metadata=None,
    )
    thread = threading.get_ident()
    loop_reads = []
    read = Path.read_text

    def tracked(path, *args, **kwargs):
        if threading.get_ident() == thread and path.suffix == ".json":
            loop_reads.append(path.name)
        return read(path, *args, **kwargs)

    try:
        await hass.async_add_executor_job(seed)
        monkeypatch.setattr(Path, "read_text", tracked)
        assert "Local Draft" not in poll_peers()
        if operation == "entry":
            await CoordinatorSupportMixin.async_reload_local_metadata(c)
        elif operation == "service":
            await services._async_handle_reload_local_metadata(runtime, None)
        elif operation == "activate":
            await CoordinatorSupportMixin.async_activate_device_scoped_overlay(
                c, profile_name="peer.json", register_schema_name="peer.json",
            )
        else:
            assert len(await CoordinatorSupportMixin.async_rollback_local_metadata(c)) == 1
        assert reloads == [("target", poll_peers())]
        assert ("Local Draft" in reloads[0][1]) == (operation != "rollback")
        assert not loop_reads
    finally:
        await hass.async_add_executor_job(restore)


async def test_refresh_does_not_lose_a_late_peer_or_publish_failed_work(hass, monkeypatch):
    from custom_components.eybond_local.metadata.reload_cache import async_refresh_metadata_caches

    loop = asyncio.get_running_loop()
    started = asyncio.Event()
    release = threading.Event()
    schemas.clear_register_schema_loader_cache()
    old = await hass.async_add_executor_job(profiles.load_driver_profile, PROFILE)

    def paused():
        loop.call_soon_threadsafe(started.set)
        assert release.wait(10)
        return profiles.load_driver_profile(PROFILE)

    pending = asyncio.create_task(async_refresh_metadata_caches(hass, prepare=paused))
    try:
        await asyncio.wait_for(started.wait(), 5)
        assert profiles.load_driver_profile(PROFILE) is old
        # First use on a different entry while the worker is paused.
        await hass.async_add_executor_job(schemas.load_register_schema, SCHEMA)
        assert profiles.load_driver_profile(PROFILE) is old
    finally:
        release.set()
    await pending
    current = profiles.load_driver_profile(PROFILE)
    assert current is not old

    def reject(staged):
        assert staged is not current
        raise ValueError("reject_candidate")

    with pytest.raises(ValueError, match="reject_candidate"):
        await async_refresh_metadata_caches(hass, prepare=paused, validate=reject)
    assert profiles.load_driver_profile(PROFILE) is current

    def fail(*args):
        raise AssertionError("peer was evicted by a concurrent refresh")

    monkeypatch.setattr(schemas, "_resolve_schema_path", fail)
    assert schemas.load_register_schema(SCHEMA).source_name == SCHEMA
