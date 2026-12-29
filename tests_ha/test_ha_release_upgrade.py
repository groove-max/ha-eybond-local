"""Representative released-entry upgrades through actual HA lifecycle.

v0.1.53 created schema 1 entries. v0.3.0-beta.5 through RC3 used schema 5.
All used entry-id-based sensor unique IDs. These synthetic shapes
test preservation during current setup/reload, not old HA binaries, physical
devices or every possible historic entry. Learning recovery has separate tests.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.helpers import entity_registry as er
from ha_test_helpers import MockConfigEntry

from custom_components.eybond_local import _ENTRY_SCHEMA_VERSION
from custom_components.eybond_local.const import DOMAIN
from conftest import FakeRuntimeManager
from synthetic import SYNTHETIC_COLLECTOR_IP, SYNTHETIC_COLLECTOR_PN, SYNTHETIC_SERVER_IP


@pytest.mark.parametrize(
    "schema,release",
    [
        pytest.param(1, "legacy", id="v0.1.53"),
        pytest.param(5, "beta5", id="v0.3.0-beta.5"),
        pytest.param(5, "rc1", id="v0.3.0-rc.1"),
        pytest.param(5, "rc2", id="v0.3.0-rc.2"),
        pytest.param(5, "rc3", id="v0.3.0-rc.3"),
    ],
)
async def test_release_upgrade_preserves_entity_ids_options_and_user_customization(
    hass, fake_runtime, monkeypatch, schema, release,
):
    """A normal update/reload must not require replacing automation targets."""

    data = {
        "connection_type": "eybond",
        "connection_mode": "known_ip",
        "server_ip": SYNTHETIC_SERVER_IP,
        "collector_ip": SYNTHETIC_COLLECTOR_IP,
        "collector_pn": SYNTHETIC_COLLECTOR_PN,
        "collector_operation_mode": "home_assistant_only",
        "tcp_port": 8899,
        "udp_port": 58899,
        "driver_hint": "auto",
        "control_mode": "read_only",
        "detected_driver": "modbus_smg",
        "detected_model": "SMG 6200",
        "detected_serial": "92632500000001",
        "detection_confidence": "high",
    }
    options = {"poll_mode": "manual", "poll_interval": 45}
    if schema == 5:
        data.update({
            "connection_strategy": "inbound",
            "endpoint_control_policy": "external",
            "proxy_enabled": False,
        })
    if release == "rc2":
        # The manual 099E map existed before 86-byte status support.
        data.update({
            "driver_hint": "eybond_099e",
            "detected_driver": "eybond_099e",
            "detected_model": "EyeBond VPHB (experimental read-only)",
            "detected_serial": "",
        })
    if release == "rc1":
        # Same schema, different route and driver. These are persisted RC1
        # choices, not values selected by the options flow under test.
        data.update({
            "connection_strategy": "callback_on_demand",
            "collector_operation_mode": "smartess_cloud_home_assistant",
            "collector_original_server_endpoint": "cloud.invalid,18899,TCP",
            "advertised_server_ip": "192.0.2.42",
            "detected_driver": "pi30",
            "detected_model": "PI30 3000",
        })
        options["pi30_flag_command_case"] = "lower"
    unexpected_write = AsyncMock(side_effect=AssertionError("unexpected write during upgrade"))
    for method in (
        "async_write_capability", "async_apply_preset", "async_start_shadow_learning_route",
        "async_set_collector_server_endpoint", "async_rollback_collector_server_endpoint",
        "async_apply_collector_changes",
    ):
        monkeypatch.setattr(FakeRuntimeManager, method, unexpected_write)
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="Existing installation",
        unique_id=f"collector:{SYNTHETIC_COLLECTOR_PN}",
        version=schema,
        data=data,
        options=options,
    )
    entry.add_to_hass(hass)
    old_entry_id = entry.entry_id
    registry = er.async_get(hass)
    old_entities = {}
    for key in ("battery_voltage", "grid_voltage"):
        disabled = er.RegistryEntryDisabler.USER if key == "grid_voltage" else None
        entity = registry.async_get_or_create(
            "sensor", DOMAIN, f"{entry.entry_id}_{key}",
            config_entry=entry, suggested_object_id=f"my_existing_{key}",
            disabled_by=disabled,
        )
        registry.async_update_entity(entity.entity_id, name=f"My {key}")
        old_entities[key] = (entity.entity_id, disabled)

    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    def assert_preserved():
        assert entry.entry_id == old_entry_id
        assert entry.unique_id == f"collector:{SYNTHETIC_COLLECTOR_PN}"
        assert entry.version == _ENTRY_SCHEMA_VERSION
        assert entry.state is ConfigEntryState.LOADED
        assert entry.data["collector_pn"] == SYNTHETIC_COLLECTOR_PN
        assert entry.data["collector_ip"] == SYNTHETIC_COLLECTOR_IP
        assert entry.data["tcp_port"] == 8899
        assert entry.data["udp_port"] == 58899
        assert entry.data["control_mode"] == "read_only"
        assert entry.options["poll_mode"] == "manual"
        assert entry.options["poll_interval"] == 45
        if schema == 5:
            for field in ("connection_strategy", "endpoint_control_policy", "collector_operation_mode"):
                assert entry.data[field] == data[field]
        if release == "rc2":
            assert entry.data["driver_hint"] == "eybond_099e"
            assert entry.data["detected_driver"] == "eybond_099e"
            assert entry.data["detected_serial"] == ""
        if release == "rc1":
            assert entry.options["pi30_flag_command_case"] == "lower"
            assert entry.data["collector_original_server_endpoint"] == "cloud.invalid,18899,TCP"
            assert entry.data["advertised_server_ip"] == "192.0.2.42"
            assert entry.data["detected_driver"] == "pi30"
        for key, (entity_id, disabled) in old_entities.items():
            current = registry.async_get(entity_id)
            assert current is not None
            assert current.config_entry_id == old_entry_id
            assert current.unique_id == f"{old_entry_id}_{key}"
            assert current.name == f"My {key}"
            assert current.disabled_by == disabled
            matching = [e for e in er.async_entries_for_config_entry(registry, old_entry_id)
                        if e.unique_id == current.unique_id]
            assert len(matching) == 1
            assert matching[0].entity_id == entity_id

    assert_preserved()
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert_preserved()
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()
    unexpected_write.assert_not_awaited()
    assert fake_runtime
    assert all(runtime.stopped >= runtime.started for runtime in fake_runtime)


@pytest.mark.parametrize("enabled", [True, False])
async def test_return_from_balance_preview_keeps_only_configured_registry_ids(
    hass, fake_runtime, enabled,
):
    """The 0.3 runtime must not own or erase configured 0.4 calculations."""
    name = "modbus_smg/models/smg_6200.json"
    entry = MockConfigEntry(
        domain=DOMAIN, version=5, unique_id=f"collector:{SYNTHETIC_COLLECTOR_PN}",
        data={
            "connection_type": "eybond", "connection_mode": "known_ip",
            "server_ip": SYNTHETIC_SERVER_IP, "collector_ip": SYNTHETIC_COLLECTOR_IP,
            "collector_pn": SYNTHETIC_COLLECTOR_PN, "tcp_port": 8899, "udp_port": 58899,
            "driver_hint": "auto", "control_mode": "read_only",
            "connection_strategy": "callback_on_demand", "endpoint_control_policy": "external",
            "detected_driver": "modbus_smg", "detected_model": "SMG 6200",
        },
        options={
            "power_balance": {"enabled": enabled},
            "effective_metadata_snapshot": {
                "effective_owner_key": "modbus_smg", "variant_key": "default",
                "profile_name": name, "register_schema_name": name, "confidence": "high",
            },
        },
    )
    entry.add_to_hass(hass)
    registry = er.async_get(hass)
    existing = {}
    for field in ("status", "estimated_loss_w", "export_w", "export_candidate_w",
                  "unallocated_power_w", "unexplained_power_w", "obsolete"):
        item = registry.async_get_or_create(
            "sensor", DOMAIN, f"{entry.entry_id}_power_balance_{field}", config_entry=entry,
            disabled_by=er.RegistryEntryDisabler.USER if field == "export_candidate_w" else None,
        )
        existing[field] = registry.async_update_entity(item.entity_id, name=f"Local {field}")

    for start in (hass.config_entries.async_setup, hass.config_entries.async_reload):
        assert await start(entry.entry_id)
        await hass.async_block_till_done()
        assert entry.options["power_balance"]["enabled"] is enabled
        for field, old in existing.items():
            current = registry.async_get(old.entity_id)
            if not enabled or field == "obsolete":
                assert current is None
                continue
            assert current is not None
            assert (current.id, current.name, current.disabled_by) == (old.id, old.name, old.disabled_by)
            state = hass.states.get(old.entity_id)
            assert state is None or state.state == "unavailable"
    assert await hass.config_entries.async_unload(entry.entry_id)
