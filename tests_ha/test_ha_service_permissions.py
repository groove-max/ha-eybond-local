"""Service permissions and the entry write policy are independent gates."""

import pytest
from homeassistant.core import Context
from homeassistant.exceptions import Unauthorized

from custom_components.eybond_local.const import DOMAIN, SERVICE_RUN_DIAGNOSTIC_COMMANDS
from test_ha_config_flow import collector_entry


async def test_non_admin_cannot_use_any_integration_service(hass, collector_entry, fake_runtime):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    user = await hass.auth.async_create_system_user("Unprivileged")
    assert not user.is_admin
    entry = {"entry_id": collector_entry.entry_id}
    restart = {**entry, "confirm_restart": True}
    redirect = {**entry, "confirm_redirect": True}
    calls = {
        "create_local_profile_draft": {"source_profile": "test"},
        "create_local_schema_draft": {"source_schema": "test"},
        "reload_local_metadata": {},
        "bind_collector_to_home_assistant": redirect,
        "apply_collector_changes": restart,
        "reboot_collector": restart,
        "rollback_collector_server_endpoint": redirect,
        "start_proxy_capture": redirect,
        "stop_proxy_capture": entry,
        "set_collector_server_endpoint": {**redirect, "server_host": "example.org", "server_port": 8899},
        SERVICE_RUN_DIAGNOSTIC_COMMANDS: {**entry, "commands": "read 354"},
    }
    assert set(calls) == set(hass.services.async_services()[DOMAIN])
    for name, data in calls.items():
        with pytest.raises(Unauthorized):
            await hass.services.async_call(
                DOMAIN, name, data, context=Context(user_id=user.id),
                blocking=True, return_response=True,
            )


async def test_read_only_rejects_writes_from_trusted_calls(hass, collector_entry, fake_runtime):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    assert collector_entry.runtime_data.control_mode == "read_only"
    for commands in (
        "driver modbus\nwire raw_modbus\ndevice_addr 1\nwrite_single 354 2",
        "driver raw\nwire fc4\ndevcode 1\ncollector_addr 255\ndevice_addr 1\npayload_hex 51 0D",
    ):
        response = await hass.services.async_call(
            DOMAIN, SERVICE_RUN_DIAGNOSTIC_COMMANDS,
            {"entry_id": collector_entry.entry_id, "commands": commands, "confirm_write": True},
            blocking=True, return_response=True,
        )
        assert not response["success"]
        assert "Read only" in response["output"]
