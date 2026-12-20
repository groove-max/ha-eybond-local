"""Real HA config-entry updates must not reload an enriched PN on heartbeat."""

from unittest.mock import AsyncMock, patch

import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant
from pytest_homeassistant_custom_component.common import MockConfigEntry

import custom_components.eybond_local as integration
from custom_components.eybond_local import _async_update_listener
from custom_components.eybond_local.const import DOMAIN
from custom_components.eybond_local.passive_discovery import PassiveCallbackDiscovery
from test_ha_setup_unload import _collector_entry


@pytest.mark.parametrize("initial_protocol", ["", "eybond_framed"])
async def test_heartbeat_prefix_retains_identity_and_only_backfills_once(
    hass: HomeAssistant, initial_protocol: str,
) -> None:
    full_pn = "V001107SYN82291016"
    entry = MockConfigEntry(
        domain=DOMAIN,
        state=ConfigEntryState.LOADED,
        unique_id=f"collector:{full_pn}",
        title=f"Collector PN {full_pn}",
        data={"collector_pn": full_pn, "connection_mode": "callback_listener",
              "tcp_port": 18899, "collector_session_protocol": initial_protocol},
    )
    entry.add_to_hass(hass)
    remove_listener = entry.add_update_listener(_async_update_listener)
    discovery = PassiveCallbackDiscovery(hass)
    try:
        with patch.object(hass.config_entries, "async_reload", new_callable=AsyncMock) as reload:
            for pn, source in (
                ("V001107SYN8229", "framed_heartbeat"),
                ("V001107SYN8229", "framed_heartbeat"),
                (full_pn, "fc2_parameter_2"),
            ):
                discovery._maybe_upgrade_existing_entry_from_session(entry, port=18899, session={
                    "collector_pn": pn, "peer_ip": "192.0.2.8",
                    "collector_identity_source": source,
                    "protocol_shape": "eybond_framed", "state": "routed_framed",
                })
                await hass.async_block_till_done()
                assert entry.data["collector_pn"] == full_pn
                assert entry.unique_id == f"collector:{full_pn}"
                assert entry.title == f"Collector PN {full_pn}"
                assert entry.data["collector_session_protocol"] == "eybond_framed"
                # A real protocol migration is still allowed; a PN prefix alone
                # is not a configuration change and must not trigger a reload.
                assert reload.await_count == (0 if initial_protocol else 1)
    finally:
        remove_listener()
        entry.mock_state(hass, ConfigEntryState.NOT_LOADED)


async def test_passive_update_during_unload_does_not_reopen_collector(
    hass: HomeAssistant, fake_runtime, monkeypatch,
) -> None:
    """An update during unload must not queue a second setup behind HA's lock."""
    entry = _collector_entry(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    discovery = PassiveCallbackDiscovery(hass)
    unload = integration.async_unload_entry
    observed = False

    async def unload_with_observation(hass, target):
        nonlocal observed
        if target is entry and not observed:
            observed = True
            assert entry.state is ConfigEntryState.UNLOAD_IN_PROGRESS
            discovery._maybe_upgrade_existing_entry_from_session(entry, port=8899, session={
                "collector_pn": entry.data["collector_pn"],
                "protocol_shape": "eybond_framed", "state": "routed_framed",
            })
        return await unload(hass, target)

    monkeypatch.setattr(integration, "async_unload_entry", unload_with_observation)
    try:
        assert await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()
        assert observed
        assert entry.data["collector_session_protocol"] == "eybond_framed"
        assert entry.state is ConfigEntryState.NOT_LOADED
        assert len(fake_runtime) == 1
        assert fake_runtime[0].stopped == 1
        # A queued listener can also start after HA removed runtime_data.
        await _async_update_listener(hass, entry)
        assert entry.state is ConfigEntryState.NOT_LOADED
        assert len(fake_runtime) == 1
    finally:
        if entry.state is ConfigEntryState.LOADED:
            await hass.config_entries.async_unload(entry.entry_id)
