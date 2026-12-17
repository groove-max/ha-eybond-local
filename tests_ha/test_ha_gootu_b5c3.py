"""Manual B5C3: synthetic Modbus words through HA setup and reload, no writes."""

import asyncio

from homeassistant.config_entries import ConfigEntryState
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.eybond_local.const import DOMAIN
from custom_components.eybond_local.drivers.modbus_catalog import ModbusCatalogDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.metadata.explicit_selection import explicit_catalog_entry
from custom_components.eybond_local.models import CollectorInfo, RuntimeSnapshot
from synthetic import SYNTHETIC_COLLECTOR_IP, SYNTHETIC_COLLECTOR_PN, SYNTHETIC_SERVER_IP


async def test_b5c3_manual_readings_and_reload_remain_read_only_in_full(hass, fake_runtime, monkeypatch):
    from conftest import FakeRuntimeManager

    driver = ModbusCatalogDriver()
    target = driver.probe_targets[0]
    transport = FixtureTransport(
        registers={
            56: 0, 57: 0, 80: 2312, 81: 0, 82: 5003, 128: 524,
            150: 2210, 151: 350, 152: 774, 545: 0, 546: 1523,
        },
        command_responses=None, probe_target=target,
    )
    with explicit_catalog_entry("gootu_b5c3"):
        inverter = await driver.async_probe(transport, target)
    assert inverter is not None

    async def refresh(self, *, poll_interval=None):
        read = await driver.async_read_values(transport, inverter)
        return RuntimeSnapshot(
            connected=True, inverter=inverter, values=dict(read.values),
            collector=CollectorInfo(remote_ip=SYNTHETIC_COLLECTOR_IP, collector_pn=SYNTHETIC_COLLECTOR_PN),
        )

    # A persisted manual choice can create the entity skeleton, but must
    # not let the runtime start polling an unverified register map.
    seeded = []
    monkeypatch.setattr(
        FakeRuntimeManager, "set_initial_inverter_binding",
        lambda self, driver, device: seeded.append(device.variant_key), raising=False,
    )
    monkeypatch.setattr(FakeRuntimeManager, "async_refresh", refresh)
    entry = MockConfigEntry(
        domain=DOMAIN, version=5, title=inverter.model_name,
        unique_id=f"collector:{SYNTHETIC_COLLECTOR_PN}",
        data={
            "connection_type": "eybond", "connection_mode": "known_ip",
            "server_ip": SYNTHETIC_SERVER_IP, "collector_ip": SYNTHETIC_COLLECTOR_IP,
            "collector_pn": SYNTHETIC_COLLECTOR_PN, "tcp_port": 8899, "udp_port": 58899,
            "driver_hint": driver.key, "control_mode": "full",
            "connection_strategy": "callback_on_demand", "endpoint_control_policy": "external",
        },
        options={"device_catalog_entry_key": "gootu_b5c3", "driver_hint": driver.key},
    )
    entry.add_to_hass(hass)
    registry = er.async_get(hass)
    expected = {
        "grid_voltage": 231.2, "grid_frequency": 50.03, "battery_voltage": 52.4,
        "pv1_input_voltage": 221, "pv1_input_current": 3.5, "pv1_input_power": 774,
        "load_energy_today": 15.23,
    }
    initial = {}
    for runtimes, setup in ((2, hass.config_entries.async_setup), (3, hass.config_entries.async_reload)):
        assert await setup(entry.entry_id)
        # The first confirmed surface schedules a one-shot reload via a timer.
        # async_block_till_done() alone can return before that task exists.
        async with asyncio.timeout(5):
            while len(fake_runtime) < runtimes:
                await asyncio.sleep(0)
        await hass.async_block_till_done()
        assert entry.state is ConfigEntryState.LOADED
        assert len(fake_runtime) == runtimes
        assert not seeded
        ids = {
            key: registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_{key}")
            for key in expected
        }
        for key, value in expected.items():
            assert ids[key], key
            assert float(hass.states.get(ids[key]).state) == value, key
        if initial:
            assert ids == initial
        initial = ids
        device_id = registry.async_get(ids["grid_voltage"]).device_id
        assert device_id is not None
        assert not [
            e for e in er.async_entries_for_config_entry(registry, entry.entry_id)
            if e.device_id == device_id and e.domain in {"number", "select", "switch", "time", "text"}
        ]
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()
