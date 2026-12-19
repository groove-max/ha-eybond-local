"""Manual B5C3: HA setup, reload and select/switch services on a synthetic bus."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.eybond_local.const import DOMAIN
from custom_components.eybond_local.drivers.modbus_catalog import ModbusCatalogDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.metadata.explicit_selection import explicit_catalog_entry
from custom_components.eybond_local.models import CollectorInfo, RuntimeSnapshot
from custom_components.eybond_local.payload.modbus import ModbusError
from custom_components.eybond_local.runtime.hub.management import HubManagementMixin
from synthetic import SYNTHETIC_COLLECTOR_IP, SYNTHETIC_COLLECTOR_PN, SYNTHETIC_SERVER_IP


@pytest.mark.parametrize("mode", ["read_only", "auto", "full"])
async def test_b5c3_manual_readings_and_control_access(hass, fake_runtime, monkeypatch, mode):
    from conftest import FakeRuntimeManager

    driver = ModbusCatalogDriver()
    target = driver.probe_targets[0]
    transport = FixtureTransport(
        registers={
            0x4102: 1, 0x4103: 2, 0x4104: 0,
            0x4120: 10, 0x4121: 60, 0x4122: 20, 0x412A: 0, 0x4130: 1, 0x414B: 60,
            65: 1, 136: 523, 137: 0xFFFE, 138: 74, 139: 220, 140: 556, 141: 1000, 142: 742,
            56: 0, 57: 0, 80: 2312, 81: 222, 82: 5003, 128: 524,
            88: 2301, 89: 420, 90: 4999, 91: 901, 92: 966, 93: 145,
            129: 0xFFF0, 132: 753, 133: 0xFFAC,
            150: 2015, 151: 200, 152: 801, 545: 0, 546: 1523,
            439: 0, 440: 72, 445: 1, 446: 200, 447: 0, 448: 502,
            453: 1, 454: 900, 551: 1, 552: 1001, 615: 0, 616: 815, 621: 2, 622: 57,
        },
        command_responses=None, probe_target=target,
    )
    with explicit_catalog_entry("gootu_b5c3"):
        inverter = await driver.async_probe(transport, target)
    assert inverter is not None

    session_states = {}

    async def refresh(self, *, poll_interval=None):
        read = await driver.async_read_values(transport, inverter, runtime_state=session_states.setdefault(self, {}))
        return RuntimeSnapshot(
            connected=True, inverter=inverter, values=dict(read.values),
            collector=CollectorInfo(remote_ip=SYNTHETIC_COLLECTOR_IP, collector_pn=SYNTHETIC_COLLECTOR_PN),
        )

    async def write(self, capability_key, value):
        hub = HubManagementMixin()
        hub._driver, hub._inverter = driver, inverter
        hub._runtime_read_state, hub._write_blockers = session_states[self], {}
        hub._link_manager = SimpleNamespace(transport=transport)
        hub._async_ensure_connected = AsyncMock()
        hub.async_refresh = lambda: refresh(self)
        return await hub.async_write_capability(capability_key, value)

    monkeypatch.setattr(FakeRuntimeManager, "async_write_capability", write)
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
            "driver_hint": driver.key, "control_mode": mode,
            "connection_strategy": "callback_on_demand", "endpoint_control_policy": "external",
        },
        options={"device_catalog_entry_key": "gootu_b5c3", "driver_hint": driver.key},
    )
    entry.add_to_hass(hass)
    registry = er.async_get(hass)
    expected = {
        "grid_voltage": 231.2, "grid_current": 2.22, "grid_frequency": 50.03, "battery_voltage": 52.4,
        "output_voltage": 230.1, "output_current": 4.2, "output_frequency": 49.99,
        "output_power": 901, "output_apparent_power": 966, "output_load_percent": 14.5,
        "pv1_input_voltage": 201.5, "pv1_input_current": 2, "pv1_input_power": 403,
        "load_energy_today": 15.23, "load_energy_total": 665.37,
        "grid_feed_day": 0.72, "grid_feed_total": 657.36,
        "grid_import_day": 5.02, "grid_import_total": 664.36,
        "pv_energy_today": 8.15, "pv_energy_total": 1311.29,
    }
    optional = {
        "pv1_input_power_raw": 801, "bms_voltage": 52.3, "bms_current": -0.2, "bms_soc": 74,
        "bms_temperature": 22, "bms_cv_voltage": 55.6, "bms_rated_capacity": 100,
        "bms_remaining_capacity": 74.2,
    }
    rotation = 15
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
        # As in production, each new runtime starts with only the first slow
        # page. The remaining counters must appear without another reload.
        assert "pv_energy_total" not in entry.runtime_data.data.values
        assert "bms_soc" not in entry.runtime_data.data.values
        for _ in range(rotation - 1):
            await entry.runtime_data.async_refresh()
        await hass.async_block_till_done()
        assert len(fake_runtime) == runtimes
        ids = {
            key: registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_{key}")
            for key in expected
        }
        for key, value in expected.items():
            assert ids[key], key
            assert float(hass.states.get(ids[key]).state) == value, key
        for key in ("battery_current_signed", "battery_power_signed", "battery_soc_raw",
                    "bms_connection_status", *optional):
            ids[key] = registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_{key}")
            entity = registry.async_get(ids[key])
            assert entity.entity_category.value == "diagnostic"
            if not initial or key.startswith("battery_"):
                assert entity.disabled_by is er.RegistryEntryDisabler.INTEGRATION
            if not initial and not key.startswith("battery_"):
                registry.async_update_entity(ids[key], disabled_by=None)
        for key in ("battery_soc", "battery_current", "battery_power"):
            assert registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_{key}") is None
        if initial:
            assert ids == initial
            assert hass.states.get(ids["bms_connection_status"]).state == "Normal"
            for key, value in optional.items():
                assert float(hass.states.get(ids[key]).state) == value, key
            transport._registers[65] = 2
            for _ in range(rotation - 1):
                await entry.runtime_data.async_refresh()
            assert hass.states.get(ids["bms_connection_status"]).state == "Serial lock"
            assert hass.states.get(ids["bms_soc"]).state == "unavailable"
            assert float(hass.states.get(ids["pv1_input_power"]).state) == 403
        device_id = registry.async_get(ids["grid_voltage"]).device_id
        assert device_id is not None
        controls = {
            e.unique_id: e for e in er.async_entries_for_config_entry(registry, entry.entry_id)
            if e.device_id == device_id and e.domain in {"number", "select", "switch", "time", "text"}
        }
        if mode != "full":
            assert not controls
        else:
            selects = {
                f"{entry.entry_id}_select_b5c3_output_priority": ("PGB", "PBG", 0x4102, 2),
                f"{entry.entry_id}_select_b5c3_charging_priority": ("PNG", "OPV", 0x4104, 1),
                f"{entry.entry_id}_select_b5c3_low_shutdown_soc": ("10%", "15%", 0x4120, 15),
                f"{entry.entry_id}_select_b5c3_transfer_to_grid_soc": ("20%", "25%", 0x4122, 25),
                f"{entry.entry_id}_select_b5c3_secondary_cutoff_soc": ("60%", "Disabled", 0x414B, 0xFFF1),
            }
            switches = {
                f"{entry.entry_id}_switch_b5c3_power_saving": ("off", "on", 0x412A, 1),
                f"{entry.entry_id}_switch_b5c3_buzzer_muted": ("on", "off", 0x4130, 0),
            }
            assert set(controls) == set(selects) | set(switches)
            for key, (current, option, register, code) in (selects | switches).items():
                entity = controls[key]
                assert entity.domain == ("select" if key in selects else "switch")
                if not initial:
                    assert entity.disabled_by is er.RegistryEntryDisabler.INTEGRATION
                    registry.async_update_entity(entity.entity_id, disabled_by=None)
                    continue
                assert hass.states.get(entity.entity_id).state == current
                data = {"entity_id": entity.entity_id}
                if key in selects:
                    data["option"] = option
                    await hass.services.async_call("select", "select_option", data, blocking=True)
                else:
                    await hass.services.async_call("switch", f"turn_{option}", data, blocking=True)
                await hass.async_block_till_done()
                assert transport._registers[register] == code
                assert transport._registers[0x4103] == 2
                assert transport._registers[0x4121] == 60
                assert hass.states.get(entity.entity_id).state == option
            if initial:
                for _ in range(rotation):
                    await entry.runtime_data.async_refresh()
                for key, (_, option, _, _) in (selects | switches).items():
                    assert hass.states.get(controls[key].entity_id).state == option
                output = controls[f"{entry.entry_id}_select_b5c3_output_priority"].entity_id
                for error, message in (
                    (ModbusError("exception_code:3"), "illegal_data_value"),
                    (ConnectionError("collector_disconnected"), "write_response_unconfirmed"),
                ):
                    fail = Mock(side_effect=error)
                    monkeypatch.setattr(transport, "_handle_write_multiple", fail)
                    with pytest.raises((ValueError, HomeAssistantError), match=message):
                        await hass.services.async_call(
                            "select", "select_option", {"entity_id": output, "option": "GPB"},
                            blocking=True,
                        )
                    fail.assert_called_once()
                    await hass.async_block_till_done()
                    assert hass.states.get(output).state != "GPB"
                    for _ in range(rotation):
                        await entry.runtime_data.async_refresh()
                    assert hass.states.get(output).state == "PBG"
                transport._registers.update({0x4102: 0xFFFF, 0x4130: 0x8001, 0x4120: 11, 0x414B: 0xFFFF})
                for _ in range(rotation):
                    await entry.runtime_data.async_refresh()
                assert hass.states.get(output).state == "unavailable"
                for key, (_, option, register, _) in (selects | switches).items():
                    expected_state = "unavailable" if register in (0x4102, 0x4130, 0x4120, 0x414B) else option
                    assert hass.states.get(controls[key].entity_id).state == expected_state
        initial = ids
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()
