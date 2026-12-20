"""Issue #113: adding W-Pro readings must preserve the existing HA registry."""

import pytest
from homeassistant.helpers import entity_registry as er

from custom_components.eybond_local.const import DOMAIN
from custom_components.eybond_local.drivers.smg import SmgModbusDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.models import CollectorInfo, ProbeTarget, RuntimeSnapshot
from custom_components.eybond_local.telemetry import TypedTelemetryFrame, fold_driver_telemetry
from conftest import FakeRuntimeManager
from synthetic import SYNTHETIC_COLLECTOR_IP, SYNTHETIC_COLLECTOR_PN
from test_ha_config_flow import collector_entry


@pytest.mark.parametrize("mode", ["read_only", "auto", "full"])
async def test_w_pro_adds_readings_without_replacing_existing_entities(
    hass, collector_entry, fake_runtime, monkeypatch, mode,
):
    target = ProbeTarget(1, 255, 1)
    registers = dict.fromkeys(range(800), 0)
    registers.update(dict.fromkeys(range(186, 198), 0x4142))
    registers.update({
        171: 30723, 184: 11, 201: 2, 210: 2350, 211: 52, 213: 1061, 214: 1222, 225: 29,
        235: 14, 236: 42, 237: 202, 238: 330, 239: 866, 240: 991, 242: 6, 243: 23, 244: 2359,
        320: 2300, 321: 5000, 322: 2, 327: 230, 329: 210, 352: 223, 353: 50, 643: 4200,
    })
    device = FixtureTransport(registers=registers, command_responses=None, probe_target=target)
    driver = SmgModbusDriver()
    inverter = await driver.async_probe(device, target)
    assert inverter.variant_key == "aninerel_anl_4200t_24l_w_pro"

    async def refresh(self, *, poll_interval=None):
        result = await driver.async_read_values(device, inverter)
        return RuntimeSnapshot(
            connected=True, inverter=inverter, values=result.diagnostics,
            telemetry=fold_driver_telemetry(
                TypedTelemetryFrame.empty(), driver_key=driver.key, values=result.values, replace=True,
            ),
            collector=CollectorInfo(remote_ip=SYNTHETIC_COLLECTOR_IP, collector_pn=SYNTHETIC_COLLECTOR_PN),
        )

    monkeypatch.setattr(FakeRuntimeManager, "async_refresh", refresh)
    entry = collector_entry
    hass.config_entries.async_update_entry(entry, version=5, data={
        **entry.data, "control_mode": mode, "detected_driver": driver.key, "detected_model": inverter.model_name,
        "detected_serial": inverter.serial_number, "detection_confidence": "high",
    })
    registry = er.async_get(hass)
    total = registry.async_get_or_create(
        "sensor", DOMAIN, f"{entry.entry_id}_output_power",
        config_entry=entry, suggested_object_id="existing_house_load",
    )
    registry.async_update_entity(total.entity_id, name="My house load")

    def sensor(key):
        return registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_{key}")

    expected = {
        "output1_current": 1.4, "output2_current": 4.2, "output1_power": 202, "output2_power": 866,
        "output1_va": 330, "output2_va": 991, "output1_load_percent": 6, "output2_load_percent": 23,
        "output2_voltage": 235.9, "output_power": 1061,
    }
    assert await hass.config_entries.async_setup(entry.entry_id)
    try:
        await hass.async_block_till_done()
        ids = {key: sensor(key) for key in expected}
        assert all(ids.values()), ids
        assert ids["output_power"] == total.entity_id
        assert registry.async_get(total.entity_id).name == "My house load"
        assert {key: float(hass.states.get(value).state) for key, value in ids.items()} == expected
        assert hass.states.get(ids["output2_va"]).attributes["unit_of_measurement"] == "VA"
        # Standard readback promotion: the existing sensor is still read-only;
        # only the separate number below can write the threshold.
        assert float(hass.states.get(sensor("op1_offgrid_battery_low_voltage")).state) == 22.3
        assert registry.async_get(sensor("op2_overload_warning_percent")).disabled_by == er.RegistryEntryDisabler.INTEGRATION
        device._registers.update({236: 0, 239: 8, 240: 0, 243: 0, 244: 2392})
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
        assert {key: sensor(key) for key in expected} == ids
        assert float(hass.states.get(ids["output2_power"]).state) == 8
        assert float(hass.states.get(ids["output2_current"]).state) == 0
        switch_id = registry.async_get_entity_id("switch", DOMAIN, f"{entry.entry_id}_switch_op2_output_permission")
        cutoff_id = registry.async_get_entity_id(
            "number", DOMAIN, f"{entry.entry_id}_number_op1_offgrid_battery_low_voltage"
        )
        if mode != "full":
            assert switch_id is None
            assert cutoff_id is None
            return
        assert registry.async_get(cutoff_id).disabled_by == er.RegistryEntryDisabler.INTEGRATION
        registry.async_update_entity(cutoff_id, disabled_by=None)
        assert registry.async_get(switch_id).disabled_by == er.RegistryEntryDisabler.INTEGRATION
        registry.async_update_entity(switch_id, disabled_by=None)
        await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
        # Voltage is still 239.2 V. Only the setting determines the switch state.
        assert hass.states.get(switch_id).state == "off"
        cutoff = hass.states.get(cutoff_id)
        assert float(cutoff.state) == 22.3
        assert [cutoff.attributes[k] for k in ("min", "max", "step")] == [21.1, 22.9, 0.1]
        device._registers.update({322: 8, 329: 205, 327: 280})
        await entry.runtime_data.async_refresh()
        await hass.async_block_till_done()
        cutoff = hass.states.get(cutoff_id)
        assert [cutoff.attributes[k] for k in ("min", "max")] == [20.6, 27.0]
        for reg, invalid in ((322, 6), (322, 0), (352, 65535), (329, 0), (327, 65535), (329, 270)):
            saved = device._registers[reg]
            device._registers[reg] = invalid
            await entry.runtime_data.async_refresh()
            await hass.async_block_till_done()
            assert hass.states.get(cutoff_id).state == "unavailable"
            device._registers[reg] = saved
        for word, expected_state in ((1, "on"), (0xFFFF, "unavailable"), (0, "off")):
            device._registers[354] = word
            await entry.runtime_data.async_refresh()
            await hass.async_block_till_done()
            assert hass.states.get(switch_id).state == expected_state
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
