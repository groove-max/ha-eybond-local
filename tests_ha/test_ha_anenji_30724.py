"""Issue #112: verify local output entities and selectors on real HA."""

from dataclasses import replace
from types import SimpleNamespace

from homeassistant.setup import async_setup_component

from custom_components.eybond_local.binary_sensor import EybondBinaryValueSensor
from custom_components.eybond_local.drivers.registry import binary_sensors_for_runtime, measurements_for_runtime
from custom_components.eybond_local.drivers.smg import SmgModbusDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.models import ProbeTarget, RuntimeSnapshot
from custom_components.eybond_local.select import EybondCapabilitySelect
from custom_components.eybond_local.sensor import EybondValueSensor
from test_ha_anenji_4200_writes import ControlCoordinator


async def test_dual_output_and_enum_readback_survive_refresh(hass):
    target = ProbeTarget(6514, 255, 1)
    registers = dict.fromkeys(range(800), 0)
    registers.update(dict.fromkeys(range(186, 198), 0x4142))
    registers.update({
        171: 30724, 184: 11, 201: 2, 210: 2209, 213: 160, 214: 220, 231: 0x1555,
        237: 0, 238: 0, 239: 160, 240: 220, 244: 2214, 301: 4, 320: 2300, 321: 5000,
        322: 4, 338: 0, 643: 4200,
    })
    device = FixtureTransport(registers=registers, command_responses=None, probe_target=target)
    driver = SmgModbusDriver()
    inverter = await driver.async_probe(device, target)
    assert inverter.variant_key == "anenji_anj_4200w_24v_w"

    async def refresh():
        result = await driver.async_read_values(device, inverter)
        return RuntimeSnapshot(connected=True, inverter=inverter, values=result.values)

    coordinator = ControlCoordinator(hass, SimpleNamespace(async_refresh=refresh))
    coordinator.device_info_for_key = lambda key: None
    schema = dict(driver_key=inverter.driver_key, register_schema_name=inverter.register_schema_name)
    sensors = {d.key: d for d in measurements_for_runtime(**schema, variant_key=inverter.variant_key)}
    binary = {d.key: d for d in binary_sensors_for_runtime(**schema)}
    output_keys = (
        "output_voltage", "output1_current", "output1_power", "output1_va", "output1_load_percent",
        "output2_voltage", "output2_current", "output2_power", "output2_va", "output2_load_percent",
        "output_current", "output_power", "output_va", "load_percent",
    )
    assert all(sensors[key].enabled_default for key in output_keys)
    for key in ("lcd_battery_icon", "lcd_pv_icon"):
        assert not binary[key].enabled_default
        binary[key] = replace(binary[key], enabled_default=True)
    caps = {cap.key: cap for cap in inverter.capabilities}
    assert "output2_allow_output" not in caps
    entities = []
    try:
        await coordinator.async_refresh()
        for domain, cls, descriptions, keys in (
            ("sensor", EybondValueSensor, sensors, output_keys),
            ("binary_sensor", EybondBinaryValueSensor, binary, ("lcd_battery_icon", "lcd_pv_icon")),
            ("select", EybondCapabilitySelect, caps,
             ("automatic_mains_output_enabled", "battery_type", "output_source_priority",
              "output_rating_voltage")),
        ):
            assert await async_setup_component(hass, domain, {})
            for key in keys:
                entity = cls(coordinator, descriptions[key])
                entity.entity_id = f"{domain}.synthetic112_{key}"
                await hass.data[domain].async_add_entities([entity])
                entities.append(entity)
        await hass.async_block_till_done()
        states = {e.entity_id.split("synthetic112_")[1]: hass.states.get(e.entity_id) for e in entities}
        assert all(states[key].state not in ("unavailable", "unknown") for key in output_keys)
        assert states["output_voltage"].state == "220.9"
        assert states["output2_voltage"].state == "221.4"
        assert states["output1_power"].state == "0"
        assert states["output2_power"].state == states["output_power"].state == "160"
        assert states["output_va"].state == states["output2_va"].state == "220"
        assert states["output2_va"].attributes["device_class"] == "apparent_power"
        assert states["output2_va"].attributes["unit_of_measurement"] == "VA"
        assert states["lcd_battery_icon"].state == "off"
        assert states["lcd_pv_icon"].state == "on"
        assert states["output_source_priority"].state == "SUF"
        assert states["battery_type"].state == "Li2"
        assert states["output_rating_voltage"].state == "230 V"
        assert states["automatic_mains_output_enabled"].state == "Manual Boot Required"
        device._registers.update({301: 3, 322: 6, 338: 1, 239: 0, 240: 0})
        await coordinator.async_refresh()
        await hass.async_block_till_done()
        for entity in entities:
            state = hass.states.get(entity.entity_id)
            if entity.entity_id.startswith("select."):
                assert state.state in state.attributes["options"]
        assert hass.states.get("select.synthetic112_automatic_mains_output_enabled").state == "Auto Output"
        assert hass.states.get("select.synthetic112_output_source_priority").state == "Solar-Utility-Battery (SUB)"
        assert hass.states.get("sensor.synthetic112_output2_power").state == "0"
    finally:
        for entity in entities:
            if entity.hass is not None:
                await entity.async_remove()
        await coordinator.async_shutdown()
