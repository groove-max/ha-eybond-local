"""Read-only entity setup for the distinct SMG maps, including a lost page."""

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


@pytest.mark.parametrize(("model", "protocol"), [
    (0x8003, 4), (0x8000, 4), (0x8401, 4), (0x7300, 3), (0x7904, 11),
    (0x7801, 11), (0x7803, 11), (0x7903, 11),
])
async def test_map_specific_readbacks_in_read_only_mode(
    hass, collector_entry, fake_runtime, monkeypatch, model, protocol,
):
    class ReadOnlyTransport(FixtureTransport):
        async def async_send_payload(self, payload, *, route):
            assert payload[1] == 3
            return await super().async_send_payload(payload, route=route)

    target = ProbeTarget(1, 255, 1)
    registers = dict.fromkeys(range(900), 0)
    registers.update(dict.fromkeys(range(186, 198), 0x4142))
    registers.update({
        171: model, 184: protocol, 201: 3, 228: 31, 254: 260, 255: 295, 256: 3,
        320: 2300, 321: 5000, 322: 4, 606: 2300, 607: 5000, 630: 4,
        341: 22, 342: 60, 343: 18, 347: 2, 348: 25, 349: 45, 350: 1,
        384: 2305, 385: 12, 386: 239, 387: 277, 388: 4,
        601: 2, 602: 1, 603: 2100, 604: 655, 605: 1, 632: 3, 633: 1, 634: 2150,
        635: 703, 636: 4, 643: 6200 if protocol == 11 else 550, 645: 491, 691: 11000, 694: 1,
    })
    if protocol == 11:
        registers.update({344: 10, 351: 160, 352: 244, 353: 80, 354: 1})
        if model in (0x7801, 0x7803):
            registers.update({643: 4200, 644: 8})
    link = ReadOnlyTransport(registers=registers, command_responses=None, probe_target=target)
    driver = SmgModbusDriver()
    inverter = await driver.async_probe(link, target)
    assert inverter is not None
    if protocol == 4:
        assert inverter.variant_key != "protocol_4_family_fallback"

    async def refresh(self, *, poll_interval=None):
        reading = await driver.async_read_values(link, inverter)
        return RuntimeSnapshot(
            connected=True, inverter=inverter,
            telemetry=fold_driver_telemetry(
                TypedTelemetryFrame.empty(), driver_key=driver.key, values=reading.values, replace=True,
            ),
            collector=CollectorInfo(remote_ip=SYNTHETIC_COLLECTOR_IP, collector_pn=SYNTHETIC_COLLECTOR_PN),
        )

    monkeypatch.setattr(FakeRuntimeManager, "async_refresh", refresh)
    entry = collector_entry
    hass.config_entries.async_update_entry(entry, version=5, data={
        **entry.data, "control_mode": "read_only", "detected_driver": driver.key,
        "detected_model": inverter.model_name, "detected_serial": inverter.serial_number,
        "detection_confidence": "high",
    })
    if model == 0x8401:
        # An existing 8401 entry used the generic schema before the split.
        hass.config_entries.async_update_entry(entry, options={
            **entry.options, "effective_metadata_snapshot": {
                "effective_owner_key": "modbus_smg", "variant_key": inverter.variant_key,
                "profile_name": "modbus_smg/models/anenji_anj_11kw_48v_wifi_p_8401.json",
                "register_schema_name": "modbus_smg/protocols/communication_protocol_4.json",
                "surface_key": "smg_anenji_11kw_8401_full", "confidence": "high",
                "candidate_keys": ["anenji_anj_11kw_8401"], "catalog_version": "before-output-pages",
            },
        })
    registry = er.async_get(hass)

    def sensor(key):
        return registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_{key}")

    assert await hass.config_entries.async_setup(entry.entry_id)
    try:
        await hass.async_block_till_done()
        await entry.runtime_data.async_refresh()
        await hass.async_block_till_done()
        assert bool(sensor("output2_power")) == (model in (0x8003, 0x7803, 0x7903))
        assert bool(sensor("output1_power")) == (protocol == 4 or model == 0x7803)
        if protocol == 11:
            assert sensor("pv_temperature")
            keys = ("low_dc_protection_soc_ac_mode", "low_dc_recovery_soc_ac_mode", "op1_offgrid_soc_protection")
            if model == 0x7903:
                keys = ("low_dc_protection_soc_grid_mode", "solar_battery_utility_return_soc_threshold",
                        "low_dc_cutoff_soc")
            if model in (0x7801, 0x7803):
                keys += ("lithium_auto_activation", "battery_low_cutoff_soc", "max_discharge_current_protection",
                         "op1_offgrid_battery_low_voltage", "op2_overload_warning_percent")
            for key in keys:
                assert sensor(key), key
            assert not sensor("active_output_priority")
            return
        assert hass.states.get(sensor("active_output_priority")).state == "SUB"
        assert hass.states.get(sensor("active_charging_priority")).state == "SOR"
        assert hass.states.get(sensor("secondary_output_priority_end_time")).state == "06:55"
        if protocol == 4:
            assert sensor("secondary_output_permission")
            assert float(hass.states.get(sensor("op1_offgrid_low_voltage_protection")).state) == 49.1
            assert float(hass.states.get(sensor("output_power")).state) == 260
            assert float(hass.states.get(sensor("output1_power")).state) == 25
        if model == 0x8003:
            second = sensor("output2_power")
            assert float(hass.states.get(second).state) == 239
            assert hass.states.get(sensor("output2_va")).attributes["unit_of_measurement"] == "VA"
            del link._registers[384]
            link._registers.update({254: 281, 605: 2})
            await entry.runtime_data.async_refresh()
            await hass.async_block_till_done()
            assert hass.states.get(second).state in ("unknown", "unavailable")
            assert float(hass.states.get(sensor("output_power")).state) == 281
            assert hass.states.get(sensor("active_output_priority")).state == "SBU"
    finally:
        await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()
