"""Real HA entities/support archive for the manually selected VPHB driver."""

from io import BytesIO
import json
from pathlib import Path
import zipfile

import pytest
from homeassistant.helpers import entity_registry as er
from ha_test_helpers import MockConfigEntry

from custom_components.eybond_local.const import DOMAIN
from custom_components.eybond_local.drivers.eybond_099e import Eybond099EDriver
from custom_components.eybond_local.models import CollectorInfo, RuntimeSnapshot
from custom_components.eybond_local.payload.vphb import STATUS_REQUEST, VphbError
from custom_components.eybond_local.telemetry import TypedTelemetryFrame, fold_driver_telemetry
from synthetic import SYNTHETIC_COLLECTOR_IP, SYNTHETIC_COLLECTOR_PN, SYNTHETIC_SERVER_IP


@pytest.mark.parametrize("mode", ["read_only", "full"])
@pytest.mark.parametrize("issue", [82, 121])
async def test_manual_099e_entities_archive_failure_and_reload(hass, fake_runtime, monkeypatch, mode, issue):
    from conftest import FakeRuntimeManager

    fixture = json.loads((Path(__file__).parents[1] /
                          f"tests/fixtures/protocol_candidates/issue{issue}_099e_status.json").read_text())
    response = bytes.fromhex(fixture["response_hex"])

    class Transport:
        connected = True
        fail = False

        async def async_send_payload(self, payload, *, route, request_timeout=None):
            assert payload == STATUS_REQUEST, "No commands other than the one status read"
            assert route == Eybond099EDriver.probe_targets[0].link_route
            return response[:-1] if self.fail else response

    driver, transport = Eybond099EDriver(), Transport()
    inverter = await driver.async_probe(transport, driver.probe_targets[0])
    assert inverter is not None

    async def refresh(self, *, poll_interval=None):
        try:
            read = await driver.async_read_values(transport, inverter)
        except VphbError:
            return RuntimeSnapshot(connected=False, inverter=inverter)
        return RuntimeSnapshot(
            connected=True, inverter=inverter,
            collector=CollectorInfo(remote_ip=SYNTHETIC_COLLECTOR_IP, collector_pn=SYNTHETIC_COLLECTOR_PN),
            telemetry=fold_driver_telemetry(TypedTelemetryFrame.empty(), driver_key=driver.key,
                                           values=read.values, replace=True),
        )

    async def capture(self):
        assert entry.runtime_data._runtime_operation_lock.locked()
        return await driver.async_capture_support_evidence(transport, inverter)

    monkeypatch.setattr(FakeRuntimeManager, "async_refresh", refresh)
    monkeypatch.setattr(FakeRuntimeManager, "async_capture_support_evidence", capture)
    entry = MockConfigEntry(domain=DOMAIN, version=5, title=inverter.model_name,
        unique_id=f"collector:{SYNTHETIC_COLLECTOR_PN}", data={
            "connection_type": "eybond", "connection_mode": "known_ip",
            "server_ip": SYNTHETIC_SERVER_IP, "collector_ip": SYNTHETIC_COLLECTOR_IP,
            "collector_pn": SYNTHETIC_COLLECTOR_PN, "tcp_port": 8899, "udp_port": 58899,
            "driver_hint": driver.key, "control_mode": mode,
            "connection_strategy": "callback_on_demand", "endpoint_control_policy": "external",
            "detected_driver": driver.key, "detected_model": inverter.model_name,
            "detected_serial": "", "detection_confidence": "high",
        }, options={"poll_interval": 30, "poll_mode": "manual"})
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    registry = er.async_get(hass)

    def entity_id(key):
        return registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_{key}")

    expected = {
        "grid_voltage": 0, "grid_frequency": 0,
        "output_voltage": 230.2, "output_frequency": 50,
        "battery_voltage": 53.4, "battery_soc": 82,
        "load_percent": 4, "temperature": 22,
        "system_running_time": 5344.8,
        "pv_voltage": 0, "solar_charger_temperature": 16, "controller_charging_current": 0,
    }
    if issue == 121:
        expected.update(output_voltage=230.4, battery_soc=56, load_percent=1,
                        temperature=26, solar_charger_temperature=23, system_running_time=10196.7)
    ids = {key: entity_id(key) for key in expected}
    for key, value in expected.items():
        assert ids[key] is not None
        assert float(hass.states.get(ids[key]).state) == value
    assert hass.states.get(ids["battery_voltage"]).attributes["unit_of_measurement"] == "V"
    assert hass.states.get(ids["battery_soc"]).attributes["device_class"] == "battery"
    assert hass.states.get(ids["temperature"]).attributes["unit_of_measurement"] == "°C"
    inverter_device = registry.async_get(ids["battery_voltage"]).device_id
    running_time = ids["system_running_time"]
    assert registry.async_get(running_time).device_id == inverter_device
    attributes = hass.states.get(running_time).attributes
    assert attributes["unit_of_measurement"] == "h"
    assert attributes["device_class"] == "duration"
    assert attributes["state_class"] == "total_increasing"
    assert hass.states.get(entity_id("operating_mode")).state == "Inverter"
    def flag_id(key):
        return registry.async_get_entity_id("binary_sensor", DOMAIN, f"{entry.entry_id}_binary_sensor_{key}")
    connected = flag_id("solar_controller_connected")
    assert hass.states.get(connected).state == "on"
    assert hass.states.get(flag_id("inverter_fault")).state == "off"
    assert registry.async_get(flag_id("overload_fault")).disabled_by is not None
    assert not [e for e in registry.entities.values() if e.device_id == inverter_device
                and e.domain in {"number", "select", "switch"}]
    for key in ("output_power", "pv_power", "battery_power", "pv_current",
                "estimated_load_energy_daily", "estimated_pv_energy_daily"):
        assert entity_id(key) is None

    path = Path(await entry.runtime_data.async_export_support_package_with_cloud_refresh(live_capture=True))
    data = await hass.async_add_executor_job(path.read_bytes)
    with zipfile.ZipFile(BytesIO(data)) as archive:
        raw = json.loads(archive.read("raw_capture.json"))
        assert raw["capture_kind"] == "vphb_read_only"
        assert raw["responses_hex"]["status"] == response.hex()
        assert raw["vphb_status_evidence"]["vendor_window"]["payload_hex"] == response[5:71].hex()
        assert raw["vphb_status_evidence"]["unparsed_extension"]["payload_hex"] == response[71:-1].hex()
        assert raw["vphb_status_evidence"]["field_map_verification"] == "experimental_replay_only"
        assert SYNTHETIC_COLLECTOR_PN not in archive.read("support_bundle.json").decode()

    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert {key: entity_id(key) for key in expected} == ids
    valid_response = response
    invalid_fraction = bytearray(response)
    invalid_fraction[32] = 10
    invalid_fraction[-1] = sum(invalid_fraction[5:-1]) & 0xff
    response = bytes(invalid_fraction)
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert hass.states.get(running_time).state == "unknown"
    assert float(hass.states.get(ids["battery_voltage"]).state) == 53.4
    response = valid_response
    transport.fail = True
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert all(hass.states.get(i).state == "unavailable" for i in ids.values())
    assert hass.states.get(connected).state == "unavailable"
    transport.fail = False
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert float(hass.states.get(running_time).state) == expected["system_running_time"]
    assert float(hass.states.get(ids["battery_voltage"]).state) == 53.4
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()
