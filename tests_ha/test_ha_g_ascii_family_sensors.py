"""A persisted family label is not a schema, but a live probe is (#110)."""

import pytest
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.eybond_local.const import DOMAIN
from custom_components.eybond_local.drivers.eybond_g_ascii import EybondGAsciiDriver
from custom_components.eybond_local.models import CollectorInfo, ProbeTarget, RuntimeSnapshot
from synthetic import SYNTHETIC_COLLECTOR_IP, SYNTHETIC_COLLECTOR_PN, SYNTHETIC_SERVER_IP
from tests.test_g_ascii_poll_recovery import CORE_REPLIES


@pytest.mark.parametrize("mode", ["read_only", "auto"])
async def test_auto_family_adds_measurements_after_live_probe(
    hass, fake_runtime, monkeypatch, caplog, mode,
):
    from conftest import FakeRuntimeManager

    class Transport:
        collector_info = CollectorInfo(
            remote_ip=SYNTHETIC_COLLECTOR_IP, collector_pn=SYNTHETIC_COLLECTOR_PN,
        )

        async def async_send_payload(self, payload, *, route):
            command = payload[:-1].decode("ascii")
            if command == "GPV":
                return (
                    b"(183.1 027.6 00.43 05.31 00972 03 1 0 448.0 449.0 424.0 426.0 "
                    b"176.0 01 01039 01039 1193 3422 1823 0050 00589 00000 36363 0000000000000000\r"
                )
            return b"(" + CORE_REPLIES[command].encode("ascii") + b"\r"

        def select_payload_route(self, route, *, payload_family=""):
            return route

    transport = Transport()
    inverter = await EybondGAsciiDriver().async_probe(transport, ProbeTarget(0x0994, 255, 0))
    assert inverter.details["catalog_detection"]["resolution"] == "family"
    ready = False

    async def refresh(self, *, poll_interval=None):
        return RuntimeSnapshot(
            connected=True, collector=transport.collector_info, inverter=inverter if ready else None,
            values={"battery_voltage": 53.0, "battery_capacity": 93, "fan1_stopped": False}
            if ready else {},
        )

    monkeypatch.setattr(FakeRuntimeManager, "async_refresh", refresh)
    entry = MockConfigEntry(
        domain=DOMAIN, version=5, title=inverter.model_name,
        unique_id=f"collector:{SYNTHETIC_COLLECTOR_PN}",
        data={
            "connection_type": "eybond", "connection_mode": "known_ip",
            "server_ip": SYNTHETIC_SERVER_IP, "collector_ip": SYNTHETIC_COLLECTOR_IP,
            "collector_pn": SYNTHETIC_COLLECTOR_PN, "tcp_port": 8899, "udp_port": 58899,
            "driver_hint": "auto", "control_mode": mode,
            "connection_strategy": "callback_on_demand", "endpoint_control_policy": "external",
            "detected_driver": inverter.driver_key, "detected_model": inverter.model_name,
            "detected_serial": inverter.serial_number, "detection_confidence": "high",
        },
        options={"poll_interval": 10, "poll_mode": "manual"},
    )
    entry.add_to_hass(hass)
    registry = er.async_get(hass)

    def sensor(key):
        return registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_{key}")

    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    assert sensor("battery_voltage") is None
    ready = True
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert len(fake_runtime) == 1
    assert sensor("battery_voltage")
    assert float(hass.states.get(sensor("battery_voltage")).state) == 53
    assert float(hass.states.get(sensor("battery_capacity")).state) == 93
    assert all(sensor(key) for key in ("grid_voltage", "output_active_power", "pv_power", "operating_mode"))
    assert registry.async_get_entity_id("binary_sensor", DOMAIN, f"{entry.entry_id}_binary_sensor_fan1_stopped")
    assert not registry.async_get_entity_id("number", DOMAIN, f"{entry.entry_id}_number_max_charging_current_setting")
    assert entry.data["driver_hint"] == "auto"
    previous = sensor("battery_voltage")
    await entry.runtime_data.async_refresh()
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert sensor("battery_voltage") == previous
    assert float(hass.states.get(previous).state) == 53

    # Switching back from the author's manual workaround must reuse the
    # existing registry entry, including an entity ID chosen by the user.
    hass.config_entries.async_update_entry(entry, options={**entry.options, "driver_hint": "eybond_g_ascii"})
    await hass.async_block_till_done()
    assert sensor("battery_voltage") == previous
    custom_id = "sensor.my_battery_voltage"
    registry.async_update_entity(previous, new_entity_id=custom_id)
    await hass.async_block_till_done()
    manual_runtime = entry.runtime_data
    ready = False
    hass.config_entries.async_update_entry(entry, options={**entry.options, "driver_hint": "auto"})
    await hass.async_block_till_done()
    assert entry.runtime_data is not manual_runtime
    ready = True
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert sensor("battery_voltage") == custom_id
    assert float(hass.states.get(custom_id).state) == 53
    assert "does not generate unique IDs" not in caplog.text
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()
