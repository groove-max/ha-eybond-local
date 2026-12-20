"""Manual ANENJI controls with a real HA entry, coordinator, hub write path and simulated SMG."""

from datetime import datetime
from io import BytesIO
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from zipfile import ZipFile
from zoneinfo import ZoneInfo

import pytest
from homeassistant.helpers import entity_registry as er

from custom_components.eybond_local.connection.models import EybondConnectionSpec
from custom_components.eybond_local.const import DOMAIN
from custom_components.eybond_local.drivers.smg import SmgModbusDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.models import CollectorInfo, ProbeTarget, RuntimeSnapshot
from custom_components.eybond_local.runtime.hub import EybondHub
from custom_components.eybond_local.runtime.hub.management import HubManagementMixin
from conftest import FakeRuntimeManager
from synthetic import SYNTHETIC_COLLECTOR_IP, SYNTHETIC_COLLECTOR_PN, SYNTHETIC_SERVER_IP
from test_ha_config_flow import collector_entry
from tests.test_hub import _FakeLinkManager


def _registers(model):
    registers = dict.fromkeys(range(800), 0)
    registers.update(dict.fromkeys(range(186, 198), 0x4142))
    registers.update({
        171: model, 184: 11 if model == 30723 else 4, 201: 2, 320: 2300, 321: 5000,
        322: 2, 327: 230, 329: 210, 352: 223, 606: 2300, 607: 5000, 643: 4200 if model == 30723 else 520,
        600: 5, 691: 11000, 694: 1, 696: 2026, 697: 12, 698: 19, 699: 23, 700: 9, 701: 21,
    })
    return registers


async def test_read_only_clock_rollover_survives_passive_archive_export(
    hass, collector_entry, fake_runtime, monkeypatch,
):
    target = ProbeTarget(1, 255, 1)
    registers = _registers(0x8401)
    device = FixtureTransport(registers=registers, command_responses=None, probe_target=target)
    driver = SmgModbusDriver()
    inverter = await driver.async_probe(device, target)
    assert inverter.variant_key == "anenji_anj_11kw_48v_wifi_p_8401"
    hub = EybondHub(connection=EybondConnectionSpec(
        server_ip=SYNTHETIC_SERVER_IP, collector_ip=SYNTHETIC_COLLECTOR_IP,
        collector_pn=SYNTHETIC_COLLECTOR_PN, tcp_port=8899, udp_port=58899,
        discovery_target="192.0.2.255", discovery_interval=30,
        heartbeat_interval=60, request_timeout=5.0,
    ))
    hub._link_manager = _FakeLinkManager()
    hub._link_manager.transport = device
    hub._link_manager.collector_info.collector_pn = SYNTHETIC_COLLECTOR_PN
    hub._driver, hub._inverter = driver, inverter
    hub._accept_inverter_binding_identity()

    async def refresh(self, *, poll_interval=None):
        return await hub.async_refresh(poll_interval=8)

    monkeypatch.setattr(FakeRuntimeManager, "async_refresh", refresh)
    entry = collector_entry
    hass.config_entries.async_update_entry(entry, version=5, data={
        **entry.data, "control_mode": "read_only", "detected_driver": driver.key,
        "detected_model": inverter.model_name, "detection_confidence": "high",
    })
    assert await hass.config_entries.async_setup(entry.entry_id)
    try:
        await hass.async_block_till_done()
        # Finish initial metadata adoption before measuring uninterrupted polls.
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
        coordinator = entry.runtime_data
        for minute, second in ((9, 52), (9, 0), (10, 8), (10, 16)):
            device._registers.update({700: minute, 701: second})
            await coordinator.async_refresh()
        assert coordinator.data.runtime_value("inverter_time") == "23:10:16"
        forbidden = AsyncMock(side_effect=AssertionError("archive must not access the inverter"))
        monkeypatch.setattr(device, "async_send_payload", forbidden)
        monkeypatch.setattr(coordinator._runtime, "async_capture_support_evidence", forbidden)
        path = Path(await coordinator.async_export_support_package())
        with ZipFile(BytesIO(await hass.async_add_executor_job(path.read_bytes))) as archive:
            assert json.loads(archive.read("raw_capture.json"))["capture_kind"] == "not_requested"
            runtime = json.loads(archive.read("support_bundle.json"))["runtime"]
            assert "smg_clock_rollover" not in runtime["telemetry"]["values"]
            event = runtime["metadata"]["smg_clock_rollover"]
            assert event["start_register"] == 699
            samples = event["samples"]
            assert [s["words"] for s in samples] == [[23, 9, 52], [23, 9, 0], [23, 10, 8]]
            assert [s["read"] for s in samples] == ["block"] * 3
        forbidden.assert_not_awaited()
    finally:
        await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.parametrize("model,mode", [
    (0x8401, "read_only"), (0x8401, "auto"), (0x8401, "full"), (0x8000, "auto"), (30723, "full"),
])
async def test_manual_controls_from_ha_to_wire(hass, collector_entry, fake_runtime, monkeypatch, model, mode):
    target = ProbeTarget(1, 255, 1)
    registers = _registers(model)
    writes = []

    class Device(FixtureTransport):
        def _handle_write_multiple(self, payload):
            writes.append(payload[:-2])
            return super()._handle_write_multiple(payload)

        def _handle_write_single(self, payload):
            raise AssertionError("Unexpected FC06")

    device = Device(registers=registers, command_responses=None, probe_target=target)
    driver = SmgModbusDriver()
    inverter = await driver.async_probe(device, target)
    hub = HubManagementMixin()
    hub._driver, hub._inverter = driver, inverter
    hub._link_manager = SimpleNamespace(transport=device)
    hub._runtime_read_state, hub._write_blockers = {}, {}
    hub._async_ensure_connected = AsyncMock()

    async def refresh(self=None, *, poll_interval=None):
        result = await driver.async_read_values(device, inverter, runtime_state=hub._runtime_read_state)
        return RuntimeSnapshot(
            connected=True, inverter=inverter, values=result.values,
            collector=CollectorInfo(remote_ip=SYNTHETIC_COLLECTOR_IP, collector_pn=SYNTHETIC_COLLECTOR_PN),
        )

    hub.async_refresh = refresh
    monkeypatch.setattr(FakeRuntimeManager, "async_refresh", refresh)
    monkeypatch.setattr(FakeRuntimeManager, "async_write_capability", hub.async_write_capability)
    entry = collector_entry
    hass.config_entries.async_update_entry(entry, version=5, data={
        **entry.data, "control_mode": mode, "detected_driver": driver.key, "detected_model": inverter.model_name,
        "detected_serial": inverter.serial_number, "detection_confidence": "high",
    })
    registry = er.async_get(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    try:
        await hass.async_block_till_done()
        # Controls are built from the first confirmed metadata snapshot.
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
        button = registry.async_get_entity_id("button", DOMAIN, f"{entry.entry_id}_tool_sync_inverter_clock")
        if model == 0x8000:
            assert inverter.variant_key == "anenji_anj_11kw_48v_wifi_p"
            assert button
            assert registry.async_get(button).disabled_by is None
            return
        if model == 30723 or mode != "full":
            assert button is None
        if mode != "full":
            with pytest.raises(PermissionError):
                await entry.runtime_data.async_sync_inverter_clock()
            return
        cutoff = "op1_offgrid_battery_low_voltage"
        entity = button if model == 0x8401 else registry.async_get_entity_id(
            "number", DOMAIN, f"{entry.entry_id}_number_{cutoff}"
        )
        assert registry.async_get(entity).disabled_by == er.RegistryEntryDisabler.INTEGRATION
        registry.async_update_entity(entity, disabled_by=None)
        await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
        assert not writes
        if model == 30723:
            # Simulate a panel change between HA's displayed bounds and the service call.
            device._registers[327] = 224
            with pytest.raises(ValueError, match="value_outside_live_range"):
                await entry.runtime_data.async_write_capability(cutoff, 22.4)
            device._registers[327] = 230
            await entry.runtime_data.async_refresh()
            await hass.services.async_call("number", "set_value", {"entity_id": entity, "value": 22.4}, blocking=True)
            assert float(hass.states.get(entity).state) == 22.4
            assert writes == [bytes.fromhex("0110016000010200e0")]
            return

        def local_now():
            return datetime(2026, 12, 20, 8, 9, 14 if writes else 10, tzinfo=ZoneInfo("Europe/Athens"))

        monkeypatch.setattr("custom_components.eybond_local.runtime.coordinator.management.dt_util",
                            SimpleNamespace(now=local_now))
        await hass.services.async_call("button", "press", {"entity_id": button}, blocking=True)
        assert writes == [bytes.fromhex("011002b800030607ea000c0014"), bytes.fromhex("011002bb00030600080009000e")]
        assert entry.runtime_data.data.runtime_value("inverter_time") == "08:09:14"
        await hass.services.async_call("button", "press", {"entity_id": button}, blocking=True)
        assert writes[2:] == [writes[1]]  # date already matches
    finally:
        if mode != "full":
            assert not writes
        await hass.config_entries.async_unload(entry.entry_id)
