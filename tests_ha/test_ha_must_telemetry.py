"""MUST map corrections retire invalid energy identities through real HA."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from homeassistant.config_entries import ConfigEntryDisabler
from homeassistant.core import State
from homeassistant.helpers import entity_registry as er
from ha_test_helpers import MockConfigEntry, mock_restore_cache

from custom_components.eybond_local.canonical_telemetry import project_canonical_telemetry
from custom_components.eybond_local.const import DOMAIN
from custom_components.eybond_local.drivers.must import MustPvPh18Driver, _support_capture_ranges
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.models import CollectorInfo, ProbeTarget, RuntimeSnapshot
from custom_components.eybond_local.telemetry import TypedTelemetryFrame, fold_driver_telemetry
from synthetic import SYNTHETIC_COLLECTOR_IP, SYNTHETIC_COLLECTOR_PN, SYNTHETIC_SERVER_IP


@pytest.mark.parametrize(("upgrade", "suffix", "manyi"), [
    (False, 3300, False), (True, 3300, False), (True, 1800, False),
    (True, 3900, False), (True, 3900, True),
])
async def test_must_power_and_energy_setup_upgrade_reload(hass, fake_runtime, monkeypatch, upgrade, suffix, manyi):
    from conftest import FakeRuntimeManager
    from custom_components.eybond_local import sensor as sensor_platform

    # Keep the sensor's local-day clock deterministic without changing HA's own
    # clock/scheduler. This tests retained pre-fix energy, not a Recorder rewrite.
    now = datetime(2026, 9, 24, 12, tzinfo=timezone.utc)
    monkeypatch.setattr(sensor_platform, "dt_util", SimpleNamespace(now=lambda: now))

    # Synthetic bank, no customer identifiers or cloud/device I/O.
    registers = {
        register: 0
        for start, count in _support_capture_ranges("must_pv_ph18/base.json")
        for register in range(start, start + count)
    } | {20000: int.from_bytes(b"PV", "big"), 20001: suffix,
         25249: 1, 25250: 23,
         15206: 273, 15220: 14, 15221: 26,
         25203: 6000, 25218: 125, 25219: 710, 25222: 65536 - 75, 25235: 31, 25238: 1,
         25213: 65049, 25215: 0, 15217: 0, 15218: 1, 15219: 39,
         25210: 12, 25211: 13, 25212: 14}

    if suffix == 1800:
        registers.update({20004: 10101, 20005: 23516, 25203: 2000, 15215: 12,
                          25205: 136, 25215: 337, 25216: 19, 25214: (-333) & 65535,
                          25273: (-62) & 65535, 25274: (-4) & 65535, 25260: 2258})
    if suffix == 3900:
        registers.update({15208: 1950, 16205: 0, 16206: 530, 16207: 0, 16208: 0})
        if manyi:
            registers.update({20004: 10005, 20005: 10005, 25203: 12000, 15215: 48,
                              25216: 13, 25215: 1598})

    class ReadOnlyTransport(FixtureTransport):
        async def async_send_payload(self, payload, *, route):
            assert payload[1] == 3, "Telemetry setup must never write"
            return await super().async_send_payload(payload, route=route)

    driver = MustPvPh18Driver()
    transport = ReadOnlyTransport(registers=registers, command_responses=None, probe_target=ProbeTarget(1, 255, 4))
    inverter = await driver.async_probe(transport, ProbeTarget(1, 255, 4))
    assert inverter is not None

    def seed_binding(self, driver, binding):
        expected_schema = {3300: "pv3300", 1800: "pv18", 3900: "pv3900"}[suffix]
        assert binding.register_schema_name == f"must_pv_ph18/{expected_schema}.json"
        self.initial_binding = binding

    def observe_detection(self, callback):
        self.detection_observer = callback

    async def refresh(self, *, poll_interval=None):
        # Use the actual persisted startup binding when present, not a fresh
        # test probe that would hide a stale pre-upgrade schema in entry.options.
        binding = getattr(self, "initial_binding", inverter)
        if not hasattr(self, "must_state"):
            self.must_state = {}
        read = await driver.async_read_values(
            transport, binding, runtime_state=self.must_state, now_monotonic=now.timestamp()
        )
        frame = project_canonical_telemetry(fold_driver_telemetry(
            TypedTelemetryFrame.empty(), driver_key=driver.key, values=read.values, replace=True,
        ))
        return RuntimeSnapshot(
            connected=True, inverter=binding, telemetry=frame, values=dict(read.diagnostics),
            collector=CollectorInfo(remote_ip=SYNTHETIC_COLLECTOR_IP, collector_pn=SYNTHETIC_COLLECTOR_PN),
        )

    monkeypatch.setattr(FakeRuntimeManager, "async_refresh", refresh)
    monkeypatch.setattr(FakeRuntimeManager, "set_initial_inverter_binding", seed_binding, raising=False)
    monkeypatch.setattr(FakeRuntimeManager, "set_inverter_detection_observer", observe_detection, raising=False)
    entry = MockConfigEntry(
        domain=DOMAIN, title=inverter.model_name, version=5,
        unique_id=f"collector:{SYNTHETIC_COLLECTOR_PN}",
        data={
            "connection_type": "eybond", "connection_mode": "known_ip",
            "server_ip": SYNTHETIC_SERVER_IP, "collector_ip": SYNTHETIC_COLLECTOR_IP,
            "collector_pn": SYNTHETIC_COLLECTOR_PN, "tcp_port": 8899, "udp_port": 58899,
            "driver_hint": "auto", "control_mode": "read_only",
            "connection_strategy": "callback_on_demand", "endpoint_control_policy": "external",
            "proxy_enabled": False, "detected_driver": driver.key, "detected_model": inverter.model_name,
            "detected_serial": "", "detection_confidence": "high",
        },
        options={"poll_interval": 30, "poll_mode": "auto"} | ({
            "effective_metadata_snapshot": {
                "effective_owner_key": driver.key, "confidence": "high",
                "variant_key": "pv_ph18", "profile_name": "must_pv_ph18/base.json",
                "register_schema_name": "must_pv_ph18/base.json",
            },
        } if upgrade else {}),
    )
    entry.add_to_hass(hass)
    registry = er.async_get(hass)
    legacy_ids = []
    old_load_id = None
    old_current_ids = {}
    if upgrade:
        for key in ("output_current", "ac_output_current", "inverter_load_current"):
            existing = registry.async_get_or_create(
                "sensor", DOMAIN, f"{entry.entry_id}_{key}", config_entry=entry,
                suggested_object_id=f"my_existing_{key}",
            )
            old_current_ids[key] = existing.entity_id
        registry.async_update_entity(old_current_ids["ac_output_current"], name="My grid current")
        daily = registry.async_get_or_create(
            "sensor", DOMAIN, f"{entry.entry_id}_estimated_load_energy_daily",
            config_entry=entry, suggested_object_id="my_daily_load_energy",
        )
        mock_restore_cache(hass, [State(
            daily.entity_id, "102.2785",
            {"period_key": now.date().isoformat(), "unit_of_measurement": "kWh"},
        )])
        for key in ("pv_generation_sum", "pv_generation_day"):
            old = registry.async_get_or_create(
                "sensor", DOMAIN, f"{entry.entry_id}_{key}",
                config_entry=entry, suggested_object_id=f"must_{key}",
            )
            legacy_ids.append(old.entity_id)
        load = registry.async_get_or_create(
            "sensor", DOMAIN, f"{entry.entry_id}_output_power",
            config_entry=entry, suggested_object_id="my_existing_load",
        )
        old_load_id = load.entity_id
        registry.async_update_entity(old_load_id, name="My load")
    other = MockConfigEntry(
        domain=DOMAIN, title="Unrelated inverter", disabled_by=ConfigEntryDisabler.USER,
    )
    other.add_to_hass(hass)
    other_energy = registry.async_get_or_create(
        "sensor", DOMAIN, f"{other.entry_id}_pv_generation_sum",
        config_entry=other, suggested_object_id="other_pv_energy",
    )

    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()

    def sensor_id(key):
        return registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_{key}")

    model_fields = {
        1800: {"grid_va": (125, "VA"), "grid_reactive_power": (-75, "var")},
        3300: {"output_va": (710, "VA")},
    }
    for model, fields in model_fields.items():
        for key, (reading, unit) in fields.items():
            if suffix != model:
                assert sensor_id(key) is None
                continue
            state = hass.states.get(sensor_id(key))
            assert float(state.state) == reading
            assert state.attributes["unit_of_measurement"] == unit
            assert state.attributes["state_class"] == "measurement"
    assert bool(sensor_id("inverter_rated_power")) == (suffix in (1800, 3300))
    assert bool(sensor_id("grid_relay_state")) == (suffix == 3300)
    if suffix == 3300:
        assert hass.states.get(sensor_id("grid_relay_state")).state == "Connected"
        for key in ("dc_heatsink_temperature", "pv_operating_hour", "pv_operating_minute"):
            assert registry.async_get(sensor_id(key)).disabled
    if suffix == 1800:
        assert registry.async_get(sensor_id("pv_charger_battery_voltage")).disabled

    if suffix == 3900:
        assert sensor_id("pv2_input_power") is None
        assert "must_pv2_binding" not in entry.data
        if manyi:
            assert float(hass.states.get(sensor_id("load_percent")).state) == 13
        assert float(hass.states.get(sensor_id("pv_power")).state) == 1950
        now += timedelta(days=1)
        transport._registers.update({16205: 3681, 16207: 357, 16208: 1890, 25215: 3000,
                                     25273: (-840) & 65535 if manyi else 840})
        await entry.runtime_data.async_refresh()
        await hass.async_block_till_done()
        for key, value in {
            "pv1_input_power": 1950, "pv2_input_voltage": 368.1, "pv2_input_current": 35.7,
            "pv2_input_power": 1890, "pv_power": 3840, "pv_charging_power": 3840,
            "pv_to_home_power": 3000, "pv_to_battery_power": 840,
        }.items():
            assert sensor_id(key) is not None, key
            assert float(hass.states.get(sensor_id(key)).state) == value, key
        channel = sensor_id("pv2_input_power")
        assert ("must_pv2_binding" in entry.data) == manyi
        now += timedelta(hours=1)
        await entry.runtime_data.async_refresh()
        await hass.async_block_till_done()
        assert float(hass.states.get(sensor_id("estimated_pv_energy_daily")).state) == 3.84
        assert float(hass.states.get(sensor_id("estimated_battery_charge_energy_daily")).state) == 0.84
        assert float(hass.states.get(sensor_id("estimated_battery_discharge_energy_daily")).state) == 0
        if manyi:
            # #125: the four-word night reply was valid but both channels
            # disappeared *before* HA restarted. Lose only the poll cache.
            transport._registers.update({15208: 0, 16205: 0, 16206: 0, 16207: 0, 16208: 0})
            fake_runtime[-1].must_state.clear()
            await entry.runtime_data.async_refresh()
            await hass.async_block_till_done()
            assert float(hass.states.get(channel).state) == 0
            assert float(hass.states.get(sensor_id("pv1_input_power")).state) == 0
            transport._registers.update({15208: 1950, 16205: 3681, 16206: 530, 16207: 357})
        del transport._registers[16208]
        await entry.runtime_data.async_refresh()
        await hass.async_block_till_done()
        assert hass.states.get(channel).state == "unavailable"
        assert hass.states.get(sensor_id("pv_power")).state == "unavailable"
        transport._registers[16208] = 1890
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
        await entry.runtime_data.async_refresh()
        await hass.async_block_till_done()
        assert sensor_id("pv2_input_power") == channel
        assert float(hass.states.get(channel).state) == 1890
        if manyi:
            # Recreate the coordinator with an empty runtime cache after dark.
            # No daytime watts may survive, but a fresh zero is a valid reading.
            transport._registers.update({15208: 0, 16205: 0, 16206: 0, 16207: 0, 16208: 0})
            assert await hass.config_entries.async_reload(entry.entry_id)
            await hass.async_block_till_done()
            await entry.runtime_data.async_refresh()
            await hass.async_block_till_done()
            assert sensor_id("pv2_input_power") == channel
            for key in ("pv1_input_power", "pv2_input_power", "pv2_input_voltage", "pv_power"):
                assert float(hass.states.get(sensor_id(key)).state) == 0, key
            assert "must_pv2_binding" in entry.data
            # Live detection replaces the primed binding. Notify the real
            # coordinator before the first read, just like the runtime hub.
            manager = fake_runtime[-1]
            fresh = await driver.async_probe(transport, ProbeTarget(1, 255, 4))
            assert not fresh.details.get("must_pv2_confirmed")
            manager.initial_binding = fresh
            manager.must_state.clear()
            manager.detection_observer(driver, fresh)
            assert fresh.details.get("must_pv2_confirmed")
            await entry.runtime_data.async_refresh()
            await hass.async_block_till_done()
            assert sensor_id("pv2_input_power") == channel
            for key in ("pv1_input_power", "pv2_input_voltage", "pv2_input_current", "pv2_input_power", "pv_power"):
                assert float(hass.states.get(sensor_id(key)).state) == 0, key
        assert await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()
        return

    if suffix == 1800:
        uid = sensor_id("grid_import_energy_total")
        assert uid is not None
        for reload_entry in (False, True):
            if reload_entry:
                assert await hass.config_entries.async_reload(entry.entry_id)
                await hass.async_block_till_done()
            assert sensor_id("grid_import_energy_total") == uid
            energy = hass.states.get(uid)
            assert energy is not None and float(energy.state) == 1002.3
            assert energy.attributes["unit_of_measurement"] == "kWh"
            assert energy.attributes["state_class"] == "total_increasing"
            for key, value in {"battery_power": 62, "battery_current": 4,
                               "battery_to_home_power": 0, "grid_power": 333, "load_percent": 19,
                               "battery_charge_energy_total": 0, "grid_charge_energy_total": 225.8}.items():
                assert float(hass.states.get(sensor_id(key)).state) == value, key
        for power, current, charge, discharge in ((-62, -4, 0.062, 0), (104, 8, 0, 0.104)):
            now += timedelta(days=1)
            transport._registers.update({25273: power & 65535, 25274: current & 65535})
            await entry.runtime_data.async_refresh()
            await hass.async_block_till_done()
            now += timedelta(hours=1)
            await entry.runtime_data.async_refresh()
            await hass.async_block_till_done()
            assert float(hass.states.get(sensor_id("estimated_battery_charge_energy_daily")).state) == charge
            assert float(hass.states.get(sensor_id("estimated_battery_discharge_energy_daily")).state) == discharge
        assert await hass.config_entries.async_unload(entry.entry_id)
        await hass.async_block_till_done()
        return
    assert sensor_id("grid_import_energy_total") is None
    expected = {"output_power": 0, "ac_output_power": 0, "inverter_power": -487, "pv_energy_total": 0.1,
                "output_current": 1.2, "ac_output_current": 1.3, "inverter_load_current": 1.4}
    identities = {key: sensor_id(key) for key in expected}
    for key, value in expected.items():
        assert identities[key] is not None, key
        state = hass.states.get(identities[key])
        assert state is not None and float(state.state) == value, key
    energy = hass.states.get(identities["pv_energy_total"])
    for key, label in (("output_current", "Inverter Current"),
                       ("ac_output_current", "Grid Current"),
                       ("inverter_load_current", "Load Current")):
        assert registry.async_get(sensor_id(key)).original_name == label
        if upgrade:
            assert sensor_id(key) == old_current_ids[key]
    if upgrade:
        assert registry.async_get(sensor_id("ac_output_current")).name == "My grid current"
    assert energy.attributes["unit_of_measurement"] == "kWh"
    assert energy.attributes["state_class"] == "total_increasing"
    daily_id = sensor_id("estimated_load_energy_daily")
    daily = hass.states.get(daily_id)
    assert daily.attributes["source_key"] == "estimated_load_energy"
    assert daily.attributes["period_key"] == now.date().isoformat()
    assert float(daily.state) == (102.2785 if upgrade else 0)
    assert identities["pv_energy_total"] not in legacy_ids
    for key in ("pv_generation_sum", "pv_generation_day"):
        assert sensor_id(key) is None
    assert all(registry.async_get(entity_id) is None for entity_id in legacy_ids)
    assert registry.async_get(other_energy.entity_id) is not None
    if upgrade:
        assert identities["output_power"] == old_load_id
        assert registry.async_get(old_load_id).name == "My load"
    days_id = sensor_id("pv_operating_days")
    assert registry.async_get(days_id).entity_category.value == "diagnostic"
    assert registry.async_get(days_id).disabled_by is er.RegistryEntryDisabler.INTEGRATION
    registry.async_update_entity(days_id, disabled_by=None)

    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert {key: sensor_id(key) for key in expected} == identities
    days = hass.states.get(days_id)
    assert float(days.state) == 39
    assert days.attributes["unit_of_measurement"] == "d"
    assert days.attributes.get("device_class") != "energy"
    assert days.attributes.get("state_class") == "measurement"
    assert registry.async_get(other_energy.entity_id) is not None
    # A same-day restart and correct zero load do not erase already accumulated
    # energy. A new local day resets on the next valid measurement, then the
    # corrected MUST load measurement integrates at 1000 W -> 1 kWh per hour.
    assert float(hass.states.get(daily_id).state) == (102.2785 if upgrade else 0)
    now += timedelta(days=1)
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert float(hass.states.get(daily_id).state) == 0
    transport._registers[25215] = 1000
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert float(hass.states.get(sensor_id("output_power")).state) == 1000
    now += timedelta(hours=1)
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert float(hass.states.get(daily_id).state) == 1
    # PV3300 uses whole percent and a discharge/export-positive wire convention.
    # Test the real derived-energy entities, not only decoded register values.
    assert inverter.register_schema_name == "must_pv_ph18/pv3300.json"
    for raw_current, raw_battery, raw_grid, load, grid_voltage, expected_charge, expected_discharge in (
        (16, 844, 0, 750, 0, 0, 0.844),
        (-30, -1613, -1753, 0, 2050, 1.613, 0),
    ):
        now += timedelta(days=1)
        transport._registers.update({25205: 527, 25207: grid_voltage, 25215: load,
            25216: 14, 25273: raw_battery & 0xFFFF, 25274: raw_current & 0xFFFF,
            25214: raw_grid & 0xFFFF})
        await entry.runtime_data.async_refresh()
        await hass.async_block_till_done()
        for key, value in {"battery_current": -raw_current, "battery_power": -raw_battery,
                           "grid_power": -raw_grid, "load_percent": 14,
                           "battery_to_home_power": load if raw_battery > 0 else 0}.items():
            assert float(hass.states.get(sensor_id(key)).state) == value, key
        now += timedelta(hours=1)
        await entry.runtime_data.async_refresh()
        await hass.async_block_till_done()
        assert float(hass.states.get(sensor_id("estimated_battery_charge_energy_daily")).state) == expected_charge
        assert float(hass.states.get(sensor_id("estimated_battery_discharge_energy_daily")).state) == expected_discharge
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


@pytest.mark.parametrize(("section", "key", "value"), [
    ("data", "detected_model", "MUST PV1801"),
    ("data", "detected_driver", "modbus_smg"),
    ("data", "detection_confidence", "medium"),
    ("options", "driver_hint", "pi30"),
    ("snapshot", "effective_owner_key", "modbus_smg"),
    ("snapshot", "variant_key", "pv3300"),
    ("snapshot", "profile_name", "learned/must_controls.json"),
    ("snapshot", "register_schema_name", "learned/must_reads.json"),
    ("snapshot", "register_schema_name", "must_pv_ph18/pv3300.json"),
])
async def test_pv3300_cache_repair_preserves_other_bindings(hass, section, key, value):
    from custom_components.eybond_local.integration_metadata import _async_self_heal_must_pv3300_metadata

    snapshot = {"effective_owner_key": "must_pv_ph18", "variant_key": "pv_ph18",
                "profile_name": "must_pv_ph18/base.json", "register_schema_name": "must_pv_ph18/base.json"}
    data = {"detected_model": "MUST PV3300", "detected_driver": "must_pv_ph18",
            "detection_confidence": "high", "driver_hint": "auto"}
    options = {"effective_metadata_snapshot": snapshot, "poll_interval": 30}
    {"data": data, "options": options, "snapshot": snapshot}[section][key] = value
    entry = MockConfigEntry(domain=DOMAIN, version=5, data=data, options=options)
    entry.add_to_hass(hass)
    await _async_self_heal_must_pv3300_metadata(hass, entry)
    assert dict(entry.data) == data
    assert dict(entry.options) == options


@pytest.mark.parametrize(("model", "schema", "variant", "repaired"), [
    ("MUST PV18", "must_pv_ph18/base.json", "pv_ph18", False),
    ("MUST PV1800", "must_pv_ph18/base.json", "pv_ph18", True),
    ("MUST PV1800", "must_pv_ph18/pv18.json", "pv_ph18", False),
    ("MUST PH1800", "must_pv_ph18/base.json", "pv_ph18", False),
    ("MUST PV3900", "must_pv_ph18/base.json", "pv_ph18", True),
    ("MUST PV3900", "must_pv_ph18/pv3900.json", "pv3900", False),
    ("MUST PV3900", "must_pv_ph18/pv3300.json", "pv3300", False),
    ("MUST PV3901", "must_pv_ph18/base.json", "pv_ph18", False),
    ("MUST PH3900", "must_pv_ph18/base.json", "pv_ph18", False),
])
async def test_pv3900_cache_repair_only_retires_the_generic_binding(hass, model, schema, variant, repaired):
    from custom_components.eybond_local.integration_metadata import _async_self_heal_must_pv3300_metadata

    snapshot = {"effective_owner_key": "must_pv_ph18", "variant_key": variant,
                "profile_name": "must_pv_ph18/base.json", "register_schema_name": schema}
    data = {"detected_model": model, "detected_driver": "must_pv_ph18",
            "detection_confidence": "high", "driver_hint": "auto"}
    options = {"effective_metadata_snapshot": snapshot, "poll_interval": 30}
    entry = MockConfigEntry(domain=DOMAIN, version=5, data=data, options=options)
    entry.add_to_hass(hass)
    await _async_self_heal_must_pv3300_metadata(hass, entry)
    assert dict(entry.data) == data
    assert dict(entry.options) == ({"poll_interval": 30} if repaired else options)
