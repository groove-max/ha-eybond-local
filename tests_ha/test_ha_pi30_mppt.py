"""Existing RC2 PI30 MAX entries gain MPPT sensors after live detection."""

from homeassistant.helpers import entity_registry as er
from ha_test_helpers import MockConfigEntry

from custom_components.eybond_local.canonical_telemetry import project_canonical_telemetry
from custom_components.eybond_local.const import DOMAIN
from custom_components.eybond_local.drivers.pi30 import Pi30Driver
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.models import CollectorInfo, ProbeTarget, RuntimeSnapshot
from custom_components.eybond_local.telemetry import TypedTelemetryFrame, fold_driver_telemetry
from synthetic import SYNTHETIC_COLLECTOR_IP, SYNTHETIC_COLLECTOR_PN, SYNTHETIC_SERVER_IP


async def test_dual_mppt_upgrade_and_timeout(hass, fake_runtime, monkeypatch):
    from conftest import FakeRuntimeManager

    target = ProbeTarget(0x0102, 255, 0)
    replies = {
        "QPI": "PI30", "QID": "99000000000054", "QMN": "VMII-NXPW5KW",
        "QVFW": "VERFW:00079.04", "QFLAG": "EbkuvzlDajxygd", "QMOD": "L",
        "QPIRI": "230.0 44.3 230.0 50.0 44.3 0200 0200 48.0 46.0 42.0 56.4 54.0 2 030 010 1 1 1 1 01 0 0 54.0 0 1 46.0 10 44.0",
        "QPIGS": "240.9 49.9 229.8 49.9 2137 1931 023 429 53.00 007 048 0024 07.8 146.1 00.00 00000 00010110 00 00 01119 010",
        "QPIWS": "0" * 32, "QET": "NAK", "Q1": "NAK",
        "QMCHGCR": "010 020 030 040", "QMUCHGCR": "002 010 020 030",
    }
    second_online = True

    class Link(FixtureTransport):
        connected = True

        async def async_send_payload(self, payload, *, route):
            if payload.startswith(b"Q"):
                return await super().async_send_payload(payload, route=route)
            assert (route.devcode, route.collector_addr) == (1, 255)
            if payload.hex() == "05031195000ed09a":
                return bytes.fromhex("05031c03007c09f401ef055b0411022f0006000000fd08f4015909dc081a0020e6")
            assert payload.hex() == "050311d30002314a"
            if not second_online:
                raise TimeoutError
            return bytes.fromhex("0503043d0a4b0624af")

    transport = Link(
        registers=None, probe_target=target,
        command_responses={(target.devcode, 255, k): v for k, v in replies.items()},
    )
    driver = Pi30Driver()
    inverter = await driver.async_probe(transport, target)
    live = False
    frame = TypedTelemetryFrame.empty()
    state = {}

    async def refresh(self, *, poll_interval=None, managed_callback_target=None):
        nonlocal frame
        if not live:
            return RuntimeSnapshot(connected=False, values={})
        read = await driver.async_read_values(transport, inverter, runtime_state=state)
        frame = fold_driver_telemetry(
            frame, driver_key=driver.key, values=read.values,
            replace=False, removed_keys=read.removed_keys,
        )
        return RuntimeSnapshot(
            connected=True, inverter=inverter, telemetry=project_canonical_telemetry(frame),
            values=read.diagnostics,
            collector=CollectorInfo(remote_ip=SYNTHETIC_COLLECTOR_IP, collector_pn=SYNTHETIC_COLLECTOR_PN),
        )

    monkeypatch.setattr(FakeRuntimeManager, "async_refresh", refresh)
    entry = MockConfigEntry(
        domain=DOMAIN, version=5, title="VMII-NXPW5KW",
        unique_id=f"collector:{SYNTHETIC_COLLECTOR_PN}",
        data={
            "connection_type": "eybond", "connection_mode": "callback_listener",
            "server_ip": SYNTHETIC_SERVER_IP, "collector_ip": SYNTHETIC_COLLECTOR_IP,
            "collector_pn": SYNTHETIC_COLLECTOR_PN, "tcp_port": 8899, "udp_port": 58899,
            "driver_hint": "auto", "control_mode": "read_only",
            "connection_strategy": "callback_on_demand", "endpoint_control_policy": "external",
            "detected_driver": "pi30", "detected_model": "VMII-NXPW5KW",
            "detected_serial": "", "detection_confidence": "high",
        },
        options={
            "poll_interval": 30, "poll_mode": "auto",
            "effective_metadata_snapshot": {
                "effective_owner_key": "pi30", "variant_key": "pi30_max",
                "profile_name": "pi30_ascii/models/pi30_max.json",
                "register_schema_name": "pi30_ascii/models/pi30_max.json",
                "surface_key": "pi30_max_full", "candidate_keys": ["pi30_max_qflag"],
                "catalog_version": "2026.10.22", "resolution_level": "exact",
                "descriptor_revisions": ["pi30_max_qflag:8650d361461c1f31"],
                "confidence": "high",
            },
        },
    )
    entry.add_to_hass(hass)
    registry = er.async_get(hass)

    def entity_id(key):
        return registry.async_get_entity_id("sensor", DOMAIN, f"{entry.entry_id}_{key}")

    def reading(key):
        return hass.states.get(entity_id(key)).state

    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    original = entity_id("pv_power")
    assert original and not entity_id("pv2_input_power")
    live = True
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert entry.options["effective_metadata_snapshot"]["register_schema_name"] == inverter.register_schema_name
    assert entity_id("pv_power") == original
    assert float(reading("pv_power")) == 1139.6
    assert float(reading("pv1_input_voltage")) == 151.9
    assert float(reading("pv1_input_power")) == 1115
    assert float(reading("pv2_input_voltage")) == 262.1
    assert float(reading("pv2_input_power")) == 1611
    assert float(reading("pv_mppt_combined_power")) == 2726
    second_online = False
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert reading("pv2_input_power") == reading("pv_mppt_combined_power") == "unavailable"
    assert float(reading("battery_voltage")) == 53
    assert entry.data["control_mode"] == "read_only"
    assert await hass.config_entries.async_unload(entry.entry_id)
