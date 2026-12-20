"""The silent-callback acceptance path through the REAL Home Assistant lifecycle.

Everything Home Assistant owns is genuine here: the flow manager starts the
config flow, ``async_setup`` runs the real integration setup (which completes
the ownership handoff itself), the real coordinator builds the real runtime,
confirmed live evidence is persisted through the real config-entry update
path, and unload/reload go through ``hass.config_entries``. Only external
boundaries are faked: the collector is the scripted fake device over REAL
loopback sockets (``socket_enabled``), entity platform forwarding is trimmed,
and the host-network/local-IP probes are stubbed like the rest of this suite.

Deliberately NOT called anywhere in this test:
``_register_entry_callback_session_claim``,
``_persist_confirmed_session_protocol_from_runtime``,
``create_runtime_manager`` -- they all run only where production runs them.
"""

from __future__ import annotations

import asyncio
import dataclasses
import socket
from dataclasses import replace
from pathlib import Path
import sys

import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.core import HomeAssistant
from ha_test_helpers import MockConfigEntry

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[0]
for _path in (str(REPO_ROOT), str(HERE), str(REPO_ROOT / "tests" / "helpers")):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from custom_components.eybond_local.const import DOMAIN  # noqa: E402

from synthetic import SYNTHETIC_SERVER_IP  # noqa: E402

# Synthetic identity only (18 chars; heartbeat carries the 14-char prefix).
FULL_PN = "V001020SYN62344022"
HA_IP = "127.0.0.1"
ROUTE_IP = "127.0.0.2"
NAT_PEER_IP = "127.0.0.3"

_LIFECYCLE_TIMEOUT = 120.0


def _free_tcp_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


@pytest.mark.timeout(180)
@pytest.mark.parametrize("full_pn", [FULL_PN, "QE600000000001"])
async def test_active_scan_silent_callback_full_ha_lifecycle(
    hass: HomeAssistant, socket_enabled, full_pn: str
) -> None:
    # A genuine 14-character PN is not a truncated 18-character identity.
    # Like the issue #59 collector, it must still be certified through FC2,
    # then survive the real entry handoff, unload and silent reconnect below.
    from unittest.mock import patch

    from fake_collector import FakeCollectorService
    from fake_collector_lib import CollectorProfile, resolve_scenario

    import custom_components.eybond_local as integration
    from custom_components.eybond_local import config_flow as config_flow_module
    from custom_components.eybond_local.flows.config import (
        admission as config_admission,
    )
    from custom_components.eybond_local.connection.recovery_contract import (
        RecoveryContract,
    )
    from custom_components.eybond_local.onboarding.timeouts import (
        DEFAULT_ONBOARDING_TIMEOUT_POLICY,
    )
    from custom_components.eybond_local.passive_discovery import (
        get_callback_session_registry,
    )

    tcp_port = _free_tcp_port()
    service = FakeCollectorService(
        # The addressed UDP route and the source of the reverse TCP session are
        # deliberately different.  This is the routed/NAT acceptance case: the
        # peer is observable evidence only and must never replace the route.
        listen_ip=ROUTE_IP,
        udp_port=0,
        tcp_bind_ip=NAT_PEER_IP,
        heartbeat_interval=1.0,
        connect_timeout=2.0,
        udp_reply="",
        scenario=resolve_scenario(
            preset="collector_only",
            profile=CollectorProfile(pn=full_pn),
            set_29_mode="reboot_silent",
            first_heartbeat_delay=3600.0,  # FULLY silent from first contact
            pi30_mode="success",
        ),
    )
    await service.start()
    udp_port = int(service._udp_transport.get_extra_info("sockname")[1])

    fast_policy = replace(
        DEFAULT_ONBOARDING_TIMEOUT_POLICY,
        inbound_strong_identity_timeout=5.0,
        inbound_restart_disconnect_timeout=5.0,
        inbound_reconnect_timeout=1.5,
        callback_recovery_session_wait=8.0,
        callback_causality_lease_wait=3.0,
        callback_identity_session_wait=6.0,
    )

    entry = None
    boot = MockConfigEntry(
        domain=DOMAIN,
        title="EyeBond boot",
        unique_id="collector:E5000099990003",
        data={
            "connection_type": "eybond",
            "server_ip": SYNTHETIC_SERVER_IP,
            "collector_ip": "192.0.2.55",
            "collector_pn": "E5000099990003",
            # Independent of the flow's listener and of parallel HA test lanes.
            "tcp_port": _free_tcp_port(),
            "udp_port": 58899,
            "driver_hint": "auto",
        },
        options={},
    )
    observed_listener_token = ""
    try:
        loopback_interfaces = [
            {
                "name": "lo",
                "ip": "127.0.0.1",
                "label": "lo - 127.0.0.1",
                "network": "127.0.0.0/8",
                "broadcast": "127.255.255.255",
            }
        ]
        async def _active_scan(self) -> None:
                # Keep the HA flow-manager test bounded to one route while running
                # the REAL target detector: one set>server, exact-session FC=2 and
                # collector identification. The resulting typed observed session +
                # callback route must then cross admission/recovery/handoff into
                # runtime, where inverter-driver detection now belongs.
            from custom_components.eybond_local.onboarding.detection import (
                DiscoveryTarget,
                OnboardingDetector,
            )

            self._auto_config.update(
                {
                    "server_ip": HA_IP,
                    "tcp_port": tcp_port,
                    "udp_port": udp_port,
                    "discovery_target": ROUTE_IP,
                    "heartbeat_interval": 60,
                }
            )

            detector = OnboardingDetector(
                server_ip=HA_IP,
                tcp_port=tcp_port,
                udp_port=udp_port,
            )
            detected = await detector._async_detect_target(
                DiscoveryTarget(ip=ROUTE_IP, source="subnet_unicast"),
                discovery_timeout=0.5,
                connect_timeout=6.0,
                heartbeat_timeout=0.2,
            )
            assert detected.observed_session is not None
            assert detected.callback_route is not None
            assert detected.observed_session.peer_hint == NAT_PEER_IP
            assert detected.callback_route.trigger_target_ip == ROUTE_IP
            assert (
                detected.callback_route.trigger_target_ip
                != detected.observed_session.peer_hint
            )
            self._autodetect_results = {"0": detected}

        with patch.object(integration, "PLATFORMS", ()), patch(
            "custom_components.eybond_local.runtime.link.common._default_local_ip",
            return_value=HA_IP,
        ), patch(
            "custom_components.eybond_local.network_interfaces.get_ipv4_interfaces",
            return_value=loopback_interfaces,
        ), patch(
            "custom_components.eybond_local.network_interfaces.get_local_ip",
            return_value=HA_IP,
        ), patch.object(
            config_flow_module.EybondLocalConfigFlow, "_async_do_scan", _active_scan
        ), patch.object(
                config_admission, "_ONBOARDING_TIMEOUT_POLICY", fast_policy
        ), patch(
            "custom_components.eybond_local.connection.callback_identity."
            "DEFAULT_ONBOARDING_TIMEOUT_POLICY",
            fast_policy,
        ):
            # Boot the domain services (ownership registry + passive
            # discovery service). The passive listener binds deployment ports
            # in production; the OS/network boundary here is the TEST port, so
            # the service observes the same shared listener the flow and the
            # runtime use.
            boot.add_to_hass(hass)
            assert await hass.config_entries.async_setup(boot.entry_id)
            await hass.async_block_till_done()
            from custom_components.eybond_local.passive_discovery import (
                get_passive_callback_discovery,
            )

            discovery_service = get_passive_callback_discovery(hass)
            assert discovery_service is not None
            observed_listener_token = (
                await discovery_service.async_ensure_observed_listener(
                    "0.0.0.0", tcp_port
                )
            )

            # ---- 1-2. EVERY transition through the real flow manager -----
            flows = hass.config_entries.flow
            async def _menu(result, option):
                assert result["type"] is FlowResultType.MENU, result
                assert option in result["menu_options"], result["menu_options"]
                return await flows.async_configure(
                    result["flow_id"], {"next_step_id": option}
                )

            async def _drain_progress(result, expected_next=None):
                # Re-enter a show_progress step until it resolves, exactly like
                # the frontend polls it -- never touching the flow object. The
                # manager collapses progress_done into the next step, so keep
                # configuring until the type is no longer a progress result.
                while result["type"] in (
                    FlowResultType.SHOW_PROGRESS,
                    FlowResultType.SHOW_PROGRESS_DONE,
                ):
                    await hass.async_block_till_done()
                    result = await flows.async_configure(result["flow_id"])
                if expected_next is not None:
                    assert result["step_id"] == expected_next, result
                return result

            result = await flows.async_init(DOMAIN, context={"source": "user"})
            # user -> collector_network -> one active scan result -> admission
            # consent. The one-result shortcut must not jump to summary/create.
            for _ in range(12):
                if result["type"] in (
                    FlowResultType.SHOW_PROGRESS,
                    FlowResultType.SHOW_PROGRESS_DONE,
                ):
                    result = await _drain_progress(result)
                    continue
                if result["type"] is FlowResultType.MENU:
                    step = result["step_id"]
                    if step == "collector_network":
                        result = await _menu(result, "auto")
                    else:
                        result = await _menu(result, result["menu_options"][0])
                    continue
                break
            assert result["type"] is FlowResultType.FORM, result
            if result["step_id"] == "scan_results":
                # Select the only real candidate through the public form.  The
                # scan screen also carries refresh/advanced actions, so a single
                # device is intentionally not auto-submitted by the flow.
                selector_options = result["data_schema"].schema["result_key"].config[
                    "options"
                ]
                candidate_values = [
                    option["value"]
                    for option in selector_options
                    if not str(option["value"]).startswith("action:")
                ]
                assert candidate_values == ["0"], selector_options
                result = await flows.async_configure(
                    result["flow_id"], {"result_key": candidate_values[0]}
                )
            assert result["type"] is FlowResultType.FORM, result
            assert result["step_id"] == "verify_connection", result
            result = await flows.async_configure(result["flow_id"], {})
            result = await _drain_progress(result)

            # Drive summary/confirm to manager-owned entry creation.
            for _ in range(8):
                if result["type"] is FlowResultType.CREATE_ENTRY:
                    break
                if result["type"] in (
                    FlowResultType.SHOW_PROGRESS,
                    FlowResultType.SHOW_PROGRESS_DONE,
                ):
                    result = await _drain_progress(result)
                elif result["type"] is FlowResultType.MENU:
                    result = await _menu(
                        result,
                        "confirm"
                        if "confirm" in result["menu_options"]
                        else result["menu_options"][0],
                    )
                elif result["type"] is FlowResultType.FORM:
                    result = await flows.async_configure(
                        result["flow_id"],
                        {"poll_mode": "auto"}
                        if result["step_id"] == "confirm"
                        else {},
                    )
                else:
                    break

            # The FLOW MANAGER created the entry.
            assert result["type"] is FlowResultType.CREATE_ENTRY, result
            data = dict(result["data"])
            assert data["connection_strategy"] == "callback_on_demand"
            assert data["collector_ip"] == ROUTE_IP
            assert data["collector_ip"] != NAT_PEER_IP
            contract = RecoveryContract.from_entry_data(data)
            assert contract is not None and contract.callback_verified
            assert contract.callback_proof is not None
            assert contract.callback_proof.trigger_target == f"{ROUTE_IP}:{udp_port}"

            registry = get_callback_session_registry(hass)
            assert registry is not None

            # ---- 3. the FLOW MANAGER created the entry AND set it up. Real
            # setup completes the exact handoff -- the prepared
            # callback_recovery owner becomes the durable entry owner with no
            # unowned window and no manual claim call.
            entry = next(
                e
                for e in hass.config_entries.async_entries(DOMAIN)
                if e.unique_id == f"collector:{full_pn}"
            )
            await hass.async_block_till_done()
            assert entry.state is ConfigEntryState.LOADED
            assert registry.owner_for_pn(full_pn) == entry.entry_id

            # ---- 4-5. real coordinator/runtime; evidence via entry update -
            coordinator = entry.runtime_data
            deadline = asyncio.get_running_loop().time() + 45.0
            while True:
                await coordinator.async_refresh()
                snapshot = coordinator.data
                if (
                    snapshot is not None
                    and snapshot.connected
                    and snapshot.has_runtime_value("battery_voltage")
                    and entry.data.get("collector_confirmed_session_protocol")
                ):
                    break
                assert (
                    asyncio.get_running_loop().time() < deadline
                ), f"runtime never settled: {getattr(snapshot, 'last_error', None)}"
                await asyncio.sleep(0.5)

            assert (
                entry.data["collector_confirmed_session_protocol"] == "eybond_framed"
            )
            assert (
                entry.data["collector_confirmed_session_protocol_source"]
                == "live_session"
            )

            # ---- 6-8. Repeat the REAL lifecycle, not just a first reconnect.
            # Every round starts with a new fully silent socket and must regain
            # exact PN ownership without losing the user's connection settings.
            # Discovery may legitimately add collector metadata on later polls;
            # only user polling/control choices must remain byte-for-byte equal.
            option_keys = ("poll_mode", "poll_interval", "control_mode")
            original_options = {key: entry.options.get(key) for key in option_keys}
            for cycle in range(3):
                assert await hass.config_entries.async_unload(entry.entry_id)
                await hass.async_block_till_done()
                assert entry.state is ConfigEntryState.NOT_LOADED

                await service._close_tcp_only()
                service._last_discovery = None
                service.pre_rx_heartbeats = 0

                assert await hass.config_entries.async_setup(entry.entry_id)
                await hass.async_block_till_done()
                assert entry.state is ConfigEntryState.LOADED

                coordinator = entry.runtime_data
                deadline = asyncio.get_running_loop().time() + 45.0
                while True:
                    await coordinator.async_refresh()
                    snapshot = coordinator.data
                    if (
                        snapshot is not None
                        and snapshot.connected
                        and snapshot.has_runtime_value("battery_voltage")
                    ):
                        break
                    assert (
                        asyncio.get_running_loop().time() < deadline
                    ), f"silent reconnect {cycle} never settled: {getattr(snapshot, 'last_error', None)}"
                    await asyncio.sleep(0.5)

                assert getattr(service, "pre_rx_heartbeats", 0) == 0
                assert snapshot.runtime_value("battery_voltage") > 0
                assert "battery_voltage" not in snapshot.values
                assert registry.owner_for_pn(full_pn) == entry.entry_id
                assert {key: entry.options.get(key) for key in option_keys} == original_options
                assert entry.data["collector_ip"] == ROUTE_IP
                assert entry.data["connection_strategy"] == "callback_on_demand"
    finally:
        if entry is not None and entry.state is ConfigEntryState.LOADED:
            await hass.config_entries.async_unload(entry.entry_id)
            await hass.async_block_till_done()
        if boot.state is ConfigEntryState.LOADED:
            await hass.config_entries.async_unload(boot.entry_id)
            await hass.async_block_till_done()
        if observed_listener_token:
            try:
                from custom_components.eybond_local.passive_discovery import (
                    get_passive_callback_discovery,
                )

                discovery_service = get_passive_callback_discovery(hass)
            except Exception:
                discovery_service = None
            if discovery_service is not None:
                await discovery_service.async_release_observed_listener(
                    observed_listener_token
                )
        await service.stop()
