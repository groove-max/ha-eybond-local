"""Real HA UI/action, coordinator ownership and export for diagnostic overrides.

Only the device boundary is synthetic; physical stream framing has separate
unit tests. No sockets, user HA servers or inverter writes are involved.
"""

import asyncio
from dataclasses import replace
from html import unescape
from io import BytesIO
import json
import logging
from pathlib import Path
from unittest.mock import AsyncMock
from zipfile import ZipFile

import pytest

from custom_components.eybond_local.const import DOMAIN, SERVICE_RUN_DIAGNOSTIC_COMMANDS
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.link_models import EybondLinkRoute, RawSerialLinkRoute
from custom_components.eybond_local.models import CollectorInfo, ProbeTarget
from custom_components.eybond_local.payload.pi30 import build_request as pi30_request
from test_ha_config_flow import collector_entry
from synthetic import SYNTHETIC_OTHER_COLLECTOR_PN


SCRIPT = "driver modbus\nwire raw_modbus\ndevice_addr 1\nwrite_single 354 2\nread 354"
PAYLOAD_SCRIPT = (
    "driver raw\nwire fc4\ndevcode 1\ncollector_addr 255\ndevice_addr 1\n"
    "payload_hex 43 4D 53 47 06 49 4E 56 2D 48 42 0D"
)
MUST_READ = (
    "driver modbus\nwire fc4\ndevcode 1\ncollector_addr 255\ndevice_addr 4\n"
    "operation_timeout 5\nread 20000 2"
)


@pytest.fixture(autouse=True)
def enable_control_for_write_scenarios(hass, collector_entry):
    """Wire scenarios below deliberately execute explicitly confirmed commands."""
    hass.config_entries.async_update_entry(
        collector_entry, options={**collector_entry.options, "control_mode": "full"},
    )


class Device:
    connected = True

    def __init__(self, coordinator):
        self.coordinator = coordinator
        self.requests = []
        self.wait = None
        self.started = asyncio.Event()
        self.fixture = FixtureTransport(registers={354: 1}, command_responses=None,
                                        probe_target=ProbeTarget(0, 0, 1))

    def create_diagnostic_transport(self, wire, *, timeout):
        assert wire == "raw_modbus"
        assert timeout == 10
        return self

    def select_payload_route(self, route, *, payload_family):
        assert payload_family == "modbus_rtu"
        return RawSerialLinkRoute(protocol="modbus_rtu")

    async def async_send_payload(self, payload, *, route, request_timeout=None):
        assert self.coordinator._diagnostic_active
        assert self.coordinator._runtime_operation_lock.locked()
        assert isinstance(route, RawSerialLinkRoute)
        self.requests.append(payload)
        self.started.set()
        if self.wait is not None:
            await self.wait.wait()
        return await self.fixture.async_send_forward(payload, devcode=0, collector_addr=0)


class PayloadDevice(Device):
    response = b"\xab\xcd\xef"

    def create_diagnostic_transport(self, wire, *, timeout):
        assert wire == "fc4"
        assert timeout == 10
        return self

    async def async_send_payload(self, payload, *, route, request_timeout=None):
        assert self.coordinator._diagnostic_active
        assert self.coordinator._runtime_operation_lock.locked()
        assert route == EybondLinkRoute(devcode=1, collector_addr=255)
        self.requests.append(payload)
        self.started.set()
        if self.wait is not None:
            await self.wait.wait()
        return self.response


class Pi30Device(Device):
    def create_diagnostic_transport(self, wire, *, timeout):
        assert wire == "raw_pi30"
        assert timeout == 10
        return self

    def select_payload_route(self, route, *, payload_family):
        assert payload_family == "pi30_ascii"
        return RawSerialLinkRoute(protocol="pi30_ascii")

    async def async_send_payload(self, payload, *, route, request_timeout=None):
        assert self.coordinator._diagnostic_active
        assert self.coordinator._runtime_operation_lock.locked()
        assert route == RawSerialLinkRoute(protocol="pi30_ascii")
        self.requests.append(payload)
        return pi30_request("(PI30" if payload == pi30_request("QPI") else "(B")


class FramedPi30Device(Pi30Device):
    def create_diagnostic_transport(self, wire, *, timeout):
        assert wire == "fc4" and timeout == 5
        return self

    def select_payload_route(self, route, *, payload_family):
        assert payload_family == "pi30_ascii"
        return route

    async def async_send_payload(self, payload, *, route, request_timeout=None):
        assert route == EybondLinkRoute(devcode=0x0994, collector_addr=255)
        assert self.coordinator._runtime_operation_lock.locked()
        self.requests.append(payload)
        return pi30_request("(PI30" if payload == pi30_request("QPI") else "(B")


class MustDevice(Device):
    def create_diagnostic_transport(self, wire, *, timeout):
        assert wire == "fc4"
        assert timeout == 5
        return self

    def select_payload_route(self, route, *, payload_family):
        assert payload_family == "modbus_rtu"
        return route

    async def async_send_payload(self, payload, *, route, request_timeout=None):
        assert self.coordinator._runtime_operation_lock.locked()
        assert route == EybondLinkRoute(devcode=1, collector_addr=255)
        self.requests.append(payload)
        fixture = FixtureTransport(registers={20000: 10, 20001: 11}, command_responses=None,
                                   probe_target=ProbeTarget(1, 255, 4))
        return await fixture.async_send_payload(payload, route=route)


@pytest.mark.parametrize("outcome", ["connected", "offline", "timeout", "no_payload_route"])
async def test_diagnostic_read_on_idle_callback_entry(
    hass, hass_client_no_auth, collector_entry, fake_runtime, monkeypatch, outcome,
):
    """An unbound collector can acquire its normal callback before the first read."""
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    device = MustDevice(coordinator)
    active = None
    before = dict(collector_entry.data), dict(collector_entry.options)
    runtime = coordinator._runtime

    async def ensure(*, timeout):
        nonlocal active
        assert coordinator._diagnostic_active and coordinator._runtime_operation_lock.locked()
        assert 0 < timeout <= 10
        if outcome == "timeout":
            raise TimeoutError
        if outcome == "connected":
            active = device
        return outcome != "offline"

    attempt = AsyncMock(side_effect=ensure)
    monkeypatch.setattr(runtime, "async_ensure_collector_management_session", attempt, raising=False)
    monkeypatch.setattr(runtime, "diagnostic_link_transport", lambda: active, raising=False)
    options = hass.config_entries.options
    flow_id = (await options.async_init(collector_entry.entry_id))["flow_id"]
    flow = options._progress[flow_id]
    try:
        initial = await flow.async_step_diagnostic_commands()
        attempt.assert_not_awaited()
        result = await flow.async_step_diagnostic_commands({
            "diagnostic_commands": MUST_READ, "diagnostic_publish_download_copy": True,
        })
        attempt.assert_awaited_once()
        assert "callback" in initial["description_placeholders"]["diagnostic_connection"].lower()
        fields = result["description_placeholders"]
        markup = fields["diagnostic_download_markdown"]
        assert 'target="_blank"' in markup and " download>" in markup
        url = unescape(markup.split('href="', 1)[1].split('"', 1)[0])
        assert ".share.json?" in url
        assert fields["diagnostic_result_path"].endswith(".share.json")
        assert Path(fields["diagnostic_result_path"]).name in url
        client = await hass_client_no_auth()
        response = await client.get(url)
        assert response.status == 200
        assert "attachment" in response.headers["Content-Disposition"]
        artifact = json.loads(await response.text())
        assert "entry_id" not in artifact["context"]
        assert artifact["success"] is (outcome == "connected")
        if outcome == "connected":
            assert len(device.requests) == 1
            assert artifact["results"][0]["response"]["decimal"] == [10, 11]
            assert artifact["context"]["runtime_debug_after"]["transport_connected"]
            assert "callback" not in fields["diagnostic_connection"].lower()
        else:
            assert not device.requests
            assert artifact["results"] == []
            assert artifact["error"] == "collector_not_connected"
        assert not coordinator._diagnostic_active
        assert (dict(collector_entry.data), dict(collector_entry.options)) == before
    finally:
        options.async_abort(flow_id)
        await hass.config_entries.async_unload(collector_entry.entry_id)


@pytest.mark.parametrize("identity_changed", [False, True])
async def test_diagnostic_reselects_transport_after_waiting_for_poll(
    hass, collector_entry, fake_runtime, monkeypatch, identity_changed,
):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    device = MustDevice(coordinator)
    runtime = coordinator._runtime
    ensure = AsyncMock(return_value=False)
    monkeypatch.setattr(runtime, "async_ensure_collector_management_session", ensure, raising=False)
    active = None
    monkeypatch.setattr(runtime, "diagnostic_link_transport", lambda: active, raising=False)
    async with coordinator._runtime_operation_lock:
        pending = asyncio.create_task(coordinator.async_run_diagnostic_commands(commands=MUST_READ))
        for _ in range(5):
            await asyncio.sleep(0)
        assert coordinator._diagnostic_active and not pending.done()
        active = device
        if identity_changed:
            coordinator.data = replace(coordinator.data, collector=CollectorInfo(
                remote_ip="192.0.2.23", collector_pn=SYNTHETIC_OTHER_COLLECTOR_PN,
            ))
    if identity_changed:
        with pytest.raises(RuntimeError, match="diagnostic_identity_changed"):
            await pending
        assert not device.requests
    else:
        result = await pending
        assert result["success"] and len(device.requests) == 1
    ensure.assert_not_awaited()
    await hass.config_entries.async_unload(collector_entry.entry_id)


@pytest.mark.parametrize("block", ["inbound", "learning", "proxy", "recovery", "hold"])
async def test_diagnostic_callback_respects_route_ownership(
    hass, collector_entry, fake_runtime, monkeypatch, block,
):
    if block == "inbound":
        hass.config_entries.async_update_entry(
            collector_entry, data={**collector_entry.data, "connection_strategy": "inbound"},
        )
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    runtime = coordinator._runtime
    ensure = AsyncMock(return_value=False)
    with monkeypatch.context() as patch:
        patch.setattr(runtime, "async_ensure_collector_management_session", ensure, raising=False)
        if block == "learning":
            patch.setattr(runtime, "shadow_learning_route_running", lambda: True)
        elif block == "proxy":
            patch.setattr(runtime, "proxy_capture_route_running", lambda: True)
        elif block == "recovery":
            patch.setitem(coordinator.data.values, "shadow_learning_session_status", "restore_failed")
        elif block == "hold":
            patch.setattr(coordinator, "_async_cloud_learning_hold_reason", AsyncMock(return_value="held"))
        result = await coordinator.async_run_diagnostic_commands(commands=MUST_READ)
    ensure.assert_not_awaited()
    assert not result["results"] and result["output"] == "collector_not_connected"
    await hass.config_entries.async_unload(collector_entry.entry_id)


async def test_unload_during_diagnostic_callback_sends_no_command(
    hass, collector_entry, fake_runtime, monkeypatch,
):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    started = asyncio.Event()

    async def wait_for_callback(*, timeout):
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(coordinator._runtime, "async_ensure_collector_management_session",
                        wait_for_callback, raising=False)
    pending = asyncio.create_task(coordinator.async_run_diagnostic_commands(commands=MUST_READ))
    await asyncio.wait_for(started.wait(), 2)
    await hass.config_entries.async_unload(collector_entry.entry_id)
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert not coordinator._diagnostic_active
    assert not coordinator._runtime_operation_lock.locked()


@pytest.mark.parametrize("through_ui", [False, True])
async def test_raw_pi30_uses_existing_ui_service_and_redacted_download(
    hass, hass_client_no_auth, collector_entry, fake_runtime, monkeypatch, through_ui,
):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    device = Pi30Device(coordinator)
    monkeypatch.setattr(coordinator, "_diagnostic_link_transport", lambda: device)
    before = (dict(collector_entry.data), dict(collector_entry.options))
    script = "driver pi30\nwire raw_pi30\nascii QPI\nascii QMOD"
    flow_id = None
    try:
        if through_ui:
            options = hass.config_entries.options
            flow_id = (await options.async_init(collector_entry.entry_id))["flow_id"]
            flow = options._progress[flow_id]
            await flow.async_step_diagnostic_commands({
                "diagnostic_commands": script, "diagnostic_confirm_write": True,
                "diagnostic_publish_download_copy": True,
            })
            url = flow._diagnostic_commands_download_url
        else:
            response = await hass.services.async_call(
                DOMAIN, SERVICE_RUN_DIAGNOSTIC_COMMANDS,
                {"entry_id": collector_entry.entry_id, "commands": script,
                 "confirm_write": True, "publish_download_copy": True},
                blocking=True, return_response=True,
            )
            assert response["success"]
            url = response["download_url"]
        client = await hass_client_no_auth()
        response = await client.get(url)
        assert response.status == 200
        artifact = json.loads(await response.text())
        assert artifact["success"]
        assert artifact["context"]["requested_wire"] == "raw_pi30"
        assert artifact["context"]["connection_context_before"] == artifact["context"]["connection_context_after"]
        assert artifact["context"]["connection_context_before"]["configured_strategy"] == coordinator.connection_strategy
        assert [step["response"]["payload"] for step in artifact["results"]] == ["PI30", "B"]
        assert device.requests == [pi30_request("QPI"), pi30_request("QMOD")]
        assert not coordinator._diagnostic_active
        assert not coordinator._runtime_operation_lock.locked()
        assert (dict(collector_entry.data), dict(collector_entry.options)) == before
    finally:
        if flow_id:
            hass.config_entries.options.async_abort(flow_id)
        await hass.config_entries.async_unload(collector_entry.entry_id)


async def test_diagnostic_reconnect_blocks_during_capture_and_releases_on_cancel(
    hass, collector_entry, fake_runtime, monkeypatch,
):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    runtime = coordinator._runtime
    device = FramedPi30Device(coordinator)
    monkeypatch.setattr(coordinator, "_diagnostic_link_transport", lambda: device)
    monkeypatch.setattr(runtime, "diagnostic_tcp_session", lambda: ("test-socket", 8899), raising=False)
    started = asyncio.Event()

    async def waiting(**kwargs):
        started.set()
        await asyncio.Event().wait()

    reconnect = AsyncMock(side_effect=waiting)
    monkeypatch.setattr(runtime, "async_diagnostic_reconnect_tcp", reconnect, raising=False)

    async def run():
        return await coordinator.async_run_diagnostic_commands(commands="reconnect_tcp", confirm_write=True)

    try:
        with monkeypatch.context() as capture:
            capture.setattr(coordinator, "_proxy_capture_process_running", lambda: True)
            blocked = await run()
            assert blocked["results"][0]["error"] == "session_busy"
            reconnect.assert_not_awaited()
        task = asyncio.create_task(run())
        await asyncio.wait_for(started.wait(), timeout=2)
        await coordinator._async_cancel_diagnostic_run()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not coordinator._diagnostic_active
        assert not coordinator._runtime_operation_lock.locked()
        # A leaked endpoint-operation lease would block this second attempt.
        reconnect.side_effect = None
        reconnect.return_value = "reconnect_timeout"
        timed_out = await run()
        assert timed_out["results"][0]["error"] == "reconnect_timeout"
        assert not timed_out["success"] and device.requests == []
    finally:
        await hass.config_entries.async_unload(collector_entry.entry_id)


async def test_diagnostic_reconnect_ui_exports_only_fresh_socket_reads(
    hass, hass_client_no_auth, collector_entry, fake_runtime, monkeypatch,
):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    runtime = coordinator._runtime
    before = dict(collector_entry.data), dict(collector_entry.options)
    old, new = FramedPi30Device(coordinator), FramedPi30Device(coordinator)
    current = old
    monkeypatch.setattr(coordinator, "_diagnostic_link_transport", lambda: current)
    token = ("private-session-id", 8899)
    monkeypatch.setattr(runtime, "diagnostic_tcp_session", lambda: token, raising=False)

    async def reconnect(*, expected_session, timeout):
        nonlocal current
        assert expected_session == token and timeout == 30
        assert coordinator._diagnostic_active and coordinator._runtime_operation_lock.locked()
        current = new
        return "reconnected"

    monkeypatch.setattr(runtime, "async_diagnostic_reconnect_tcp", reconnect, raising=False)
    options = hass.config_entries.options
    flow_id = (await options.async_init(collector_entry.entry_id))["flow_id"]
    try:
        flow = options._progress[flow_id]
        await flow.async_step_diagnostic_commands({
            "diagnostic_commands": (
                "driver pi30\nwire fc4\ndevcode 0x0994\ncollector_addr 255\n"
                "device_addr 0\noperation_timeout 5\nreconnect_tcp\nascii QMOD\nascii QPI"
            ),
            "diagnostic_confirm_write": True, "diagnostic_publish_download_copy": True,
        })
        client = await hass_client_no_auth()
        response = await client.get(flow._diagnostic_commands_download_url)
        assert response.status == 200
        raw = await response.text()
        assert token[0] not in raw
        artifact = json.loads(raw)
        assert artifact["success"], artifact["output"]
        assert artifact["results"][0]["response"]["new_session_verified"]
        assert [r["response"]["payload"] for r in artifact["results"][1:]] == ["B", "PI30"]
        assert [e["line"] for e in artifact["context"]["wire_events"]] == [8, 9]
        assert old.requests == []
        assert new.requests == [pi30_request("QMOD"), pi30_request("QPI")]
        assert not coordinator._diagnostic_active
        assert not coordinator._runtime_operation_lock.locked()
        assert (dict(collector_entry.data), dict(collector_entry.options)) == before
    finally:
        hass.config_entries.options.async_abort(flow_id)
        await hass.config_entries.async_unload(collector_entry.entry_id)


@pytest.mark.parametrize("through_ui", [False, True])
@pytest.mark.parametrize("opaque", [False, True])
async def test_confirmed_override_runs_and_exports_without_changing_entry(
    hass, hass_client_no_auth, collector_entry, fake_runtime, monkeypatch, through_ui, opaque,
):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    device = PayloadDevice(coordinator) if opaque else Device(coordinator)
    script = PAYLOAD_SCRIPT if opaque else SCRIPT
    wire = "fc4" if opaque else "raw_modbus"
    monkeypatch.setattr(coordinator, "_diagnostic_link_transport", lambda: device)
    before = (dict(collector_entry.data), dict(collector_entry.options))
    flow_id = None
    try:
        if through_ui:
            options = hass.config_entries.options
            initial = await options.async_init(collector_entry.entry_id)
            flow_id = initial["flow_id"]
            flow = options._progress[flow_id]
            result = await flow.async_step_diagnostic_commands({
                "diagnostic_commands": script, "diagnostic_confirm_write": False,
                "diagnostic_publish_download_copy": True,
            })
            assert not result["errors"]
            assert "confirm_write" in flow._diagnostic_commands_output
            assert device.requests == []
            result = await flow.async_step_diagnostic_commands({
                "diagnostic_commands": script, "diagnostic_confirm_write": True,
                "diagnostic_publish_download_copy": True,
            })
            assert not result["errors"]
            assert f"wire: {wire}" in flow._diagnostic_commands_output
            url = flow._diagnostic_commands_download_url
        else:
            response = await hass.services.async_call(
                DOMAIN, SERVICE_RUN_DIAGNOSTIC_COMMANDS,
                {"entry_id": collector_entry.entry_id, "commands": script,
                 "confirm_write": True, "publish_download_copy": True},
                blocking=True, return_response=True,
            )
            assert response["success"]
            url = response["download_url"]
        if opaque:
            assert device.requests == [b"CMSG\x06INV-HB\r"]
        else:
            assert [request[1] for request in device.requests] == [6, 3]
        assert not coordinator._diagnostic_active
        assert not coordinator._runtime_operation_lock.locked()
        assert (dict(collector_entry.data), dict(collector_entry.options)) == before
        client = await hass_client_no_auth()
        response = await client.get(url)
        assert response.status == 200
        artifact = json.loads(await response.text())
        assert artifact["success"]
        assert artifact["context"]["requested_wire"] == wire
        assert len(artifact["context"]["wire_events"]) == (1 if opaque else 2)
        assert "entry_id" not in artifact["context"]
        if opaque:
            assert artifact["results"][-1]["response"] == {
                "raw_hex": "abcdef", "response_size": 3,
                "reply_status": "payload_received", "decode_status": "not_attempted",
            }
        else:
            assert artifact["results"][-1]["response"]["decimal"] == [2]
    finally:
        if flow_id:
            hass.config_entries.options.async_abort(flow_id)
        await hass.config_entries.async_unload(collector_entry.entry_id)


@pytest.mark.parametrize("opaque", [False, True])
async def test_unload_cancels_diagnostic_and_releases_runtime_lock(
    hass, collector_entry, fake_runtime, monkeypatch, opaque,
):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    device = PayloadDevice(coordinator) if opaque else Device(coordinator)
    device.wait = asyncio.Event()
    monkeypatch.setattr(coordinator, "_diagnostic_link_transport", lambda: device)
    pending = asyncio.create_task(coordinator.async_run_diagnostic_commands(
        commands=PAYLOAD_SCRIPT if opaque else SCRIPT, confirm_write=True,
    ))
    await asyncio.wait_for(device.started.wait(), 2)
    await hass.config_entries.async_unload(collector_entry.entry_id)
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert not coordinator._diagnostic_active
    assert not coordinator._runtime_operation_lock.locked()


@pytest.mark.parametrize("code", ["099E", "099E_extended", "09D5"])
async def test_saved_candidate_in_signed_support_zip_after_reload(
    hass, hass_client_no_auth, collector_entry, fake_runtime, monkeypatch, code,
):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    device = PayloadDevice(coordinator)
    if code == "099E_extended":
        fixture = json.loads((Path(__file__).resolve().parents[1]
                              / "tests/fixtures/protocol_candidates/issue82_099e_status.json")
                             .read_text(encoding="utf-8"))
        device.response = bytes.fromhex(fixture["response_hex"])
        script = PAYLOAD_SCRIPT
    elif code == "099E":
        body = bytes([0xAB] * 66)
        device.response = b"\xa1\xb2\xc3\xd4\xe5" + body + bytes([sum(body) & 255])
        script = PAYLOAD_SCRIPT
    else:
        body = b"\xa1\xb2\xc3\xd4\xe5" + bytes([0xAB] * 48)
        device.response = body + (sum(body) & 65535).to_bytes(2, "big") + b"\xfe"
        script = PAYLOAD_SCRIPT.rsplit("payload_hex", 1)[0] + "payload_hex eb90000100017c7f"
    monkeypatch.setattr(coordinator, "_diagnostic_link_transport", lambda: device)
    response = await coordinator.async_run_diagnostic_commands(commands=script, confirm_write=True)
    assert response["success"]
    assert len(device.requests) == 1
    # Persistence, not an in-memory last-result pointer; the replacement
    # coordinator has no diagnostic transport and must not rerun the command.
    assert await hass.config_entries.async_unload(collector_entry.entry_id)
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    reloaded = collector_entry.runtime_data
    await reloaded.async_export_support_package()
    client = await hass_client_no_auth()
    download = await client.get(reloaded.data.values["support_package_download_url"])
    assert download.status == 200
    with ZipFile(BytesIO(await download.read())) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        status = manifest["archive_members"]["diagnostic_evidence"]
        assert status["status"] == "included"
        assert status["identity_level"] == "collector_only"
        payload = json.loads(archive.read("evidence/diagnostic_run.json"))
        report = json.loads(archive.read("evidence/protocol_candidates.json"))
        observation = report["observations"][0]
        assert observation["vendor_code"] == code.split("_")[0]
        if code == "099E_extended":
            assert observation["expected_response_size"] == 84
            assert observation["body_size"] == 78
            assert observation["vendor_parse_body_size"] == 66
            assert observation["extension_size"] == 12
            assert observation["layout_evidence_url"] == fixture["source_url"].split("#")[0]
        assert not report["runtime_support_confirmed"]
        assert report["additional_requests_sent"] == 0
        assert payload["context"]["wire_events"][0]["response_hex"] == device.response.hex()
        assert payload["context"]["integration_build"]
    assert len(device.requests) == 1
    await hass.config_entries.async_unload(collector_entry.entry_id)


async def test_identity_change_during_diagnostic_does_not_bind_archive_cache(
    hass, hass_client_no_auth, collector_entry, fake_runtime, monkeypatch,
):
    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    device = PayloadDevice(coordinator)
    device.wait = asyncio.Event()
    monkeypatch.setattr(coordinator, "_diagnostic_link_transport", lambda: device)
    pending = asyncio.create_task(coordinator.async_run_diagnostic_commands(
        commands=PAYLOAD_SCRIPT, confirm_write=True, publish_download_copy=True,
    ))
    await asyncio.wait_for(device.started.wait(), 2)
    coordinator.data = replace(coordinator.data, collector=CollectorInfo(
        remote_ip="192.0.2.23", collector_pn=SYNTHETIC_OTHER_COLLECTOR_PN,
    ))
    device.wait.set()
    result = await pending
    client = await hass_client_no_auth()
    response = await client.get(result["download_url"])
    payload = json.loads(await response.text())
    assert payload["context"]["support_archive_cache_status"] == "identity_unavailable_or_changed"
    assert result["success"]  # The independent diagnostic result is preserved.
    await hass.config_entries.async_unload(collector_entry.entry_id)


@pytest.mark.parametrize("finish", ["complete", "cancel", "unload"])
async def test_diagnostic_waits_for_existing_poll_without_extra_requests(
    hass, hass_client_no_auth, collector_entry, fake_runtime, monkeypatch, caplog, finish,
):
    from custom_components.eybond_local.runtime.coordinator import diagnostics

    assert await hass.config_entries.async_setup(collector_entry.entry_id)
    await hass.async_block_till_done()
    coordinator = collector_entry.runtime_data
    snapshot = coordinator.data
    device = PayloadDevice(coordinator)
    entered, release = asyncio.Event(), asyncio.Event()
    ticks = [100.0]
    caplog.set_level(logging.DEBUG, logger="custom_components.eybond_local.runtime.coordinator")
    monkeypatch.setattr(diagnostics, "monotonic", lambda: ticks[0])
    monkeypatch.setattr(coordinator, "_diagnostic_link_transport", lambda: device)

    async def slow_poll(**kwargs):
        entered.set()
        await release.wait()
        return snapshot

    monkeypatch.setattr(coordinator, "_async_update_data_with_runtime_lock", slow_poll)
    poll = asyncio.create_task(coordinator._async_update_data())
    pending = unload = None
    try:
        await asyncio.wait_for(entered.wait(), 2)
        pending = asyncio.create_task(coordinator.async_run_diagnostic_commands(
            commands=PAYLOAD_SCRIPT, confirm_write=True, publish_download_copy=True,
        ))
        for _ in range(20):
            await asyncio.sleep(0)
            if "waiting for runtime ownership" in caplog.text:
                break
        assert coordinator._diagnostic_active
        assert "waiting for runtime ownership" in caplog.text
        assert not pending.done()
        assert device.requests == []
        assert await coordinator._async_update_data() is snapshot
        ticks[0] += 3.0
        if finish == "unload":
            unload = asyncio.create_task(hass.config_entries.async_unload(collector_entry.entry_id))
        elif finish == "cancel":
            pending.cancel()
        if finish != "complete":
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(pending, 2)
            assert device.requests == []
            assert not coordinator._diagnostic_active
            # Cancelling queued diagnostics cannot steal the poll's lock.
            assert coordinator._runtime_operation_lock.locked()
            assert not poll.done()
            assert "cancelled phase=runtime_lock_wait" in caplog.text
            if unload is not None:
                assert not unload.done()
                assert coordinator._runtime.stopped == 0
        release.set()
        await asyncio.wait_for(poll, 2)
        if finish == "complete":
            response = await asyncio.wait_for(pending, 2)
            assert response["success"]
            assert len(device.requests) == 1
            timing = {"runtime_lock_wait_ms": 3000, "scenario_ms": 0}
            assert response["context"]["coordinator_timing"] == timing
            client = await hass_client_no_auth()
            download = await client.get(response["download_url"])
            assert download.status == 200
            artifact = json.loads(await download.text())
            assert artifact["context"]["coordinator_timing"] == timing
            assert "export wait finished completed=True" in caplog.text
        if unload is not None:
            assert await asyncio.wait_for(unload, 2)
            assert "shutdown=True owns_poll=False" in caplog.text
        assert not coordinator._runtime_operation_lock.locked()
    finally:
        release.set()
        tasks = [task for task in (poll, pending, unload) if task is not None]
        if pending is not None and not pending.done():
            pending.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if unload is None:
            await hass.config_entries.async_unload(collector_entry.entry_id)
