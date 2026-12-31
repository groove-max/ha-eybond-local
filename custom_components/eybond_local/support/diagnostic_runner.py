"""Sequential executor for the diagnostic command runner.

Home-Assistant-independent core: it takes a parsed scenario plus a
:class:`DiagnosticRuntimeContext` (transport, active driver/target defaults,
connection check, action defaults) and runs the commands one at a time, building
both a structured result and a human-readable text rendering.

The per-entry lock, task registration, and config-entry plumbing live in the
coordinator, which owns per-entry state. This module only guarantees that
``asyncio.CancelledError`` (unload/cancellation) propagates without leaving the
run in a half-applied state, and that no transport operation runs until the
whole scenario has been validated.
"""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import datetime, timezone

from ..models import ProbeTarget
from ..collector.transport.diagnostic_pi30 import DiagnosticPi30Session
from ..payload.pi30 import build_request as build_pi30_request
from ..payload.pi30 import (
    parse_charge_choices_sample,
    parse_qbeqi_sample, parse_qdi_sample, parse_qled_sample, parse_qpigs2_sample, parse_qpiri_max_sample,
)
from .diagnostic_commands import (
    AsciiCommand,
    Command,
    Directives,
    PayloadCommand,
    ReadCommand,
    ReconnectTcpCommand,
    ScenarioError,
    SleepCommand,
    WriteBitCommand,
    WriteCommand,
    ParsedScenario,
    parse_scenario,
)
from .diagnostic_targets import (
    AsciiOutcome,
    WriteBitOutcome,
    build_diagnostic_target,
    has_diagnostic_target,
    supported_kinds_for_driver,
)
from .diagnostic_wire import DiagnosticTraceTransport


_PI30_PREVIEWS = {
    "QPIRI": ("max_settings_sample", parse_qpiri_max_sample),
    "QPIGS2": ("pv2_sample", parse_qpigs2_sample),
    "QBEQI": ("equalization_sample", parse_qbeqi_sample),
    "QLED": ("led_sample", parse_qled_sample),
    "QDI": ("defaults_sample", parse_qdi_sample),
    "QMCHGCR": ("total_charge_choices_a", parse_charge_choices_sample),
    "QMUCHGCR": ("ac_charge_choices_a", parse_charge_choices_sample),
}


class DiagnosticRunError(Exception):
    """Raised for non-line runtime preconditions (e.g. collector not connected)."""


_EYBOND_DEVCODE_MAX = 0xFFFF
_EYBOND_COLLECTOR_ADDR_MAX = 0xFF
_MODBUS_DEVICE_ADDR_MAX = 0xFF
_MODBUS_READ_MAX_REGISTERS = 125
_MODBUS_WRITE_MAX_REGISTERS = 123
_MODBUS_REGISTER_SPACE_SIZE = 0x10000


def _default_clock() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True, slots=True)
class DiagnosticRuntimeContext:
    """Everything the runner needs from the live integration runtime."""

    transport: object
    active_driver_key: str | None = None
    active_probe_target: ProbeTarget | None = None
    configured_driver_hint: str | None = None
    driver_default_probe_target: Callable[[str], ProbeTarget | None] = lambda key: None
    is_connected: Callable[[], bool] = lambda: True
    entry_id: str = ""
    integration_version: str = ""
    catalog_detection: dict | None = None
    runtime_debug: dict | None = None
    default_stop_on_error: bool = True
    default_operation_timeout: float | None = None
    confirm_write: bool = False
    is_read_only: Callable[[], bool] = lambda: False
    clock: Callable[[], datetime] = _default_clock
    acquire_read_transport: Callable[[], Awaitable[object | None]] | None = None
    reconnect_tcp: Callable[[], Awaitable[tuple[str, object | None]]] | None = None


@dataclass(frozen=True, slots=True)
class DiagnosticRunResult:
    success: bool
    output: str
    results: list[dict]
    context: dict
    started_at: str
    finished_at: str
    error: str | None = None


@dataclass(frozen=True, slots=True)
class _PreparedRun:
    commands: tuple[Command, ...]
    is_read_only: Callable[[], bool]
    driver_key: str
    driver_source: str
    probe_target: ProbeTarget
    target: object
    stop_on_error: bool
    operation_timeout: float | None
    transport: DiagnosticTraceTransport


# --- Resolution -----------------------------------------------------------


def _resolve_driver(
    directives: Directives, context: DiagnosticRuntimeContext
) -> tuple[str, str]:
    """Return (driver_key, driver_source)."""

    if directives.driver:
        driver_key, source = directives.driver, "scenario_override"
    elif context.active_driver_key:
        driver_key, source = context.active_driver_key, "active_runtime"
    elif context.configured_driver_hint and context.configured_driver_hint != "auto":
        driver_key, source = context.configured_driver_hint, "configured_hint"
    else:
        raise ScenarioError(
            "driver is required: no active runtime driver; add a 'driver' directive"
        )

    if not has_diagnostic_target(driver_key):
        # Refine the message only on the error path (avoids importing the driver
        # registry for the common, valid case).
        try:
            from ..drivers.registry import get_driver

            get_driver(driver_key)
        except KeyError:
            raise ScenarioError(f"driver '{driver_key}' is not a known driver")
        except Exception:  # pragma: no cover - registry import guard
            pass
        raise ScenarioError(
            f"driver '{driver_key}' does not support diagnostic commands"
        )
    return driver_key, source


def _resolve_probe_target(
    scenario: ParsedScenario,
    driver_key: str,
    context: DiagnosticRuntimeContext,
) -> ProbeTarget:
    directives = scenario.directives
    # Opaque payloads must not silently borrow a live driver's target or
    # choose raw UART based on its state. Address the confirmed FC4 path.
    if driver_key == "raw":
        if directives.driver != "raw" or directives.wire != "fc4":
            raise ScenarioError("raw payloads require explicit driver raw and wire fc4")
        if any(value is None for value in (
            directives.devcode, directives.collector_addr, directives.device_addr,
        )):
            raise ScenarioError("raw payloads require explicit devcode, collector_addr and device_addr")
    base = None if driver_key == "raw" else context.active_probe_target
    if base is None and driver_key != "raw":
        base = context.driver_default_probe_target(driver_key)

    def pick(field_name: str, override: int | None) -> int | None:
        if override is not None:
            return override
        if base is not None:
            return getattr(base, field_name)
        return None

    devcode = pick("devcode", directives.devcode)
    collector_addr = pick("collector_addr", directives.collector_addr)
    device_addr = pick("device_addr", directives.device_addr)
    if directives.wire in {"raw_modbus", "raw_pi30"}:
        # Raw RTU has a slave id; PI30 has none. Neither uses EyeBond addresses.
        devcode = 0 if devcode is None else devcode
        collector_addr = 0 if collector_addr is None else collector_addr
        if directives.wire == "raw_pi30":
            device_addr = 0 if device_addr is None else device_addr

    for name, value in (
        ("devcode", devcode),
        ("collector_addr", collector_addr),
        ("device_addr", device_addr),
    ):
        if value is None:
            raise ScenarioError(
                f"{name} is required: no active runtime target; "
                f"add a '{name}' directive"
            )
    _check_route_wire_limits(
        driver_key=driver_key,
        devcode=int(devcode),
        collector_addr=int(collector_addr),
        device_addr=int(device_addr),
        directive_lines=scenario.directive_lines,
    )
    return ProbeTarget(
        devcode=int(devcode),
        collector_addr=int(collector_addr),
        device_addr=int(device_addr),
    )


def _check_route_wire_limits(
    *,
    driver_key: str,
    devcode: int,
    collector_addr: int,
    device_addr: int,
    directive_lines: dict[str, int],
) -> None:
    if devcode > _EYBOND_DEVCODE_MAX:
        raise ScenarioError(
            f"devcode must be between 0 and {_EYBOND_DEVCODE_MAX}",
            line=directive_lines.get("devcode"),
        )
    if collector_addr > _EYBOND_COLLECTOR_ADDR_MAX:
        raise ScenarioError(
            f"collector_addr must be between 0 and {_EYBOND_COLLECTOR_ADDR_MAX}",
            line=directive_lines.get("collector_addr"),
        )
    if driver_key in {"modbus", "modbus_smg"} and device_addr > _MODBUS_DEVICE_ADDR_MAX:
        raise ScenarioError(
            f"device_addr must be between 0 and {_MODBUS_DEVICE_ADDR_MAX} "
            "for driver 'modbus_smg'",
            line=directive_lines.get("device_addr"),
        )


def _check_command_support(
    commands: tuple[Command, ...], driver_key: str
) -> None:
    supported = supported_kinds_for_driver(driver_key)
    for command in commands:
        needs = command.requires
        if needs is not None and needs not in supported:
            raise ScenarioError(
                f"command '{needs}' is not supported by driver '{driver_key}'",
                line=command.line,
            )


def _check_command_wire_limits(
    commands: tuple[Command, ...],
    driver_key: str,
) -> None:
    if driver_key not in {"modbus", "modbus_smg"}:
        return
    for command in commands:
        if isinstance(command, ReadCommand):
            if command.count > _MODBUS_READ_MAX_REGISTERS:
                raise ScenarioError(
                    f"read count must not exceed {_MODBUS_READ_MAX_REGISTERS}",
                    line=command.line,
                )
            if command.register + command.count > _MODBUS_REGISTER_SPACE_SIZE:
                raise ScenarioError(
                    "read range exceeds register 65535",
                    line=command.line,
                )
        elif isinstance(command, WriteCommand):
            if len(command.values) > _MODBUS_WRITE_MAX_REGISTERS:
                raise ScenarioError(
                    f"write count must not exceed {_MODBUS_WRITE_MAX_REGISTERS}",
                    line=command.line,
                )
            if command.register + len(command.values) > _MODBUS_REGISTER_SPACE_SIZE:
                raise ScenarioError(
                    "write range exceeds register 65535",
                    line=command.line,
                )


_MUTATING_COMMANDS = frozenset({"write", "write_bit", "ascii", "payload"})
_READ_ONLY_ERROR = "Read only mode does not allow commands that may change device settings"


def _check_write_confirmation(
    commands: tuple[Command, ...], context: DiagnosticRuntimeContext
) -> None:
    """Require confirmation before any command that may mutate the device.

    Raw ASCII protocols do not carry a trustworthy read/write classification:
    strings such as ``QPIGS`` are reads while commands such as ``POP`` can
    change inverter settings. Treat every free-form ASCII command as
    potentially mutating instead of maintaining an incomplete allowlist.
    """

    for command in commands:
        if command.requires not in _MUTATING_COMMANDS:
            continue
        if context.is_read_only():
            raise ScenarioError(_READ_ONLY_ERROR, line=command.line)
        if not context.confirm_write:
            raise ScenarioError(
                "scenario contains a command that may change device settings; "
                "set confirm_write=true to run it",
                line=command.line,
            )


async def _prepare(scenario: ParsedScenario, context: DiagnosticRuntimeContext) -> _PreparedRun:
    driver_key, driver_source = _resolve_driver(scenario.directives, context)
    probe_target = _resolve_probe_target(scenario, driver_key, context)
    _check_command_support(scenario.commands, driver_key)
    _check_command_wire_limits(scenario.commands, driver_key)
    _check_write_confirmation(scenario.commands, context)

    stop_on_error = (
        scenario.directives.stop_on_error
        if scenario.directives.stop_on_error is not None
        else context.default_stop_on_error
    )
    operation_timeout = (
        scenario.directives.operation_timeout
        if scenario.directives.operation_timeout is not None
        else context.default_operation_timeout
    )
    if operation_timeout is not None and (
        not math.isfinite(operation_timeout) or operation_timeout <= 0
    ):
        raise ScenarioError("operation_timeout must be finite and positive")
    wire = scenario.directives.wire
    if wire == "raw_pi30" and driver_key != "pi30":
        raise ScenarioError("raw_pi30 requires driver pi30")
    if wire == "raw_pi30":
        for command in scenario.commands:
            if isinstance(command, AsciiCommand):
                try:
                    DiagnosticPi30Session.validate_request(build_pi30_request(command.command))
                except ValueError as exc:
                    raise ScenarioError(str(exc), line=command.line) from exc
    if wire == "raw_modbus":
        if driver_key not in {"modbus", "modbus_smg"}:
            raise ScenarioError("raw_modbus requires driver modbus or modbus_smg")
        if not 1 <= probe_target.device_addr <= 247:
            raise ScenarioError("raw_modbus device_addr must be between 1 and 247 (no broadcast)")
    if wire != "auto":
        operation_timeout = operation_timeout or 10.0
        if operation_timeout > 120:
            raise ScenarioError("explicit wire operation_timeout must not exceed 120 seconds")

    # Only validated register reads may wake an idle callback. Never reconnect
    # after a command, or on behalf of an opaque or potentially mutating run.
    link = context.transport
    if not context.is_connected():
        if (
            context.acquire_read_transport is None
            or not any(isinstance(cmd, ReadCommand) for cmd in scenario.commands)
            or not all(isinstance(cmd, (ReadCommand, SleepCommand)) for cmd in scenario.commands)
        ):
            raise DiagnosticRunError("collector_not_connected")
        link = await context.acquire_read_transport()
        if not getattr(link, "connected", False):
            raise DiagnosticRunError("collector_not_connected")
    try:
        transport = DiagnosticTraceTransport(link, wire=wire,
                                             timeout=operation_timeout or 10.0)
    except (ConnectionError, TypeError, ValueError) as exc:
        raise ScenarioError(str(exc)) from exc
    target = build_diagnostic_target(
        driver_key, transport, probe_target, retry_reads=wire == "auto",
    )
    return _PreparedRun(
        is_read_only=context.is_read_only,
        commands=scenario.commands,
        driver_key=driver_key,
        driver_source=driver_source,
        probe_target=probe_target,
        target=target,
        stop_on_error=stop_on_error,
        operation_timeout=operation_timeout,
        transport=transport,
    )


# --- Execution ------------------------------------------------------------


async def _maybe_timeout(coro, timeout: float | None):
    """Await ``coro`` with an optional per-operation timeout."""

    if timeout is None:
        return await coro
    return await asyncio.wait_for(coro, timeout)


async def _execute_command(
    command: Command, target: object, timeout: float | None
) -> tuple[dict, dict]:
    """Return (request, response) dicts for one command, raising on failure."""

    if isinstance(command, ReadCommand):
        read = target.read_input if command.function == 4 else target.read_holding
        words = await _maybe_timeout(
            read(command.register, command.count), timeout
        )
        decimal, hexwords, ascii_repr = _format_words(words)
        request = {"register": command.register, "count": command.count}
        if command.function == 4:
            request["function"] = 4
        response = {
            "register": command.register,
            "count": command.count,
            "decimal": decimal,
            "hex": hexwords,
            "ascii": ascii_repr,
        }
        return request, response

    if isinstance(command, WriteCommand):
        operation = (target.write_single(command.register, command.values[0])
                     if command.single else target.write_holding(command.register, list(command.values)))
        await _maybe_timeout(
            operation, timeout
        )
        request = {
            "register": command.register,
            "values": list(command.values),
            "count": len(command.values),
        }
        if command.single:
            request["function"] = 6
        return request, {"register": command.register, "written": len(command.values)}

    if isinstance(command, WriteBitCommand):
        outcome: WriteBitOutcome = await _maybe_timeout(
            target.write_bit(command.register, command.bit_index, command.bit_value),
            timeout,
        )
        request = {
            "register": outcome.register,
            "bit_index": outcome.bit_index,
            "bit_value": outcome.bit_value,
            "mask": f"0x{outcome.mask:04X}",
        }
        response = {
            "before": {"decimal": outcome.before, "hex": f"0x{outcome.before:04X}"},
            "written": {"decimal": outcome.written, "hex": f"0x{outcome.written:04X}"},
        }
        return request, response

    if isinstance(command, AsciiCommand):
        outcome: AsciiOutcome = await _maybe_timeout(
            target.send_ascii(command.command, request_timeout=timeout), timeout
        )
        request = {"command": command.command}
        response = {
            "raw_hex": outcome.raw.hex(),
            "payload": outcome.payload,
            "decode_error": outcome.decode_error,
        }
        return request, response

    if isinstance(command, PayloadCommand):
        raw = await _maybe_timeout(
            target.send_payload(command.payload, request_timeout=timeout), timeout,
        )
        # A reply is transport evidence, not an acknowledgement of a setting.
        return {"raw_hex": command.payload.hex()}, {
            "raw_hex": raw.hex(), "response_size": len(raw),
            "reply_status": "payload_received" if raw else "empty_reply",
            "decode_status": "not_attempted",
        }

    if isinstance(command, SleepCommand):
        # Sleep is a deliberate delay, not a transport operation: it is not
        # wrapped by operation_timeout.
        await asyncio.sleep(command.milliseconds / 1000.0)
        return {"milliseconds": command.milliseconds}, {"milliseconds": command.milliseconds}

    raise DiagnosticRunError(f"unhandled_command:{type(command).__name__}")  # pragma: no cover


async def _execute(
    prepared: _PreparedRun, *, check_pi30_reply: bool = False,
) -> tuple[list[dict], bool]:
    results: list[dict] = []
    success = True
    for command in prepared.commands:
        prepared.transport.line = command.line
        start = time.monotonic()
        step: dict = {
            "line": command.line,
            "command": command.source,
            "kind": command.kind,
            "status": "ok",
            "duration_ms": 0,
            "request": {},
            "response": {},
            "error": None,
        }
        try:
            # The mode can change while an earlier read or sleep is in flight.
            if command.requires in _MUTATING_COMMANDS and prepared.is_read_only():
                raise DiagnosticRunError(_READ_ONLY_ERROR)
            request, response = await _execute_command(
                command, prepared.target, prepared.operation_timeout
            )
            step["request"] = request
            step["response"] = response
            if (prepared.driver_key == "pi30" and isinstance(command, AsciiCommand)
                    and not response["decode_error"]):
                if preview := _PI30_PREVIEWS.get(command.command):
                    name, decode = preview
                    if sample := decode(response["payload"] or ""):
                        response[name] = sample
            if check_pi30_reply and isinstance(command, AsciiCommand):
                # A complete FC4 frame can still carry zero inverter bytes.
                # Keep the wire evidence, but don't report a recovered read.
                if not response["raw_hex"]:
                    raise DiagnosticRunError("empty_payload")
                if response["decode_error"] or not response["payload"]:
                    raise DiagnosticRunError("invalid_pi30_reply")
                if response["payload"] in {"NAK", "NOA", "ERCRC"}:
                    raise DiagnosticRunError("pi30_rejected")
        except asyncio.TimeoutError:
            step["status"] = "error"
            step["error"] = "operation_timeout"
            success = False
        except Exception as exc:  # noqa: BLE001 - report any device/transport error per step
            step["status"] = "error"
            step["error"] = str(exc) or type(exc).__name__
            success = False
        finally:
            step["duration_ms"] = int((time.monotonic() - start) * 1000)
        results.append(step)
        if step["status"] == "error" and prepared.stop_on_error:
            break
    return results, success


# --- Formatting -----------------------------------------------------------


def _format_words(words: list[int]) -> tuple[list[int], list[str], str | None]:
    decimal = [int(w) for w in words]
    hexwords = [f"0x{int(w) & 0xFFFF:04X}" for w in words]
    raw = b"".join((int(w) & 0xFFFF).to_bytes(2, "big") for w in words)
    text = "".join(chr(b) for b in raw if 0x20 <= b <= 0x7E)
    return decimal, hexwords, (text or None)


def _render_text(prepared: _PreparedRun, results: list[dict]) -> str:
    lines: list[str] = []
    lines.append(f"driver: {prepared.driver_key} ({prepared.driver_source})")
    lines.append(f"wire: {prepared.transport.wire}")
    pt = prepared.probe_target
    lines.append(
        f"route: devcode={pt.devcode} collector_addr={pt.collector_addr} "
        f"device_addr={pt.device_addr}"
    )
    lines.append("")
    for step in results:
        lines.append(f"[{step['line']}] {step['command']}")
        lines.append(f"status: {step['status']}")
        lines.append(f"duration_ms: {step['duration_ms']}")
        if step["status"] == "error":
            lines.append(f"error: {step['error']}")
        if step["response"]:
            _render_step_body(step, lines)
        lines.append("")
    return "\n".join(lines).rstrip("\n") + "\n"


def _render_step_body(step: dict, lines: list[str]) -> None:
    kind = step["kind"]
    response = step["response"]
    if kind == "modbus_read":
        lines.append("decimal: " + " ".join(str(v) for v in response["decimal"]))
        lines.append("hex: " + " ".join(response["hex"]))
        if response.get("ascii"):
            lines.append(f'ascii: "{response["ascii"]}"')
    elif kind == "modbus_write":
        request = step["request"]
        lines.append(
            f"register: {request['register']} values: "
            + " ".join(str(v) for v in request["values"])
        )
    elif kind == "modbus_write_bit":
        before = response["before"]
        written = response["written"]
        lines.append(f"mask: {step['request']['mask']}")
        lines.append(f"before: {before['decimal']} ({before['hex']})")
        lines.append(f"written: {written['decimal']} ({written['hex']})")
    elif kind == "ascii":
        if response.get("payload") is not None:
            lines.append(f"payload: {response['payload']}")
        if response.get("decode_error"):
            lines.append(f"decode_error: {response['decode_error']}")
        if sample := response.get("pv2_sample"):
            lines.append(f"PV2 (0991/1901): {sample['current_a']} A, "
                         f"{sample['voltage_v']} V, {sample['power_w']} W")
        if eq := response.get("equalization_sample"):
            lines.append(
                f"Equalization (0991/1901): enabled={eq['enabled']}, active={eq['active']}, "
                f"{eq['voltage_v']} V, max {eq['max_current_a']} A, "
                f"{eq['duration_min']} min every {eq['period_days']} days, "
                f"timeout {eq['timeout_min']} min, elapsed {eq['elapsed_h']} h"
            )
        if settings := response.get("max_settings_sample"):
            minutes = settings["cv_stage_limit_min"]
            discharge = settings["discharge_limit_a"]
            cv = "automatic" if minutes is None else f"{minutes} min"
            limit = "disabled" if discharge is None else f"{discharge} A"
            lines.append(
                f"Configured (48 V MAX layout, not allowed ranges): "
                f"max charge AC {settings['max_ac_charge_current_a']} A / "
                f"total {settings['max_charge_current_a']} A, CV time {cv}, "
                f"operation logic code {settings['operation_logic_code']}, discharge limit {limit}"
            )
        if defaults := response.get("defaults_sample"):
            lines.append(
                f"Defaults (097C/0991/1901), not active settings or allowed ranges: "
                f"output {defaults['output_voltage_v']} V / {defaults['output_frequency_hz']} Hz, "
                f"AC input range code {defaults['ac_input_range_code']}, "
                f"max charge AC {defaults['max_ac_charge_current_a']} A / "
                f"total {defaults['max_charge_current_a']} A, "
                f"battery low {defaults['battery_under_voltage_v']} V, "
                f"recharge {defaults['recharge_voltage_v']} V, "
                f"float {defaults['float_voltage_v']} V, bulk {defaults['bulk_voltage_v']} V"
            )
        for key, source in (("total_charge_choices_a", "total"), ("ac_charge_choices_a", "AC")):
            if choices := response.get(key):
                lines.append(f"Reported {source} charge choices (A): {', '.join(map(str, choices))}")
        if led := response.get("led_sample"):
            lines.append(
                f"LED (0991/1901): enabled={led['enabled']}, codes: speed={led['speed_code']}, "
                f"effect={led['effect_code']}, brightness={led['brightness_code']}, "
                f"field5={led['field5_code']}, RGB: {', '.join(led['rgb'])}"
            )
        lines.append(f"raw_hex: {response['raw_hex']}")
    elif kind == "payload":
        lines.append(f"reply_status: {response['reply_status']}")
        lines.append(f"response_size: {response['response_size']}")
        lines.append(f"decode_status: {response['decode_status']}")
        lines.append(f"raw_hex: {response['raw_hex']}")
    elif kind == "sleep":
        lines.append(f"slept_ms: {response['milliseconds']}")


def _build_context(prepared: _PreparedRun, context: DiagnosticRuntimeContext) -> dict:
    pt = prepared.probe_target
    return {
        "integration_version": context.integration_version,
        "entry_id": context.entry_id,
        "selected_driver_key": prepared.driver_key,
        "driver_source": prepared.driver_source,
        "probe_target": {
            "devcode": pt.devcode,
            "collector_addr": pt.collector_addr,
            "device_addr": pt.device_addr,
        },
        "catalog_detection": context.catalog_detection or {},
        "runtime_debug": context.runtime_debug or {},
        "requested_wire": prepared.transport.wire,
        "wire_events": list(prepared.transport.events),
        "wire_events_dropped": prepared.transport.dropped_events,
    }


async def _run_tcp_reconnect(
    scenario: ParsedScenario, context: DiagnosticRuntimeContext, started_at: str,
) -> DiagnosticRunResult:
    """Validate before closing. Only a verified replacement can receive follow-up reads."""
    command, *reads = scenario.commands
    if not context.confirm_write:
        raise ScenarioError("reconnect_tcp interrupts the connection; set confirm_write=true", line=command.line)
    if context.reconnect_tcp is None or not context.is_connected():
        raise DiagnosticRunError("collector_not_connected")
    follow_up = replace(scenario, commands=tuple(reads))
    if reads:
        # An explicit FC4 override pins the reader to ONE physical socket.
        # Auto, free-form writes and raw payloads must never cross this boundary.
        if scenario.directives.wire != "fc4":
            raise ScenarioError("reads after reconnect_tcp require wire fc4")
        for read in reads:
            if isinstance(read, ReadCommand):
                continue
            if (isinstance(read, AsciiCommand) and scenario.directives.driver == "pi30"
                    and read.command in {"QPI", "QMOD", "QPIGS", "QPIWS"}):
                continue
            raise ScenarioError("only register reads or PI30 QPI/QMOD/QPIGS/QPIWS may follow reconnect_tcp",
                                line=read.line)
        # Validate the whole route and target before any side effect. This
        # preflight must not wake an idle callback or issue a wire request.
        await _prepare(follow_up, replace(context, acquire_read_transport=None))
    elif scenario.directive_lines:
        raise ScenarioError("standalone reconnect_tcp takes no directives")

    start = time.monotonic()
    status, link = await context.reconnect_tcp()
    duration_ms = int((time.monotonic() - start) * 1000)
    reconnected = status == "reconnected"
    step = {
        "line": command.line, "command": command.source, "kind": command.kind,
        "duration_ms": duration_ms, "status": "ok" if reconnected else "error",
        "request": {}, "response": {"outcome": status, "new_session_verified": reconnected},
        "error": None if reconnected else status,
    }
    details = {
        "entry_id": context.entry_id, "integration_version": context.integration_version,
        "runtime_debug": context.runtime_debug or {}, "wire_events": [],
    }
    output = f"reconnect_tcp: {status} ({duration_ms} ms)\n"
    results = [step]
    error = None if reconnected else status
    if reconnected and reads:
        # Discard the old socket binding even if the transport facade was reused.
        fresh_context = replace(
            context, transport=link, is_connected=lambda: bool(getattr(link, "connected", False)),
            acquire_read_transport=None, reconnect_tcp=None,
        )
        try:
            prepared = await _prepare(follow_up, fresh_context)
        except (ScenarioError, DiagnosticRunError):
            error = "replacement_transport_unavailable"
            output += f"error: {error}\n"
        else:
            steps, ok = await _execute(prepared, check_pi30_reply=True)
            results.extend(steps)
            details.update(_build_context(prepared, fresh_context))
            output += _render_text(prepared, steps)
            if not ok:
                error = "one or more commands failed"
    return DiagnosticRunResult(
        success=error is None, output=output, results=results, context=details,
        started_at=started_at, finished_at=context.clock().isoformat(), error=error,
    )


# --- Public entry point ---------------------------------------------------


async def run_scenario(
    text: str, context: DiagnosticRuntimeContext
) -> DiagnosticRunResult:
    """Validate then run one scenario, returning a structured result.

    Validation problems (syntax, unknown driver, unsupported command, missing
    route field, not connected) are reported as ``success=False`` with no steps
    executed — no transport operation runs until the whole scenario validates.
    """

    started_at = context.clock().isoformat()
    try:
        scenario = parse_scenario(text)
        if scenario.commands and isinstance(scenario.commands[0], ReconnectTcpCommand):
            return await _run_tcp_reconnect(scenario, context, started_at)
        prepared = await _prepare(scenario, context)
    except (ScenarioError, DiagnosticRunError) as exc:
        finished_at = context.clock().isoformat()
        return DiagnosticRunResult(
            success=False,
            output=str(exc),
            results=[],
            context={
                "integration_version": context.integration_version,
                "entry_id": context.entry_id,
            },
            started_at=started_at,
            finished_at=finished_at,
            error=str(exc),
        )

    results, success = await _execute(prepared)
    finished_at = context.clock().isoformat()
    return DiagnosticRunResult(
        success=success,
        output=_render_text(prepared, results),
        results=results,
        context=_build_context(prepared, context),
        started_at=started_at,
        finished_at=finished_at,
        error=None if success else "one or more commands failed",
    )


class DiagnosticSingleFlight:
    """Run at most one diagnostic scenario at a time, with cancellation support.

    Owns the per-entry guard the spec assigns to the runner: a second run while
    one is in flight is rejected (not queued), the active state is signalled to
    the caller via callbacks (so it can quiesce polling), and :meth:`cancel`
    aborts the in-flight run on unload without leaving the lock held.
    """

    def __init__(self, *, busy_error: str = "diagnostic_run_in_progress") -> None:
        self._lock = asyncio.Lock()
        self._task: "asyncio.Future | None" = None
        self._busy_error = busy_error

    @property
    def running(self) -> bool:
        return self._lock.locked()

    async def run(
        self,
        factory: Callable[[], Awaitable],
        *,
        on_start: Callable[[], None] | None = None,
        on_finish: Callable[[], None] | None = None,
    ):
        if self._lock.locked():
            raise RuntimeError(self._busy_error)
        async with self._lock:
            if on_start is not None:
                on_start()
            try:
                task = asyncio.ensure_future(factory())
                self._task = task
                try:
                    return await task
                finally:
                    self._task = None
            finally:
                if on_finish is not None:
                    on_finish()

    async def cancel(self) -> None:
        task = self._task
        if task is None or task.done():
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:  # noqa: BLE001 - best-effort teardown
            pass
