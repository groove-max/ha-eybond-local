"""PI30-family inverter driver over EyeBond transport."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Any

from ..const import (
    CONF_PI30_FLAG_COMMAND_CASE,
    PI30_FLAG_CASE_PROFILE,
    PI30_FLAG_COMMAND_CASES,
)
from ..metadata.compiled_detection_catalog import (
    RESOLUTION_COMPATIBLE_GROUP,
    RESOLUTION_EXACT,
    RESOLUTION_FAMILY,
    load_compiled_detection_catalog,
)
from ..metadata.profile_loader import load_driver_profile
from ..metadata.register_schema_loader import load_register_schema
from ..models import (
    DetectedInverter,
    ProbeTarget,
    WriteCapability,
    decimals_for_divisor,
)
from ..payload.pi30 import (
    Pi30EmptyPayloadError,
    Pi30Error,
    Pi30Session,
    build_request as build_pi30_request,
    parse_energy_counter,
    parse_extended_serial_number,
    parse_firmware_version,
    parse_model_number,
    parse_protocol_id,
    parse_q1,
    parse_qflag,
    parse_qmod,
    parse_qpigs,
    parse_qpiri,
    parse_qpiws,
    parse_qt_clock,
    parse_serial_number,
    q1_output_keys,
    qpigs_output_keys,
    qpiws_output_keys,
)
from ..poll_policy import PollPolicy
from ..serial_identity import (
    SerialIdentityEvidence,
    SerialIdentitySource,
    SerialIdentityTrust,
    serial_report_is_known_untrusted,
)
from . import pi30_mppt
from .base import InverterDriver
from .catalog_probe import (
    async_probe_ascii_catalog,
    async_probe_ascii_catalog_signature,
    catalog_model_name,
    catalog_power_model_name,
    evidence_providers_from_transport,
)
from .command_support import (
    command_skipped_as_unsupported as _command_skipped_as_unsupported,
    commit_cycle_failures as _commit_cycle_failures,
    record_command_failure as _record_command_failure,
    record_command_success as _record_command_success,
    unsupported_command_diagnostics as _unsupported_command_diagnostics,
    unsupported_commands as _unsupported_commands,
)
from .read_result import DriverReadMode, DriverReadResult
from .pi30_controls import (
    async_acquire_charge_current_controls,
    async_enrich_charge_current_controls,
    charge_current_acquisition_diagnostics,
)
from .support_probe import SupportProbeRequest
from .pi30_settings import (
    BOOL_COMMANDS as _PI30_BOOL_COMMANDS,
    ENUM_COMMANDS as _PI30_ENUM_COMMANDS,
    NUMERIC_COMMANDS as _PI30_NUMERIC_COMMANDS,
    project_learned_settings,
    setting_readback,
)


PI30_POLL_POLICY = PollPolicy(
    # A normal PI30 refresh is one compact ASCII exchange, routinely
    # completed in ~1.5s even through a remote reverse-TCP bridge. Keep one
    # integer-second scheduling step plus the normal safety factor rather
    # than the conservative floor for broad ASCII polling.
    min_auto_interval=2.0,
    max_auto_interval=120.0,
    min_manual_interval=2.0,
)


@dataclass(frozen=True, slots=True)
class Pi30CommandSpec:
    """One PI30 command and its parser."""

    command: str
    parser: Callable[[str], dict[str, Any]]
    optional: bool = False


# One PI30 runtime poll executes this fixed sequence in a single pass: the
# required live metrics, then the optional QPIWS / Q1 (auto-skipped when finally
# unsupported), then the reachable energy chain. There is NO fast/medium/slow
# grouping and NO empty cycle -- every poll does one honest, fully-reachable
# sequential pass, so its wall-clock is the real full-cycle cost the neutral auto
# poll policy sees.
_RUNTIME_COMMAND_SPECS: tuple[Pi30CommandSpec, ...] = (
    Pi30CommandSpec(command="QPIGS", parser=parse_qpigs),
    Pi30CommandSpec(command="QMOD", parser=parse_qmod),
    Pi30CommandSpec(command="QPIWS", parser=parse_qpiws, optional=True),
    Pi30CommandSpec(command="Q1", parser=parse_q1, optional=True),
)

# A transient miss can carry a prior runtime sample for at most two minutes,
# or three configured poll intervals for deliberately slow polling. This is
# runtime-only freshness bookkeeping, not a second measurement cache.
_REQUIRED_SAMPLE_MAX_AGE_SECONDS = 120.0
_REQUIRED_LAST_SUCCESS_KEY = "pi30_required_last_success"

# A minimal subset read only during onboarding to enrich the confirmation UI --
# not a runtime cadence.
_ONBOARDING_RUNTIME_COMMAND_SPECS: tuple[Pi30CommandSpec, ...] = (
    Pi30CommandSpec(command="QPIGS", parser=parse_qpigs),
    Pi30CommandSpec(command="QMOD", parser=parse_qmod),
)

_CATALOG_PARSERS = {
    "pi30.protocol_id": parse_protocol_id,
    "pi30.serial_number": parse_serial_number,
    "pi30.qpiri": parse_qpiri,
    "pi30.model_number": parse_model_number,
    "pi30.qflag": parse_qflag,
    "pi30.qmod": parse_qmod,
    "pi30.qpiws": parse_qpiws,
    "pi30.qpigs": parse_qpigs,
    "pi30.main_firmware": lambda payload: parse_firmware_version(
        payload,
        key="main_cpu_firmware_version",
    ),
    "pi30.secondary_firmware": lambda payload: parse_firmware_version(
        payload,
        key="secondary_cpu_firmware_version",
    ),
    "pi30.tertiary_firmware": lambda payload: parse_firmware_version(
        payload,
        key="tertiary_cpu_firmware_version",
    ),
}


# The bounded read-only ASCII support-probe commands PI30 owns. Order and set
# are fixed here (moved out of the runtime hub); do not expand the sweep.
_PI30_SUPPORT_PROBE_COMMANDS: tuple[str, ...] = (
    "QPI",
    "QMOD",
    "QPIGS",
    "QPIRI",
    "QID",
)

_PI30_SERIAL_QUERY_TIMEOUT = 4.0


def _correct_truncated_vmii_ratings(values: dict[str, Any], model_number: object) -> None:
    """Correct only the corroborated 11 kW QMN + QPIRI signature (#109)."""

    # The 25-field firmware reports 1000 in BOTH rating fields. The installation
    # rating is 11 kW, consistent with the 230 V / 47.8 A nameplate pair. Never
    # derive watts from VA, live load, or the model string alone.
    if (
        model_number == "VMII-1000"
        and values.get("qpiri_field_count") == 25
        and values.get("input_rating_voltage") == values.get("output_rating_voltage") == 230
        and values.get("input_rating_current") == values.get("output_rating_current") == 47.8
        and values.get("battery_rating_voltage") == 48
        and values.get("output_rating_apparent_power") == values.get("output_rating_active_power") == 1000
    ):
        for key in ("output_rating_apparent_power", "output_rating_active_power"):
            values[f"pi30_reported_{key}"] = values[key]
            values[key] = 11000


@dataclass(slots=True)
class _PendingSettingReadback:
    """Two fresh reads for the hub's two confirmation passes, never a write retry."""

    inverter: DetectedInverter
    capability: WriteCapability
    command: str
    remaining: int = 2


_SETTING_READBACK_KEY = "pi30_setting_readback"

# These are settings, not live telemetry. Keep the normal telemetry cycle
# intact and add at most one bounded settings read after it, no more often
# than once a minute per group. The first minute is left to startup/acquisition.
_SETTINGS_REFRESH_KEY = "pi30_settings_refresh"
_SETTINGS_REFRESH_INTERVAL = 60.0
_SETTINGS_REFRESH_TIMEOUT = 3.0


@dataclass(slots=True)
class _SettingsRefresh:
    inverter: DetectedInverter
    due: dict[str, float]


async def _async_refresh_settings(
    session,
    inverter: DetectedInverter,
    runtime_state: dict[str, Any] | None,
    *,
    fresh_required: bool,
    now_monotonic: float | None,
    command_timings: list[tuple[str, int, str]],
) -> tuple[dict[str, Any], frozenset[str], dict[str, Any]]:
    """Read external setting changes without writes, duplicate reads or bursts."""

    diagnostics = {
        "pi30_settings_refresh_command": "",
        "pi30_settings_refresh_outcome": "not_due",
    }
    if runtime_state is None:
        diagnostics["pi30_settings_refresh_outcome"] = "no_runtime_state"
        return {}, frozenset(), diagnostics
    now = time.monotonic() if now_monotonic is None else now_monotonic
    state = runtime_state.get(_SETTINGS_REFRESH_KEY)
    if not isinstance(state, _SettingsRefresh) or state.inverter is not inverter:
        state = _SettingsRefresh(inverter, {
            command: now + _SETTINGS_REFRESH_INTERVAL for command in ("QPIRI", "QFLAG")
        })
        runtime_state[_SETTINGS_REFRESH_KEY] = state
    # Acquisition and immediate write readback take priority over this optional
    # work. Their attempts also advance the corresponding periodic deadline.
    for command, _duration, _outcome in command_timings:
        if command in state.due:
            state.due[command] = now + _SETTINGS_REFRESH_INTERVAL
    if not fresh_required or command_timings:
        diagnostics["pi30_settings_refresh_outcome"] = (
            "busy" if fresh_required else "no_fresh_required_telemetry"
        )
        return {}, frozenset(), diagnostics
    command = min(state.due, key=state.due.get)
    if now < state.due[command]:
        return {}, frozenset(), diagnostics
    started = time.monotonic()
    values: dict[str, Any] = {}
    removed = frozenset()
    outcome = "ok"
    try:
        payload = await asyncio.wait_for(
            session.request(command), timeout=_SETTINGS_REFRESH_TIMEOUT,
        )
        parser = parse_qpiri if command == "QPIRI" else parse_qflag
        parsed = parser(payload)
        learned, removed = project_learned_settings(parsed, inverter.capabilities, command)
        parsed.update(_translate_config_enums(parsed, _schema_for_inverter(inverter, "pi30_ascii.json")))
        _translate_capability_enum_values(parsed, inverter.capabilities)
        parsed.update(learned)
        values = parsed
    except Exception as exc:
        # A settings NAK/timeout must not discard live readings, permanently
        # disable the group, or provoke a transport reconnect. Payload transports
        # also raise their own exception types; cancellation still propagates.
        outcome = "timeout" if isinstance(exc, TimeoutError) else _command_outcome(exc)
    finally:
        elapsed = time.monotonic() - started
        state.due[command] = now + elapsed + _SETTINGS_REFRESH_INTERVAL
    if runtime_state.get(_SETTINGS_REFRESH_KEY) is not state:
        return {}, frozenset(), diagnostics
    command_timings.append((command, int(round(elapsed * 1000)), outcome))
    diagnostics.update({
        "pi30_settings_refresh_command": command,
        "pi30_settings_refresh_outcome": outcome,
    })
    return values, removed, diagnostics


async def _async_read_pending_setting(session, inverter, runtime_state):
    pending = (runtime_state or {}).get(_SETTING_READBACK_KEY)
    if not isinstance(pending, _PendingSettingReadback):
        return {}, frozenset(), {}
    if pending.inverter is not inverter or pending.capability not in inverter.capabilities:
        runtime_state.pop(_SETTING_READBACK_KEY, None)
        return {}, frozenset(), {}
    if not pending.command:
        # An exact learned write does not necessarily reveal how to read it.
        # Do not let a cached value turn its ACK into a false confirmation.
        runtime_state.pop(_SETTING_READBACK_KEY, None)
        return {}, frozenset({pending.capability.value_key}), {
            "pi30_setting_readback_command": "",
            "pi30_setting_readback_outcome": "unsupported",
            "pi30_setting_readback_duration_ms": 0,
        }
    pending.remaining -= 1
    parser = parse_qflag if pending.command == "QFLAG" else parse_qpiri
    started = time.monotonic()
    outcome = "ok"
    values = {}
    removed = frozenset()
    try:
        values = parser(await asyncio.wait_for(session.request(pending.command), timeout=3.0))
        learned, removed = project_learned_settings(values, inverter.capabilities, pending.command)
        values.update(_translate_config_enums(values, _schema_for_inverter(inverter, "pi30_ascii.json")))
        _translate_capability_enum_values(values, inverter.capabilities)
        values.update(learned)
    except asyncio.CancelledError:
        if runtime_state.get(_SETTING_READBACK_KEY) is pending:
            runtime_state.pop(_SETTING_READBACK_KEY, None)
        raise
    except Exception:
        outcome = "error"
    finally:
        current = (
            runtime_state.get(_SETTING_READBACK_KEY) is pending
            and pending.capability in inverter.capabilities
        )
        if pending.remaining <= 0 and runtime_state.get(_SETTING_READBACK_KEY) is pending:
            runtime_state.pop(_SETTING_READBACK_KEY, None)
    # A reset or a rebind while awaiting I/O cannot publish old evidence.
    if not current:
        return {}, frozenset(), {}
    missing = frozenset({pending.capability.value_key}) - values.keys()
    return values, frozenset(missing) | removed, {
        "pi30_setting_readback_command": pending.command,
        "pi30_setting_readback_outcome": outcome if not missing else "unavailable",
        "pi30_setting_readback_duration_ms": int((time.monotonic() - started) * 1000),
    }


class Pi30Driver(InverterDriver):
    """PI30 probe, runtime reader, and command-based controller."""

    key = "pi30"
    cloud_probe_codecs = ("pi30_ascii",)
    cloud_learning_supported = True
    poll_policy = PI30_POLL_POLICY
    name = "PI30 / ASCII"

    def serial_is_stable(self, inverter: DetectedInverter | None = None) -> bool:
        """Return whether PI30 exposed a canonical, non-placeholder serial."""

        if inverter is None:
            return True
        serial_number = str(getattr(inverter, "serial_number", "") or "").strip()
        details = getattr(inverter, "details", {})
        if isinstance(details, dict):
            trust = details.get("serial_identity_trust")
            if trust is not None:
                return bool(
                    serial_number and trust == SerialIdentityTrust.TRUSTED.value
                )
        if serial_report_is_known_untrusted(serial_number):
            return False
        return bool(serial_number) or not hasattr(inverter, "serial_number")

    def support_probe_plan(self) -> tuple[SupportProbeRequest, ...]:
        """Return the fixed PI30 read-only ASCII support-probe requests."""

        return tuple(
            SupportProbeRequest(
                payload_family="pi30_ascii",
                command=command,
                request=build_pi30_request(command),
            )
            for command in _PI30_SUPPORT_PROBE_COMMANDS
        )

    @property
    def signature_timeout(self) -> float:
        return load_compiled_detection_catalog().protocols[self.key].signature_timeout

    @property
    def probe_timeout(self) -> float:
        return load_compiled_detection_catalog().protocols[self.key].probe_timeout

    @property
    def probe_targets(self) -> tuple[ProbeTarget, ...]:
        return tuple(
            ProbeTarget(
                devcode=devcode,
                collector_addr=collector_addr,
                device_addr=device_addr,
            )
            for devcode, collector_addr, device_addr
            in load_compiled_detection_catalog().protocols[self.key].probe_targets
        )

    @property
    def profile_name(self) -> str:
        return _pi30_default_binding().profile_name

    @property
    def register_schema_name(self) -> str:
        return _pi30_default_binding().register_schema_name

    @property
    def measurements(self):
        schema = self.register_schema_metadata
        return schema.measurement_descriptions if schema is not None else ()

    @property
    def binary_sensors(self):
        schema = self.register_schema_metadata
        return schema.binary_sensor_descriptions if schema is not None else ()

    @property
    def capability_groups(self):
        profile = self.profile_metadata
        return profile.groups if profile is not None else ()

    @property
    def write_capabilities(self):
        profile = self.profile_metadata
        return profile.capabilities if profile is not None else ()

    async def async_probe_signature(self, transport, target: ProbeTarget) -> bool:
        session = self._session(transport, target)
        return await async_probe_ascii_catalog_signature(
            protocol_key=self.key,
            session=session,
            parsers=_CATALOG_PARSERS,
        )

    def model_name_refines(
        self, current: DetectedInverter, candidate: DetectedInverter,
    ) -> bool:
        """Recognize a generated PI30 power label enriched by a live QMN read.

        No Yingfa/VMII alias or inferred power rating: QPIRI must reproduce the
        old generated label and QMN must supply the candidate's actual name.
        The caller additionally requires the same profile/schema/variant.
        """

        reported_model = candidate.details.get("model_number")
        power = candidate.details.get(
            "pi30_reported_output_rating_active_power", candidate.details.get("output_rating_active_power")
        )
        if (
            not isinstance(reported_model, str)
            or not reported_model.strip()
            or candidate.model_name != reported_model.strip()
            or current.details.get("model_number")
            or type(power) is not int
            or power <= 0
        ):
            return False
        # A probe without QMN could only have used the original wire rating.
        fallback = catalog_power_model_name(
            protocol_key=self.key, values={"output_rating_active_power": power},
        )
        return current.model_name == fallback and candidate.model_name != fallback

    async def async_probe(self, transport, target: ProbeTarget) -> DetectedInverter | None:
        started = time.monotonic()
        session = self._session(transport, target)
        try:
            probe = await async_probe_ascii_catalog(
                protocol_key="pi30",
                session=session,
                parsers=_CATALOG_PARSERS,
                collector=getattr(transport, "collector_info", None),
                evidence_providers=evidence_providers_from_transport(transport),
            )
        except (Pi30Error, RuntimeError):
            return None
        if probe.resolution.resolution not in {
            RESOLUTION_EXACT,
            RESOLUTION_COMPATIBLE_GROUP,
            RESOLUTION_FAMILY,
        }:
            return None
        surface = load_compiled_detection_catalog().surfaces.get(
            probe.resolution.surface_key or ""
        )
        if surface is None:
            return None
        config_values = probe.values
        config_values["catalog_detection"] = probe.as_details()
        model_name = catalog_model_name(
            protocol_key="pi30",
            resolution=probe.resolution,
            values=config_values,
        )
        _correct_truncated_vmii_ratings(config_values, config_values.get("model_number"))
        profile_name = surface.profile_name
        schema_name = surface.register_schema_name
        profile = load_driver_profile(profile_name)
        schema = load_register_schema(schema_name)
        config_values.update(_translate_config_enums(config_values, schema))
        serial_identity = await _async_resolve_pi30_serial_identity(
            session,
            variant_key=surface.variant_key,
        )
        serial_number = serial_identity.canonical
        config_values.pop("serial_number", None)
        if serial_number:
            config_values["serial_number"] = serial_number
        config_values.update(serial_identity.as_details())

        capabilities = _build_pi30_capabilities(config_values, profile.capabilities)
        # Enrichment must not extend the existing driver probe window or make
        # unsupported optional queries a reason to lose positive PI30 identity.
        # Missing lists are acquired separately on the bound runtime session.
        capabilities = await async_enrich_charge_current_controls(
            session, config_values, capabilities,
            timeout=min(3.0, max(0.0, self.probe_timeout - (time.monotonic() - started) - 0.1)),
        )
        _translate_capability_enum_values(config_values, capabilities)

        return DetectedInverter(
            driver_key=self.key,
            protocol_family="pi30",
            model_name=model_name,
            variant_key=surface.variant_key,
            serial_number=serial_number,
            probe_target=target,
            details=config_values,
            profile_name=profile_name,
            register_schema_name=schema_name,
            capability_groups=profile.groups,
            capabilities=capabilities,
        )

    async def async_read_values(
        self,
        transport,
        inverter: DetectedInverter,
        *,
        runtime_state: dict[str, Any] | None = None,
        poll_interval: float | None = None,
        now_monotonic: float | None = None,
    ) -> DriverReadResult:
        read_started = time.monotonic()
        session = self._session(transport, inverter.probe_target)
        values, removed_keys, diagnostics = await _async_collect_runtime_values(
            session,
            transport=transport,
            inverter=inverter,
            runtime_state=runtime_state,
            poll_interval=poll_interval,
            now_monotonic=now_monotonic,
        )
        values.update(
            _translate_runtime_metadata(
                values,
                _schema_for_inverter(inverter, self.register_schema_name),
                battery_rating_voltage=inverter.details.get("battery_rating_voltage"),
            )
        )
        # Separate bounded metadata acquisition, after the normal telemetry
        # pass. It also covers restored bindings that never ran this probe.
        # Optional metadata must not consume more wire time when both required
        # telemetry reads failed. These are this cycle's values, not the cache.
        metadata_timings: list[tuple[str, int, str]] = []
        metadata_started = time.monotonic()
        fresh_required = bool(values.keys() & (qpigs_output_keys() | {"operating_mode_code"}))
        if fresh_required:
            values.update(await async_acquire_charge_current_controls(
                session, inverter, runtime_state=runtime_state, command_timings=metadata_timings,
            ))
        setting_values, setting_removed, setting_diagnostics = await _async_read_pending_setting(
            session, inverter, runtime_state,
        )
        values.update(setting_values)
        removed_keys = frozenset(removed_keys) | setting_removed
        for key in setting_removed:
            values.pop(key, None)
        diagnostics.update(setting_diagnostics)
        if setting_diagnostics:
            metadata_timings.append((
                setting_diagnostics["pi30_setting_readback_command"],
                setting_diagnostics["pi30_setting_readback_duration_ms"],
                setting_diagnostics["pi30_setting_readback_outcome"],
            ))
        periodic_values, periodic_removed, periodic_diagnostics = await _async_refresh_settings(
            session, inverter, runtime_state, fresh_required=fresh_required,
            now_monotonic=now_monotonic, command_timings=metadata_timings,
        )
        values.update(periodic_values)
        removed_keys |= periodic_removed
        for key in periodic_removed:
            values.pop(key, None)
        # Both periodic refresh and post-write verification can deliver a
        # fresh QPIRI. A restored binding may only retain the QMN name.
        if "qpiri_field_count" in values:
            _correct_truncated_vmii_ratings(
                values, inverter.details.get("model_number") or inverter.model_name,
            )
        diagnostics.update(periodic_diagnostics)
        diagnostics.update(charge_current_acquisition_diagnostics(runtime_state))
        # The recurring telemetry estimate must not learn the cost of optional
        # acquisition/settings work. Expose both phases and the full timeline.
        metadata_commands = ", ".join(command for command, _ms, _outcome in metadata_timings)
        metadata_durations = ", ".join(
            f"{command}={ms}:{outcome}" for command, ms, outcome in metadata_timings
        )
        diagnostics.update({
            "pi30_poll_scope": "telemetry",
            "pi30_metadata_commands": metadata_commands,
            "pi30_metadata_command_durations_ms": metadata_durations,
            "pi30_metadata_total_ms": int(round((time.monotonic() - metadata_started) * 1000)),
            "pi30_metadata_status": (
                "attempted" if metadata_timings else
                "skipped" if fresh_required else "no_fresh_required_telemetry"
            ),
            "pi30_read_commands": ", ".join(filter(None, (
                diagnostics.get("pi30_poll_commands", ""), metadata_commands,
            ))),
            "pi30_read_command_durations_ms": ", ".join(filter(None, (
                diagnostics.get("pi30_poll_command_durations_ms", ""), metadata_durations,
            ))),
            "pi30_read_total_ms": int(round((time.monotonic() - read_started) * 1000)),
        })
        # Always DELTA. PI30 runs a single sequential cycle of all reachable
        # commands, but the result is never a *proven* complete snapshot: optional
        # commands (QPIWS/Q1) may fail transiently, known-unsupported commands are
        # skipped, the energy chain early-exits, and any command's request+parse
        # can fail -- so PI30 does not claim FULL. Omitted values are simply not in
        # this cycle (never stale detection duplicates); a final unsupported
        # verdict invalidates a command's values via the explicit ``removed_keys``
        # contract. The first cycle fills the empty cache with every value it
        # successfully read; later cycles overlay onto last-good.
        return DriverReadResult(
            values=values,
            mode=DriverReadMode.DELTA,
            removed_keys=removed_keys,
            diagnostics=diagnostics,
        )

    async def async_read_onboarding_values(
        self,
        transport,
        inverter: DetectedInverter,
    ) -> dict[str, Any]:
        session = self._session(transport, inverter.probe_target)
        values = await _async_collect_values(session, _ONBOARDING_RUNTIME_COMMAND_SPECS)
        values.update(
            _translate_runtime_metadata(
                values,
                _schema_for_inverter(inverter, self.register_schema_name),
                battery_rating_voltage=inverter.details.get("battery_rating_voltage"),
            )
        )

        for key in ("rated_power", "output_rating_active_power"):
            value = inverter.details.get(key)
            if value not in (None, ""):
                values.setdefault(key, value)

        battery_percent = values.get("battery_percent")
        battery_voltage = values.get("battery_voltage")
        if isinstance(battery_percent, int) and 0 <= battery_percent <= 100:
            values.setdefault("battery_connected", True)
            values.setdefault("battery_connection_state", "Connected")
        elif isinstance(battery_voltage, (int, float)) and float(battery_voltage) > 0:
            values.setdefault("battery_connected", True)
            values.setdefault("battery_connection_state", "Connected")

        return values

    async def async_write_capability(
        self,
        transport,
        inverter: DetectedInverter,
        capability_key: str,
        value: Any,
        *,
        runtime_state: dict[str, Any] | None = None,
    ) -> Any:
        capability = _find_capability(capability_key, inverter.capabilities or self.write_capabilities)
        raw_value = _encode_capability_value(capability, value)
        command = _build_write_command(capability, raw_value)
        command = _apply_flag_command_case(
            capability, command,
            (runtime_state or {}).get(CONF_PI30_FLAG_COMMAND_CASE, PI30_FLAG_CASE_PROFILE),
        )

        session = self._session(transport, inverter.probe_target)
        response = await session.request(command)
        if response != "ACK":
            raise RuntimeError(f"unexpected_write_response:{capability.key}:{response}")

        written_value = _decode_capability_value(capability, raw_value)
        # ACK is not readback. Do not wait for the periodic QPIRI/QFLAG refresh;
        # schedule immediate fresh reads instead of mutating cached identity.
        read_command = (
            "QFLAG" if capability.key in _PI30_BOOL_COMMANDS else
            "QPIRI" if capability.key in (
                *_PI30_ENUM_COMMANDS, *_PI30_NUMERIC_COMMANDS,
                "max_charging_current", "max_ac_charging_current",
            ) else ""
        )
        if capability.is_device_scoped_experimental:
            readback = setting_readback(command)
            read_command = readback[0] if readback is not None else ""
        if runtime_state is not None and (read_command or capability.is_device_scoped_experimental):
            runtime_state[_SETTING_READBACK_KEY] = _PendingSettingReadback(
                inverter, capability, read_command,
            )
        return written_value

    async def async_capture_support_evidence(self, transport, inverter: DetectedInverter) -> dict[str, Any]:
        session = self._session(transport, inverter.probe_target)
        responses: dict[str, str] = {}
        failures: dict[str, str] = {}

        for command in _support_commands():
            try:
                responses[command] = await session.request(command)
            except Exception as exc:
                failures[command] = str(exc)

        await _async_capture_energy_support(session, responses, failures)

        return {
            "capture_kind": "pi30_ascii_dump",
            "driver_key": self.key,
            "model_name": inverter.model_name,
            "serial_number": inverter.serial_number,
            "responses": responses,
            "failures": failures,
        }

    @staticmethod
    def _session(transport, target: ProbeTarget) -> Pi30Session:
        return Pi30Session(
            transport,
            route=target.link_route,
        )


def _schema_for_inverter(
    inverter: DetectedInverter | None,
    fallback_schema_name: str,
):
    schema_name = fallback_schema_name
    if inverter is not None and inverter.register_schema_name:
        schema_name = inverter.register_schema_name
    return load_register_schema(schema_name)


def _pi30_default_binding():
    surfaces = tuple(
        surface
        for surface in load_compiled_detection_catalog().surfaces.values()
        if surface.driver_key == "pi30" and surface.default_for_driver
    )
    if len(surfaces) != 1:
        raise RuntimeError("missing_default_surface:pi30")
    return surfaces[0]


def _support_commands() -> tuple[str, ...]:
    protocol = load_compiled_detection_catalog().protocols["pi30"]
    return tuple(
        dict.fromkeys(
            [
                *(
                    action.command
                    for action in protocol.probe_actions
                    if action.kind == "ascii_command" and action.command
                ),
                *(spec.command for spec in _RUNTIME_COMMAND_SPECS),
                "QSID",
                # Read-only selectable-value queries for the two documented
                # PI30 charge-current controls. They belong in support
                # evidence, not the normal polling cycle.
                "QMCHGCR",
                "QMUCHGCR",
            ]
        )
    )


def _classify_pi30_serial(
    serial_number: str,
    *,
    source: SerialIdentitySource,
) -> SerialIdentityEvidence:
    """Classify one normalized PI30 serial report without guessing identity."""

    if len(serial_number) < 6:
        return SerialIdentityEvidence.untrusted(
            serial_number,
            source=source,
            reason="invalid_length",
        )
    if (
        serial_report_is_known_untrusted(serial_number)
        or set(serial_number) == {"0"}
    ):
        return SerialIdentityEvidence.untrusted(
            serial_number,
            source=source,
            reason="known_placeholder",
        )
    return SerialIdentityEvidence.trusted(serial_number, source=source)


async def _async_request_pi30_serial(
    session: Pi30Session,
    *,
    command: str,
) -> str:
    """Return one optional serial response; cancellation always propagates."""

    try:
        return await asyncio.wait_for(
            session.request(command),
            timeout=_PI30_SERIAL_QUERY_TIMEOUT,
        )
    except (asyncio.TimeoutError, Pi30Error):
        return ""


async def _async_resolve_pi30_serial_identity(
    session: Pi30Session,
    *,
    variant_key: str,
) -> SerialIdentityEvidence:
    """Resolve canonical PI30 identity from QID and optional PI30-MAX QSID."""

    qid_payload = await _async_request_pi30_serial(session, command="QID")
    qid_identity: SerialIdentityEvidence | None = None
    if qid_payload:
        try:
            qid_serial = parse_serial_number(qid_payload)["serial_number"]
        except (Pi30Error, TypeError):
            qid_serial = ""
        if qid_serial:
            qid_identity = _classify_pi30_serial(
                qid_serial,
                source=SerialIdentitySource.QID,
            )
            if qid_identity.trust is SerialIdentityTrust.TRUSTED:
                return qid_identity

    # QSID is a PI30 MAX extension for serials longer than 14 characters. It is
    # queried only when QID did not cross the trust boundary, avoiding an extra
    # timeout for the normal PI30 path.
    if variant_key == "pi30_max":
        qsid_payload = await _async_request_pi30_serial(session, command="QSID")
        if qsid_payload:
            try:
                qsid_serial = parse_extended_serial_number(qsid_payload)[
                    "serial_number"
                ]
            except (Pi30Error, TypeError):
                qsid_serial = ""
            if qsid_serial:
                qsid_identity = _classify_pi30_serial(
                    qsid_serial,
                    source=SerialIdentitySource.QSID,
                )
                if qsid_identity.trust is SerialIdentityTrust.TRUSTED:
                    return qsid_identity
                if qid_identity is None:
                    return qsid_identity

    if qid_identity is not None:
        return qid_identity
    return SerialIdentityEvidence.unavailable(reason="serial_query_unavailable")


# The full universe of PI30 runtime commands (by STABLE cache key). It bounds
# the full-cycle-cost estimate and completeness accounting. A single cycle runs
# every reachable, not-unsupported command; a command may still be absent from a
# given cycle because it is unsupported or unreachable behind an unsupported
# prerequisite. Dynamic energy commands embed the date on the wire but are
# counted under these stable keys.
_PI30_FULL_CYCLE_COMMAND_KEYS: tuple[str, ...] = (
    "QPIGS",
    "QMOD",
    "QPIWS",
    "Q1",
    "QET",
    "QLT",
    "QT",
    "QEY",
    "QEM",
    "QED",
    "QLY",
    "QLM",
    "QLD",
)

# Dynamic energy commands (year/month/day) depend on QT's clock token; the whole
# energy chain depends on QET (its early exit stops QLT / QT / dynamic). These
# gate the reachability used to invalidate energy values below.
_PI30_ENERGY_DYNAMIC_COMMANDS: tuple[str, ...] = ("QEY", "QEM", "QED", "QLY", "QLM", "QLD")
_PI30_ENERGY_ALL_COMMANDS: tuple[str, ...] = ("QET", "QLT", "QT", *_PI30_ENERGY_DYNAMIC_COMMANDS)


def _pi30_command_output_keys() -> dict[str, frozenset[str]]:
    """Command (stable cache key) -> the runtime value keys it owns.

    Ownership lives here next to the specs/parsers (never in the hub): it maps
    each command to the direct parser keys AND any value derived from them, so
    an expired sample or final unsupported verdict can invalidate exactly the
    keys it produced. QPIGS/Q1/QPIWS key sets are derived from the payload
    layouts so they cannot drift from the parsers.
    """

    return {
        "QPIGS": qpigs_output_keys(),
        "QMOD": frozenset({"operating_mode_code", "operating_mode"}),
        "QPIWS": qpiws_output_keys() | frozenset({"alarm_status"}),
        "Q1": q1_output_keys() | frozenset({"inverter_charge_state"}),
        "QET": frozenset({"pv_generation_sum"}),
        "QLT": frozenset({"ac_in_generation_sum"}),
        "QT": frozenset(),  # no direct value; gates the dynamic commands
        "QEY": frozenset({"pv_generation_year"}),
        "QEM": frozenset({"pv_generation_month"}),
        "QED": frozenset({"pv_generation_day"}),
        "QLY": frozenset({"ac_in_generation_year"}),
        "QLM": frozenset({"ac_in_generation_month"}),
        "QLD": frozenset({"ac_in_generation_day"}),
    }


def _pi30_removed_keys_for_unsupported(unsupported: frozenset[str]) -> frozenset[str]:
    """Return the value keys to invalidate given the final-unsupported set.

    A command finally verdicted unsupported no longer produces its values, so a
    DELTA must drop them. Energy-chain reachability (current sequence, unchanged)
    is honoured: a final-unsupported QET makes the WHOLE energy chain unreachable;
    a final-unsupported QT makes only the dynamic year/month/day values
    unreachable while QET/QLT totals stay valid.
    """

    output = _pi30_command_output_keys()
    removed: set[str] = set()
    for command in unsupported:
        removed |= output.get(command, frozenset())
    if "QET" in unsupported:
        for command in _PI30_ENERGY_ALL_COMMANDS:
            removed |= output.get(command, frozenset())
    elif "QT" in unsupported:
        for command in _PI30_ENERGY_DYNAMIC_COMMANDS:
            removed |= output.get(command, frozenset())
    return frozenset(removed)


@dataclass(frozen=True, slots=True)
class _PollCommandTiming:
    cache_key: str
    wire_command: str
    duration_ms: int
    outcome: str
    error_reason: str


# Only fixed protocol/parser codes may reach the support archive. Never copy
# arbitrary exception text, which can contain data from the device.
_POLL_ERROR_CODES = frozenset({
    "request_timeout", "response_too_short", "missing_terminator", "crc_mismatch",
    "unexpected_prefix", "invalid_ascii", "nak", "noa", "ercrc",
    "qpigs_field_count", "mode_code_empty", "qpiws_format", "q1_field_count",
    "invalid_numeric_field", "invalid_mppt_response",
    "energy_counter_empty", "energy_counter_not_int", "qt_clock_format",
})


def _poll_error_reason(exc: Pi30Error) -> str:
    if isinstance(exc, Pi30EmptyPayloadError):
        return "empty_payload"
    code = str(exc)
    # Pi30Session wraps both silence and a correlated empty forward reply
    # as request_timeout. Keep the counter, but distinguish the two here.
    if (
        code == "request_timeout"
        and isinstance(exc.__cause__, TimeoutError)
        and exc.__cause__.args == ("collector_empty_forward_response",)
    ):
        return "collector_empty_forward_response"
    return code if code in _POLL_ERROR_CODES else "other"


def _record_pi30_command_stat(
    runtime_state: dict[str, Any] | None,
    cache_key: str,
    wire_command: str,
    duration_ms: int,
    result: str | Pi30Error,
    command_timings: list[_PollCommandTiming] | None,
) -> None:
    """Record one command's real outcome for truthful runtime diagnostics.

    ``cache_key`` is the STABLE key (e.g. ``QEY``); ``wire_command`` is what was
    actually sent (e.g. ``QEY2026``). A skipped (known-unsupported) command is
    NOT counted as attempted. ``last_duration_ms`` tracks the last REAL attempt
    (ok / timeout / error), so a full-cycle estimate reflects timeouts too. This
    is diagnostics only and never influences scheduling.
    """

    outcome = _command_outcome(result) if isinstance(result, Pi30Error) else result
    if command_timings is not None:
        reason = _poll_error_reason(result) if isinstance(result, Pi30Error) else ""
        command_timings.append(_PollCommandTiming(cache_key, wire_command, duration_ms, outcome, reason))
    if runtime_state is None:
        return
    stats = runtime_state.setdefault("pi30_command_stats", {})
    entry = stats.get(cache_key)
    if entry is None:
        entry = {
            "attempted": 0,
            "succeeded": 0,
            "timeout": 0,
            "error": 0,
            "skipped": 0,
            "last_duration_ms": None,
            "max_duration_ms": 0,
            "last_outcome": "",
            "last_wire_command": "",
        }
        stats[cache_key] = entry
    entry["last_wire_command"] = wire_command
    entry["last_outcome"] = outcome
    if outcome == "skipped":
        entry["skipped"] += 1
        return
    entry["attempted"] += 1
    if outcome == "ok":
        entry["succeeded"] += 1
    elif outcome == "timeout":
        entry["timeout"] += 1
    elif outcome == "error":
        entry["error"] += 1
    entry["last_duration_ms"] = duration_ms
    entry["max_duration_ms"] = max(int(entry["max_duration_ms"]), duration_ms)


def _command_outcome(exc: BaseException) -> str:
    return "timeout" if "timeout" in str(exc).lower() else "error"


async def _async_collect_values(
    session: Pi30Session,
    specs: tuple[Pi30CommandSpec, ...],
    *,
    runtime_state: dict[str, Any] | None = None,
    now_monotonic: float | None = None,
    command_timings: list[_PollCommandTiming] | None = None,
    allow_partial: bool = False,
) -> dict[str, Any]:
    values: dict[str, Any] = {}

    for spec in specs:
        if spec.optional and _command_skipped_as_unsupported(runtime_state, spec.command):
            _record_pi30_command_stat(
                runtime_state, spec.command, spec.command, 0, "skipped", command_timings
            )
            continue
        started = time.monotonic()
        try:
            payload = await session.request(spec.command)
            values.update(spec.parser(payload))
        except Pi30Error as exc:
            duration_ms = int(round((time.monotonic() - started) * 1000.0))
            _record_pi30_command_stat(
                runtime_state, spec.command, spec.command, duration_ms, exc, command_timings
            )
            if not spec.optional and not allow_partial:
                raise
            if spec.optional:
                _record_command_failure(runtime_state, spec.command)
        else:
            duration_ms = int(round((time.monotonic() - started) * 1000.0))
            _record_pi30_command_stat(
                runtime_state, spec.command, spec.command, duration_ms, "ok", command_timings
            )
            _record_command_success(runtime_state, spec.command)
            if allow_partial and not spec.optional and runtime_state is not None:
                runtime_state.setdefault(_REQUIRED_LAST_SUCCESS_KEY, {})[spec.command] = (
                    time.monotonic() if now_monotonic is None else now_monotonic
                )

    return values


def _required_sample_freshness(
    *,
    runtime_state: dict[str, Any] | None,
    command_timings: list[_PollCommandTiming],
    now: float,
    poll_interval: float | None,
) -> tuple[frozenset[str], dict[str, Any]]:
    """Bound carried core values without disabling their required commands."""

    max_age = max(_REQUIRED_SAMPLE_MAX_AGE_SECONDS, 3.0 * (poll_interval or 0.0))
    successful = {t.cache_key for t in command_timings if t.outcome == "ok"}
    last_success = (runtime_state or {}).get(_REQUIRED_LAST_SUCCESS_KEY, {})
    output_keys = _pi30_command_output_keys()
    removed: set[str] = set()
    stale: list[str] = []
    expired: list[str] = []
    diagnostics: dict[str, Any] = {"pi30_required_value_max_age_seconds": max_age}
    for spec in _RUNTIME_COMMAND_SPECS:
        if spec.optional:
            continue
        sampled_at = last_success.get(spec.command)
        age = max(0.0, now - sampled_at) if sampled_at is not None else None
        if age is not None:
            diagnostics[f"pi30_{spec.command.lower()}_age_seconds"] = round(age, 3)
        if spec.command in successful:
            continue
        stale.append(spec.command)
        # No timestamp means this session has never confirmed that command.
        # Remove detection/previous-session values instead of granting a new TTL.
        if age is None or age >= max_age:
            expired.append(spec.command)
            removed.update(output_keys[spec.command])
    diagnostics["pi30_required_stale_commands"] = ", ".join(stale)
    diagnostics["pi30_required_expired_commands"] = ", ".join(expired)
    return frozenset(removed), diagnostics


def _pi30_unreachable_commands(unsupported: frozenset[str]) -> frozenset[str]:
    """Return the commands made unreachable by a finally-unsupported prerequisite.

    Mirrors the energy-chain gating exactly (unchanged sequence): a final QET
    verdict makes QLT / QT and every dynamic command unreachable; a final QT
    verdict makes only the clock-token dynamic commands unreachable. A command
    that is itself unsupported is reported as unsupported, not unreachable.
    """

    unreachable: set[str] = set()
    if "QET" in unsupported:
        unreachable |= {"QLT", "QT", *_PI30_ENERGY_DYNAMIC_COMMANDS}
    elif "QT" in unsupported:
        unreachable |= set(_PI30_ENERGY_DYNAMIC_COMMANDS)
    return frozenset(unreachable - unsupported)


def _build_pi30_read_meta(
    *,
    runtime_state: dict[str, Any] | None,
    command_timings: list[_PollCommandTiming],
    cycle_wall_ms: int,
    extra_commands: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Return truthful diagnostics for the recurring PI30 telemetry pass.

    ``command_timings`` follows the actual telemetry order. ``cycle_wall_ms`` is the wall-clock
    of that sequential pass, excluding optional capability acquisition. The
    driver adds separate metadata and combined-read diagnostics. Mode is DELTA; the
    full-cycle estimate is reachability-aware (see :func:`_pi30_unreachable_commands`).
    """

    attempted = [t for t in command_timings if t.outcome != "skipped"]
    skipped = [t for t in command_timings if t.outcome == "skipped"]
    failed = [t for t in attempted if t.outcome in {"timeout", "error"}]

    diagnostics: dict[str, Any] = {
        "pi30_poll_mode": DriverReadMode.DELTA.value,
        # Actual wire commands executed this cycle, in order (dynamic energy names
        # included).
        "pi30_poll_commands": ", ".join(t.wire_command for t in attempted),
        # Known-unsupported commands skipped this cycle, kept separate.
        "pi30_poll_skipped_commands": ", ".join(t.cache_key for t in skipped),
        "pi30_poll_command_durations_ms": ", ".join(
            f"{t.wire_command}={t.duration_ms}:{t.outcome}" for t in attempted
        ),
        # Wall-clock of the whole single cycle (not a sum of pieces).
        "pi30_poll_total_ms": cycle_wall_ms,
        "pi30_poll_attempted": len(attempted),  # only actually-sent commands
        "pi30_poll_skipped": len(skipped),
        "pi30_poll_succeeded": sum(t.outcome == "ok" for t in attempted),
        "pi30_poll_timeout": sum(t.outcome == "timeout" for t in attempted),
        "pi30_poll_error": sum(t.outcome == "error" for t in attempted),
        "pi30_poll_failed_commands": ", ".join(t.cache_key for t in failed),
        # Always emit this cycle's list, including an empty string on recovery.
        "pi30_poll_error_reasons": ", ".join(
            f"{t.cache_key}={t.error_reason}" for t in failed
        ),
    }

    if runtime_state is None:
        return diagnostics

    stats = runtime_state.get("pi30_command_stats", {})
    if stats:
        diagnostics["pi30_command_cumulative"] = ", ".join(
            f"{key}:att{e['attempted']}/ok{e['succeeded']}/to{e['timeout']}"
            f"/err{e['error']}/sk{e['skipped']}"
            f"/last{e['last_duration_ms'] if e['last_duration_ms'] is not None else '-'}ms"
            f"/max{e['max_duration_ms']}ms/{e['last_outcome'] or '-'}"
            for key, e in sorted(stats.items())
        )

    # Reachability-aware full-cycle estimate. A command's LAST REAL duration
    # (ok / timeout / error) feeds the estimate; NO duration is invented for a
    # command that was skipped-unsupported or is unreachable behind a
    # finally-unsupported prerequisite. "Expected" is the set of reachable,
    # not-unsupported commands, so the estimate is complete once every reachable
    # command has a measured duration -- unreachable commands are reported
    # separately and never counted as unmeasured.
    unsupported = frozenset(_unsupported_commands(runtime_state))
    unreachable = _pi30_unreachable_commands(unsupported)

    def _measured(key: str) -> bool:
        entry = stats.get(key)
        return isinstance(entry, dict) and entry["last_duration_ms"] is not None

    reachable = [
        key
        for key in (*_PI30_FULL_CYCLE_COMMAND_KEYS, *extra_commands)
        if key not in unsupported and key not in unreachable
    ]
    measured_reachable = [key for key in reachable if _measured(key)]
    unmeasured = [key for key in reachable if not _measured(key)]

    diagnostics["pi30_estimated_full_cycle_ms"] = sum(
        int(stats[key]["last_duration_ms"]) for key in measured_reachable
    )
    diagnostics["pi30_estimated_full_cycle_measured_commands"] = len(measured_reachable)
    diagnostics["pi30_full_cycle_expected_commands"] = len(reachable)
    diagnostics["pi30_full_cycle_unmeasured_commands"] = ", ".join(unmeasured)
    diagnostics["pi30_full_cycle_unreachable_commands"] = ", ".join(sorted(unreachable))
    diagnostics["pi30_full_cycle_estimate_complete"] = not unmeasured
    diagnostics["pi30_known_unsupported_commands"] = ", ".join(sorted(unsupported))

    return diagnostics


async def _async_collect_runtime_values(
    session: Pi30Session,
    *,
    transport,
    inverter: DetectedInverter,
    runtime_state: dict[str, Any] | None,
    poll_interval: float | None,
    now_monotonic: float | None,
) -> tuple[dict[str, Any], frozenset[str], dict[str, Any]]:
    """Run ONE PI30 runtime poll as a single sequential command cycle.

    There is no fast/medium/slow scheduling and no empty cycle: every poll
    executes QPIGS, QMOD, then the optional QPIWS / Q1 (auto-skipped when finally
    unsupported), then the reachable energy chain (existing order + early-exit),
    back to back with no artificial pause. Per-command payload errors do not
    discard other successful replies. Required commands are never disabled;
    their last-good values expire through ``removed_keys``. Optional commands
    retain the existing unsupported-command policy. Poll interval and monotonic
    time bound freshness only; they do not gate command scheduling.
    """

    command_timings: list[_PollCommandTiming] = []
    cycle_started = time.monotonic()

    values = await _async_collect_values(
        session, _RUNTIME_COMMAND_SPECS, runtime_state=runtime_state,
        command_timings=command_timings, allow_partial=True,
        now_monotonic=now_monotonic,
    )
    values.update(
        await _async_collect_energy_values(
            session, runtime_state=runtime_state, command_timings=command_timings
        )
    )

    extra_commands = ()
    dual_mppt = inverter.register_schema_name == pi30_mppt.SCHEMA
    if dual_mppt and "qpigs_field_count" in values:
        extra_commands = await _async_collect_mppt(
            transport, inverter, values, runtime_state, command_timings,
            now=time.monotonic() if now_monotonic is None else now_monotonic,
        )
    cycle_wall_ms = int(round((time.monotonic() - cycle_started) * 1000.0))

    removed_keys, freshness = _required_sample_freshness(
        runtime_state=runtime_state,
        command_timings=command_timings,
        now=time.monotonic() if now_monotonic is None else now_monotonic,
        poll_interval=poll_interval,
    )
    if runtime_state is not None:
        _commit_cycle_failures(runtime_state)
        # Invalidate values owned by any command that reached a FINAL unsupported
        # verdict (incl. energy-chain reachability). Never remove a value read
        # THIS cycle; unsupported-command reporting is a separate diagnostic.
        removed_keys |= frozenset(
            _pi30_removed_keys_for_unsupported(
                frozenset(_unsupported_commands(runtime_state))
            )
            - set(values)
        )

    if dual_mppt:
        # Never carry an old MPPT across a missed, partial or skipped pair.
        removed_keys |= pi30_mppt.OUTPUT_KEYS - values.keys()
    diagnostics = _build_pi30_read_meta(
        runtime_state=runtime_state,
        command_timings=command_timings,
        cycle_wall_ms=cycle_wall_ms,
        extra_commands=extra_commands,
    )
    diagnostics.update(_unsupported_command_diagnostics(runtime_state))
    diagnostics.update(freshness)
    return values, removed_keys, diagnostics


async def _async_collect_mppt(
    transport,
    inverter: DetectedInverter,
    values: dict[str, Any],
    runtime_state: dict[str, Any] | None,
    command_timings: list[_PollCommandTiming],
    *,
    now: float,
) -> tuple[str, ...]:
    """Append bounded Modbus reads to a successful PI30 cycle, never to a probe."""
    retry_key = "pi30_mppt_retry_after"
    if runtime_state is not None and now < runtime_state.get(retry_key, 0):
        return ()
    try:
        session = pi30_mppt.mppt_session(transport, inverter)
    except (TypeError, ValueError, RuntimeError, OSError):
        # The current adapter may not support this payload family.
        return ()
    if session is None:
        return ()
    for key, address, count in pi30_mppt.BLOCKS:
        started = time.monotonic()
        result: str | Pi30Error = "ok"
        try:
            values.update(await pi30_mppt.read_mppt_block(session, address, count))
        except (pi30_mppt.ModbusError, TypeError, ValueError, RuntimeError, OSError) as exc:
            # Keep the PI30 sample. A failed auxiliary read is not evidence
            # against the ASCII driver, nor a permanent unsupported verdict.
            timeout = isinstance(exc, TimeoutError) or _command_outcome(exc) == "timeout"
            result = Pi30Error("request_timeout" if timeout else "invalid_mppt_response")
        _record_pi30_command_stat(
            runtime_state, key, f"FC03:{address}+{count}",
            round((time.monotonic() - started) * 1000), result, command_timings,
        )
        if result != "ok":
            if runtime_state is not None:
                runtime_state[retry_key] = now + 60.0
            break
    else:
        # A comparison sensor only. Do not replace QPIGS or feed a provisional
        # sum into long-term statistics for the existing PV Power entity.
        values["pv_mppt_combined_power"] = values["pv1_input_power"] + values["pv2_input_power"]
    return tuple(key for key, _, _ in pi30_mppt.BLOCKS)


async def _async_collect_energy_values(
    session: Pi30Session,
    *,
    runtime_state: dict[str, Any] | None = None,
    now_monotonic: float | None = None,
    command_timings: list[_PollCommandTiming] | None = None,
) -> dict[str, Any]:
    values: dict[str, Any] = {}

    async def _atomic(
        command: str,
        cache_key: str,
        parse: Callable[[str], dict[str, Any]],
    ) -> dict[str, Any] | None:
        """Run request+parse as ONE command operation.

        The command counts as ``ok`` only after BOTH the transport response and
        a successful parse; a transport failure OR a parser failure is recorded
        as timeout/error (never ``ok``) and staged as a command failure. The
        measured duration covers the whole request+parse operation. Dynamic
        commands embed the date on the wire but are tracked under the stable
        ``cache_key``.
        """

        if _command_skipped_as_unsupported(runtime_state, cache_key):
            _record_pi30_command_stat(
                runtime_state, cache_key, command, 0, "skipped", command_timings
            )
            return None
        started = time.monotonic()
        try:
            payload = await session.request(command)
            parsed = parse(payload)
        except Pi30Error as exc:
            duration_ms = int(round((time.monotonic() - started) * 1000.0))
            _record_pi30_command_stat(
                runtime_state, cache_key, command, duration_ms, exc, command_timings
            )
            _record_command_failure(runtime_state, cache_key)
            return None
        duration_ms = int(round((time.monotonic() - started) * 1000.0))
        _record_pi30_command_stat(
            runtime_state, cache_key, command, duration_ms, "ok", command_timings
        )
        _record_command_success(runtime_state, cache_key)
        return parsed

    # QET gates the whole chain: a transient failure (transport OR malformed
    # payload) stops this cycle and keeps last-good values.
    parsed = await _atomic("QET", "QET", lambda p: parse_energy_counter(p, key="pv_generation_sum"))
    if parsed is None:
        return values
    values.update(parsed)

    # QLT is independent of QT/dynamic: its failure must NOT block them.
    parsed = await _atomic("QLT", "QLT", lambda p: parse_energy_counter(p, key="ac_in_generation_sum"))
    if parsed is not None:
        values.update(parsed)

    # QT gates only the clock-token dynamic commands: its failure stops just them.
    parsed = await _atomic("QT", "QT", parse_qt_clock)
    if parsed is None:
        return values
    clock_token = parsed["clock_token"]

    dynamic_specs = (
        (f"QEY{clock_token[:4]}", "QEY", "pv_generation_year"),
        (f"QEM{clock_token[:6]}", "QEM", "pv_generation_month"),
        (f"QED{clock_token[:8]}", "QED", "pv_generation_day"),
        (f"QLY{clock_token[:4]}", "QLY", "ac_in_generation_year"),
        (f"QLM{clock_token[:6]}", "QLM", "ac_in_generation_month"),
        (f"QLD{clock_token[:8]}", "QLD", "ac_in_generation_day"),
    )
    for command, cache_key, key in dynamic_specs:
        # A malformed single dynamic command fails only itself; the loop
        # continues so independent dynamic commands still run.
        parsed = await _atomic(
            command, cache_key, lambda p, key=key: parse_energy_counter(p, key=key)
        )
        if parsed is not None:
            values.update(parsed)

    return values


async def _async_capture_energy_support(
    session: Pi30Session,
    responses: dict[str, str],
    failures: dict[str, str],
) -> None:
    for command in ("QET", "QLT", "QT"):
        try:
            responses[command] = await session.request(command)
        except Exception as exc:
            failures[command] = str(exc)

    qt_payload = responses.get("QT")
    if not qt_payload:
        return

    try:
        clock_token = parse_qt_clock(qt_payload)["clock_token"]
    except Pi30Error as exc:
        failures["QT"] = str(exc)
        return

    for command in (
        f"QEY{clock_token[:4]}",
        f"QEM{clock_token[:6]}",
        f"QED{clock_token[:8]}",
        f"QLY{clock_token[:4]}",
        f"QLM{clock_token[:6]}",
        f"QLD{clock_token[:8]}",
    ):
        try:
            responses[command] = await session.request(command)
        except Exception as exc:
            failures[command] = str(exc)


def _translate_config_enums(values: dict[str, Any], schema) -> dict[str, Any]:
    translated: dict[str, Any] = {}

    _translate_config_enum(
        translated,
        values,
        schema,
        value_key="battery_type",
        code_key="battery_type_code",
        enum_table="battery_type_names",
    )
    _translate_config_enum(
        translated,
        values,
        schema,
        value_key="input_voltage_range",
        code_key="input_voltage_range_code",
        enum_table="input_voltage_range_names",
    )
    _translate_config_enum(
        translated,
        values,
        schema,
        value_key="output_source_priority",
        code_key="output_source_priority_code",
        enum_table="output_source_priority_names",
    )
    _translate_config_enum(
        translated,
        values,
        schema,
        value_key="charger_source_priority",
        code_key="charger_source_priority_code",
        enum_table="charger_source_priority_names",
    )
    _translate_config_enum(
        translated,
        values,
        schema,
        value_key="machine_type",
        code_key="machine_type_code",
        enum_table="machine_type_names",
    )
    _translate_config_enum(
        translated,
        values,
        schema,
        value_key="topology",
        code_key="topology_code",
        enum_table="topology_names",
    )
    _translate_config_enum(
        translated,
        values,
        schema,
        value_key="output_mode",
        code_key="output_mode_code",
        enum_table="output_mode_names",
    )
    if "operation_logic_code" in values and values["operation_logic_code"] is None:
        # A different QPIRI extension invalidates the previous display label.
        translated["operation_logic"] = None
    else:
        _translate_config_enum(
            translated,
            values,
            schema,
            value_key="operation_logic",
            code_key="operation_logic_code",
            enum_table="operation_logic_names",
        )

    return translated


def _translate_config_enum(
    translated: dict[str, Any],
    values: dict[str, Any],
    schema,
    *,
    value_key: str,
    code_key: str,
    enum_table: str,
) -> None:
    raw_code = values.get(code_key)
    if not isinstance(raw_code, int) or schema is None:
        return

    translated[value_key] = schema.enum_map_for(enum_table).get(raw_code, f"Unknown ({raw_code})")


def _translate_runtime_metadata(values: dict[str, Any], schema, *, battery_rating_voltage=None) -> dict[str, Any]:
    translated: dict[str, Any] = {}

    operating_mode_code = values.get("operating_mode_code")
    if isinstance(operating_mode_code, str) and schema is not None:
        translated["operating_mode"] = schema.enum_map_for("operating_mode_names").get(
            operating_mode_code,
            f"Unknown ({operating_mode_code})",
        )

    alarm_bits = values.get("alarm_bits_raw")
    if isinstance(alarm_bits, str):
        translated["alarm_status"] = _format_alarm_status(alarm_bits, schema, battery_rating_voltage)

    charge_state_code = values.get("inverter_charge_state_code")
    if isinstance(charge_state_code, int) and schema is not None:
        translated["inverter_charge_state"] = schema.enum_map_for("inverter_charge_state_names").get(
            charge_state_code,
            f"Unknown ({charge_state_code})",
        )

    return translated


def _format_alarm_status(alarm_bits: str, schema, battery_rating_voltage=None) -> str:
    if not any(bit == "1" for bit in alarm_bits):
        return "Ok"
    if schema is None:
        return "Unknown"

    labels = schema.bit_labels_for("alarm_status_names")
    if schema.key == "pi30_ascii_pi30_max":
        # MAX §2.13 and 0991/1901: these positions are not the PIP-MK
        # alarms. Never discard an asserted bit or mutate the cached schema.
        labels = {i: name for i, name in labels.items()
                  if not 24 <= i <= 30 and i not in (33, 34)
                  and (i != 31 or battery_rating_voltage == 48)}
    return "; ".join(
        labels.get(index, f"Unknown alarm bit {index}")
        for index, bit in enumerate(alarm_bits) if bit == "1"
    )


def _build_pi30_capabilities(
    values: dict[str, Any],
    capabilities: tuple[WriteCapability, ...],
) -> tuple[WriteCapability, ...]:
    battery_rating_voltage = values.get("battery_rating_voltage")
    if not isinstance(battery_rating_voltage, (int, float)) or battery_rating_voltage <= 0:
        return capabilities

    scale = float(battery_rating_voltage) / 48.0
    scaled: list[WriteCapability] = []
    for capability in capabilities:
        if capability.key == "battery_recharge_voltage":
            scaled.append(
                _replace_voltage_range(capability, scale=scale, minimum=440, maximum=510)
            )
            continue
        if capability.key == "battery_redischarge_voltage":
            scaled.append(
                _replace_voltage_range(capability, scale=scale, minimum=0, maximum=580)
            )
            continue
        if capability.key == "battery_under_voltage":
            scaled.append(
                _replace_voltage_range(capability, scale=scale, minimum=400, maximum=480)
            )
            continue
        if capability.key in {"battery_bulk_voltage", "battery_float_voltage"}:
            scaled.append(
                _replace_voltage_range(capability, scale=scale, minimum=480, maximum=584)
            )
            continue
        scaled.append(capability)
    return tuple(scaled)


def _replace_voltage_range(
    capability: WriteCapability,
    *,
    scale: float,
    minimum: int,
    maximum: int,
) -> WriteCapability:
    # Copy ONLY the two changed fields via dataclasses.replace. The previous
    # field-by-field rebuild silently dropped every field it forgot to list
    # (word_count, combine, bitmask, provenance, experimental, metadata_scope) —
    # resetting them to defaults, which e.g. reset provenance to 'inferred' and
    # quietly changed the runtime write-gating. replace() preserves everything
    # and is immune to new WriteCapability fields.
    return replace(
        capability,
        minimum=int(round(minimum * scale)),
        maximum=int(round(maximum * scale)),
    )


def _find_capability(
    capability_key: str,
    capabilities: tuple[WriteCapability, ...],
) -> WriteCapability:
    for capability in capabilities:
        if capability.key == capability_key:
            return capability
    raise ValueError(f"unsupported_capability:{capability_key}")


def _encode_capability_value(capability: WriteCapability, value: Any) -> int:
    if capability.value_kind == "bool":
        return _encode_bool_value(capability, value)
    if capability.value_kind == "enum":
        return _encode_enum_value(capability, value)
    if capability.value_kind == "scaled_u16":
        return _encode_scaled_u16_value(capability, value)
    if capability.value_kind == "u16":
        return _encode_u16_value(capability, value)
    raise ValueError(f"unsupported_value_kind:{capability.value_kind}")


def _decode_capability_value(capability: WriteCapability, raw_value: int) -> Any:
    enum_map = capability.enum_value_map
    if capability.value_kind == "bool":
        if enum_map:
            return enum_map.get(raw_value, bool(raw_value))
        return bool(raw_value)
    if enum_map:
        return enum_map.get(raw_value, f"Unknown ({raw_value})")
    if capability.divisor:
        return round(raw_value / capability.divisor, decimals_for_divisor(capability.divisor))
    return raw_value


def _encode_enum_value(capability: WriteCapability, value: Any) -> int:
    enum_map = capability.enum_value_map
    if isinstance(value, int):
        raw_value = value
    else:
        text = str(value).strip()
        if text.isdigit():
            raw_value = int(text)
        else:
            reverse_map = {label: key for key, label in enum_map.items()}
            if text not in reverse_map:
                raise ValueError(f"unsupported_enum_value:{capability.key}:{text}")
            raw_value = reverse_map[text]

    if raw_value not in enum_map:
        raise ValueError(f"unsupported_enum_raw:{capability.key}:{raw_value}")
    return raw_value


def _encode_bool_value(capability: WriteCapability, value: Any) -> int:
    if isinstance(value, bool):
        raw_value = 1 if value else 0
    elif isinstance(value, int):
        raw_value = value
    else:
        text = str(value).strip().lower()
        truthy = {"1", "true", "on", "yes", "enable", "enabled"}
        falsy = {"0", "false", "off", "no", "disable", "disabled"}
        if text in truthy:
            raw_value = 1
        elif text in falsy:
            raw_value = 0
        else:
            raise ValueError(f"unsupported_bool_value:{capability.key}:{value}")

    if raw_value not in {0, 1}:
        raise ValueError(f"unsupported_bool_raw:{capability.key}:{raw_value}")
    return raw_value


def _encode_scaled_u16_value(capability: WriteCapability, value: Any) -> int:
    if capability.divisor is None:
        raise ValueError(f"missing_divisor:{capability.key}")

    try:
        numeric = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"invalid_numeric_value:{capability.key}:{value}") from exc

    raw_value = int(round(numeric * capability.divisor))
    _validate_range(capability, raw_value)
    return raw_value


def _encode_u16_value(capability: WriteCapability, value: Any) -> int:
    try:
        raw_value = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"invalid_integer_value:{capability.key}:{value}") from exc

    _validate_range(capability, raw_value)
    return raw_value


def _validate_range(capability: WriteCapability, raw_value: int) -> None:
    if capability.minimum is not None and raw_value < capability.minimum:
        raise ValueError(f"value_below_minimum:{capability.key}:{raw_value}")
    if capability.maximum is not None and raw_value > capability.maximum:
        raise ValueError(f"value_above_maximum:{capability.key}:{raw_value}")


def _apply_flag_command_case(capability: WriteCapability, command: str, preference: str) -> str:
    """Apply explicit flag-letter intent only to a known PE/PD command.

    Profiles still own the default. Non-flag commands and device-scoped learned
    controls are never rewritten. A NAK or QFLAG reply cannot select a dialect.
    """

    if type(preference) is not str or preference not in PI30_FLAG_COMMAND_CASES:
        raise ValueError("invalid_pi30_flag_command_case")
    flag = _PI30_BOOL_COMMANDS.get(capability.key)
    if (
        preference == PI30_FLAG_CASE_PROFILE
        or capability.value_kind != "bool"
        or capability.is_device_scoped_experimental
        or flag is None
        or command not in {f"PE{flag}", f"PD{flag}", f"PE{flag.lower()}", f"PD{flag.lower()}"}
    ):
        return command
    return command[:2] + (flag.lower() if preference == "lower" else flag)


def _build_write_command(capability: WriteCapability, raw_value: int) -> str:
    if capability.command_map is not None:
        try:
            return capability.command_map[raw_value]
        except KeyError as exc:
            raise ValueError(f"unsupported_write_value:{capability.key}:{raw_value}") from exc
    if capability.command:
        encoded = str(raw_value)
        if capability.command_precision is not None:
            # Learned native numeric commands carry a proven wire decimal
            # format. Do not send scaled HA storage units as the ASCII value.
            value = Decimal(raw_value) / Decimal(capability.divisor or 1)
            encoded = f"{value:.{capability.command_precision}f}"
            if Decimal(encoded) != value:
                raise ValueError(f"unrepresentable_write_value:{capability.key}:{raw_value}")
        if capability.command_width is not None:
            encoded = encoded.zfill(capability.command_width)
        return f"{capability.command}{encoded}"
    if capability.key in _PI30_BOOL_COMMANDS:
        prefix = "PE" if raw_value else "PD"
        return f"{prefix}{_PI30_BOOL_COMMANDS[capability.key]}"
    if capability.key in _PI30_ENUM_COMMANDS:
        return f"{_PI30_ENUM_COMMANDS[capability.key]}{raw_value:02d}"
    if capability.key in _PI30_NUMERIC_COMMANDS:
        return f"{_PI30_NUMERIC_COMMANDS[capability.key]}{_format_scaled_value(capability, raw_value)}"
    raise ValueError(f"unsupported_write_command:{capability.key}")


def _translate_capability_enum_values(
    values: dict[str, Any],
    capabilities: tuple[WriteCapability, ...],
) -> None:
    """Translate categorical settings; keep physical quantities numeric.

    A current sensor and a select share the same value. Only the select's UI
    converts an ampere value to its choice label, not the telemetry producer.
    """

    for capability in capabilities:
        if capability.value_kind != "enum" or not capability.enum_value_map:
            continue
        if capability.unit:
            continue
        # Schema translation may already have produced a generic label. The
        # selected model's control map owns both the select and its readback.
        current = values.get(f"{capability.value_key}_code", values.get(capability.value_key))
        if not isinstance(current, int) or isinstance(current, bool):
            continue
        values[capability.value_key] = capability.enum_value_map.get(
            current,
            f"Unknown ({current})",
        )


def _format_scaled_value(capability: WriteCapability, raw_value: int) -> str:
    if capability.divisor is None:
        return str(raw_value)
    return f"{raw_value / capability.divisor:.{decimals_for_divisor(capability.divisor)}f}"
