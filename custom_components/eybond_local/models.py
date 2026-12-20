"""Shared models used by the integration."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .link_models import EybondLinkRoute
from .telemetry import TelemetryPoint, TypedTelemetryFrame

if TYPE_CHECKING:
    from .connection.admission import ObservedCollectorSession
    from .connection.recovery.verification import CallbackRecoveryRoute


def key_to_title(key: str) -> str:
    """Convert an internal capability key into a user-facing title."""

    return key.replace("_", " ").title()


def decimals_for_divisor(divisor: int) -> int:
    """Infer native decimal places from a decimal power divisor."""

    decimals = 0
    current = divisor
    while current > 1 and current % 10 == 0:
        current //= 10
        decimals += 1
    return decimals


@dataclass(frozen=True, slots=True)
class ProbeTarget:
    """Transport parameters required to reach an inverter payload."""

    devcode: int
    collector_addr: int
    device_addr: int

    @property
    def link_route(self) -> EybondLinkRoute:
        """Return the link-level route for the current EyeBond tunnel."""

        return EybondLinkRoute(
            devcode=self.devcode,
            collector_addr=self.collector_addr,
        )

    @property
    def payload_address(self) -> int:
        """Return the payload-level device address on the tunneled protocol."""

        return self.device_addr


@dataclass(frozen=True, slots=True)
class RegisterValueSpec:
    """Describes how to decode one logical value from Modbus registers."""

    key: str
    register: int
    word_count: int = 1
    signed: bool = False
    combine: str = "u16"
    divisor: int | None = None
    multiplier: float | None = None
    decimals: int | None = None
    # Added to the raw register value before any scaling. Deye-style
    # temperatures encode as (raw - 1000) * 0.1 degC -> offset -1000.
    offset: int | None = None
    # Optional field ownership inside one shared 16-bit register. The raw
    # register is masked and shifted before enum/scaling is applied.
    bitmask: int | None = None
    enum_map: dict[int | str, str] | None = None
    # Modbus function the register lives under: 3 = holding, 4 = input.
    # Input and holding registers are distinct address spaces, so specs are
    # only decoded from blocks read with the same function.
    function: int = 3
    # Exact, unscaled values denoting absence on this register only.
    unavailable_values: tuple[int, ...] = ()
    # A peripheral may leave plausible stale values while its link is down.
    # The status word must come from the same successful FC03/FC04 response.
    validity_register: int | None = None
    validity_values: tuple[int, ...] = ()
    # Inclusive bounds on each unsigned wire word, before combining/scaling.
    word_range: tuple[int, int] | None = None


@dataclass(frozen=True, slots=True)
class CapabilityChoice:
    """One structured enum choice for a writable capability."""

    value: int
    label: str
    description: str = ""
    order: int = 1000
    advanced: bool = False


@dataclass(frozen=True, slots=True)
class CapabilityRecommendation:
    """One declarative recommendation for a capability value."""

    value: Any
    reason: str
    conditions: tuple["CapabilityCondition", ...] = ()
    label: str = ""
    priority: int = 1000


@dataclass(frozen=True, slots=True)
class CapabilityPresetItem:
    """One target value inside a named multi-setting preset."""

    capability_key: str
    value: Any
    reason: str = ""
    order: int = 1000


@dataclass(frozen=True, slots=True)
class CapabilityPreset:
    """Declarative multi-setting preset assembled from capability values."""

    key: str
    title: str
    description: str
    items: tuple[CapabilityPresetItem, ...]
    conditions: tuple["CapabilityCondition", ...] = ()
    group: str = "recommended"
    order: int = 1000
    icon: str | None = None
    advanced: bool = False
    requires_confirm: bool = True

    def runtime_state(
        self,
        inverter: "DetectedInverter",
        values: Mapping[str, Any],
    ) -> "CapabilityPresetRuntimeState":
        """Evaluate whether the preset is currently visible and applicable."""

        _, condition_warnings = _evaluate_conditions(self.conditions, values)
        visible = True
        applicable = True
        matches_current = True
        warnings: list[str] = list(condition_warnings)

        for item in sorted(self.items, key=lambda item: (item.order, item.capability_key)):
            try:
                capability = inverter.get_capability(item.capability_key)
            except KeyError:
                applicable = False
                matches_current = False
                warnings.append(
                    f"Capability {item.capability_key!r} is not supported by the detected inverter."
                )
                continue

            runtime_state = capability.runtime_state(values)
            current_value = values.get(capability.value_key)
            target_label = _recommendation_label(capability, item.value)
            item_matches = current_value == item.value or current_value == target_label
            matches_current = matches_current and item_matches

            if not runtime_state.editable:
                applicable = False
                if runtime_state.reasons:
                    warnings.extend(
                        f"{capability.display_name}: {reason}"
                        for reason in runtime_state.reasons
                    )
                else:
                    warnings.append(
                        f"{capability.display_name}: capability is not editable right now."
                    )

            warnings.extend(
                f"{capability.display_name}: {warning}"
                for warning in runtime_state.warnings
            )

        return CapabilityPresetRuntimeState(
            visible=visible,
            applicable=applicable,
            reasons=(),
            warnings=_dedupe_texts(warnings),
            matches_current=matches_current,
        )


@dataclass(frozen=True, slots=True)
class WriteCapability:
    """Declarative schema for one writable inverter capability."""

    key: str
    register: int
    value_kind: str
    note: str
    command: str = ""
    command_map: dict[int, str] | None = None
    word_count: int = 1
    combine: str = "u16"
    # When set, the capability owns ONLY these bits of a single shared 16-bit
    # register: writes read-modify-write the register (other bits preserved),
    # reads extract the masked field shifted down to bit 0. Example: OP2
    # output enable = register 354, bitmask 0x0001.
    bitmask: int | None = None
    tested: bool = False
    provenance: str = "inferred"
    support_tier: str = ""
    support_notes: str = ""
    action_value: int | None = None
    divisor: int | None = None
    # Native value = raw register value * multiplier. This complements the
    # divisor form used by most protocols and covers high-power Deye maps
    # whose documented unit is 10 W per register count.
    multiplier: float | None = None
    minimum: int | None = None
    maximum: int | None = None
    command_width: int | None = None
    command_precision: int | None = None
    enum_map: dict[int, str] | None = None
    choices: tuple[CapabilityChoice, ...] = ()
    recommendations: tuple[CapabilityRecommendation, ...] = ()
    title: str = ""
    group: str = "config"
    order: int = 1000
    unit: str | None = None
    device_class: str | None = None
    step: float | None = None
    enabled_default: bool = False
    advanced: bool = False
    requires_confirm: bool = False
    reboot_required: bool = False
    read_key: str = ""
    depends_on: tuple[str, ...] = ()
    affects: tuple[str, ...] = ()
    exclusive_with: tuple[str, ...] = ()
    change_summary: str = ""
    unsafe_while_running: bool = False
    safe_operating_modes: tuple[str, ...] = ("Power On", "Standby", "Fault")
    visible_if: tuple["CapabilityCondition", ...] = ()
    editable_if: tuple["CapabilityCondition", ...] = ()
    experimental: bool = False
    metadata_scope: str = ""
    # Modbus write function override: some firmwares only accept single-register
    # writes (0x06) for their config registers. None keeps the driver default
    # (multiple-register write, 0x10).
    write_function: int | None = None
    # Minimum settling time after a successful write, before reading it back.
    write_settle_ms: int = 0
    # Optional register-level quantum, anchored at minimum (or zero).
    write_step_words: int = 1
    ticking_seconds_readback: bool = False
    # Whether normal polling may add a dedicated read solely to project this
    # capability's value. Exact write confirmation is independent of this flag.
    poll_readback: bool = True
    # Explicit legacy learned keys for a reviewed builtin promotion. These are
    # presentation aliases, never permission to change a write contract.
    learned_control_aliases: tuple[str, ...] = ()
    # Model documentation shown only after a driver-classified rejection.
    # Advisory text, never a validator, dynamic bound or write permission.
    write_rejection_hint: str = ""
    write_rejection_context: tuple[str, ...] = ()
    # Exclusive lower and upper setpoints in the same native units and resolution.
    strict_between: tuple[str, ...] = ()

    @property
    def value_key(self) -> str:
        """Runtime value key used to read the current native value."""

        return self.read_key or self.key

    @property
    def bitmask_shift(self) -> int:
        """Bit offset of the masked field (position of the mask's lowest set bit)."""

        if not self.bitmask:
            return 0
        return (self.bitmask & -self.bitmask).bit_length() - 1

    @property
    def display_name(self) -> str:
        """User-facing capability name."""

        return self.title or key_to_title(self.key)

    @property
    def native_minimum(self) -> int | float | None:
        """Return the minimum value in native units."""

        return self._to_native(self.minimum)

    @property
    def native_maximum(self) -> int | float | None:
        """Return the maximum value in native units."""

        return self._to_native(self.maximum)

    @property
    def encoding_maximum(self) -> int:
        """Largest raw value the numeric wire field can represent, not a setpoint limit."""

        if self.bitmask:
            return self.bitmask >> self.bitmask_shift
        return 0xFFFFFFFF if self.value_kind == "u32" else 0xFFFF

    @property
    def number_minimum(self) -> int | float:
        """HA requires a bound even when no device-specific minimum is known."""

        return self.native_minimum if self.minimum is not None else 0

    @property
    def number_maximum(self) -> int | float:
        """Use the scaled encoding ceiling when no device-specific maximum is known."""

        return self.native_maximum if self.maximum is not None else self._to_native(self.encoding_maximum)

    def number_bounds(self, values: Mapping[str, Any]) -> tuple[float, float] | None:
        """Intersect static limits with the current gap between two related settings."""

        if not self.strict_between:
            return self.number_minimum, self.number_maximum
        lower, upper = (values.get(key) for key in self.strict_between)
        # Work in wire units: 22.3 - 0.1 must not exclude exactly 22.2.
        scale = self.divisor or 1
        for value in (lower, upper):
            if (type(value) not in (int, float) or not 0 <= value <= 65535 / scale
                    or round(value * scale) / scale != value):
                return None
        low = max(self.number_minimum, (round(lower * scale) + 1) / scale)
        high = min(self.number_maximum, (round(upper * scale) - 1) / scale)
        return (low, high) if low <= high else None

    def validate_number_window(self, values: Mapping[str, Any], value: Any) -> None:
        """Recheck the live window before encoding, including HA service calls."""

        bounds = self.number_bounds(values)
        if not bounds or type(value) not in (float, int) or not bounds[0] <= value <= bounds[1]:
            raise ValueError(f"value_outside_live_range:{self.key}:{bounds}")
        scale = self.divisor or 1
        if round(value * scale) / scale != value:
            raise ValueError(f"value_outside_step:{self.key}:{self.native_step}")

    @property
    def native_step(self) -> float:
        """Return the native UI step."""

        if self.step is not None:
            return self.step
        if self.divisor:
            return 1 / self.divisor
        if self.multiplier is not None:
            return self.multiplier
        return 1.0

    @property
    def validation_state(self) -> str:
        """Return the capability validation state used for support reporting."""

        return "tested" if self.tested else "untested"

    @property
    def allows_runtime_write_without_local_proof(self) -> bool:
        """Cloud hints are metadata only and never sufficient for runtime writes."""

        return self.provenance != "cloud_hint"

    @property
    def resolved_support_tier(self) -> str:
        """Return the effective support tier for runtime/docs export."""

        if self.support_tier:
            return self.support_tier
        if self.visible_if or self.editable_if or self.unsafe_while_running:
            return "conditional"
        return "standard"

    @property
    def is_device_scoped_experimental(self) -> bool:
        """Return whether this capability belongs to a device-scoped experimental overlay."""

        return self.experimental and self.metadata_scope == "device"

    @property
    def enum_options(self) -> list[str]:
        """Return sorted user-facing enum labels."""

        return [choice.label for choice in self.enum_choices]

    @property
    def enum_choices(self) -> tuple[CapabilityChoice, ...]:
        """Return structured enum choices for this capability."""

        if self.choices:
            return tuple(sorted(self.choices, key=lambda choice: (choice.order, choice.value)))
        if not self.enum_map:
            return ()
        return tuple(
            CapabilityChoice(value=value, label=label, order=value)
            for value, label in sorted(self.enum_map.items())
        )

    @property
    def enum_value_map(self) -> dict[int, str]:
        """Return the effective enum value -> label mapping."""

        if self.enum_map:
            return self.enum_map
        return {choice.value: choice.label for choice in self.enum_choices}

    def _to_native(self, raw: int | None) -> int | float | None:
        if raw is None:
            return None
        if self.divisor:
            return round(raw / self.divisor, decimals_for_divisor(self.divisor))
        if self.multiplier is not None:
            return raw * self.multiplier
        return raw

    def runtime_state(self, values: Mapping[str, Any]) -> "CapabilityRuntimeState":
        """Evaluate visibility/editability rules against runtime values."""

        _, visible_warnings = _evaluate_conditions(self.visible_if, values)
        _, editable_warnings = _evaluate_conditions(self.editable_if, values)
        visible_ok = _conditions_met_for_effects(self.visible_if, values, {"hide", "block"})
        editable_ok = _conditions_met_for_effects(self.editable_if, values, {"disable", "block"})
        visible = visible_ok
        editable = visible_ok and editable_ok
        runtime_reasons: list[str] = []

        if self.strict_between and self.number_bounds(values) is None:
            editable = False
            runtime_reasons.append("No valid interval between the related settings.")

        hidden_reason = values.get(f"capability_hidden_reason_{self.key}")
        if hidden_reason:
            visible = False
            editable = False
            runtime_reasons.append(str(hidden_reason))

        blocked_reason = values.get(f"capability_block_reason_{self.key}")
        blocked_action = values.get(f"capability_block_action_{self.key}")
        if blocked_reason:
            editable = False
            runtime_reasons.append(str(blocked_reason))
            if blocked_action:
                runtime_reasons.append(f"Suggested action: {blocked_action}")

        warnings = [
            *visible_warnings,
            *editable_warnings,
            *_build_runtime_warnings(self, values),
        ]
        recommendations = _evaluate_recommendations(self, values)
        return CapabilityRuntimeState(
            visible=visible,
            editable=editable,
            reasons=_dedupe_texts(runtime_reasons),
            warnings=_dedupe_texts(warnings),
            recommendations=recommendations,
        )


@dataclass(frozen=True, slots=True)
class CapabilityCondition:
    """One declarative condition used to control capability visibility/editability."""

    key: str
    operator: str = "eq"
    value: Any = True
    reason: str = ""
    effect: str = "warning"


@dataclass(frozen=True, slots=True)
class CapabilityRuntimeState:
    """Evaluated runtime state for one capability."""

    visible: bool = True
    editable: bool = True
    reasons: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    recommendations: tuple["ResolvedCapabilityRecommendation", ...] = ()


@dataclass(frozen=True, slots=True)
class CapabilityPresetRuntimeState:
    """Evaluated runtime state for one preset."""

    visible: bool = True
    applicable: bool = True
    reasons: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    matches_current: bool = False


@dataclass(frozen=True, slots=True)
class CapabilityBlocker:
    """Runtime block applied after the inverter rejects one capability write."""

    code: str
    reason: str
    suggested_action: str = ""
    exception_code: int | None = None
    clear_on: str = "mode_change"


@dataclass(frozen=True, slots=True)
class ResolvedCapabilityRecommendation:
    """A recommendation after its runtime conditions have been evaluated."""

    value: Any
    label: str
    reason: str
    priority: int = 1000
    matches_current: bool = False


@dataclass(frozen=True, slots=True)
class CapabilityGroup:
    """Declarative UI grouping for related writable capabilities."""

    key: str
    title: str
    order: int = 1000
    description: str = ""
    icon: str | None = None
    advanced: bool = False


@dataclass(slots=True)
class CollectorInfo:
    """Runtime metadata for the connected collector."""

    remote_ip: str = ""
    remote_port: int | None = None
    connection_count: int = 0
    connection_replace_count: int = 0
    disconnect_count: int = 0
    pending_request_drop_count: int = 0
    raw_request_count: int = 0
    raw_response_count: int = 0
    raw_timeout_count: int = 0
    raw_unhandled_line_count: int = 0
    raw_last_request_ascii: str = ""
    raw_last_request_hex: str = ""
    raw_last_response_ascii: str = ""
    raw_last_response_hex: str = ""
    raw_last_timeout_request_ascii: str = ""
    raw_last_parser: str = ""
    raw_last_frame_format: str = ""
    raw_last_spacing_wait_ms: int = 0
    raw_last_response_duration_ms: int = 0
    raw_last_total_duration_ms: int = 0
    inverter_forward_mode: str = ""
    last_disconnect_reason: str = ""
    # MIXED framing kill latched for the MPPT poller. Survives run() clearing
    # last_disconnect_reason on reconnect; poller take-clears after reading.
    mppt_framing_failure_latch: str = ""
    discovery_restart_count: int = 0
    last_discovery_reason: str = ""
    collector_pn: str = ""
    last_devcode: int | None = None
    heartbeat_devcode: int | None = None
    heartbeat_payload_hex: str = ""
    last_udp_reply: str = ""
    last_udp_reply_from: str = ""
    profile_key: str = ""
    profile_name: str = ""
    heartbeat_ascii: str = ""
    heartbeat_payload_len: int | None = None
    heartbeat_format_key: str = ""
    heartbeat_suffix_ascii: str = ""
    heartbeat_suffix_kind: str = ""
    heartbeat_suffix_uint: int | None = None
    devcode_major: int | None = None
    devcode_minor: int | None = None
    collector_pn_prefix: str = ""
    collector_pn_digits: str = ""
    heartbeat_age_seconds: float | None = None
    heartbeat_fresh: bool | None = None
    collector_cloud_family: str = ""
    collector_cloud_family_source: str = ""
    collector_cloud_family_confidence: str = ""
    collector_server_endpoint: str = ""
    collector_cloud_profile_key: str = ""
    collector_cloud_profile_label: str = ""
    collector_cloud_profile_source: str = ""
    collector_cloud_profile_confidence: str = ""
    smartess_collector_version: str = ""
    smartess_protocol_raw_id: str = ""
    smartess_protocol_asset_id: str = ""
    smartess_protocol_asset_name: str = ""
    smartess_protocol_suffix: str = ""
    smartess_protocol_profile_key: str = ""
    smartess_protocol_name: str = ""
    smartess_device_address: int | None = None
    collector_virtual_bridge: bool = False
    collector_bridge_kind: str = ""
    collector_bridge_version: str = ""


def _strict_optional_metadata_text(value: object, *, field_name: str) -> str:
    """Validate one already-normalized metadata field without coercion."""

    if type(value) is not str:
        raise TypeError(f"{field_name}_not_string")
    if value != value.strip():
        raise ValueError(f"{field_name}_not_normalized")
    return value


@dataclass(frozen=True, slots=True)
class CollectorCloudProfile:
    """One coherent collector cloud-profile identity and its provenance.

    This is runtime metadata, not inverter telemetry and not provider
    selection. The profile key owns its label/source/confidence as one value
    object so callers cannot accidentally combine fields from different
    runtime or persisted observations.
    """

    key: str = ""
    label: str = ""
    source: str = ""
    confidence: str = ""

    def __post_init__(self) -> None:
        _strict_optional_metadata_text(self.key, field_name="collector_cloud_profile_key")
        _strict_optional_metadata_text(
            self.label,
            field_name="collector_cloud_profile_label",
        )
        _strict_optional_metadata_text(
            self.source,
            field_name="collector_cloud_profile_source",
        )
        _strict_optional_metadata_text(
            self.confidence,
            field_name="collector_cloud_profile_confidence",
        )
        if not self.key and (self.label or self.source or self.confidence):
            raise ValueError("collector_cloud_profile_metadata_without_key")

    @property
    def known(self) -> bool:
        """Return whether a concrete cloud profile is present."""

        return bool(self.key)


@dataclass(slots=True)
class CollectorCandidate:
    """One collector candidate found during onboarding discovery."""

    target_ip: str
    source: str
    ip: str = ""
    session_protocol: str = ""
    udp_reply: str = ""
    udp_reply_from: str = ""
    connected: bool = False
    collector: CollectorInfo | None = None


@dataclass(slots=True)
class DriverMatch:
    """One matched inverter identity produced by driver probing."""

    driver_key: str
    protocol_family: str
    model_name: str
    serial_number: str
    probe_target: ProbeTarget
    variant_key: str = "default"
    confidence: str = "high"
    reasons: tuple[str, ...] = ()
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class DetectedInverter:
    """Result of a successful driver probe."""

    driver_key: str
    protocol_family: str
    model_name: str
    serial_number: str
    probe_target: ProbeTarget
    variant_key: str = "default"
    details: dict[str, Any] = field(default_factory=dict)
    profile_name: str = ""
    register_schema_name: str = ""
    capability_groups: tuple[CapabilityGroup, ...] = ()
    capabilities: tuple[WriteCapability, ...] = ()
    capability_presets: tuple[CapabilityPreset, ...] = ()

    def get_capability(self, capability_key: str) -> WriteCapability:
        """Return the declared capability by key."""

        for capability in self.capabilities:
            if capability.key == capability_key:
                return capability
        raise KeyError(capability_key)

    def get_capability_preset(self, preset_key: str) -> CapabilityPreset:
        """Return the declared preset by key."""

        for preset in self.capability_presets:
            if preset.key == preset_key:
                return preset
        raise KeyError(preset_key)


@dataclass(frozen=True, slots=True)
class TargetDetectionEvidence:
    """Structured evidence for one onboarding target probe."""

    status: str = "unknown"
    reason: str = ""
    budget_exhausted: bool = False
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class OnboardingResult:
    """Aggregated result of one onboarding detection attempt."""

    collector: CollectorCandidate | None = None
    match: DriverMatch | None = None
    alternative_matches: tuple[DriverMatch, ...] = ()
    connection_type: str = "eybond"
    connection_mode: str = ""
    warnings: tuple[str, ...] = ()
    next_action: str = ""
    last_error: str | None = None
    detection: TargetDetectionEvidence | None = None
    # The typed physical callback session this result was projected from, or
    # ``None`` for results that are not an observed callback session. This is the
    # config-flow admission trust boundary -- session authority no longer travels
    # through the free-form ``detection.details`` dict.
    observed_session: ObservedCollectorSession | None = None
    # Exact callback route exercised by this ACTIVE scan result.  It is a
    # transient admission capability, never inferred from the TCP peer/reply
    # source and never persisted by the detector itself.
    callback_route: CallbackRecoveryRoute | None = None

    @property
    def confidence(self) -> str:
        """Return the effective overall confidence for this result."""

        if self.match is not None:
            return self.match.confidence
        if self.collector is not None and self.collector.connected:
            return "low"
        return "none"


@dataclass(frozen=True, slots=True)
class MeasurementDescription:
    """Home Assistant sensor metadata for a parsed value."""

    key: str
    name: str
    translation_key: str | None = None
    unit: str | None = None
    device_class: str | None = None
    state_class: str | None = None
    options: tuple[str, ...] | None = None
    icon: str | None = None
    diagnostic: bool = False
    enabled_default: bool = True
    live: bool = True
    suggested_display_precision: int | None = None


@dataclass(frozen=True, slots=True)
class BinarySensorDescription:
    """Home Assistant binary sensor metadata for one boolean runtime value."""

    key: str
    name: str
    device_class: str | None = None
    icon: str | None = None
    diagnostic: bool = False
    enabled_default: bool = True
    live: bool = True


@dataclass(slots=True)
class RuntimeSnapshot:
    """Snapshot returned by the coordinator on every refresh cycle."""

    connected: bool = False
    collector: CollectorInfo | None = None
    inverter: DetectedInverter | None = None
    # Broad non-telemetry runtime metadata and diagnostics. Driver scalar
    # values are published by ``telemetry`` and merged only by the explicit
    # typed-first compatibility view below.
    values: dict[str, Any] = field(default_factory=dict)
    last_error: str | None = None
    # Typed scalar driver telemetry lives beside the broad metadata ``values``
    # projection. Tooling/metadata dicts and lists deliberately remain outside
    # this frame.
    telemetry: TypedTelemetryFrame = field(default_factory=TypedTelemetryFrame.empty)

    def telemetry_point(self, key: str) -> TelemetryPoint | None:
        """Return a typed point when this runtime key has migrated coverage."""

        return self.telemetry.point(key)

    def has_runtime_value(self, key: str) -> bool:
        """Check typed telemetry first, then broad runtime metadata."""

        return self.telemetry_point(key) is not None or key in self.values

    def runtime_value(self, key: str, default: Any = None) -> Any:
        """Read typed telemetry first, falling back to broad runtime metadata.

        The fallback keeps metadata and structured diagnostics available to
        mapping-oriented consumers. A present typed ``None`` is authoritative
        and is not confused with an absent point.
        """

        point = self.telemetry_point(key)
        if point is not None:
            return point.value
        return self.values.get(key, default)

    def runtime_values(self) -> dict[str, Any]:
        """Return the typed-first compatibility view for mapping consumers.

        Metadata, blockers, and structured diagnostics remain available from
        ``values``. Typed telemetry supplies driver scalar values. Neither
        source mapping is mutated.
        """

        merged = dict(self.values)
        merged.update(self.telemetry.values())
        return merged

    @property
    def collector_server_endpoint(self) -> str:
        """Return the typed collector endpoint with a legacy fallback.

        ``CollectorInfo`` is the typed owner. The mapping fallback keeps old and
        partially constructed snapshots readable while endpoint writers migrate
        to :meth:`set_collector_server_endpoint`.
        """

        collector = self.collector
        candidate = (
            getattr(collector, "collector_server_endpoint", "")
            if collector is not None
            else ""
        )
        if type(candidate) is str and candidate and candidate == candidate.strip():
            return candidate
        legacy = self.values.get("collector_server_endpoint", "")
        if type(legacy) is str and legacy and legacy == legacy.strip():
            return legacy
        return ""

    def set_collector_server_endpoint(self, endpoint: str) -> None:
        """Synchronize one normalized endpoint into both runtime projections."""

        if type(endpoint) is not str:
            raise TypeError("collector_server_endpoint_not_string")
        if endpoint != endpoint.strip():
            raise ValueError("collector_server_endpoint_not_normalized")
        if self.collector is not None:
            self.collector.collector_server_endpoint = endpoint
        if endpoint:
            self.values["collector_server_endpoint"] = endpoint
        else:
            self.values.pop("collector_server_endpoint", None)

    @staticmethod
    def _cloud_profile_candidate(
        *,
        key: object,
        label: object,
        source: object,
        confidence: object,
    ) -> CollectorCloudProfile | None:
        """Build one strict profile candidate, failing closed without coercion."""

        try:
            normalized_key = _strict_optional_metadata_text(
                key,
                field_name="collector_cloud_profile_key",
            )
            normalized_label = _strict_optional_metadata_text(
                label,
                field_name="collector_cloud_profile_label",
            )
            normalized_source = _strict_optional_metadata_text(
                source,
                field_name="collector_cloud_profile_source",
            )
            normalized_confidence = _strict_optional_metadata_text(
                confidence,
                field_name="collector_cloud_profile_confidence",
            )
            if not normalized_key:
                return None
            return CollectorCloudProfile(
                key=normalized_key,
                label=normalized_label,
                source=normalized_source,
                confidence=normalized_confidence,
            )
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _first_cloud_profile_value(*values: object) -> str | None:
        """Select the first non-empty strict string or reject the source layer."""

        for value in values:
            if type(value) is not str or value != value.strip():
                return None
            if value:
                return value
        return ""

    @property
    def collector_cloud_profile(self) -> CollectorCloudProfile:
        """Return one typed-first cloud profile with an explicit legacy fallback.

        A candidate is selected as a whole. Its key, label and provenance are
        never assembled from different layers. The SmartESS-named fields are
        compatibility inputs for the older AT protocol parser; they do not
        imply that the provider itself is SmartESS.
        """

        collector = self.collector
        if collector is not None:
            explicit_key = getattr(collector, "collector_cloud_profile_key", "")
            key = self._first_cloud_profile_value(
                explicit_key,
                getattr(collector, "smartess_protocol_profile_key", ""),
            )
            label = self._first_cloud_profile_value(
                getattr(collector, "collector_cloud_profile_label", ""),
                getattr(collector, "smartess_protocol_name", ""),
                getattr(collector, "smartess_protocol_asset_name", ""),
            )
            source = self._first_cloud_profile_value(
                getattr(collector, "collector_cloud_profile_source", ""),
            )
            confidence = self._first_cloud_profile_value(
                getattr(collector, "collector_cloud_profile_confidence", ""),
            )
            if None in (key, label, source, confidence):
                return CollectorCloudProfile()
            candidate = self._cloud_profile_candidate(
                key=key,
                label=label,
                source=source or ("runtime_observed" if key else ""),
                confidence=confidence or ("high" if key else ""),
            )
            if candidate is not None:
                return candidate
            # A malformed explicit typed key must not resurrect a stale legacy
            # mapping. Empty typed fields are the compatibility case.
            if explicit_key:
                return CollectorCloudProfile()

        values = self.values
        explicit_key = values.get("collector_cloud_profile_key", "")
        key = self._first_cloud_profile_value(
            explicit_key,
            values.get("smartess_protocol_profile_key", ""),
            values.get("smartess_profile_key", ""),
        )
        label = self._first_cloud_profile_value(
            values.get("collector_cloud_profile_label", ""),
            values.get("smartess_protocol_name", ""),
            values.get("smartess_protocol_asset_name", ""),
        )
        source = self._first_cloud_profile_value(
            values.get("collector_cloud_profile_source", ""),
        )
        confidence = self._first_cloud_profile_value(
            values.get("collector_cloud_profile_confidence", ""),
        )
        if None in (key, label, source, confidence):
            return CollectorCloudProfile()
        return self._cloud_profile_candidate(
            key=key,
            label=label,
            source=source or ("runtime_observed" if key else ""),
            confidence=confidence or ("high" if key else ""),
        ) or CollectorCloudProfile()

    def set_collector_cloud_profile(self, profile: CollectorCloudProfile) -> None:
        """Synchronize one exact cloud profile into both runtime projections."""

        if type(profile) is not CollectorCloudProfile:
            raise TypeError("collector_cloud_profile_invalid")
        collector = self.collector
        if collector is not None:
            collector.collector_cloud_profile_key = profile.key
            collector.collector_cloud_profile_label = profile.label
            collector.collector_cloud_profile_source = profile.source
            collector.collector_cloud_profile_confidence = profile.confidence
        fields = {
            "collector_cloud_profile_key": profile.key,
            "collector_cloud_profile_label": profile.label,
            "collector_cloud_profile_source": profile.source,
            "collector_cloud_profile_confidence": profile.confidence,
        }
        for key, value in fields.items():
            if value:
                self.values[key] = value
            else:
                self.values.pop(key, None)


def _evaluate_conditions(
    conditions: tuple[CapabilityCondition, ...],
    values: Mapping[str, Any],
) -> tuple[bool, tuple[str, ...]]:
    reasons: list[str] = []
    for condition in conditions:
        actual = values.get(condition.key)
        if _match_condition(condition, actual):
            continue
        reasons.append(condition.reason or _default_condition_reason(condition, actual))
    return (not reasons, tuple(reasons))


def _conditions_met_for_effects(
    conditions: tuple[CapabilityCondition, ...],
    values: Mapping[str, Any],
    effects: set[str],
) -> bool:
    for condition in conditions:
        if condition.effect not in effects:
            continue
        actual = values.get(condition.key)
        if not _match_condition(condition, actual):
            return False
    return True


def _match_condition(condition: CapabilityCondition, actual: Any) -> bool:
    if condition.operator == "eq":
        return actual == condition.value
    if condition.operator == "ne":
        return actual != condition.value
    if condition.operator == "in":
        return actual in condition.value
    if condition.operator == "not_in":
        return actual not in condition.value
    if condition.operator == "between":
        low, high = condition.value
        return type(actual) in (int, float) and low <= actual <= high
    if condition.operator == "truthy":
        return bool(actual)
    if condition.operator == "falsy":
        return not bool(actual)
    raise ValueError(f"unsupported_condition_operator:{condition.operator}")


def _default_condition_reason(condition: CapabilityCondition, actual: Any) -> str:
    return (
        f"Condition not met for {condition.key}: "
        f"operator={condition.operator} expected={condition.value!r} actual={actual!r}"
    )


def _build_runtime_warnings(
    capability: WriteCapability,
    values: Mapping[str, Any],
) -> tuple[str, ...]:
    warnings: list[str] = []
    if capability.unsafe_while_running:
        operating_mode = values.get("operating_mode")
        if operating_mode and operating_mode not in capability.safe_operating_modes:
            warnings.append(
                f"Changing this setting while inverter mode is {operating_mode!r} may be unsafe."
            )
    return tuple(warnings)


def _evaluate_recommendations(
    capability: WriteCapability,
    values: Mapping[str, Any],
) -> tuple[ResolvedCapabilityRecommendation, ...]:
    current_value = values.get(capability.value_key)
    resolved: list[ResolvedCapabilityRecommendation] = []

    for recommendation in sorted(
        capability.recommendations,
        key=lambda recommendation: recommendation.priority,
    ):
        matched, _ = _evaluate_conditions(recommendation.conditions, values)
        if not matched:
            continue

        label = recommendation.label or _recommendation_label(capability, recommendation.value)
        resolved.append(
            ResolvedCapabilityRecommendation(
                value=recommendation.value,
                label=label,
                reason=recommendation.reason,
                priority=recommendation.priority,
                matches_current=current_value == label or current_value == recommendation.value,
            )
        )

    return tuple(resolved)


def _recommendation_label(capability: WriteCapability, value: Any) -> str:
    enum_map = capability.enum_value_map
    if enum_map and value in enum_map:
        return enum_map[value]
    return str(value)


def _dedupe_texts(items: tuple[str, ...] | list[str]) -> tuple[str, ...]:
    """Preserve order while removing duplicate messages."""

    seen: set[str] = set()
    deduped: list[str] = []
    for item in items:
        if item in seen:
            continue
        seen.add(item)
        deduped.append(item)
    return tuple(deduped)
