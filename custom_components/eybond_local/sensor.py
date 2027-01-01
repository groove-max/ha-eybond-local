"""Sensor platform for EyeBond Local."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from math import isfinite
from typing import Any

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorStateClass,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import callback
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.restore_state import ExtraStoredData, RestoreEntity
from homeassistant.helpers.update_coordinator import CoordinatorEntity
from homeassistant.util import dt as dt_util

from .collector.signal import is_legacy_disabled_signal_entity_key
from .collector.entity_scope import filter_measurements_for_collector_session
from .runtime.coordinator import EybondLocalCoordinator
from .device_scoped_overlay import filter_learned_read_measurements_for_activation
from .derived_energy import (
    DerivedEnergyCycleDescription,
    DerivedEnergyDescription,
    compute_derived_power,
    derived_energy_cycle_descriptions_for_keys,
    derived_energy_descriptions_for_keys,
    derived_energy_entity_descriptions_for_keys,
)
from .drivers.must_optional import PV_CHANNEL_KEYS
from .drivers.registry import binary_sensors_for_runtime, measurements_for_runtime
from .energy import CyclingEnergyAccumulator, EnergyAccumulator
from .models import MeasurementDescription
from .platform_context import setup_measurement_entities

_DEVICE_CLASS_MAP: dict[str, SensorDeviceClass] = {
    "apparent_power": getattr(SensorDeviceClass, "APPARENT_POWER", "apparent_power"),
    "battery": SensorDeviceClass.BATTERY,
    "current": SensorDeviceClass.CURRENT,
    "duration": getattr(SensorDeviceClass, "DURATION", "duration"),
    "energy": SensorDeviceClass.ENERGY,
    "enum": getattr(SensorDeviceClass, "ENUM", "enum"),
    "frequency": SensorDeviceClass.FREQUENCY,
    "power": SensorDeviceClass.POWER,
    "signal_strength": getattr(SensorDeviceClass, "SIGNAL_STRENGTH", "signal_strength"),
    "temperature": SensorDeviceClass.TEMPERATURE,
    "voltage": SensorDeviceClass.VOLTAGE,
}

_STATE_CLASS_MAP: dict[str, SensorStateClass] = {
    "measurement": SensorStateClass.MEASUREMENT,
    "total": SensorStateClass.TOTAL,
    "total_increasing": SensorStateClass.TOTAL_INCREASING,
}

_FLOAT_PRECISION_DEVICE_CLASSES = {
    "current",
    "frequency",
    "temperature",
    "voltage",
}
# HA states are bounded; the runtime/support snapshot must remain lossless.
_MAX_STATE_LENGTH = 255
_CAPABILITY_LIST_SENSORS = {"write_capabilities", "blocked_write_capabilities"}
_SUMMARY_ATTRIBUTE_MAP: dict[str, tuple[tuple[str, str], ...]] = {
    "collector_poll_current_interval_seconds": (
        ("manual_backoff_active", "collector_poll_manual_backoff_active"),
        ("configured_interval_seconds", "collector_poll_interval_configured_seconds"),
        ("next_interval_seconds", "collector_poll_next_interval_seconds"),
    ),
    "operational_state": (
        ("site_mode", "site_mode_state"),
        ("power_flow", "power_flow_summary"),
        ("charging_policy", "charge_source_policy_state"),
        ("protection_status", "protection_state"),
        ("alarm_context", "alarm_context_state"),
        ("load_supply", "load_supply_state"),
        ("grid_assist", "grid_assist_state"),
        ("warnings_active", "warning_active"),
        ("fault_active", "fault_active"),
    ),
    "site_mode_state": (
        ("system_status", "operational_state"),
        ("power_flow", "power_flow_summary"),
        ("charging_policy", "charge_source_policy_state"),
        ("protection_status", "protection_state"),
        ("alarm_context", "alarm_context_state"),
        ("grid_assist", "grid_assist_state"),
        ("warnings_active", "warning_active"),
        ("fault_active", "fault_active"),
    ),
    "power_flow_summary": (
        ("load_supply", "load_supply_state"),
        ("battery_role", "battery_role_state"),
        ("pv_role", "pv_role_state"),
        ("utility_role", "utility_role_state"),
        ("charging_policy", "charge_source_policy_state"),
        ("charging_source", "charging_source_state"),
        ("grid_direction", "grid_power_direction"),
        ("battery_direction", "battery_power_direction"),
        ("output_state", "output_state"),
        ("pv_state", "pv_state"),
    ),
    "protection_state": (
        ("alarm_context", "alarm_context_state"),
        ("active_warning_count", "warning_count"),
        ("active_fault_count", "fault_count"),
        ("warning_code", "warning_code"),
        ("fault_code", "fault_code"),
        ("warning_details", "warning_descriptions"),
        ("fault_details", "fault_descriptions"),
        ("battery_protection_active", "battery_protection_active"),
        ("grid_warning_active", "grid_warning_active"),
        ("pv_warning_active", "pv_warning_active"),
        ("thermal_warning_active", "thermal_warning_active"),
        ("load_protection_active", "load_protection_active"),
    ),
    "charge_source_policy_state": (
        ("charging_source", "charging_source_state"),
        ("charging_settings", "charging_settings_state"),
        ("charging_active", "charging_active"),
        ("utility_charging_allowed", "utility_charging_allowed"),
        ("pv_only_charging", "pv_only_charging"),
    ),
    "charging_settings_state": (
        ("charging_policy", "charge_source_policy_state"),
        ("charging_source", "charging_source_state"),
        ("charging_active", "charging_active"),
        ("utility_charging_allowed", "utility_charging_allowed"),
        ("pv_only_charging", "pv_only_charging"),
    ),
    "battery_settings_state": (
        ("battery_connected", "battery_connected"),
        ("battery_equalization_enabled", "battery_equalization_enabled"),
        ("configuration_safe_mode", "configuration_safe_mode"),
    ),
    "output_settings_state": (
        ("operating_mode", "operating_mode"),
        ("configuration_safe_mode", "configuration_safe_mode"),
        ("remote_control_enabled", "remote_control_enabled"),
    ),
    "collector_signal_quality": (
        ("signal_strength_dbm", "collector_signal_strength"),
        ("signal_source", "collector_signal_strength_source"),
        ("raw_signal", "collector_signal_strength_raw"),
        ("network_diagnostics", "collector_network_diagnostics"),
    ),
    "collector_onboarding_status": (
        ("summary", "support_workflow_summary"),
        ("detection_confidence", "detection_confidence"),
        ("operation_mode", "collector_operation_mode"),
        ("callback_endpoint", "collector_server_endpoint"),
        ("protocol_asset_id", "smartess_protocol_asset_id"),
        ("protocol_profile_key", "smartess_protocol_profile_key"),
        ("collector_firmware", "smartess_collector_version"),
    ),
    "collector_callback_identity_status": (
        ("summary", "collector_callback_identity_summary"),
        ("pending_sessions", "collector_callback_pending_session_count"),
        ("recent_sessions", "collector_callback_recent_session_count"),
        ("identified_sessions", "collector_callback_identified_session_count"),
        ("unresolved_sessions", "collector_callback_unresolved_session_count"),
        ("duplicate_peer_ips", "collector_callback_duplicate_peer_ip_count"),
        # Keep configured, confirmed and current live facts separate.
        ("current_live_session", "collector_current_live_session"),
        ("live_session_protocol", "collector_live_session_protocol"),
        ("confirmed_session_protocol", "collector_confirmed_session_protocol"),
        ("confirmed_wire_binding", "collector_confirmed_wire_binding"),
        ("effective_wire_framing", "collector_callback_wire_framing"),
        ("identity_sources", "collector_callback_identity_sources"),
        ("inverter_forward_adapter", "collector_callback_inverter_forward_adapter"),
        ("adapter_conflict", "collector_callback_adapter_conflict"),
        ("configured_session_protocol", "collector_configured_session_protocol"),
        ("configured_identity_strategy", "collector_callback_identity_strategy"),
    ),
}


def _infer_float_display_precision(value: float) -> int | None:
    if not isfinite(value):
        return None
    if value.is_integer():
        return 1
    text = format(value, ".6f").rstrip("0")
    if "." not in text:
        return 0
    return len(text.rsplit(".", 1)[1])


def _is_legacy_collector_signal_sensor(
    coordinator: EybondLocalCoordinator,
    key: str,
) -> bool:
    family = ""
    try:
        family = str(getattr(coordinator, "collector_cloud_family", "") or "")
    except Exception:
        family = ""
    if not family:
        values = getattr(getattr(coordinator, "data", None), "values", {}) or {}
        family = str(values.get("collector_cloud_family", "") or "")
    return is_legacy_disabled_signal_entity_key(key, family)


async def async_setup_entry(
    hass,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Create all known sensor entities."""

    def build(current_entry, driver, inverter, has_identity):
        entities = _sensor_entities(current_entry, driver, inverter, has_identity)
        if getattr(inverter, "register_schema_name", "") != "must_pv_ph18/pv3900.json":
            return entities
        # Some single-MPPT units report the same model. Don't create a bank
        # of unavailable PV2 entities, even when HA starts before sunrise.
        coordinator = current_entry.runtime_data
        pending = [
            entity for entity in entities if isinstance(entity, EybondValueSensor)
            and entity._description.key in PV_CHANNEL_KEYS
        ]
        if not pending:
            return entities

        def ready():
            snapshot = coordinator.data
            return (snapshot is not None and snapshot.connected
                    and snapshot.runtime_value("pv2_input_power") is not None)

        if ready():
            return entities

        @callback
        def add_channels():
            if pending and coordinator.can_add_live_entities and ready():
                additions = pending.copy()
                pending.clear()
                async_add_entities(additions)

        current_entry.async_on_unload(coordinator.async_add_listener(add_channels))
        return [entity for entity in entities if entity not in pending]

    setup_measurement_entities(entry, async_add_entities, build)


def _sensor_entities(entry, driver, inverter, has_inverter_identity):
    """Build measurements and their derived entities from the same schema."""
    coordinator: EybondLocalCoordinator = entry.runtime_data
    driver_key = driver.key if driver is not None else None
    register_schema_name = getattr(inverter, "register_schema_name", "") if inverter is not None else ""
    write_capabilities = (
        inverter.capabilities
        if inverter is not None
        else (driver.write_capabilities if driver is not None else ())
    )
    measurement_descriptions = measurements_for_runtime(
        driver_key=driver_key,
        register_schema_name=register_schema_name,
        variant_key=(getattr(inverter, "variant_key", "") or None) if inverter is not None else None,
        write_capabilities=write_capabilities,
        include_all_drivers_when_unknown=False,
        collector_only_mode=not has_inverter_identity,
    )
    measurement_descriptions = filter_learned_read_measurements_for_activation(
        measurement_descriptions,
        entry_data=entry.data,
        entry_options=entry.options,
    )
    measurement_descriptions = filter_measurements_for_collector_session(
        measurement_descriptions,
        getattr(coordinator, "collector_session_protocol", ""),
    )
    measurement_descriptions = tuple(
        description
        for description in measurement_descriptions
        if not _is_legacy_collector_signal_sensor(coordinator, description.key)
    )
    binary_sensor_descriptions = binary_sensors_for_runtime(
        driver_key=driver_key,
        register_schema_name=register_schema_name,
        include_all_drivers_when_unknown=False,
        collector_only_mode=not has_inverter_identity,
    )
    measurement_keys = {description.key for description in measurement_descriptions}
    runtime_keys = measurement_keys | {
        description.key for description in binary_sensor_descriptions
    }
    derived_energy_source_descriptions = derived_energy_descriptions_for_keys(
        measurement_keys
    )
    derived_energy_descriptions = derived_energy_entity_descriptions_for_keys(
        measurement_keys
    )
    sensor_entities = [
        EybondValueSensor(coordinator, description)
        for description in measurement_descriptions
    ]
    derived_energy_entities = [
        EybondDerivedEnergySensor(coordinator, description)
        for description in derived_energy_descriptions
    ]
    derived_energy_by_key = {
        description.key: description
        for description in derived_energy_source_descriptions
    }
    derived_energy_cycle_entities = [
        EybondDerivedEnergyCycleSensor(
            coordinator,
            cycle_description,
            derived_energy_by_key[cycle_description.source_key],
        )
        for cycle_description in derived_energy_cycle_descriptions_for_keys(
            runtime_keys | set(derived_energy_by_key)
        )
        if cycle_description.source_key in derived_energy_by_key
    ]
    return [
        *sensor_entities,
        *derived_energy_entities,
        *derived_energy_cycle_entities,
    ]


class EybondValueSensor(CoordinatorEntity[EybondLocalCoordinator], SensorEntity):
    """A single decoded transport or inverter value."""

    _attr_has_entity_name = True

    def __init__(
        self,
        coordinator: EybondLocalCoordinator,
        description: MeasurementDescription,
    ) -> None:
        super().__init__(coordinator)
        self._description = description

        self._attr_unique_id = f"{coordinator.config_entry.entry_id}_{description.key}"
        self._attr_name = description.name
        self._attr_native_unit_of_measurement = description.unit
        self._attr_icon = description.icon
        self._attr_entity_registry_enabled_default = (
            False
            if _is_legacy_collector_signal_sensor(coordinator, description.key)
            else description.enabled_default
        )
        if description.translation_key:
            self._attr_translation_key = description.translation_key
        if description.options:
            self._attr_options = list(description.options)

        if description.diagnostic:
            self._attr_entity_category = EntityCategory.DIAGNOSTIC

        if description.device_class:
            device_class = _DEVICE_CLASS_MAP.get(description.device_class)
            if device_class:
                self._attr_device_class = device_class

        if description.state_class:
            state_class = _STATE_CLASS_MAP.get(description.state_class)
            if state_class:
                self._attr_state_class = state_class

    async def async_added_to_hass(self) -> None:
        parent_async_added_to_hass = getattr(super(), "async_added_to_hass", None)
        if parent_async_added_to_hass is not None:
            await parent_async_added_to_hass()
        await self._async_self_heal_entity_registry_precision()

    @property
    def device_info(self):
        return self.coordinator.device_info_for_key(self._description.key)

    @property
    def available(self) -> bool:
        if _is_legacy_collector_signal_sensor(self.coordinator, self._description.key):
            return False
        snapshot = self.coordinator.data
        if not snapshot.has_runtime_value(self._description.key):
            return False
        if self._description.live and not snapshot.connected:
            return False
        return True

    @property
    def native_value(self) -> Any:
        value = self.coordinator.data.runtime_value(self._description.key)
        if isinstance(value, str):
            if self._description.key in _CAPABILITY_LIST_SENSORS:
                return len([key for key in value.split(",") if key.strip()])
            if len(value) > _MAX_STATE_LENGTH:
                return value[: _MAX_STATE_LENGTH - 1] + "…"
        return value

    @property
    def suggested_display_precision(self) -> int | None:
        if self._description.suggested_display_precision is not None:
            return self._description.suggested_display_precision
        if self._description.device_class not in _FLOAT_PRECISION_DEVICE_CLASSES:
            return None
        value = self.native_value
        if not isinstance(value, float):
            return None
        return _infer_float_display_precision(value)

    @property
    def extra_state_attributes(self) -> dict[str, Any] | None:
        snapshot = self.coordinator.data
        fields = _SUMMARY_ATTRIBUTE_MAP.get(self._description.key)
        attributes: dict[str, Any] = {}
        value = snapshot.runtime_value(self._description.key)
        if isinstance(value, str):
            if self._description.key in _CAPABILITY_LIST_SENSORS:
                attributes["capabilities"] = [
                    key.strip() for key in value.split(",") if key.strip()
                ]
            elif len(value) > _MAX_STATE_LENGTH:
                attributes["full_value"] = value
        if fields:
            values = snapshot.runtime_values()
            for attribute_key, value_key in fields:
                value = values.get(value_key)
                # Keep the summary attribute present and stable for ANENJI's
                # small Mains-mode DC discharge, without changing the raw
                # battery-direction sensor or masking missing readings.
                if (
                    self._description.key == "power_flow_summary"
                    and attribute_key == "battery_direction"
                    and getattr(snapshot.inverter, "variant_key", "")
                    == "anenji_anj_5kw_48v_wifi"
                    and values.get("operating_mode") == "Mains"
                    and values.get("battery_role_state") == "Idle"
                    and value == "Discharging"
                ):
                    value = "Idle"
                if value is None or value == "":
                    continue
                attributes[attribute_key] = value
        return attributes or None

    async def _async_self_heal_entity_registry_precision(self) -> None:
        desired_precision = self.suggested_display_precision
        entity_id = getattr(self, "entity_id", None)
        hass = getattr(self, "hass", None)
        if desired_precision is None or not entity_id or hass is None:
            return

        from homeassistant.helpers import entity_registry as er

        registry = er.async_get(hass)
        update_entity_options = getattr(registry, "async_update_entity_options", None)
        get_entity_entry = getattr(registry, "async_get", None)
        if not callable(update_entity_options) or not callable(get_entity_entry):
            return

        entity_entry = get_entity_entry(entity_id)
        if entity_entry is None:
            return

        options = dict(getattr(entity_entry, "options", {}) or {})
        sensor_options = dict(options.get("sensor") or {})
        current_precision = sensor_options.get("suggested_display_precision")
        if current_precision == desired_precision:
            return
        if current_precision not in (None, 0):
            return

        sensor_options["suggested_display_precision"] = desired_precision
        update_entity_options(entity_id, "sensor", sensor_options)

    @callback
    def _handle_coordinator_update(self) -> None:
        self.async_write_ha_state()


@dataclass(frozen=True)
class _EnergyRestoreData(ExtraStoredData):
    """Persist counters independently of HA's unavailable state/attributes."""

    accumulated_kwh: float | None
    period_key: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {"accumulated_kwh": self.accumulated_kwh, "period_key": self.period_key}


def _restored_energy_total(last_state, extra: dict[str, Any]) -> float | None:
    """Prefer retained storage; support numeric states from older versions."""
    value = extra.get("accumulated_kwh")
    if value is None and last_state is not None:
        value = last_state.state
    if isinstance(value, bool):
        return None
    try:
        total = float(value)
    except (TypeError, ValueError):
        return None
    return total if isfinite(total) and total >= 0 else None


class EybondDerivedEnergySensor(
    RestoreEntity,
    CoordinatorEntity[EybondLocalCoordinator],
    SensorEntity,
):
    """A total_increasing energy sensor estimated from runtime power values."""

    _attr_has_entity_name = True
    _attr_device_class = SensorDeviceClass.ENERGY
    _attr_state_class = SensorStateClass.TOTAL_INCREASING
    _attr_native_unit_of_measurement = "kWh"
    _attr_suggested_display_precision = 4

    def __init__(
        self,
        coordinator: EybondLocalCoordinator,
        description: DerivedEnergyDescription,
    ) -> None:
        super().__init__(coordinator)
        self._description = description
        self._accumulator = EnergyAccumulator()
        self._native_value: float | None = None
        self._power_available = False

        self._attr_unique_id = f"{coordinator.config_entry.entry_id}_{description.key}"
        self._attr_name = description.name
        self._attr_icon = description.icon
        self._attr_entity_registry_enabled_default = description.enabled_default

    async def async_added_to_hass(self) -> None:
        """Restore the previous accumulated total after startup."""

        await super().async_added_to_hass()
        last_state = await self.async_get_last_state()
        last_extra = await self.async_get_last_extra_data()
        restored_total = _restored_energy_total(last_state, last_extra.as_dict() if last_extra else {})
        if restored_total is None:
            return
        self._accumulator.total_kwh = restored_total
        self._native_value = self._accumulator.total_kwh

    @property
    def device_info(self):
        return self.coordinator.inverter_device_info()

    @property
    def available(self) -> bool:
        return self._power_available and self._native_value is not None

    @property
    def native_value(self) -> float | None:
        return self._native_value

    @property
    def extra_restore_state_data(self) -> ExtraStoredData:
        return _EnergyRestoreData(self._native_value)

    @callback
    def _handle_coordinator_update(self) -> None:
        snapshot = self.coordinator.data
        self._power_available = False
        if not snapshot.connected:
            self._accumulator.reset_sample()
            self.async_write_ha_state()
            return

        power_w = compute_derived_power(snapshot.runtime_values(), self._description)
        if power_w is None or not isfinite(power_w):
            self._accumulator.reset_sample()
            self.async_write_ha_state()
            return

        now = datetime.now(timezone.utc)
        self._native_value = self._accumulator.accumulate(power_w, now)
        self._power_available = True
        self.async_write_ha_state()


class EybondDerivedEnergyCycleSensor(
    RestoreEntity,
    CoordinatorEntity[EybondLocalCoordinator],
    SensorEntity,
):
    """A day/month helper sensor derived from one estimated energy source."""

    _attr_has_entity_name = True
    _attr_device_class = SensorDeviceClass.ENERGY
    _attr_state_class = SensorStateClass.TOTAL_INCREASING
    _attr_native_unit_of_measurement = "kWh"
    _attr_suggested_display_precision = 4

    def __init__(
        self,
        coordinator: EybondLocalCoordinator,
        description: DerivedEnergyCycleDescription,
        source_description: DerivedEnergyDescription,
    ) -> None:
        super().__init__(coordinator)
        self._description = description
        self._source_description = source_description
        self._accumulator = CyclingEnergyAccumulator(cycle=description.cycle)
        self._native_value: float | None = None
        self._power_available = False

        self._attr_unique_id = f"{coordinator.config_entry.entry_id}_{description.key}"
        self._attr_name = description.name
        self._attr_icon = description.icon
        self._attr_entity_registry_enabled_default = description.enabled_default

    async def async_added_to_hass(self) -> None:
        """Restore the previous cycle total when it belongs to the active period."""

        await super().async_added_to_hass()
        now = dt_util.now()
        last_state = await self.async_get_last_state()
        last_extra = await self.async_get_last_extra_data()
        extra = last_extra.as_dict() if last_extra else {}
        restored_total = _restored_energy_total(last_state, extra)
        if restored_total is None:
            self._accumulator.restore(total_kwh=0.0, period_key="", now=now)
            self._native_value = self._accumulator.total_kwh
            return
        period_key = str(extra.get("period_key", "") if last_extra else
                         (last_state.attributes.get("period_key", "") if last_state else ""))
        self._accumulator.restore(total_kwh=restored_total, period_key=period_key, now=now)
        self._native_value = self._accumulator.total_kwh

    @property
    def device_info(self):
        return self.coordinator.inverter_device_info()

    @property
    def available(self) -> bool:
        return self._power_available and self._native_value is not None

    @property
    def native_value(self) -> float | None:
        return self._native_value

    @property
    def extra_restore_state_data(self) -> ExtraStoredData:
        return _EnergyRestoreData(self._native_value, self._accumulator.period_key)

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        return {
            "cycle": self._description.cycle,
            "period_key": self._accumulator.period_key,
            "source_key": self._source_description.key,
        }

    @callback
    def _handle_coordinator_update(self) -> None:
        snapshot = self.coordinator.data
        self._power_available = False
        if not snapshot.connected:
            self._accumulator.reset_sample()
            self.async_write_ha_state()
            return

        power_w = compute_derived_power(
            snapshot.runtime_values(),
            self._source_description,
        )
        if power_w is None or not isfinite(power_w):
            self._accumulator.reset_sample()
            self.async_write_ha_state()
            return

        now = dt_util.now()
        self._native_value = self._accumulator.accumulate(power_w, now)
        self._power_available = True
        self.async_write_ha_state()
