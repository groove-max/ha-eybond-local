"""Number platform for writable inverter capabilities."""

from __future__ import annotations

from typing import Any

from homeassistant.components.number import NumberEntity, NumberMode
from homeassistant.config_entries import ConfigEntry
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .runtime.coordinator import EybondLocalCoordinator
from .models import WriteCapability
from .platform_context import entity_setup_context
from .schema import serialize_capability


def default_enabled_runtime_number_keys_for_runtime(
    coordinator: EybondLocalCoordinator,
) -> set[str]:
    """Return menu-independent runtime number keys for entity self-healing.

    Proxy duration is owned by the proxy-capture options form. Exposing it as a
    second writable entity created two authorities for one session timer.
    """

    del coordinator
    return set()


async def async_setup_entry(
    hass,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Create number entities for numeric write capabilities."""

    coordinator: EybondLocalCoordinator = entry.runtime_data
    driver, inverter, has_inverter_identity = entity_setup_context(entry, coordinator)
    # Without an inverter identity, capability entities would describe a
    # phantom inverter on the collector device (manual driver hint, nothing
    # attached yet). The entry reloads once detection persists an identity.
    capabilities = (
        (
            inverter.capabilities
            if inverter is not None
            else (driver.write_capabilities if driver is not None else ())
        )
        if has_inverter_identity
        else ()
    )
    async_add_entities(
        [
            *(
                EybondCapabilityNumber(coordinator, capability)
                for capability in capabilities
                if capability.value_kind in {"scaled_u16", "u16", "u32"}
                if coordinator.can_expose_capability(capability)
            )
        ]
    )


class EybondCapabilityNumber(CoordinatorEntity[EybondLocalCoordinator], NumberEntity):
    """One writable numeric capability backed by the driver capability map."""

    _attr_has_entity_name = True
    _attr_mode = NumberMode.BOX
    _attr_entity_category = EntityCategory.CONFIG

    def __init__(
        self,
        coordinator: EybondLocalCoordinator,
        capability: WriteCapability,
    ) -> None:
        super().__init__(coordinator)
        self._capability = capability

        self._attr_unique_id = f"{coordinator.config_entry.entry_id}_number_{capability.key}"
        self._attr_name = capability.display_name
        self._attr_native_step = capability.native_step
        self._attr_entity_registry_enabled_default = coordinator.capability_enabled_by_default(
            capability
        )
        self._attr_native_unit_of_measurement = capability.unit

    @property
    def device_info(self):
        return self.coordinator.inverter_device_info()

    @property
    def available(self) -> bool:
        snapshot = self.coordinator.data
        inverter = snapshot.inverter
        if not snapshot.connected or inverter is None:
            return False
        if not any(cap.key == self._capability.key for cap in inverter.capabilities):
            return False
        state = self._capability.runtime_state(snapshot.runtime_values())
        return state.visible and state.editable

    @property
    def native_value(self) -> Any:
        return self.coordinator.data.runtime_value(self._capability.value_key)

    @property
    def native_min_value(self) -> float:
        cap = self._capability
        if cap.strict_between and (bounds := cap.number_bounds(self.coordinator.data.runtime_values())):
            return bounds[0]
        return cap.number_minimum

    @property
    def native_max_value(self) -> float:
        cap = self._capability
        if cap.strict_between and (bounds := cap.number_bounds(self.coordinator.data.runtime_values())):
            return bounds[1]
        return cap.number_maximum

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        snapshot = self.coordinator.data
        inverter = snapshot.inverter
        if inverter is None:
            return {}
        return serialize_capability(
            self._capability,
            inverter,
            snapshot.runtime_values(),
        )

    async def async_set_native_value(self, value: float) -> None:
        await self.coordinator.async_write_capability(self._capability.key, value)
