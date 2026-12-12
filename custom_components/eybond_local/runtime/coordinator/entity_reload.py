"""Entity-platform metadata drift and reload lifecycle."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from homeassistant.config_entries import ConfigEntryState
from ...const import CONTROL_MODE_AUTO, CONTROL_MODE_READ_ONLY, DOMAIN
from ...metadata.effective_metadata_snapshot import EffectiveMetadataSnapshot

if TYPE_CHECKING:
    from ...models import DetectedInverter

logger = logging.getLogger(__name__)

_COMPONENT_SETUP_COMPLETE_KEY = "component_setup_complete"
_COMPONENT_SETUP_RELOAD_WAITERS_KEY = "component_setup_reload_waiters"


def _family_needs_only_measurements(control_mode: str, inverter: DetectedInverter) -> bool:
    """Keep a first family match live only when no static controls are needed."""

    if control_mode == CONTROL_MODE_READ_ONLY:
        return True
    return (
        control_mode == CONTROL_MODE_AUTO
        and not inverter.capability_presets
        and not any(cap.tested or cap.is_device_scoped_experimental for cap in inverter.capabilities)
    )


class CoordinatorEntityReloadMixin:
    """Coordinate one HA entry reload after runtime metadata changes."""

    @property
    def can_add_live_entities(self) -> bool:
        """Allow dynamic additions only from this entry's current generation.

        Metadata persistence requests a reload before coordinator listeners run.
        An old listener must not enqueue entities after HA has begun unloading
        its platform: those entities can survive the reset and retain a stopped
        runtime while the replacement platform rejects their duplicate IDs.
        """

        return (
            not self._shutdown_complete
            and not self._entity_platform_reload_requested
            and not self._entity_platform_reload_dispatched
            and getattr(self.config_entry, "runtime_data", None) is self
            and self.config_entry.state in {
                ConfigEntryState.SETUP_IN_PROGRESS, ConfigEntryState.LOADED,
            }
        )

    def mark_entity_platforms_initialized(
        self,
        *,
        has_inverter_identity: bool | None = None,
        has_driver_fallback: bool | None = None,
        awaiting_live_measurements: bool = False,
    ) -> None:
        """Record that Home Assistant entity platforms finished loading."""

        self._entity_platforms_initialized = True
        loaded_with_inverter_identity = (
            self.has_inverter_identity
            if has_inverter_identity is None
            else bool(has_inverter_identity)
        )
        loaded_with_driver_fallback = bool(has_driver_fallback)
        self._entity_platforms_loaded_with_inverter_identity = loaded_with_inverter_identity
        self._entity_platforms_loaded_with_driver_fallback = loaded_with_driver_fallback
        self._awaiting_live_measurements = awaiting_live_measurements
        self._platform_loaded_effective_metadata_signature = (
            self._effective_metadata_reload_signature_from_snapshot(
                self.effective_metadata_snapshot
            )
        )
        if self.has_inverter_identity and not loaded_with_inverter_identity:
            self._request_entry_reload_for_late_identity()

    def _effective_metadata_reload_signature_from_snapshot(
        self,
        snapshot: EffectiveMetadataSnapshot,
    ) -> tuple[str, str, str]:
        """Return one strict drift signature used for controlled reload checks."""

        if not snapshot.is_valid:
            return ("", "", "")
        variant_key = str(getattr(snapshot, "variant_key", "") or "").strip()
        profile_name = str(getattr(snapshot, "profile_name", "") or "").strip()
        register_schema_name = str(
            getattr(snapshot, "register_schema_name", "") or ""
        ).strip()
        if not (variant_key and register_schema_name):
            return ("", "", "")
        return (variant_key, profile_name, register_schema_name)

    def _request_entry_reload_for_metadata_drift(
        self,
        *,
        setup_signature: tuple[str, str, str],
        runtime_signature: tuple[str, str, str],
        family_inverter: DetectedInverter | None = None,
    ) -> None:
        """Reload once when effective metadata drifts after platforms are loaded."""

        if not getattr(self, "_entity_platforms_initialized", False):
            return
        if getattr(self, "_entity_platform_reload_requested", False):
            return
        if not (
            getattr(self, "_entity_platforms_loaded_with_inverter_identity", False)
            or getattr(self, "_entity_platforms_loaded_with_driver_fallback", False)
        ):
            return
        if not (runtime_signature[0] and runtime_signature[2]):
            return

        first_runtime_signature = not any(setup_signature)
        if not first_runtime_signature and not (setup_signature[0] and setup_signature[2]):
            return
        if not first_runtime_signature and setup_signature == runtime_signature:
            return

        # Sensor platforms already listen for this first live family schema.
        # Keep the callback alive, but record the signature so a later switch
        # to a specific model still rebuilds the platforms. Controls other than
        # selects cannot be added dynamically: retain the normal reload for them.
        if (
            first_runtime_signature
            and getattr(self, "_awaiting_live_measurements", False)
            and family_inverter is not None
            and _family_needs_only_measurements(self.control_mode, family_inverter)
        ):
            self._platform_loaded_effective_metadata_signature = runtime_signature
            self._awaiting_live_measurements = False
            return

        self._entity_platform_reload_requested = True
        if first_runtime_signature:
            logger.info(
                "Reloading EyeBond entry %s after first confirmed effective metadata snapshot (%s)",
                self.config_entry.entry_id,
                "/".join(runtime_signature),
            )
        else:
            logger.info(
                "Reloading EyeBond entry %s after effective metadata drift (%s -> %s)",
                self.config_entry.entry_id,
                "/".join(setup_signature),
                "/".join(runtime_signature),
            )
        self._dispatch_entry_reload_when_loaded()

    def _dispatch_entry_reload_when_loaded(self) -> None:
        """Dispatch one requested reload only after the current setup is complete."""

        if getattr(self, "_entity_platform_reload_dispatched", False) or getattr(
            self, "_shutdown_complete", False
        ):
            return
        domain_data = getattr(self.hass, "data", {}).get(DOMAIN, {})
        if domain_data.get(_COMPONENT_SETUP_COMPLETE_KEY, True) is not True:
            if getattr(self, "_component_loaded_reload_unsub", None) is None:

                def _component_setup_complete() -> None:
                    if (
                        getattr(self, "_shutdown_complete", False)
                        or self.hass.loop.is_closed()
                    ):
                        return
                    self.hass.loop.call_soon_threadsafe(
                        self._dispatch_entry_reload_when_loaded
                    )

                waiters = domain_data.setdefault(
                    _COMPONENT_SETUP_RELOAD_WAITERS_KEY, set()
                )
                if not isinstance(waiters, set):
                    waiters = set()
                    domain_data[_COMPONENT_SETUP_RELOAD_WAITERS_KEY] = waiters
                waiters.add(_component_setup_complete)

                def _unsubscribe_component_setup_waiter() -> None:
                    waiters.discard(_component_setup_complete)

                self._component_loaded_reload_unsub = (
                    _unsubscribe_component_setup_waiter
                )
            return
        if getattr(self, "_component_loaded_reload_unsub", None) is not None:
            self._component_loaded_reload_unsub()
            self._component_loaded_reload_unsub = None
        entry_state = getattr(self.config_entry, "state", None)
        on_state_change = getattr(self.config_entry, "async_on_state_change", None)
        if entry_state is None or entry_state is ConfigEntryState.LOADED:
            self._entity_platform_reload_dispatched = True
            self.hass.async_create_task(
                self.hass.config_entries.async_reload(self.config_entry.entry_id)
            )
            return
        if not callable(on_state_change):
            return
        if getattr(self, "_entry_loaded_reload_unsub", None) is not None:
            return

        def _entry_state_changed() -> None:
            if (
                getattr(self, "_shutdown_complete", False)
                or getattr(self, "_entity_platform_reload_dispatched", False)
                or self.config_entry.state is not ConfigEntryState.LOADED
            ):
                return
            self._entity_platform_reload_dispatched = True
            # A zero-delay timer runs in the next event-loop iteration, after
            # the ready queue has finished unwinding both ConfigEntry setup and
            # (on first load) the enclosing integration-component setup. Using
            # call_soon or eager task creation can race their success return.
            self.hass.loop.call_later(0, self._start_deferred_entry_reload)

        self._entry_loaded_reload_unsub = on_state_change(_entry_state_changed)

    def _start_deferred_entry_reload(self) -> None:
        """Start a state-gated reload after the current HA setup lifecycle."""

        if (
            getattr(self, "_shutdown_complete", False)
            or self.config_entry.state is not ConfigEntryState.LOADED
        ):
            return
        self.hass.async_create_task(
            self.hass.config_entries.async_reload(self.config_entry.entry_id)
        )

    def _request_entry_reload_for_late_identity(self) -> None:
        """Reload once when runtime confirms an inverter after platform setup."""

        if not getattr(self, "_entity_platforms_initialized", False):
            return
        if getattr(self, "_entity_platform_reload_requested", False):
            return
        self._entity_platform_reload_requested = True
        logger.info(
            "Reloading EyeBond entry %s after late runtime inverter confirmation",
            self.config_entry.entry_id,
        )
        self._dispatch_entry_reload_when_loaded()

    def _request_entry_reload_for_collector_capability_change(self) -> None:
        """Reload once when collector kind changes after entity platforms loaded."""

        if not getattr(self, "_entity_platforms_initialized", False):
            return
        if getattr(self, "_entity_platform_reload_requested", False):
            return
        self._entity_platform_reload_requested = True
        logger.info(
            "Reloading EyeBond entry %s after collector capability profile changed",
            self.config_entry.entry_id,
        )
        self._dispatch_entry_reload_when_loaded()



__all__ = ["CoordinatorEntityReloadMixin"]
