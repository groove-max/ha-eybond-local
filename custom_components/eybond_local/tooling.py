"""Runtime helpers for integration-level tooling entities."""

from __future__ import annotations

from collections.abc import Callable, Collection

from .models import WriteCapability

_ALWAYS_AVAILABLE_TOOLING_KEYS = (
    "create_support_package",
    "reload_local_metadata",
    "create_local_profile_draft",
    "create_local_schema_draft",
    "apply_collector_changes",
    "rediscover_collector",
    "reboot_collector",
)
_COLLECTOR_ONLY_TOOLING_KEYS = (
    "create_support_package",
    "apply_collector_changes",
    "rediscover_collector",
    "reboot_collector",
)
_CLOCK_SYNC_OPT_IN = "modbus_smg/models/anenji_anj_11kw_48v_wifi_p_8401.json"
_CLOCK_SYNC_PROFILE_NAMES = frozenset({
    "modbus_smg/models/anenji_anj_11kw_48v_wifi_p.json",
    _CLOCK_SYNC_OPT_IN,
})
_CLOCK_SYNC_CAPABILITY_KEYS = frozenset({"inverter_date_write", "inverter_time_write"})


def tooling_capability_keys(
    capabilities: Collection[WriteCapability], can_expose: Callable[[WriteCapability], bool],
) -> set[str]:
    """Only opt-in clock words require a write policy decision at setup."""

    return {
        cap.key for cap in capabilities
        if cap.key not in _CLOCK_SYNC_CAPABILITY_KEYS or cap.tested or can_expose(cap)
    }


def clock_sync_enabled_by_default(profile_name: str) -> bool:
    """Keep the new unverified clock tool opt-in, including registry repair."""

    return profile_name != _CLOCK_SYNC_OPT_IN


def supports_clock_sync(capability_keys: Collection[str], profile_name: str = "") -> bool:
    """Return whether the current runtime exposes clock-write capabilities."""

    if profile_name and profile_name not in _CLOCK_SYNC_PROFILE_NAMES:
        return False
    return _CLOCK_SYNC_CAPABILITY_KEYS.issubset(set(capability_keys))


def tooling_button_keys_for_runtime(
    capability_keys: Collection[str],
    profile_name: str = "",
    has_inverter_identity: bool = True,
    collector_proxy_capture_allowed: bool = True,
) -> tuple[str, ...]:
    """Return integration-level tooling buttons that belong to the current runtime."""

    keys = list(_ALWAYS_AVAILABLE_TOOLING_KEYS if has_inverter_identity else _COLLECTOR_ONLY_TOOLING_KEYS)
    del collector_proxy_capture_allowed
    if has_inverter_identity and supports_clock_sync(capability_keys, profile_name):
        keys.append("sync_inverter_clock")
    return tuple(keys)


def default_enabled_tooling_button_keys_for_runtime(
    capability_keys: Collection[str],
    profile_name: str = "",
    has_inverter_identity: bool = True,
    collector_proxy_capture_allowed: bool = True,
) -> tuple[str, ...]:
    """Return tooling buttons that should be enabled by default for the current runtime."""

    keys = [
        "create_support_package",
        "apply_collector_changes",
        "rediscover_collector",
        "reboot_collector",
    ]
    del collector_proxy_capture_allowed
    if (has_inverter_identity and clock_sync_enabled_by_default(profile_name)
            and supports_clock_sync(capability_keys, profile_name)):
        keys.append("sync_inverter_clock")
    return tuple(keys)
