"""Import real HA test helpers from the plugin installed in this lane."""

from importlib.util import find_spec

OFFICIAL_PLUGIN = find_spec("pytest_homeassistant") is not None
if OFFICIAL_PLUGIN:
    from pytest_homeassistant import common
else:
    from pytest_homeassistant_custom_component import common

MockConfigEntry = common.MockConfigEntry
async_mock_restore_state_shutdown_restart = common.async_mock_restore_state_shutdown_restart
mock_restore_cache = common.mock_restore_cache
mock_restore_cache_with_extra_data = common.mock_restore_cache_with_extra_data
