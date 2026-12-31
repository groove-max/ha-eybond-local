"""Serve the bundled card once per HA instance, independent of collectors."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from .const import DOMAIN

if TYPE_CHECKING:
    from homeassistant.core import HomeAssistant


_LOGGER = logging.getLogger(__name__)
_CARD_FILE = "eybond-local-card.js"
CARD_PATH = f"/{DOMAIN}/{_CARD_FILE}"
# SHA-256 prefix of groove-max/ha-eybond-local-card v0.3.1 with the integration documentation URL.
CARD_URL = f"{CARD_PATH}?v=1eca440104e8"
_STATIC_READY = "dashboard_card_static_ready"


async def async_setup_dashboard_card(hass: HomeAssistant) -> None:
    """Do not let an optional dashboard failure stop telemetry or discovery."""
    try:
        from homeassistant.components.http import StaticPathConfig
        from homeassistant.components.lovelace import LOVELACE_DATA

        domain_data = hass.data.setdefault(DOMAIN, {})
        if not domain_data.get(_STATIC_READY):
            asset = Path(__file__).parent / "www" / _CARD_FILE
            await hass.http.async_register_static_paths([
                StaticPathConfig(CARD_PATH, str(asset), cache_headers=False),
            ])
            domain_data[_STATIC_READY] = True

        lovelace = hass.data.get(LOVELACE_DATA)
        if lovelace is not None:
            await _async_register_card(lovelace.resources)
    except Exception:
        _LOGGER.exception("Could not register EyeBond Local Card; inverter communication is unaffected")


async def _async_register_card(resources) -> None:
    """Respect existing HACS/manual installations and user-managed YAML."""
    # Both supported HA versions lazily load storage in async_get_info().
    await resources.async_get_info()
    owned = []
    external = False
    for item in resources.async_items():
        url = item.get("url", "")
        if urlsplit(url).path.rsplit("/", 1)[-1] != _CARD_FILE:
            continue
        if url.partition("?")[0] == CARD_PATH:
            owned.append(item)
        else:
            external = True

    if not hasattr(resources, "async_create_item"):
        # YAML is authoritative. Never write user configuration or register a
        # second, global frontend module alongside the dashboard resources.
        if not owned and not external:
            _LOGGER.info("YAML dashboard resources: add %s as a module to use EyeBond Local Card", CARD_PATH)
        return

    module = {"res_type": "module", "url": CARD_URL}
    if not external:
        if not owned:
            await resources.async_create_item(module)
            return
        current = owned.pop(0)
        if current["url"] != CARD_URL or current.get("type") != "module":
            await resources.async_update_item(current["id"], module)

    # Remove only our own duplicate registration, never a HACS/manual resource.
    for duplicate in owned:
        await resources.async_delete_item(duplicate["id"])
