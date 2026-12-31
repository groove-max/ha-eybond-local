"""Exercise real HA dashboard storage, static HTTP delivery and migration."""

import hashlib
from types import SimpleNamespace

import pytest
from homeassistant.components.lovelace import LOVELACE_DATA
from homeassistant.components.lovelace.resources import ResourceStorageCollection, ResourceYAMLCollection
from homeassistant.setup import async_setup_component

from custom_components.eybond_local.const import DOMAIN
from custom_components.eybond_local.dashboard import CARD_PATH, CARD_URL, async_setup_dashboard_card


@pytest.mark.parametrize("previous", [
    None,
    CARD_PATH + "?v=outdated",
    "/hacsfiles/ha-eybond-local-card/eybond-local-card.js?hacstag=123",
    "/local/eybond-local-card.js",
])
async def test_card_setup_and_upgrade(hass, hass_client_no_auth, fake_runtime, previous):
    assert await async_setup_component(hass, "lovelace", {})
    resources = hass.data[LOVELACE_DATA].resources
    assert isinstance(resources, ResourceStorageCollection)
    await resources.async_get_info()
    other = await resources.async_create_item({"res_type": "module", "url": "/local/unrelated.js"})
    if previous:
        before = await resources.async_create_item({"res_type": "module", "url": previous})
    assert await async_setup_component(hass, DOMAIN, {})
    await hass.async_block_till_done()
    expected = previous if previous and not previous.startswith(CARD_PATH) else CARD_URL
    items = list(resources.async_items())
    assert len(items) == 2 and other in items
    card = next(item for item in items if item["url"] == expected)
    assert card["type"] == "module"
    if previous:
        assert card["id"] == before["id"]
    await async_setup_dashboard_card(hass)
    assert list(resources.async_items()) == items
    client = await hass_client_no_auth()
    response = await client.get(CARD_URL)
    assert response.status == 200
    assert "javascript" in response.content_type
    data = await response.read()
    assert b"eybond-local-card" in data
    assert b'"0.3.1"' in data
    assert b'https://github.com/groove-max/ha-eybond-local/blob/main/docs/user/INSTALLATION.md#card' in data
    assert CARD_URL.endswith(hashlib.sha256(data).hexdigest()[:12])


async def test_dashboard_yaml_is_not_modified(hass, fake_runtime):
    resources = ResourceYAMLCollection([{"type": "module", "url": "/local/other.js"}])
    hass.data[LOVELACE_DATA] = SimpleNamespace(resources=resources)
    assert await async_setup_component(hass, DOMAIN, {})
    assert resources.async_items() == [{"type": "module", "url": "/local/other.js"}]
