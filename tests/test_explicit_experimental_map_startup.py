"""Startup identity for an explicitly selected experimental catalog entry.

The LVYUAN map carries confirmed telemetry but no non-settable per-model
identity word, so it never binds from an automatic sweep. That leaves startup
with a problem: the persisted-model path refuses a provisional descriptor on
purpose, so a restart would silently drop a unit the user configured. These
tests pin the two halves of the answer -- the explicit choice restores the
unit, and its absence leaves it unbound.
"""

from __future__ import annotations

import sys
from pathlib import Path
import types
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


def _startup_module():
    """Import the module lazily.

    The coordinator suites in this repository build their own const and
    models stubs before importing any coordinator module. Importing the
    real chain at collection time would populate sys.modules first and make
    those suites fail for a reason that has nothing to do with them.
    """

    from custom_components.eybond_local.runtime.coordinator import startup

    return startup



ENTRY_KEY = "lvyuan_ty_sic_6_5kbe_w1"


def _surface() -> types.SimpleNamespace:
    return types.SimpleNamespace(
        driver_key="modbus_catalog",
        variant_key=ENTRY_KEY,
        profile_name="",
        register_schema_name=f"{ENTRY_KEY}/base.json",
        read_only=True,
    )


def _coordinator(options: dict, data: dict) -> object:
    startup = _startup_module()
    coordinator = object.__new__(startup.CoordinatorStartupIdentityMixin)
    coordinator.config_entry = types.SimpleNamespace(
        entry_id="entry-1",
        data={
            "connection_type": "eybond",
            "control_mode": "read_only",
            "driver_hint": "auto",
            **data,
        },
        options=options,
    )
    coordinator.data = startup.RuntimeSnapshot(values={})
    # The mixin reads the persisted metadata snapshot; these tests exercise the
    # explicit-selection branch, so the snapshot stays empty and invalid.
    coordinator.effective_metadata_snapshot = types.SimpleNamespace(
        is_valid=False,
        profile_name="",
        register_schema_name="",
        variant_key="",
        surface_key="",
    )
    coordinator.detection_confidence = data.get("detection_confidence", "")
    coordinator._connection_spec = types.SimpleNamespace(
        collector_ip="192.0.2.11",
        collector_pn="E5000SYNTHETIC5507",
        collector_cloud_family="smartess_at",
        server_ip="192.0.2.56",
        tcp_port=8899,
        effective_advertised_server_ip="192.0.2.56",
        effective_advertised_tcp_port=8899,
    )
    return coordinator


class ExplicitlySelectedStartupTests(unittest.TestCase):
    def test_explicit_choice_restores_the_experimental_map(self) -> None:
        """The user's choice must survive a restart.

        Everything except the stored selection refuses this map, so without
        the explicit branch a restart would leave the inverter unbound -- the
        user's own choice would be what breaks it.
        """
        startup = _startup_module()

        driver = types.SimpleNamespace(
            key="modbus_catalog",
            probe_targets=(
                startup.ProbeTarget(devcode=23711, collector_addr=1, device_addr=1),
            ),
        )
        profile = types.SimpleNamespace(
            driver_key="modbus_catalog",
            protocol_family="modbus_catalog",
            groups=(),
            capabilities=(),
            presets=(),
        )
        register_schema = types.SimpleNamespace(driver_key="modbus_catalog")
        coordinator = _coordinator({"device_catalog_entry_key": ENTRY_KEY}, {})

        with (
            patch.object(
                startup,
                "resolve_explicitly_selected_model_surface",
                return_value=(types.SimpleNamespace(probe_on_manual_startup=False), _surface()),
            ) as resolve_selected,
            patch.object(
                startup,
                "resolve_unique_persisted_model_surface",
                return_value=None,
            ) as resolve_persisted,
            patch.object(startup, "get_driver", return_value=driver),
            patch.object(startup, "load_driver_profile", return_value=profile),
            patch.object(
                startup,
                "load_register_schema",
                return_value=register_schema,
            ),
        ):
            entry = coordinator.config_entry
            inverter = coordinator._resolve_persisted_inverter(entry.data, entry.options)

        resolve_selected.assert_called_once_with(ENTRY_KEY)
        resolve_persisted.assert_not_called()
        self.assertIsNotNone(inverter)
        self.assertEqual(inverter.driver_key, "modbus_catalog")
        self.assertEqual(inverter.variant_key, ENTRY_KEY)
        self.assertEqual(
            inverter.details["identity_source"],
            "explicitly_selected_catalog_entry",
        )

    def test_no_choice_keeps_the_experimental_map_unbound(self) -> None:
        """Without a choice the same unit must stay unbound.

        Same entry, healthy detected model, high confidence -- and still no
        binding, because the only route into this map is the user naming it.
        """
        startup = _startup_module()

        coordinator = _coordinator(
            {},
            {
                "detected_model": "LVYUAN TY-SIC-6.5KBE-W1",
                "detection_confidence": "high",
            },
        )

        with (
            patch.object(
                startup,
                "resolve_explicitly_selected_model_surface",
                return_value=None,
            ) as resolve_selected,
            patch.object(
                startup,
                "resolve_unique_persisted_model_surface",
                return_value=None,
            ),
        ):
            entry = coordinator.config_entry
            inverter = coordinator._resolve_persisted_inverter(entry.data, entry.options)

        self.assertIsNone(inverter)
        resolve_selected.assert_not_called()

    def test_unknown_explicit_entry_fails_closed(self) -> None:
        """A stale selection must not silently bind something else."""
        startup = _startup_module()

        coordinator = _coordinator({"device_catalog_entry_key": "removed_entry"}, {})

        with (
            patch.object(
                startup,
                "resolve_explicitly_selected_model_surface",
                return_value=None,
            ),
            patch.object(
                startup,
                "resolve_unique_persisted_model_surface",
                return_value=None,
            ),
        ):
            entry = coordinator.config_entry
            inverter = coordinator._resolve_persisted_inverter(entry.data, entry.options)

        self.assertIsNone(inverter)


class PersistedSurfaceGateTests(unittest.TestCase):
    """A snapshot is evidence of a match, never a user choice."""

    def _catalog(self, *, explicit: bool):
        return types.SimpleNamespace(
            surfaces={"test_surface": object()},
            devices_by_surface={"test_surface": ("test_entry",)},
            devices={
                "test_entry": types.SimpleNamespace(
                    explicit_selection_only=explicit,
                ),
            },
        )

    def _may_bind(self, catalog, surface_key):
        from custom_components.eybond_local.metadata import (
            compiled_detection_catalog as module,
        )
        return module.catalog_surface_may_bind_automatically(
            catalog, surface_key
        )

    def test_snapshot_of_an_explicit_only_entry_cannot_bind(self):
        self.assertFalse(
            self._may_bind(self._catalog(explicit=True), "test_surface")
        )

    def test_snapshot_of_an_automatic_entry_still_binds(self):
        self.assertTrue(
            self._may_bind(self._catalog(explicit=False), "test_surface")
        )

    def test_unknown_or_empty_surface_fails_closed(self):
        catalog = self._catalog(explicit=False)
        self.assertFalse(self._may_bind(catalog, ""))
        self.assertFalse(self._may_bind(catalog, "not_a_surface"))

    def test_surface_without_owner_fails_closed(self):
        catalog = self._catalog(explicit=False)
        catalog.devices_by_surface = {}
        self.assertFalse(self._may_bind(catalog, "test_surface"))

    def test_clearing_manual_map_blocks_writable_snapshot_even_without_surface_key(self):
        coordinator = _coordinator({}, {
            "detected_model": "GOOTU GT-H4865M27P9PL", "driver_hint": "modbus_catalog",
            "detection_confidence": "high", "control_mode": "full",
        })
        for key in ("gootu_b5c3_priorities", ""):
            coordinator.effective_metadata_snapshot = types.SimpleNamespace(
                is_valid=True, profile_name="modbus_catalog/gootu_b5c3.json",
                register_schema_name="gootu_b5c3/base.json", variant_key="gootu_b5c3",
                surface_key=key,
            )
            with self.subTest(key=key), patch.object(
                _startup_module(), "effective_metadata_snapshot_from_dict",
                return_value=coordinator.effective_metadata_snapshot,
            ):
                entry = coordinator.config_entry
                self.assertIsNone(coordinator._resolve_persisted_inverter(entry.data, entry.options))

    def test_real_catalog_blocks_opt_in_surfaces_from_automatic_binding(self):
        from custom_components.eybond_local.metadata import (
            compiled_detection_catalog as module,
        )
        catalog = module.load_compiled_detection_catalog()
        blocked = {
            key
            for key in catalog.surfaces
            if not module.catalog_surface_may_bind_automatically(
                catalog, key
            )
        }
        self.assertEqual(
            blocked,
            {
                "gootu_b5c3_priorities",
                "lvyuan_ty_sic_6_5kbe_w1_read_only",
                "vs10048amn_q1_24_cell_read_only",
                "xindun_094b_read_only",
            },
        )

if __name__ == "__main__":
    unittest.main()
