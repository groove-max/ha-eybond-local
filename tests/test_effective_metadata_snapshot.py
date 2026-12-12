from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sys
import types
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from custom_components.eybond_local.metadata.effective_metadata_snapshot import (  # noqa: E402
    build_effective_metadata_snapshot,
    build_effective_metadata_snapshot_from_runtime,
    effective_metadata_snapshot_from_dict,
    effective_metadata_snapshot_to_dict,
)
from custom_components.eybond_local.metadata.compiled_detection_catalog import (  # noqa: E402
    load_compiled_detection_catalog,
)


class EffectiveMetadataSnapshotTests(unittest.TestCase):
    def test_build_snapshot_normalizes_live_metadata_like_fields(self) -> None:
        snapshot = build_effective_metadata_snapshot(
            effective_owner_key=" modbus_smg ",
            effective_owner_name=" SMG-family runtime ",
            variant_key=" anenji_anj_11kw_48v_wifi_p ",
            profile_name=" modbus_smg/models/anenji_anj_11kw_48v_wifi_p.json ",
            register_schema_name=" modbus_smg/models/anenji_anj_11kw_48v_wifi_p.json ",
            confidence="HIGH",
            generation=" 7 ",
            generated_at="2026-06-03T18:41:00Z",
        )

        self.assertEqual(snapshot.effective_owner_key, "modbus_smg")
        self.assertEqual(snapshot.effective_owner_name, "SMG-family runtime")
        self.assertEqual(snapshot.variant_key, "anenji_anj_11kw_48v_wifi_p")
        self.assertEqual(
            snapshot.profile_name,
            "modbus_smg/models/anenji_anj_11kw_48v_wifi_p.json",
        )
        self.assertEqual(
            snapshot.register_schema_name,
            "modbus_smg/models/anenji_anj_11kw_48v_wifi_p.json",
        )
        self.assertEqual(snapshot.confidence, "high")
        self.assertEqual(snapshot.generation, 7)
        self.assertEqual(snapshot.generated_at, "2026-06-03T18:41:00+00:00")
        self.assertTrue(snapshot.is_valid)

    def test_build_snapshot_from_runtime_objects_prefers_effective_selection_owner(self) -> None:
        inverter = types.SimpleNamespace(
            driver_key="pi30",
            variant_key="default",
            profile_name="pi30_ascii/models/smartess_0925_compat.json",
            register_schema_name="pi30_ascii/models/smartess_0925_compat.json",
        )
        selection = types.SimpleNamespace(
            effective_owner_key="pi30",
            effective_owner_name="PI30-family runtime",
            profile_name="",
            register_schema_name="",
        )

        snapshot = build_effective_metadata_snapshot_from_runtime(
            inverter=inverter,
            selection=selection,
            confidence="medium",
            generation=2,
            generated_at=datetime(2026, 6, 3, 18, 42, 30, tzinfo=timezone.utc),
        )

        self.assertEqual(snapshot.effective_owner_key, "pi30")
        self.assertEqual(snapshot.effective_owner_name, "PI30-family runtime")
        self.assertEqual(snapshot.variant_key, "default")
        self.assertEqual(snapshot.confidence, "medium")
        self.assertEqual(snapshot.generation, 2)
        self.assertEqual(snapshot.generated_at, "2026-06-03T18:42:30+00:00")
        self.assertTrue(snapshot.is_valid)

    def test_deserialize_missing_payload_returns_empty_invalid_snapshot(self) -> None:
        self.assertTrue(effective_metadata_snapshot_from_dict(None).is_empty)
        self.assertFalse(effective_metadata_snapshot_from_dict(None).is_valid)
        self.assertTrue(effective_metadata_snapshot_from_dict({}).is_empty)
        self.assertFalse(effective_metadata_snapshot_from_dict({}).is_valid)

    def test_deserialize_invalid_values_is_safe_and_normalized(self) -> None:
        snapshot = effective_metadata_snapshot_from_dict(
            {
                "effective_owner_key": ["bad"],
                "effective_owner_name": {"bad": "value"},
                "variant_key": True,
                "profile_name": " ",
                "register_schema_name": None,
                "confidence": "definitely",
                "generation": "-5",
                "generated_at": "not-a-time",
            }
        )

        self.assertEqual(snapshot.effective_owner_key, "")
        self.assertEqual(snapshot.effective_owner_name, "")
        self.assertEqual(snapshot.variant_key, "")
        self.assertEqual(snapshot.profile_name, "")
        self.assertEqual(snapshot.register_schema_name, "")
        self.assertEqual(snapshot.confidence, "none")
        self.assertEqual(snapshot.generation, 0)
        self.assertEqual(snapshot.generated_at, "")
        self.assertTrue(snapshot.is_empty)
        self.assertFalse(snapshot.is_valid)

    def test_deserialize_rejects_numeric_scalars_for_text_fields(self) -> None:
        snapshot = effective_metadata_snapshot_from_dict(
            {
                "effective_owner_key": 1,
                "effective_owner_name": 2,
                "variant_key": 3,
                "profile_name": 4,
                "register_schema_name": 5,
                "confidence": "high",
            }
        )

        self.assertEqual(snapshot.effective_owner_key, "")
        self.assertEqual(snapshot.effective_owner_name, "")
        self.assertEqual(snapshot.variant_key, "")
        self.assertEqual(snapshot.profile_name, "")
        self.assertEqual(snapshot.register_schema_name, "")
        self.assertEqual(snapshot.confidence, "high")
        self.assertFalse(snapshot.is_valid)

    def test_deserialize_accepts_legacy_alias_fields(self) -> None:
        snapshot = effective_metadata_snapshot_from_dict(
            {
                "driver_key": "modbus_smg",
                "owner_name": "SMG-family runtime",
                "variant_key": "anenji_4200_protocol_1",
                "profile_name": "modbus_smg/models/anenji_4200_protocol_1.json",
                "schema_name": "modbus_smg/models/anenji_4200_protocol_1.json",
                "detection_confidence": "high",
                "version": "11",
                "timestamp": "2026-06-03T18:50:00Z",
            }
        )

        self.assertEqual(snapshot.effective_owner_key, "modbus_smg")
        self.assertEqual(snapshot.effective_owner_name, "SMG-family runtime")
        self.assertEqual(snapshot.variant_key, "anenji_4200_protocol_1")
        self.assertEqual(
            snapshot.profile_name,
            "modbus_smg/models/anenji_4200_protocol_1.json",
        )
        self.assertEqual(
            snapshot.register_schema_name,
            "modbus_smg/models/anenji_4200_protocol_1.json",
        )
        self.assertEqual(snapshot.confidence, "high")
        self.assertEqual(snapshot.generation, 11)
        self.assertEqual(snapshot.generated_at, "2026-06-03T18:50:00+00:00")
        self.assertTrue(snapshot.is_valid)

    def test_snapshot_round_trips_through_plain_dict(self) -> None:
        original = build_effective_metadata_snapshot(
            effective_owner_key="pi30",
            effective_owner_name="PI30-family runtime",
            variant_key="pi30_max",
            profile_name="pi30_ascii/models/pi30_max.json",
            register_schema_name="pi30_ascii/models/pi30_max.json",
            confidence="high",
            generation=3,
            generated_at="2026-06-03T19:00:00+00:00",
        )

        encoded = effective_metadata_snapshot_to_dict(original)
        restored = effective_metadata_snapshot_from_dict(encoded)

        self.assertEqual(restored, original)
        self.assertEqual(restored.as_dict(), encoded)

    def test_catalog_bound_snapshot_validates_current_surface(self) -> None:
        catalog = load_compiled_detection_catalog()
        snapshot = build_effective_metadata_snapshot(
            effective_owner_key="modbus_smg",
            variant_key="default",
            profile_name="modbus_smg/models/smg_6200.json",
            register_schema_name="modbus_smg/models/smg_6200.json",
            confidence="high",
            candidate_keys=("smg_6200",),
            resolution_level="exact",
            surface_key="smg_6200_full",
            evidence_fingerprint="abc",
            catalog_version=catalog.catalog_version,
            descriptor_revisions=(
                f"smg_6200:{catalog.devices['smg_6200'].revision}",
            ),
        )

        self.assertTrue(snapshot.is_valid)
        self.assertEqual(snapshot.candidate_keys, ("smg_6200",))
        self.assertEqual(snapshot.surface_key, "smg_6200_full")

    def test_stale_catalog_bound_snapshot_is_invalid(self) -> None:
        snapshot = build_effective_metadata_snapshot(
            effective_owner_key="modbus_smg",
            variant_key="default",
            profile_name="smg_modbus.json",
            register_schema_name="modbus_smg/models/smg_6200.json",
            confidence="high",
            surface_key="smg_6200_full",
            catalog_version="stale",
        )

        self.assertFalse(snapshot.is_valid)

    def _read_only_g_ascii_snapshot(self, **overrides):
        catalog = load_compiled_detection_catalog()
        revision = catalog.devices["eybond_g_ascii_family"].revision
        fields = {
            "effective_owner_key": "eybond_g_ascii",
            "variant_key": "g_ascii_family",
            # The family has a protocol fallback, not a model binding.
            "profile_name": "eybond_g_ascii/base.json",
            "register_schema_name": "eybond_g_ascii/base.json",
            "confidence": "high",
            "candidate_keys": ("eybond_g_ascii_family",),
            "resolution_level": "family",
            "surface_key": "eybond_g_ascii_read_only",
            "evidence_fingerprint": "abc",
            "catalog_version": catalog.catalog_version,
            "descriptor_revisions": (f"eybond_g_ascii_family:{revision}",),
        }
        fields.update(overrides)
        return build_effective_metadata_snapshot(**fields)

    def test_read_only_surface_accepts_driver_fallback_profile(self) -> None:
        snapshot = self._read_only_g_ascii_snapshot()
        self.assertTrue(snapshot.is_valid)
        self.assertTrue(effective_metadata_snapshot_from_dict(snapshot.as_dict()).is_valid)
        self.assertTrue(self._read_only_g_ascii_snapshot(profile_name="").is_valid)

    def test_read_only_surface_rejects_model_profiles_of_the_same_driver(self) -> None:
        for name in ("gootu_gt_h2436m14p5", "lvyuan_ty_sic_3_6kbe_w1"):
            with self.subTest(name=name):
                snapshot = self._read_only_g_ascii_snapshot(
                    profile_name=f"eybond_g_ascii/models/{name}.json"
                )
                self.assertFalse(snapshot.is_valid)

    def test_read_only_surface_rejects_profile_of_another_driver(self) -> None:
        self.assertFalse(
            self._read_only_g_ascii_snapshot(
                profile_name="modbus_smg/protocols/communication_protocol_4.json"
            ).is_valid
        )
        self.assertFalse(
            self._read_only_g_ascii_snapshot(profile_name="missing/profile.json").is_valid
        )

    def test_read_only_surface_with_profile_still_requires_resolution_gate(self) -> None:
        for change in (
            {"evidence_fingerprint": ""}, {"resolution_level": "compatible_group"},
            {"resolution_level": "exact"}, {"candidate_keys": ("missing",)},
            {"candidate_keys": ()}, {"descriptor_revisions": ()},
            {"descriptor_revisions": ("eybond_g_ascii_family:old",)},
            {"catalog_version": ""}, {"catalog_version": "stale"},
            {"variant_key": "other"},
            {"register_schema_name": "other.json"},
        ):
            with self.subTest(change=change):
                self.assertFalse(self._read_only_g_ascii_snapshot(**change).is_valid)


if __name__ == "__main__":
    unittest.main()
