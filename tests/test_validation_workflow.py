from __future__ import annotations

from pathlib import Path
import sys
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from tools.validate import affected_test_files
from tools import validate


class ReleaseLaneTests(unittest.TestCase):
    def test_match_both_configured_interpreters_before_validation(self):
        with (
            patch.dict(validate.os.environ, {
                "EYBOND_HA_2026_2_PYTHON": "legacy",
                "EYBOND_HA_2026_12_PYTHON": "current",
            }, clear=True),
            patch.object(validate.subprocess, "check_output", side_effect=["2026.2.3\n", "2026.12.3\n"]),
        ):
            self.assertEqual(validate._release_ha_lanes([]), [("2026.2", "legacy"), ("2026.12", "current")])

    def test_reject_mislabeled_or_duplicate_lanes(self):
        lanes = [("2026.2", "old"), ("2026.12", "wrong")]
        with patch.object(validate.subprocess, "check_output", side_effect=["2026.2.3", "2026.9.1"]):
            with self.assertRaisesRegex(validate.ValidationError, r"2026\.12 expected, found 2026\.9"):
                validate._release_ha_lanes(lanes)
            with self.assertRaisesRegex(validate.ValidationError, "exactly"):
                validate._release_ha_lanes([*lanes, lanes[0]])


class AffectedValidationSelectionTests(unittest.TestCase):
    def test_b5c3_schema_surface_and_rotation_select_driver_regressions(self):
        for path in ("protocol_catalogs/register_schemas/gootu_b5c3/base.json",
                     "protocol_catalogs/profiles/modbus_catalog/gootu_b5c3.json",
                     "protocol_catalogs/inverter_catalog.json", "drivers/modbus_catalog.py"):
            with self.subTest(path=path):
                self.assertIn("test_gootu_b5c3.py", self._selected(f"custom_components/eybond_local/{path}"))

    def test_q1_manual_driver_and_shared_decoder_select_regressions(self):
        for path in ("payload/q1.py", "drivers/eybond_q1.py",
                     "protocol_catalogs/register_schemas/eybond_q1/base.json"):
            with self.subTest(path=path):
                self.assertIn("test_eybond_q1.py", self._selected(f"custom_components/eybond_local/{path}"))
        self.assertIn("test_eybond_09c1.py", self._selected("custom_components/eybond_local/payload/q1.py"))

    def test_historical_export_selects_complete_redacted_archive_regressions(self):
        for path in ("support/package.py", "support/shadow_learning/reviewed_recovery.py"):
            with self.subTest(path=path):
                self.assertIn("test_learning_history_support_export.py",
                              self._selected(f"custom_components/eybond_local/{path}"))

    def test_vphb_payload_driver_and_schema_select_regressions(self):
        for path in (
            "payload/vphb.py", "drivers/eybond_099e.py",
            "protocol_catalogs/register_schemas/eybond_099e/base.json",
        ):
            with self.subTest(path=path):
                self.assertIn("test_eybond_099e.py",
                              self._selected(f"custom_components/eybond_local/{path}"))

    def test_collector_identity_changes_select_fc1_lifecycle_regressions(self):
        for path in (
            "collector/identity_probe.py", "collector/session_identity_reader.py",
            "collector/session_identity_negotiator.py", "collector/silent_session_probe.py",
            "collector/transport/connections.py", "collector/transport/listener.py",
            "connection/callback_identity.py", "runtime/link/connection.py",
        ):
            with self.subTest(path=path):
                self.assertIn("test_fc1_identity_onboarding.py", self._selected(
                    f"custom_components/eybond_local/{path}",
                ))

    def test_pi30_mppt_checks_cover_both_payloads_and_the_scoped_schema(self):
        for path in (
            "drivers/pi30.py", "drivers/pi30_mppt.py", "payload/modbus.py",
            "protocol_catalogs/inverter_catalog.json",
            "protocol_catalogs/register_schemas/pi30_ascii/models/vmii_10200_79_04.json",
        ):
            with self.subTest(path=path):
                self.assertIn("test_pi30_mppt.py", self._selected(f"custom_components/eybond_local/{path}"))

    def test_09c1_changes_select_wire_and_family_regressions(self) -> None:
        for path in (
            "payload/urtu09c1.py", "drivers/eybond_09c1.py", "drivers/eybond_09c1_pv.py",
            "drivers/registry.py",
            "drivers/catalog_probe.py", "metadata/effective_metadata_snapshot.py",
            "protocol_catalogs/register_schemas/eybond_09c1/base.json",
            "protocol_catalogs/inverter_catalog.json",
        ):
            with self.subTest(path=path):
                self.assertIn("test_eybond_09c1.py",
                              self._selected(f"custom_components/eybond_local/{path}"))

    def test_support_masking_selects_archive_and_wire_export_regressions(self) -> None:
        selected = self._selected("custom_components/eybond_local/support/masking.py")
        self.assertTrue({
            "test_support_masking.py", "test_support_package.py", "test_support_bundle.py",
            "test_proxy_trace.py", "test_diagnostic_export.py",
            "test_shadow_learning_support_package.py",
        }.issubset(selected))

    def test_map_tools_select_both_offline_suites(self) -> None:
        for path in (Path(__file__).resolve().parents[1] / "tools").glob("map_*.py"):
            with self.subTest(path=path.name):
                self.assertTrue({"test_map_audit.py", "test_map_inventory.py"}.issubset(
                    self._selected(f"tools/{path.name}")
                ))

    def test_mppt_decoder_tool_and_wire_codec_select_offline_semantics_tests(self) -> None:
        for path in (
            "custom_components/eybond_local/payload/short_ascii_mppt.py",
            "custom_components/eybond_local/collector/transport/binary_framing.py",
            "tools/decode_short_ascii_mppt.py",
        ):
            with self.subTest(path=path):
                self.assertIn("test_short_ascii_mppt.py", self._selected(path))

    def test_short_ascii_wire_driver_and_schema_select_read_only_regressions(self) -> None:
        for path in (
            "payload/short_ascii.py", "drivers/eybond_short_ascii.py",
            "drivers/catalog_probe.py", "drivers/registry.py",
            "protocol_catalogs/register_schemas/eybond_short_ascii/base.json",
            "protocol_catalogs/inverter_catalog.json",
        ):
            with self.subTest(path=path):
                self.assertIn("test_eybond_short_ascii.py",
                              self._selected(f"custom_components/eybond_local/{path}"))

    def _selected(self, production_path: str) -> set[str]:
        return {
            path.name
            for path in affected_test_files((Path(production_path),))
        }

    def test_must_and_hopewind_metadata_select_their_driver_regressions(self) -> None:
        for path, expected in (
            ("protocol_catalogs/register_schemas/must_pv_ph18/pv3300.json", "test_must_driver.py"),
            ("protocol_catalogs/register_schemas/hopewind_0237/base.json", "test_hopewind_driver.py"),
            ("drivers/modbus_catalog.py", "test_hopewind_driver.py"),
            ("protocol_catalogs/inverter_catalog.json", "test_hopewind_driver.py"),
            ("protocol_catalogs/inverter_catalog.json", "test_must_driver.py"),
        ):
            with self.subTest(path=path):
                self.assertIn(expected, self._selected(f"custom_components/eybond_local/{path}"))

    def test_optional_short_ascii_changes_select_freshness_regressions(self) -> None:
        for path in (
            "payload/short_ascii.py", "drivers/eybond_short_ascii.py",
            "drivers/short_ascii_optional.py", "drivers/command_support.py",
            "protocol_catalogs/register_schemas/eybond_short_ascii/base.json",
        ):
            with self.subTest(path=path):
                self.assertIn("test_short_ascii_optional.py",
                              self._selected(f"custom_components/eybond_local/{path}"))

    def test_must_variant_profiles_select_model_scoped_control_regressions(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/protocol_catalogs/profiles/must_pv_ph18/pv3300.json"
        )
        self.assertTrue({
            "test_must_driver.py", "test_profile_loader.py", "test_write_exposure_policy.py",
            "test_model_catalog.py", "test_runtime_inventory.py",
        }.issubset(selected))

    def test_ges_offline_schema_selects_evidence_and_nonactivation_checks(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/protocol_catalogs/register_schemas/sumry_ges_7530/base.json"
        )
        self.assertTrue({
            "test_sumry_ges_7530.py", "test_register_schema_loader.py", "test_model_catalog.py",
        }.issubset(selected))

    def test_smg_metadata_and_driver_select_compatible_protocol_replays(self) -> None:
        for path in (
            "protocol_catalogs/profiles/modbus_smg/protocols/communication_protocol_11.json",
            "protocol_catalogs/register_schemas/modbus_smg/protocols/communication_protocol_2.json",
            "protocol_catalogs/inverter_catalog.json",
            "drivers/smg.py",
        ):
            with self.subTest(path=path):
                selected = self._selected(f"custom_components/eybond_local/{path}")
                self.assertIn("test_smg_compatible_protocols.py", selected)
                self.assertIn("test_smg_driver.py", selected)

    def test_typed_telemetry_boundary_selects_behavior_and_projection_tests(self) -> None:
        selected = self._selected("custom_components/eybond_local/telemetry.py")

        self.assertTrue(
            {
                "test_typed_telemetry.py",
                "test_driver_read_contract.py",
                "test_canonical_telemetry.py",
                "test_support_bundle.py",
            }.issubset(selected)
        )

    def test_at_transport_selects_exact_session_inverter_bootstrap(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/collector/transport/shared_at.py"
        )

        self.assertTrue(
            {
                "test_shared_transport.py",
                "test_collector_binary_framing.py",
                "test_collector_auxiliary_session.py",
                "test_collector_send_ownership.py",
                "test_transport_module_boundaries.py",
                "test_runtime_silent_identity_bootstrap.py",
            }.issubset(selected)
        )

    def test_socket_send_owner_selects_queued_command_regressions(self) -> None:
        for path in ("connections.py", "send_ownership.py", "shared_framed.py", "shared_at.py"):
            with self.subTest(path=path):
                self.assertIn("test_collector_send_ownership.py", self._selected(
                    f"custom_components/eybond_local/collector/transport/{path}",
                ))

    def test_collector_entity_scope_selects_runtime_reconciliation_tests(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/collector/entity_scope.py"
        )

        self.assertTrue(
            {
                "test_collector_device_routing.py",
                "test_init_module.py",
            }.issubset(selected)
        )

    def test_sensor_inventory_selects_protocol_scope_and_cleanup_tests(self) -> None:
        selected = self._selected("custom_components/eybond_local/sensor.py")

        self.assertTrue(
            {
                "test_collector_device_routing.py",
                "test_sensor_precision.py",
                "test_init_module.py",
            }.issubset(selected)
        )

    def test_modbus_payload_selects_at_callback_inverter_bootstrap(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/payload/modbus.py"
        )

        self.assertTrue(
            {
                "test_modbus_payload.py",
                "test_smg_driver.py",
                "test_runtime_silent_identity_bootstrap.py",
            }.issubset(selected)
        )

    def test_runtime_link_selects_silent_identity_and_inverter_bootstrap(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/runtime/link/connection.py"
        )

        self.assertTrue(
            {
                "test_runtime_link.py",
                "test_link_module_boundaries.py",
                "test_runtime_silent_identity_bootstrap.py",
            }.issubset(selected)
        )

    def test_shadow_read_route_boundary_selects_capture_binding_and_activation(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/shadow_learning/read_evidence.py"
        )

        self.assertTrue(
            {
                "test_read_learning_binder.py",
                "test_shadow_learning_backend.py",
                "test_shadow_learning_overlay_generator.py",
                "test_device_scoped_overlay_activation.py",
                "test_effective_metadata.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_read_only_runner_selects_executor_progress_regressions(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/cloud_read_only_workflow.py"
        )
        self.assertTrue({
            "test_dessmonitor_learning.py",
            "test_smartclient_learning.py",
            "test_cloud_learning_engines.py",
            "test_cloud_evidence_architecture.py",
        }.issubset(selected))

    def test_neutral_wire_selects_every_direct_behavior_family(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/collector/collector_wire.py"
        )

        self.assertTrue(
            {
                "test_collector_management.py",
                "test_smartess_local.py",
                "test_shadow_learning_proxy.py",
                "test_shadow_learning_proxy_e2e.py",
                "test_fake_collector.py",
                "test_config_flow.py",
                "test_collector_metadata_architecture.py",
            }.issubset(selected)
        )

    def test_metadata_reader_selects_structured_outcome_and_boundary_tests(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/collector/at_runtime.py"
        )

        self.assertTrue(
            {
                "test_collector_at.py",
                "test_collector_metadata.py",
                "test_collector_metadata_architecture.py",
                "test_collector_virtual_bridge.py",
            }.issubset(selected)
        )

    def test_dessmonitor_selects_client_runner_engine_and_architecture_tests(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/dessmonitor_cloud.py"
        )

        self.assertTrue(
            {
                "test_dessmonitor_cloud.py",
                "test_dessmonitor_collection.py",
                "test_dessmonitor_history.py",
                "test_dessmonitor_history_resolution.py",
                "test_cloud_local_history_correlation.py",
                "test_dessmonitor_time_basis.py",
                "test_dessmonitor_learning.py",
                "test_dessmonitor_semantics.py",
                "test_cloud_semantic_evidence.py",
                "test_cloud_local_coverage.py",
                "test_cloud_learning_engines.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_dessmonitor_collection_selects_every_boundary_and_consumer(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/dessmonitor_collection.py"
        )

        self.assertTrue(
            {
                "test_dessmonitor_collection.py",
                "test_dessmonitor_cloud.py",
                "test_dessmonitor_history.py",
                "test_dessmonitor_time_basis.py",
                "test_dessmonitor_history_resolution.py",
                "test_dessmonitor_learning.py",
                "test_cloud_learning_engines.py",
                "test_config_flow.py",
                "test_shadow_learning_support_package.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_dessmonitor_history_selects_client_capability_and_guards(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/dessmonitor_history.py"
        )

        self.assertTrue(
            {
                "test_dessmonitor_history.py",
                "test_dessmonitor_collection.py",
                "test_dessmonitor_history_resolution.py",
                "test_cloud_local_history_correlation.py",
                "test_dessmonitor_cloud.py",
                "test_cloud_learning_engines.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_dessmonitor_time_basis_selects_history_client_and_guards(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/dessmonitor_time_basis.py"
        )

        self.assertTrue(
            {
                "test_dessmonitor_time_basis.py",
                "test_dessmonitor_collection.py",
                "test_dessmonitor_history.py",
                "test_dessmonitor_history_resolution.py",
                "test_cloud_local_history_correlation.py",
                "test_dessmonitor_cloud.py",
                "test_cloud_learning_engines.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_dessmonitor_history_resolution_selects_both_input_boundaries(
        self,
    ) -> None:
        selected = self._selected(
            "custom_components/eybond_local/dessmonitor_history_resolution.py"
        )

        self.assertTrue(
            {
                "test_dessmonitor_history_resolution.py",
                "test_dessmonitor_collection.py",
                "test_cloud_local_history_correlation.py",
                "test_dessmonitor_history.py",
                "test_dessmonitor_time_basis.py",
                "test_dessmonitor_cloud.py",
                "test_cloud_learning_engines.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_local_register_series_selects_producer_and_boundary_tests(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/drivers/local_register_series.py"
        )

        self.assertTrue(
            {
                "test_local_register_series.py",
                "test_local_register_collection.py",
                "test_local_register_evidence.py",
                "test_cloud_local_history_correlation.py",
                "test_driver_local_register_evidence.py",
                "test_config_flow.py",
                "test_shadow_learning_support_package.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_local_register_collection_selects_runtime_flow_and_guards(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/local_register_collection.py"
        )

        self.assertTrue(
            {
                "test_local_register_collection.py",
                "test_local_register_series.py",
                "test_coordinator_device_hierarchy.py",
                "test_config_flow.py",
                "test_cloud_learning_engines.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_history_correlator_selects_every_typed_input_boundary(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/cloud_local_history_correlation.py"
        )

        self.assertTrue(
            {
                "test_cloud_local_history_correlation.py",
                "test_dessmonitor_history_resolution.py",
                "test_local_register_series.py",
                "test_cloud_semantic_evidence.py",
                "test_cloud_learning_engines.py",
                "test_config_flow.py",
                "test_shadow_learning_support_package.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_smartess_history_selects_provider_neutral_consumers(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/smartess_history.py"
        )

        self.assertTrue(
            {
                "test_smartess_history.py",
                "test_smartess_read_only.py",
                "test_cloud_history_evidence.py",
                "test_cloud_local_history_correlation.py",
                "test_cloud_learning_engines.py",
                "test_config_flow.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_neutral_cloud_history_selects_all_read_only_source_adapters(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/cloud_history_evidence.py"
        )

        self.assertTrue(
            {
                "test_cloud_history_evidence.py",
                "test_smartclient_learning.py",
                "test_smartess_history.py",
                "test_smartess_read_only.py",
                "test_dessmonitor_learning.py",
                "test_cloud_local_history_correlation.py",
                "test_config_flow.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_shared_signing_selects_each_cloud_profile(self) -> None:
        selected = self._selected("custom_components/eybond_local/cloud_signing.py")
        self.assertTrue({
            "test_smartclient_cloud.py", "test_smartess_cloud_probe.py",
            "test_dessmonitor_cloud.py",
        }.issubset(selected))

    def test_history_representability_selects_context_and_archive_boundaries(
        self,
    ) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/"
            "cloud_local_history_representability.py"
        )

        self.assertTrue(
            {
                "test_cloud_local_history_correlation.py",
                "test_local_register_series.py",
                "test_cloud_semantic_evidence.py",
                "test_coordinator_device_hierarchy.py",
                "test_config_flow.py",
                "test_shadow_learning_support_package.py",
                "test_translations.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_history_draft_selects_model_flow_archive_and_guards(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/"
            "cloud_local_history_draft.py"
        )

        self.assertTrue(
            {
                "test_cloud_local_history_correlation.py",
                "test_config_flow.py",
                "test_shadow_learning_support_package.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_history_draft_writer_selects_artifact_and_architecture_tests(
        self,
    ) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/"
            "cloud_local_history_draft_writer.py"
        )

        self.assertTrue(
            {
                "test_cloud_local_history_correlation.py",
                "test_config_flow.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_history_draft_flow_adapter_selects_writer_and_boundary_tests(
        self,
    ) -> None:
        selected = self._selected(
            "custom_components/eybond_local/flows/options/"
            "shadow_inactive_draft.py"
        )

        self.assertTrue(
            {
                "test_cloud_local_history_correlation.py",
                "test_config_flow.py",
                "test_cloud_evidence_architecture.py",
                "test_flow_module_boundaries.py",
            }.issubset(selected)
        )

    def test_cloud_semantics_selects_adapter_review_and_boundary_tests(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/cloud_semantic_evidence.py"
        )

        self.assertTrue(
            {
                "test_cloud_semantic_evidence.py",
                "test_cloud_local_coverage.py",
                "test_cloud_local_history_correlation.py",
                "test_dessmonitor_semantics.py",
                "test_dessmonitor_learning.py",
                "test_config_flow.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_cloud_local_coverage_selects_telemetry_review_and_archive_tests(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/support/cloud_local_coverage.py"
        )

        self.assertTrue(
            {
                "test_cloud_local_coverage.py",
                "test_typed_telemetry.py",
                "test_config_flow.py",
                "test_shadow_learning_support_package.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_cloud_metadata_review_selects_flow_translation_and_guards(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/flows/options/"
            "shadow_metadata_review.py"
        )

        self.assertTrue(
            {
                "test_config_flow.py",
                "test_cloud_local_history_correlation.py",
                "test_shadow_learning_support_package.py",
                "test_translations.py",
                "test_flow_module_boundaries.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_local_register_evidence_selects_producer_runtime_and_archive_tests(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/drivers/local_register_evidence.py"
        )

        self.assertTrue(
            {
                "test_local_register_evidence.py",
                "test_local_register_series.py",
                "test_cloud_local_history_correlation.py",
                "test_driver_local_register_evidence.py",
                "test_hub.py",
                "test_config_flow.py",
                "test_shadow_learning_support_package.py",
                "test_cloud_evidence_architecture.py",
            }.issubset(selected)
        )

    def test_modbus_driver_change_selects_driver_and_local_evidence_tests(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/drivers/smg.py"
        )

        self.assertTrue(
            {
                "test_smg_driver.py",
                "test_driver_local_register_evidence.py",
            }.issubset(selected)
        )

    def test_flow_translation_change_selects_translation_contracts(self) -> None:
        selected = self._selected(
            "custom_components/eybond_local/flow_translations/uk.json"
        )

        self.assertIn("test_translations.py", selected)


if __name__ == "__main__":
    unittest.main()
