#!/usr/bin/env python3
"""Run validation at the depth appropriate for the current change."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import py_compile
import subprocess
import sys
from time import perf_counter


REPO_ROOT = Path(__file__).resolve().parents[1]
PACKAGE_ROOT = REPO_ROOT / "custom_components" / "eybond_local"
TEST_ROOT = REPO_ROOT / "tests"
HA_TEST_ROOT = REPO_ROOT / "tests_ha"

_FAMILY_TESTS: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "custom_components/eybond_local/protocol_catalogs/profiles/modbus_catalog/gootu_b5c3.json",
        ("test_gootu_b5c3.py", "test_explicit_experimental_map_startup.py", "test_runtime_inventory.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/register_schemas/gootu_b5c3/",
        ("test_gootu_b5c3.py", "test_register_decode.py", "test_register_schema_loader.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/register_schemas/eybond_q1/",
        ("test_eybond_q1.py", "test_effective_metadata_snapshot.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/register_schemas/eybond_099e/",
        ("test_eybond_099e.py", "test_effective_metadata_snapshot.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/register_schemas/pi30_ascii/",
        ("test_pi30_driver.py", "test_pi30_mppt.py", "test_register_schema_loader.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/register_schemas/eybond_09c1/",
        ("test_eybond_09c1.py", "test_effective_metadata_snapshot.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/register_schemas/sumry_ges_7530/",
        ("test_sumry_ges_7530.py", "test_register_schema_loader.py", "test_model_catalog.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/register_schemas/hopewind_0237/",
        ("test_hopewind_driver.py", "test_modbus_catalog_driver.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/register_schemas/must_pv_ph18/",
        ("test_must_driver.py", "test_must_bms.py", "test_canonical_telemetry.py", "test_derived_energy.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/profiles/must_pv_ph18/",
        ("test_must_driver.py", "test_profile_loader.py", "test_write_exposure_policy.py",
         "test_model_catalog.py", "test_runtime_inventory.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/register_schemas/eybond_short_ascii/",
        ("test_eybond_short_ascii.py", "test_short_ascii_optional.py", "test_short_ascii_mppt_optional.py", "test_effective_metadata_snapshot.py"),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/profiles/modbus_smg/",
        (
            "test_anenji_30724.py",
            "test_classic_smg_write_profile.py",
            "test_protocol_3_10_write_profiles.py",
            "test_runtime_inventory.py",
            "test_smg_compatible_protocols.py",
            "test_smg_driver.py",
            "test_write_exposure_policy.py",
        ),
    ),
    (
        "custom_components/eybond_local/protocol_catalogs/register_schemas/modbus_smg/",
        (
            "test_anenji_30724.py",
            "test_register_schema_loader.py",
            "test_smg_compatible_protocols.py",
            "test_smg_driver.py",
        ),
    ),
    (
        "custom_components/eybond_local/runtime/coordinator",
        (
            "test_coordinator_device_hierarchy.py",
            "test_coordinator_module_boundaries.py",
        ),
    ),
    (
        "custom_components/eybond_local/runtime/hub",
        ("test_hub.py", "test_hub_module_boundaries.py"),
    ),
    (
        "custom_components/eybond_local/runtime/link",
        (
            "test_runtime_link.py",
            "test_link_module_boundaries.py",
            "test_runtime_silent_identity_bootstrap.py",
            "test_fc1_identity_onboarding.py",
            "test_callback_recovery_production_wire.py",
        ),
    ),
    (
        "custom_components/eybond_local/collector/at.py",
        ("test_collector_at.py", "test_collector_at_query_status.py"),
    ),
    (
        "custom_components/eybond_local/collector/transport",
        (
            "test_shared_transport.py",
            "test_collector_at_query_status.py",
            "test_framed_response_correlation.py",
            "test_collector_binary_framing.py",
            "test_collector_auxiliary_session.py",
            "test_collector_send_ownership.py",
            "test_short_ascii_mppt.py",
            "test_short_ascii_mppt_optional.py",
            "test_transport_module_boundaries.py",
            "test_runtime_silent_identity_bootstrap.py",
            "test_fc1_identity_onboarding.py",
            "test_callback_recovery_production_wire.py",
        ),
    ),
    (
        "custom_components/eybond_local/connection/recovery",
        (
            "test_callback_recovery.py",
            "test_recovery_contract.py",
            "test_recovery_verification_module_boundaries.py",
        ),
    ),
    (
        "custom_components/eybond_local/flows/config",
        ("test_config_flow.py", "test_flow_module_boundaries.py"),
    ),
    (
        "custom_components/eybond_local/flows/options",
        ("test_config_flow.py", "test_flow_module_boundaries.py"),
    ),
    (
        "custom_components/eybond_local/config_",
        ("test_config_flow.py", "test_flow_module_boundaries.py"),
    ),
    (
        "custom_components/eybond_local/options_",
        ("test_config_flow.py", "test_flow_module_boundaries.py"),
    ),
    (
        "custom_components/eybond_local/flow_translations/",
        ("test_translations.py",),
    ),
    (
        "custom_components/eybond_local/translations/",
        ("test_translations.py",),
    ),
    (
        "custom_components/eybond_local/strings.json",
        ("test_translations.py",),
    ),
    (
        "custom_components/eybond_local/support/proxy",
        (
            "test_proxy_capture.py",
            "test_proxy_session.py",
            "test_proxy_trace.py",
            "test_support_package_boundaries.py",
        ),
    ),
    (
        "custom_components/eybond_local/support/shadow",
        (
            "test_shadow_learning_backend.py",
            "test_shadow_learning_runtime.py",
            "test_shadow_learning_runtime_boundary.py",
            "test_support_package_boundaries.py",
        ),
    ),
)

# Foundational modules whose behavioral tests do not share the production file
# name. Keep this table narrow: family mappings cover composition roots, while
# these entries prevent a cheap ``affected`` run from silently missing a typed
# boundary or neutral wire contract.
_EXACT_TESTS: dict[str, tuple[str, ...]] = {
    **{
        f"custom_components/eybond_local/collector/{name}.py": (
            "test_fc1_identity_onboarding.py", "test_callback_recovery_production_wire.py",
            "test_runtime_silent_identity_bootstrap.py", "test_session_identity_negotiator.py",
        )
        for name in ("identity_probe", "session_identity_reader", "session_identity_negotiator", "silent_session_probe")
    },
    "custom_components/eybond_local/protocol_catalogs/profiles/must_pv_ph18/base.json": (
        "test_must_driver.py", "test_profile_loader.py", "test_write_exposure_policy.py",
        "test_model_catalog.py", "test_runtime_inventory.py",
    ),
    "custom_components/eybond_local/onboarding/discovery_addresses.py": (
        "test_discovery_addresses.py", "test_config_flow.py", "test_detection.py",
    ),
    "custom_components/eybond_local/connection/callback_identity.py": (
        "test_callback_identity.py", "test_callback_identity_advertised_route.py",
        "test_callback_identity_production_wire.py", "test_config_flow.py",
        "test_fc1_identity_onboarding.py",
    ),
    "custom_components/eybond_local/payload/urtu09c1.py": ("test_eybond_09c1.py",),
    "custom_components/eybond_local/payload/q1.py": ("test_eybond_q1.py", "test_eybond_09c1.py"),
    "custom_components/eybond_local/drivers/eybond_q1.py": ("test_eybond_q1.py",),
    "custom_components/eybond_local/payload/vphb.py": ("test_eybond_099e.py",),
    "custom_components/eybond_local/drivers/eybond_099e.py": ("test_eybond_099e.py",),
    "custom_components/eybond_local/drivers/eybond_09c1.py": ("test_eybond_09c1.py",),
    "custom_components/eybond_local/drivers/eybond_09c1_pv.py": ("test_eybond_09c1.py",),
    "custom_components/eybond_local/drivers/pi30.py": (
        "test_pi30_driver.py", "test_pi30_mppt.py", "test_driver_read_contract.py",
    ),
    "custom_components/eybond_local/support/masking.py": (
        "test_support_masking.py", "test_support_package.py", "test_support_bundle.py",
        "test_proxy_trace.py", "test_diagnostic_export.py",
        "test_shadow_learning_support_package.py",
    ),
    "custom_components/eybond_local/payload/short_ascii_mppt.py": (
        "test_short_ascii_mppt.py",
    ),
    "tools/decode_short_ascii_mppt.py": ("test_short_ascii_mppt.py",),
    **{f"tools/map_{module}.py": ("test_map_audit.py", "test_map_inventory.py")
       for module in ("agreement", "audit", "batch", "capture", "compare", "inventory")},
    "custom_components/eybond_local/payload/short_ascii.py": (
        "test_eybond_short_ascii.py", "test_short_ascii_optional.py",
    ),
    "custom_components/eybond_local/drivers/eybond_short_ascii.py": (
        "test_eybond_short_ascii.py", "test_short_ascii_optional.py",
    ),
    "custom_components/eybond_local/drivers/short_ascii_mppt_optional.py": (
        "test_short_ascii_mppt_optional.py",
        "test_short_ascii_optional.py",
        "test_eybond_short_ascii.py",
    ),
    "custom_components/eybond_local/drivers/short_ascii_optional.py": (
        "test_eybond_short_ascii.py", "test_short_ascii_optional.py",
        "test_short_ascii_mppt_optional.py",
    ),
    "custom_components/eybond_local/drivers/command_support.py": (
        "test_command_support.py", "test_short_ascii_optional.py",
    ),
    "custom_components/eybond_local/drivers/catalog_probe.py": (
        "test_eybond_short_ascii.py", "test_eybond_09c1.py", "test_catalog_probe.py",
    ),
    "custom_components/eybond_local/drivers/registry.py": (
        "test_eybond_short_ascii.py", "test_eybond_09c1.py", "test_device_catalog.py", "test_config_flow.py",
        "test_eybond_q1.py",
    ),
    "custom_components/eybond_local/support/package.py": (
        "test_support_package.py", "test_shadow_learning_support_package.py", "test_learning_history_support_export.py",
    ),
    "custom_components/eybond_local/support/shadow_learning/reviewed_recovery.py": (
        "test_reviewed_learning_recovery.py", "test_reviewed_learning_inventory.py", "test_learning_history_support_export.py",
    ),
    "custom_components/eybond_local/metadata/effective_metadata_snapshot.py": (
        "test_eybond_short_ascii.py", "test_eybond_09c1.py", "test_effective_metadata_snapshot.py",
        "test_effective_metadata.py", "test_coordinator_device_hierarchy.py",
    ),
    "custom_components/eybond_local/protocol_catalogs/inverter_catalog.json": (
        "test_pi30_mppt.py",
        "test_eybond_09c1.py",
        "test_gootu_b5c3.py",
        "test_must_driver.py",
        "test_hopewind_driver.py",
        "test_modbus_catalog_driver.py",
        "test_eybond_short_ascii.py",
        "test_effective_metadata_snapshot.py",
        "test_catalog_identity.py",
        "test_compiled_detection_catalog.py",
        "test_device_catalog.py",
        "test_anenji_30724.py",
        "test_runtime_inventory.py",
        "test_smg_compatible_protocols.py",
        "test_smg_driver.py",
    ),
    "custom_components/eybond_local/collector/entity_scope.py": (
        "test_collector_device_routing.py",
        "test_init_module.py",
    ),
    "custom_components/eybond_local/integration_entities.py": (
        "test_init_module.py",
        "test_collector_device_routing.py",
    ),
    "custom_components/eybond_local/sensor.py": (
        "test_collector_device_routing.py",
        "test_sensor_precision.py",
        "test_init_module.py",
    ),
    "custom_components/eybond_local/payload/modbus.py": (
        "test_pi30_mppt.py",
        "test_modbus_payload.py",
        "test_smg_driver.py",
        "test_runtime_silent_identity_bootstrap.py",
    ),
    "custom_components/eybond_local/support/shadow_learning/read_evidence.py": (
        "test_read_learning_binder.py",
        "test_shadow_learning_backend.py",
        "test_shadow_learning_overlay_generator.py",
        "test_device_scoped_overlay_activation.py",
        "test_effective_metadata.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/read_learning_binder.py": (
        "test_read_learning_binder.py",
        "test_shadow_learning_overlay_generator.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/shadow_learning/overlay_generator.py": (
        "test_shadow_learning_overlay_generator.py",
        "test_device_scoped_overlay_activation.py",
        "test_effective_metadata.py",
        "test_config_flow.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/device_scoped_overlay.py": (
        "test_device_scoped_overlay_activation.py",
        "test_effective_metadata.py",
        "test_config_flow.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/metadata/effective_metadata.py": (
        "test_effective_metadata.py",
        "test_device_scoped_overlay_activation.py",
        "test_coordinator_device_hierarchy.py",
        "test_config_flow.py",
    ),
    "custom_components/eybond_local/models.py": (
        "test_runtime_snapshot.py",
        "test_typed_telemetry.py",
    ),
    "custom_components/eybond_local/telemetry.py": (
        "test_typed_telemetry.py",
        "test_driver_read_contract.py",
        "test_canonical_telemetry.py",
        "test_support_bundle.py",
    ),
    "custom_components/eybond_local/canonical_telemetry.py": (
        "test_canonical_telemetry.py",
        "test_derived_energy.py",
        "test_typed_telemetry.py",
    ),
    "custom_components/eybond_local/drivers/read_result.py": (
        "test_driver_read_contract.py",
        "test_typed_telemetry.py",
    ),
    "custom_components/eybond_local/drivers/local_register_evidence.py": (
        "test_local_register_evidence.py",
        "test_local_register_series.py",
        "test_cloud_local_history_correlation.py",
        "test_driver_local_register_evidence.py",
        "test_hub.py",
        "test_config_flow.py",
        "test_shadow_learning_support_package.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/drivers/base.py": (
        "test_driver_local_register_evidence.py",
        "test_driver_read_contract.py",
        "test_hub.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/drivers/smg.py": (
        "test_anenji_30724.py",
        "test_smg_driver.py",
        "test_smg_compatible_protocols.py",
        "test_driver_local_register_evidence.py",
    ),
    "custom_components/eybond_local/drivers/must.py": (
        "test_must_driver.py",
        "test_must_bms.py",
        "test_driver_local_register_evidence.py",
    ),
    "custom_components/eybond_local/drivers/must_bms.py": (
        "test_must_bms.py", "test_must_driver.py",
    ),
    "custom_components/eybond_local/drivers/srne.py": (
        "test_srne_driver.py",
        "test_driver_local_register_evidence.py",
    ),
    "custom_components/eybond_local/drivers/modbus_catalog.py": (
        "test_modbus_catalog_driver.py",
        "test_gootu_b5c3.py",
        "test_hopewind_driver.py",
        "test_driver_local_register_evidence.py",
    ),
    "custom_components/eybond_local/drivers/smartess_local.py": (
        "test_smartess_local_driver.py",
        "test_driver_local_register_evidence.py",
    ),
    "custom_components/eybond_local/collector/at_runtime.py": (
        "test_collector_at.py",
        "test_collector_metadata.py",
        "test_collector_metadata_architecture.py",
        "test_collector_virtual_bridge.py",
    ),
    "custom_components/eybond_local/collector/parameter_registry.py": (
        "test_collector_parameter_registry.py",
        "test_collector_metadata.py",
        "test_collector_metadata_architecture.py",
    ),
    "custom_components/eybond_local/collector/collector_wire.py": (
        "test_collector_management.py",
        "test_smartess_local.py",
        "test_shadow_learning_proxy.py",
        "test_shadow_learning_proxy_e2e.py",
        "test_fake_collector.py",
        "test_config_flow.py",
        "test_collector_metadata_architecture.py",
    ),
    "custom_components/eybond_local/collector/smartess_local.py": (
        "test_smartess_local.py",
        "test_collector_parameter_registry.py",
    ),
    "custom_components/eybond_local/cloud_signing.py": (
        "test_dessmonitor_cloud.py",
        "test_smartess_cloud_probe.py",
        "test_smartclient_cloud.py",
    ),
    "custom_components/eybond_local/smartclient_cloud.py": (
        "test_smartclient_cloud.py",
        "test_smartclient_learning.py",
        "test_cloud_learning_engines.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/cloud_read_only_workflow.py": (
        "test_dessmonitor_learning.py",
        "test_smartclient_learning.py",
        "test_cloud_learning_engines.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/smartclient_learning.py": (
        "test_smartclient_learning.py",
        "test_cloud_learning_engines.py",
        "test_cloud_local_history_correlation.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/dessmonitor_cloud.py": (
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
    ),
    "custom_components/eybond_local/dessmonitor_collection.py": (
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
    ),
    "custom_components/eybond_local/dessmonitor_history.py": (
        "test_dessmonitor_collection.py",
        "test_dessmonitor_history.py",
        "test_dessmonitor_history_resolution.py",
        "test_cloud_local_history_correlation.py",
        "test_dessmonitor_cloud.py",
        "test_cloud_learning_engines.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/dessmonitor_time_basis.py": (
        "test_dessmonitor_collection.py",
        "test_dessmonitor_time_basis.py",
        "test_dessmonitor_history.py",
        "test_dessmonitor_history_resolution.py",
        "test_cloud_local_history_correlation.py",
        "test_dessmonitor_cloud.py",
        "test_cloud_learning_engines.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/dessmonitor_history_resolution.py": (
        "test_dessmonitor_collection.py",
        "test_dessmonitor_history_resolution.py",
        "test_cloud_local_history_correlation.py",
        "test_dessmonitor_history.py",
        "test_dessmonitor_time_basis.py",
        "test_dessmonitor_cloud.py",
        "test_cloud_learning_engines.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/drivers/local_register_series.py": (
        "test_local_register_series.py",
        "test_local_register_collection.py",
        "test_local_register_evidence.py",
        "test_cloud_local_history_correlation.py",
        "test_driver_local_register_evidence.py",
        "test_config_flow.py",
        "test_shadow_learning_support_package.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/local_register_collection.py": (
        "test_local_register_collection.py",
        "test_local_register_series.py",
        "test_coordinator_device_hierarchy.py",
        "test_config_flow.py",
        "test_cloud_learning_engines.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/cloud_local_history_correlation.py": (
        "test_cloud_local_history_correlation.py",
        "test_dessmonitor_history_resolution.py",
        "test_local_register_series.py",
        "test_cloud_semantic_evidence.py",
        "test_cloud_learning_engines.py",
        "test_config_flow.py",
        "test_shadow_learning_support_package.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/cloud_history_evidence.py": (
        "test_cloud_history_evidence.py",
        "test_smartclient_learning.py",
        "test_smartess_history.py",
        "test_smartess_read_only.py",
        "test_dessmonitor_learning.py",
        "test_cloud_local_history_correlation.py",
        "test_config_flow.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/smartess_history.py": (
        "test_smartess_history.py",
        "test_smartess_read_only.py",
        "test_cloud_history_evidence.py",
        "test_cloud_local_history_correlation.py",
        "test_cloud_learning_engines.py",
        "test_config_flow.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/smartess_read_only.py": (
        "test_smartess_read_only.py",
        "test_smartess_history.py",
        "test_cloud_history_evidence.py",
        "test_cloud_learning_engines.py",
        "test_config_flow.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/cloud_local_history_representability.py": (
        "test_cloud_local_history_correlation.py",
        "test_local_register_series.py",
        "test_cloud_semantic_evidence.py",
        "test_coordinator_device_hierarchy.py",
        "test_config_flow.py",
        "test_shadow_learning_support_package.py",
        "test_translations.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/cloud_local_history_draft.py": (
        "test_cloud_local_history_correlation.py",
        "test_config_flow.py",
        "test_shadow_learning_support_package.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/cloud_local_history_draft_writer.py": (
        "test_cloud_local_history_correlation.py",
        "test_config_flow.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/flows/options/shadow_inactive_draft.py": (
        "test_cloud_local_history_correlation.py",
        "test_config_flow.py",
        "test_cloud_evidence_architecture.py",
        "test_flow_module_boundaries.py",
    ),
    "custom_components/eybond_local/support/cloud_semantic_evidence.py": (
        "test_cloud_semantic_evidence.py",
        "test_smartclient_learning.py",
        "test_cloud_local_coverage.py",
        "test_cloud_local_history_correlation.py",
        "test_dessmonitor_semantics.py",
        "test_dessmonitor_learning.py",
        "test_config_flow.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/cloud_local_coverage.py": (
        "test_cloud_local_coverage.py",
        "test_cloud_semantic_evidence.py",
        "test_typed_telemetry.py",
        "test_config_flow.py",
        "test_shadow_learning_support_package.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/dessmonitor_semantics.py": (
        "test_cloud_semantic_evidence.py",
        "test_dessmonitor_semantics.py",
        "test_dessmonitor_learning.py",
        "test_config_flow.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/support/dessmonitor_learning.py": (
        "test_dessmonitor_collection.py",
        "test_cloud_semantic_evidence.py",
        "test_dessmonitor_semantics.py",
        "test_dessmonitor_learning.py",
        "test_config_flow.py",
        "test_shadow_learning_support_package.py",
        "test_cloud_evidence_architecture.py",
    ),
    "custom_components/eybond_local/flows/options/shadow_metadata_review.py": (
        "test_config_flow.py",
        "test_cloud_local_history_correlation.py",
        "test_shadow_learning_support_package.py",
        "test_translations.py",
        "test_flow_module_boundaries.py",
        "test_cloud_evidence_architecture.py",
    ),
}


class ValidationError(RuntimeError):
    """A validation stage could not complete successfully."""


def _run(command: tuple[str, ...], *, cwd: Path = REPO_ROOT) -> None:
    started = perf_counter()
    print(f"+ {' '.join(command)}", flush=True)
    completed = subprocess.run(command, cwd=cwd, check=False)
    duration = perf_counter() - started
    if completed.returncode:
        raise ValidationError(
            f"command failed with exit code {completed.returncode}: {' '.join(command)}"
        )
    print(f"  OK ({duration:.1f}s)", flush=True)


def changed_paths(base: str) -> tuple[Path, ...]:
    """Return tracked changes against *base* plus untracked repository files."""

    tracked = subprocess.run(
        ("git", "diff", "--name-only", "--diff-filter=ACMR", base, "--"),
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    untracked = subprocess.run(
        ("git", "ls-files", "--others", "--exclude-standard"),
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    return tuple(
        sorted(
            {
                Path(value)
                for value in (*tracked, *untracked)
                if value and (REPO_ROOT / value).is_file()
            },
            key=lambda path: path.as_posix(),
        )
    )


def affected_test_files(paths: tuple[Path, ...]) -> tuple[Path, ...]:
    """Map changed paths to the smallest useful stub-based regression set."""

    selected: set[Path] = set()
    production_changed = False
    for path in paths:
        value = path.as_posix()
        if value.startswith("tests/test_") and path.suffix == ".py":
            selected.add(TEST_ROOT / path.name)
            continue
        # Explicit mappings also cover offline tools; they need not be part of
        # the HA integration package to have a load-bearing behavioral test.
        selected.update(TEST_ROOT / name for name in _EXACT_TESTS.get(value, ()))
        if not value.startswith("custom_components/eybond_local/"):
            continue

        production_changed = True
        direct = TEST_ROOT / f"test_{path.stem}.py"
        if direct.is_file():
            selected.add(direct)
        for prefix, test_names in _FAMILY_TESTS:
            if value.startswith(prefix):
                selected.update(TEST_ROOT / name for name in test_names)

    if production_changed:
        selected.add(TEST_ROOT / "test_cross_layer_architecture.py")
        selected.add(TEST_ROOT / "test_integration_module_boundaries.py")
    return tuple(sorted((path for path in selected if path.is_file()), key=str))


def print_validation_plan(base: str) -> None:
    """Print changed files and the affected test selection without running it."""

    paths = changed_paths(base)
    tests = affected_test_files(paths)
    print(f"Changed files ({len(paths)}):")
    for path in paths:
        print(f"  {path.as_posix()}")
    print(f"Affected unit files ({len(tests)}):")
    for path in tests:
        print(f"  {path.relative_to(REPO_ROOT).as_posix()}")


def _validate_untracked_whitespace(paths: tuple[Path, ...]) -> None:
    for relative in paths:
        path = REPO_ROOT / relative
        if path.suffix not in {".py", ".json", ".md", ".yaml", ".yml"}:
            continue
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except UnicodeDecodeError as exc:
            raise ValidationError(f"non-UTF-8 text file: {relative}") from exc
        offenders = [index for index, line in enumerate(lines, 1) if line.rstrip() != line]
        if offenders:
            raise ValidationError(
                f"trailing whitespace in {relative}: lines {', '.join(map(str, offenders[:10]))}"
            )


def run_fast(base: str) -> tuple[Path, ...]:
    """Run checks that should be cheap enough after every edit."""

    paths = changed_paths(base)
    _run(("git", "diff", "--check", base, "--"))
    _validate_untracked_whitespace(paths)

    for relative in paths:
        path = REPO_ROOT / relative
        if path.suffix == ".py":
            try:
                py_compile.compile(str(path), doraise=True)
            except py_compile.PyCompileError as exc:
                raise ValidationError(str(exc)) from exc
        elif path.suffix == ".json":
            try:
                json.loads(path.read_text(encoding="utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValidationError(f"invalid JSON in {relative}: {exc}") from exc

    print(f"Fast validation passed for {len(paths)} changed file(s).")
    return paths


def run_affected(base: str) -> None:
    """Run fast checks, cheap catalogs, and tests selected from changed files."""

    paths = run_fast(base)
    _run((sys.executable, "tools/validate_profiles.py"))
    _run((sys.executable, "tools/model_catalog.py", "validate"))
    tests = affected_test_files(paths)
    if not tests:
        print("No affected unit tests were selected.")
        return
    print("Affected tests: " + ", ".join(path.name for path in tests))
    # Several bare unittest files install intentionally minimal Home Assistant
    # module stubs at import time. Loading every selected module into one process
    # lets one harness contaminate another before either suite starts. Keep the
    # affected lane deterministic by isolating files while still running only the
    # selected subset. Run discovery from the repo root so tests can import
    # the component and need neither sys.path setup nor unittest.main().
    for path in tests:
        _run((sys.executable, "-m", "unittest", "discover", "-s", "tests", "-p", path.name))


def run_ha(python_executable: str) -> None:
    """Run the real Home Assistant lifecycle suite in one prepared interpreter."""

    _run(
        (
            python_executable,
            "-m",
            "pytest",
            "-c",
            "tests_ha/pytest.ini",
            "tests_ha",
            "-q",
        )
    )


_RELEASE_HA_LANES = ("2026.2", "2026.12")


def _release_ha_lanes(requested: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Check the interpreters, not just the version labels, before a long run."""
    lanes = requested or [
        (version, os.getenv(f"EYBOND_HA_{version.replace('.', '_')}_PYTHON", ""))
        for version in _RELEASE_HA_LANES
    ]
    if (
        sorted(version for version, _ in lanes) != sorted(_RELEASE_HA_LANES)
        or not all(executable for _, executable in lanes)
    ):
        raise ValidationError(
            f"release mode requires exactly the {' and '.join(_RELEASE_HA_LANES)} HA lanes; "
            "pass --ha-lane twice or set EYBOND_HA_*_PYTHON"
        )
    for version, executable in lanes:
        installed = subprocess.check_output(
            (executable, "-c", "from importlib.metadata import version; print(version('homeassistant'))"),
            text=True,
        ).strip()
        if not installed.startswith(version + "."):
            raise ValidationError(f"HA {version} expected, found {installed} in {executable}")
    return lanes


def _parse_lane(value: str) -> tuple[str, str]:
    lane, separator, executable = value.partition("=")
    if not separator or not lane or not executable:
        raise argparse.ArgumentTypeError("lane must use VERSION=/path/to/python")
    return lane, executable


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "mode",
        choices=("plan", "fast", "affected", "unit", "ha", "release"),
        help="validation depth",
    )
    parser.add_argument(
        "--base",
        default="HEAD",
        help="Git revision used to select changed files (default: HEAD)",
    )
    parser.add_argument(
        "--ha-python",
        default=sys.executable,
        help="prepared Python interpreter for mode=ha",
    )
    parser.add_argument(
        "--ha-lane",
        action="append",
        default=[],
        type=_parse_lane,
        metavar="VERSION=PYTHON",
        help="required HA lane for mode=release; may be repeated",
    )
    args = parser.parse_args()

    try:
        if args.mode == "plan":
            print_validation_plan(args.base)
        elif args.mode == "fast":
            run_fast(args.base)
        elif args.mode == "affected":
            run_affected(args.base)
        elif args.mode == "unit":
            _run((sys.executable, "tools/quality_gate.py"))
        elif args.mode == "ha":
            run_ha(args.ha_python)
        else:
            lanes = _release_ha_lanes(args.ha_lane)
            _run(
                (
                    sys.executable,
                    "tools/check_release_readiness.py",
                    "--require-local-fixtures",
                )
            )
            _run((sys.executable, "tools/quality_gate.py"))
            for version, executable in lanes:
                print(f"HA compatibility lane {version}")
                run_ha(executable)
    except (OSError, subprocess.CalledProcessError, ValidationError) as exc:
        print(f"Validation failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
