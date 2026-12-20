from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from custom_components.eybond_local.metadata import profile_loader


class ProfileLoaderTests(unittest.TestCase):
    def test_pi30_flag_wire_case_is_profile_scoped_without_changing_support(self) -> None:
        base = profile_loader.load_driver_profile("pi30_ascii.json")
        for name in ("pi30_max", "vmii_nxpw5kw"):
            profile = profile_loader.load_driver_profile(f"pi30_ascii/models/{name}.json")
            with self.subTest(profile=name):
                maps = [cap for cap in profile.capabilities if cap.command_map]
                self.assertEqual(len(maps), 9)
                for cap in maps:
                    inherited = base.get_capability(cap.key)
                    self.assertEqual(cap.command_map[0][:2], "PD")
                    self.assertEqual(cap.command_map[1][:2], "PE")
                    self.assertTrue(cap.command_map[0][-1].islower())
                    self.assertEqual(cap.command_map[0][-1], cap.command_map[1][-1])
                    self.assertEqual(cap.tested, inherited.tested)
                    self.assertEqual(cap.resolved_support_tier, inherited.resolved_support_tier)
                    self.assertEqual(cap.enabled_default, inherited.enabled_default)
        for name in ("default", "pi30_pip_gk"):
            profile = profile_loader.load_driver_profile(f"pi30_ascii/models/{name}.json")
            with self.subTest(profile=name):
                self.assertIsNone(profile.get_capability("buzzer_enabled").command_map)

    def tearDown(self) -> None:
        profile_loader.set_external_profile_roots(())
        profile_loader.load_driver_profile.cache_clear()

    def test_loads_classic_smg_rs232_v1_profile_metadata(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile(
            "modbus_smg/protocols/classic_smg_rs232_v1.json"
        )

        self.assertEqual(profile.key, "modbus_smg_classic_smg_rs232_v1")
        self.assertEqual(profile.title, "Classic SMG RS232 Register Map V1")
        self.assertEqual(profile.driver_key, "modbus_smg")
        self.assertEqual(profile.protocol_family, "modbus_smg")
        self.assertEqual(
            profile.source_name,
            "modbus_smg/protocols/classic_smg_rs232_v1.json",
        )
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(
            profile.source_path.endswith(
                "profiles/modbus_smg/protocols/classic_smg_rs232_v1.json"
            )
        )
        self.assertEqual(len(profile.groups), 4)
        self.assertEqual(len(profile.capabilities), 30)
        self.assertEqual(len(profile.presets), 2)
        self.assertEqual(sum(capability.tested for capability in profile.capabilities), 0)
        self.assertEqual(
            {capability.provenance for capability in profile.capabilities},
            {"doc_backed"},
        )
        self.assertEqual(profile.get_capability("charge_source_priority").register, 331)
        self.assertEqual(
            profile.get_capability("power_saving_mode").resolved_support_tier,
            "conditional",
        )
        self.assertEqual(profile.get_capability("power_saving_mode").support_notes, "")
        with self.assertRaises(KeyError):
            profile.get_capability("low_dc_cutoff_soc")

    def test_loads_smg_profile_metadata(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smg_modbus.json")

        self.assertEqual(profile.key, "smg_modbus")
        self.assertEqual(profile.title, "SMG / Modbus")
        self.assertEqual(profile.driver_key, "modbus_smg")
        self.assertEqual(profile.protocol_family, "modbus_smg")
        self.assertEqual(profile.source_name, "smg_modbus.json")
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(profile.source_path.endswith("profiles/modbus_smg/default.json"))
        self.assertGreaterEqual(len(profile.groups), 4)
        self.assertEqual(len(profile.capabilities), 33)
        self.assertEqual(len(profile.presets), 2)
        self.assertEqual(
            profile.get_capability("charge_source_priority").enum_value_map[3],
            "PV Only",
        )
        self.assertTrue(profile.get_capability("buzzer_mode").enabled_default)
        self.assertEqual(profile.get_capability("low_dc_protection_soc_grid_mode").register, 341)
        self.assertEqual(profile.get_capability("solar_battery_utility_return_soc_threshold").register, 342)
        self.assertEqual(profile.get_capability("low_dc_cutoff_soc").register, 343)
        self.assertEqual(
            profile.get_capability("power_saving_mode").resolved_support_tier,
            "blocked",
        )
        self.assertIn(
            "exception_code:7",
            profile.get_capability("power_saving_mode").support_notes,
        )

    def test_loads_smg_6200_model_profile_shadow_learned_controls(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("modbus_smg/models/smg_6200.json")

        self.assertEqual(profile.key, "modbus_smg_6200")
        self.assertEqual(profile.title, "SMG 6200")
        self.assertEqual(len(profile.capabilities), 38)
        learned_keys = {
            "beeps_while_primary_source_interrupted": 304,
            "battery_type": 322,
            "constant_voltage_to_float_time": 330,
            "automatic_mains_output_enabled": 338,
            "forced_equalization_charging": 425,
        }
        for key, register in learned_keys.items():
            capability = profile.get_capability(key)
            self.assertEqual(capability.register, register)
            self.assertTrue(capability.tested)
            self.assertEqual(capability.provenance, "verified")
            self.assertFalse(capability.enabled_default)
            self.assertIn("shadow-learning", capability.support_notes)
        # PR #35 expands read decoding only.  Base-profile writable choices
        # remain model-evidence-owned and must not silently gain code 8.
        self.assertNotIn(8, profile.get_capability("battery_type").enum_value_map)

    def test_loads_anenji_4200_protocol_1_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("modbus_smg/models/anenji_4200_protocol_1.json")

        self.assertEqual(profile.key, "modbus_smg_anenji_4200_protocol_1")
        self.assertEqual(profile.title, "Anenji 4200 Protocol 1")
        self.assertEqual(profile.driver_key, "modbus_smg")
        self.assertEqual(profile.protocol_family, "modbus_smg")
        self.assertEqual(profile.source_name, "modbus_smg/models/anenji_4200_protocol_1.json")
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(
            profile.source_path.endswith(
                "profiles/modbus_smg/models/anenji_4200_protocol_1.json"
            )
        )
        self.assertEqual(len(profile.groups), 4)
        self.assertEqual(len(profile.capabilities), 39)
        self.assertEqual(len(profile.presets), 0)
        self.assertEqual(sum(capability.tested for capability in profile.capabilities), 0)
        self.assertFalse(profile.get_capability("charge_source_priority").tested)
        self.assertEqual(profile.get_capability("charge_source_priority").register, 331)
        self.assertEqual(
            profile.get_capability("power_saving_mode").resolved_support_tier,
            "standard",
        )
        self.assertIn("issue #88", profile.get_capability("power_saving_mode").support_notes)
        for key in (
            "battery_bulk_voltage",
            "battery_float_voltage",
            "battery_under_voltage",
            "battery_under_voltage_off_grid",
            "battery_redischarge_voltage",
            "battery_overvoltage_protection_voltage",
            "battery_equalization_voltage",
        ):
            capability = profile.get_capability(key)
            self.assertIsNone(capability.minimum, key)
            self.assertIsNone(capability.maximum, key)
            self.assertEqual(capability.divisor, 10, key)
        self.assertEqual(profile.get_capability("low_dc_cutoff_soc").register, 343)

    def test_loads_anenji_op2_profile_overlay_with_bitmask_capability(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("modbus_smg/models/anenji_op2_6200.json")

        self.assertEqual(profile.key, "modbus_smg_anenji_op2_6200")
        self.assertEqual(profile.title, "SMG OP2 6200 Dual Output")
        # The full SMG control set rides along from the default profile...
        charge_source_priority = profile.get_capability("charge_source_priority")
        self.assertEqual(charge_source_priority.register, 331)
        self.assertEqual(
            charge_source_priority.enum_value_map,
            {
                1: "PV Priority",
                2: "PV and Utility",
                3: "PV Only",
                4: "PV Priority With Load Reserve",
            },
        )
        self.assertNotIn(0, charge_source_priority.enum_value_map)
        self.assertGreaterEqual(len(profile.capabilities), 28)
        # ...plus the OP2 switch as a masked single-bit field of register 354.
        capability = profile.get_capability("output2_enable")
        self.assertEqual(capability.register, 354)
        self.assertEqual(capability.bitmask, 0x0001)
        self.assertEqual(capability.bitmask_shift, 0)
        self.assertEqual(capability.value_kind, "bool")
        self.assertTrue(capability.requires_confirm)
        self.assertFalse(capability.tested)

    def test_capability_bitmask_parsing_and_validation(self) -> None:
        parse = profile_loader._optional_bitmask
        self.assertEqual(parse("0x0001", capability_key="x", word_count=1), 1)
        self.assertEqual(parse("0x0008", capability_key="x", word_count=1), 8)
        self.assertEqual(parse(4, capability_key="x", word_count=1), 4)
        self.assertIsNone(parse(None, capability_key="x", word_count=1))
        self.assertIsNone(parse("", capability_key="x", word_count=1))
        with self.assertRaises(ValueError):
            parse(0, capability_key="x", word_count=1)
        with self.assertRaises(ValueError):
            parse("0x10000", capability_key="x", word_count=1)
        with self.assertRaises(ValueError):
            # A bitmask only makes sense inside one 16-bit word.
            parse(1, capability_key="x", word_count=2)
        with self.assertRaises(ValueError):
            parse(True, capability_key="x", word_count=1)
        with self.assertRaises(ValueError):
            parse(" 0x0001", capability_key="x", word_count=1)
        with self.assertRaises(ValueError):
            parse("0x0005", capability_key="x", word_count=1)

    def test_known_choice_guard_uses_effective_labels_and_preserves_existing_rules(self) -> None:
        raw = {
            "key": "choice", "read_key": "state", "value_kind": "enum",
            "enum_map": {"5": "5%", "15": "15%", "65521": "Disabled"},
            "editable_if": [{"key": "ready", "operator": "truthy", "effect": "block"}],
        }
        defaults = {"require_known_choice": True}
        cap = profile_loader._parse_capability(raw, {}, defaults, {})
        self.assertFalse(cap.runtime_state({"state": "5%"}).editable)
        for state in (None, "Unknown", 65535, "10%", "Disabled", "15%"):
            with self.subTest(state=state):
                self.assertEqual(cap.runtime_state({"ready": True, "state": state}).editable,
                                 state in ("Disabled", "15%"))
        for delta in ({"require_known_choice": 1}, {"enum_map": {}}, {"value_kind": "u16"}):
            with self.subTest(delta=delta), self.assertRaisesRegex(ValueError, "invalid_known_choice_guard"):
                profile_loader._parse_capability(raw | delta, {}, defaults, {})

    def test_rejects_unsafe_generic_capability_codec_shapes(self) -> None:
        base = {
            "profile_key": "bad_codec_profile",
            "title": "Bad Codec Profile",
            "groups": [{"key": "system", "title": "System"}],
            "capabilities": [
                {
                    "key": "setting",
                    "register": 100,
                    "value_kind": "u16",
                    "note": "invalid shape",
                    "group": "system",
                }
            ],
            "presets": [],
        }
        invalid_cases = (
            (
                {"bitmask": "0x0001", "write_function": 6},
                "bitmask_requires_write_multiple",
            ),
            (
                {"value_kind": "time_hhmm", "word_count": 2},
                "time_hhmm_requires_single_word",
            ),
            (
                {"value_kind": "u16", "multiplier": 10},
                "scale_requires_scaled_u16",
            ),
            (
                {"value_kind": "scaled_u16"},
                "scaled_u16_requires_scale",
            ),
            ({"write_function": 5}, "unsupported_write_function"),
            ({"value_kind": "mystery"}, "unsupported_value_kind"),
        )
        for overrides, reason in invalid_cases:
            with self.subTest(reason=reason):
                raw = json.loads(json.dumps(base))
                raw["capabilities"][0].update(overrides)
                with tempfile.TemporaryDirectory() as temp_dir:
                    profile_path = Path(temp_dir) / "bad_codec_profile.json"
                    profile_path.write_text(json.dumps(raw), encoding="utf-8")
                    with mock.patch.object(
                        profile_loader, "PROFILES_DIR", Path(temp_dir)
                    ):
                        profile_loader.load_driver_profile.cache_clear()
                        with self.assertRaisesRegex(ValueError, reason):
                            profile_loader.load_driver_profile(
                                "bad_codec_profile.json"
                            )

    def test_loads_pi30_profile_metadata(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("pi30_ascii.json")

        self.assertEqual(profile.key, "pi30_ascii")
        self.assertEqual(profile.title, "PI30 / ASCII")
        self.assertEqual(profile.driver_key, "pi30")
        self.assertEqual(profile.protocol_family, "pi30")
        self.assertEqual(profile.source_name, "pi30_ascii.json")
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(profile.source_path.endswith("profiles/pi30_ascii.json"))
        self.assertEqual(len(profile.groups), 3)
        self.assertEqual(len(profile.capabilities), 18)
        self.assertEqual(len(profile.presets), 0)
        self.assertEqual(
            profile.get_capability("output_source_priority").enum_value_map[2],
            "SBU first",
        )
        self.assertEqual(
            profile.get_capability("battery_float_voltage").native_step,
            0.1,
        )

    def test_smg_max_ac_charge_current_remains_editable_under_pv_only_policy(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smg_modbus.json")
        capability = profile.get_capability("max_ac_charge_current")
        runtime_state = capability.runtime_state(
            {
                "battery_connected": True,
                "charging_inactive": True,
                "utility_charging_allowed": False,
                "charge_source_priority": "PV Only",
            }
        )

        self.assertTrue(runtime_state.editable)
        self.assertNotIn(
            "Utility charging is currently disabled by Charge Source Priority.",
            runtime_state.reasons,
        )

    def test_smg_equalization_controls_are_not_soft_blocked_by_charge_state(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smg_modbus.json")

        equalization_mode = profile.get_capability("battery_equalization_mode")
        equalization_voltage = profile.get_capability("battery_equalization_voltage")

        runtime_values = {
            "battery_connected": True,
            "battery_equalization_enabled": False,
            "charging_active": True,
            "charging_inactive": False,
        }

        self.assertTrue(equalization_mode.runtime_state(runtime_values).editable)

        voltage_state = equalization_voltage.runtime_state(runtime_values)
        self.assertTrue(voltage_state.visible)
        self.assertTrue(voltage_state.editable)

    def test_smg_charge_current_gate_becomes_warning_while_charging(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smg_modbus.json")
        capability = profile.get_capability("max_ac_charge_current")
        runtime_state = capability.runtime_state(
            {
                "battery_connected": True,
                "charging_active": True,
                "charging_inactive": False,
            }
        )

        self.assertTrue(runtime_state.visible)
        self.assertTrue(runtime_state.editable)
        self.assertEqual(runtime_state.reasons, ())
        self.assertIn(
            "Stop active battery charging before changing this setting.",
            runtime_state.warnings,
        )

    def test_smg_safe_configuration_gate_becomes_warning_for_output_mode(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smg_modbus.json")
        runtime_state = profile.get_capability("output_mode").runtime_state(
            {
                "configuration_safe_mode": False,
            }
        )

        self.assertTrue(runtime_state.visible)
        self.assertTrue(runtime_state.editable)
        self.assertEqual(runtime_state.reasons, ())
        self.assertIn(
            "This setting can only be changed while the inverter is in Power On, Standby, or Fault mode.",
            runtime_state.warnings,
        )

    def test_smg_remote_control_gate_becomes_warning_for_remote_actions(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smg_modbus.json")
        runtime_state = profile.get_capability("remote_turn_on").runtime_state(
            {
                "remote_control_enabled": False,
            }
        )

        self.assertTrue(runtime_state.visible)
        self.assertTrue(runtime_state.editable)
        self.assertEqual(runtime_state.reasons, ())
        self.assertIn(
            "Remote control is disabled by the current Turn On Mode setting.",
            runtime_state.warnings,
        )

    def test_anenji_reset_user_parameters_gate_becomes_warning_in_off_grid_mode(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("modbus_smg/models/anenji_anj_11kw_48v_wifi_p.json")
        runtime_state = profile.get_capability("reset_user_parameters").runtime_state(
            {
                "operating_mode": "Off-Grid",
            }
        )

        self.assertTrue(runtime_state.visible)
        self.assertTrue(runtime_state.editable)
        self.assertEqual(runtime_state.reasons, ())
        self.assertEqual(
            runtime_state.warnings,
            ("This action is only valid outside Off-Grid mode.",),
        )

    def test_smg_off_grid_preset_condition_becomes_warning_not_block(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smg_modbus.json")
        preset = next(
            preset
            for preset in profile.presets
            if preset.key == "off_grid_self_consumption"
        )
        runtime_state = preset.runtime_state(
            profile,
            {
                "operating_mode": "Line",
                "battery_connected": True,
                "charging_inactive": True,
            },
        )

        self.assertTrue(runtime_state.visible)
        self.assertTrue(runtime_state.applicable)
        self.assertEqual(runtime_state.reasons, ())
        self.assertIn(
            "This recommendation is intended for Off-Grid operation.",
            runtime_state.warnings,
        )

    def test_aninerel_presets_use_model_specific_priorities_with_stable_keys(self) -> None:
        profile = profile_loader.load_driver_profile(
            "modbus_smg/models/aninerel_anl_4200t_24l_w_pro.json"
        )
        presets = {preset.key: preset for preset in profile.presets}
        self.assertEqual(
            set(presets),
            {"off_grid_self_consumption", "hybrid_pv_with_grid_backup"},
        )
        expected = {
            "off_grid_self_consumption": (
                "PV and Battery Priority (SBU)",
                [("output_source_priority", 2, "Solar-Battery-Utility (SBU)"),
                 ("charge_source_priority", 3, "Only Solar (OSO)")],
            ),
            "hybrid_pv_with_grid_backup": (
                "PV With Grid Backup (SUB)",
                [("output_source_priority", 3, "Solar-Utility-Battery (SUB)"),
                 ("charge_source_priority", 1, "Solar First (CSO)")],
            ),
        }
        for key, (title, items) in expected.items():
            with self.subTest(preset=key):
                preset = presets[key]
                self.assertEqual(preset.title, title)
                self.assertEqual(
                    [(item.capability_key, item.value,
                      profile.get_capability(item.capability_key).enum_value_map[item.value])
                     for item in preset.items],
                    items,
                )
                self.assertTrue(preset.requires_confirm)
                self.assertIn("No writes are sent when both settings already match", preset.description)

    def test_aninerel_sub_preset_does_not_treat_sol_as_already_applied(self) -> None:
        profile = profile_loader.load_driver_profile(
            "modbus_smg/models/aninerel_anl_4200t_24l_w_pro.json"
        )
        preset = next(p for p in profile.presets if p.key == "hybrid_pv_with_grid_backup")
        # Issue #63 archive: SOL + CSO matched the inherited preset, not SUB.
        values = {
            "operating_mode": "Mains",
            "output_source_priority": "Solar First (SOL)",
            "charge_source_priority": "Solar First (CSO)",
            "battery_connected": True,
            "charging_inactive": True,
        }
        self.assertFalse(preset.runtime_state(profile, values).matches_current)
        values["output_source_priority"] = "Solar-Utility-Battery (SUB)"
        self.assertTrue(preset.runtime_state(profile, values).matches_current)

    def test_aninerel_sbu_preset_preserves_capability_warnings(self) -> None:
        profile = profile_loader.load_driver_profile(
            "modbus_smg/models/aninerel_anl_4200t_24l_w_pro.json"
        )
        preset = next(p for p in profile.presets if p.key == "off_grid_self_consumption")
        values = {
            "operating_mode": "Mains",
            "output_source_priority": "Solar-Battery-Utility (SBU)",
            "charge_source_priority": "Only Solar (OSO)",
            "battery_connected": True,
            "charging_inactive": False,
        }
        state = preset.runtime_state(profile, values)
        self.assertTrue(state.matches_current)
        self.assertEqual(preset.conditions, ())
        self.assertNotIn("This recommendation is intended for Off-Grid operation.", state.warnings)
        self.assertTrue(any("Mains" in warning for warning in state.warnings))
        self.assertTrue(any("Stop active battery charging" in warning for warning in state.warnings))
        self.assertIn("not a command to disconnect the grid", preset.description)

    def test_aninerel_preset_override_does_not_change_classic_or_smg6200(self) -> None:
        for name in (
            "modbus_smg/protocols/classic_smg_rs232_v1.json",
            "modbus_smg/models/smg_6200.json",
        ):
            with self.subTest(profile=name):
                profile = profile_loader.load_driver_profile(name)
                preset = next(p for p in profile.presets if p.key == "hybrid_pv_with_grid_backup")
                self.assertEqual(preset.title, "Hybrid PV With Grid Backup")
                self.assertEqual(
                    [(item.capability_key, item.value) for item in preset.items],
                    [("output_source_priority", 1), ("charge_source_priority", 1)],
                )

    def test_verified_default_smg_equalization_controls_are_enabled_by_default(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smg_modbus.json")

        self.assertTrue(profile.get_capability("battery_equalization_mode").enabled_default)
        self.assertTrue(profile.get_capability("battery_equalization_voltage").enabled_default)
        self.assertTrue(profile.get_capability("battery_equalization_time").enabled_default)
        self.assertTrue(profile.get_capability("battery_equalization_timeout").enabled_default)
        self.assertTrue(profile.get_capability("battery_equalization_interval").enabled_default)

    def test_verified_default_smg_tested_controls_are_enabled_by_default(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smg_modbus.json")

        self.assertTrue(profile.get_capability("turn_on_mode").enabled_default)
        self.assertTrue(profile.get_capability("battery_bulk_voltage").enabled_default)
        self.assertTrue(profile.get_capability("battery_overvoltage_protection_voltage").enabled_default)
        self.assertTrue(profile.get_capability("battery_float_voltage").enabled_default)
        self.assertTrue(profile.get_capability("battery_redischarge_voltage").enabled_default)
        self.assertTrue(profile.get_capability("battery_under_voltage").enabled_default)
        self.assertTrue(profile.get_capability("battery_under_voltage_off_grid").enabled_default)

    def test_verified_default_smg_does_not_expose_anenji_clock_write_capabilities(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smg_modbus.json")

        with self.assertRaises(KeyError):
            profile.get_capability("inverter_date_write")
        with self.assertRaises(KeyError):
            profile.get_capability("inverter_time_write")

    def test_loads_pi30_default_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("pi30_ascii/models/default.json")

        self.assertEqual(profile.key, "pi30_ascii_default")
        self.assertEqual(profile.title, "PI30 / ASCII Default Profile")
        self.assertEqual(profile.driver_key, "pi30")
        self.assertEqual(profile.protocol_family, "pi30")
        self.assertEqual(profile.source_name, "pi30_ascii/models/default.json")
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(profile.source_path.endswith("profiles/pi30_ascii/models/default.json"))
        self.assertEqual(len(profile.groups), 3)
        self.assertEqual(len(profile.capabilities), 18)

    def test_loads_pi30_smartess_0925_compat_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("pi30_ascii/models/smartess_0925_compat.json")

        self.assertEqual(profile.key, "pi30_ascii_smartess_0925_compat")
        self.assertEqual(profile.title, "SmartESS 0925 Compatibility Profile")
        self.assertEqual(profile.driver_key, "pi30")
        self.assertEqual(profile.protocol_family, "pi30")
        self.assertEqual(profile.source_name, "pi30_ascii/models/smartess_0925_compat.json")
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(
            profile.source_path.endswith("profiles/pi30_ascii/models/smartess_0925_compat.json")
        )
        self.assertEqual(len(profile.groups), 3)
        self.assertEqual(len(profile.capabilities), 18)

    def test_loads_pi30_vmii_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("pi30_ascii/models/vmii_nxpw5kw.json")

        self.assertEqual(profile.key, "pi30_ascii_vmii_nxpw5kw")
        self.assertEqual(profile.title, "PI30 / ASCII VMII-NXPW5KW Profile")
        self.assertEqual(profile.driver_key, "pi30")
        self.assertEqual(profile.protocol_family, "pi30")
        self.assertEqual(profile.source_name, "pi30_ascii/models/vmii_nxpw5kw.json")
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(profile.source_path.endswith("profiles/pi30_ascii/models/vmii_nxpw5kw.json"))
        self.assertEqual(len(profile.groups), 3)
        self.assertEqual(len(profile.capabilities), 20)
        self.assertEqual(
            profile.get_capability("max_charging_current").enum_value_map[100],
            "100 A",
        )
        self.assertEqual(
            profile.get_capability("max_ac_charging_current").enum_value_map[70],
            "70 A",
        )

    def test_loads_pi30_pi41_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("pi30_ascii/models/pi41.json")

        self.assertEqual(profile.key, "pi30_ascii_pi41")
        self.assertEqual(profile.title, "PI41 / ASCII Profile")
        self.assertEqual(profile.driver_key, "pi30")
        self.assertEqual(profile.protocol_family, "pi30")
        self.assertEqual(profile.source_name, "pi30_ascii/models/pi41.json")
        self.assertTrue(profile.source_path.endswith("profiles/pi30_ascii/models/pi41.json"))
        self.assertEqual(len(profile.capabilities), 18)

    def test_loads_pi30_max_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("pi30_ascii/models/pi30_max.json")

        self.assertEqual(profile.key, "pi30_ascii_pi30_max")
        self.assertEqual(profile.title, "PI30 MAX / ASCII Profile")
        self.assertEqual(profile.source_name, "pi30_ascii/models/pi30_max.json")
        self.assertTrue(profile.source_path.endswith("profiles/pi30_ascii/models/pi30_max.json"))
        self.assertEqual(len(profile.capabilities), 20)
        total = profile.get_capability("max_charging_current")
        utility = profile.get_capability("max_ac_charging_current")
        self.assertEqual((total.command, total.command_width), ("MCHGC", 3))
        self.assertEqual((utility.command, utility.command_width), ("MUCHGC", 3))

    def test_loads_pi30_pip_gk_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("pi30_ascii/models/pi30_pip_gk.json")

        self.assertEqual(profile.key, "pi30_ascii_pi30_pip_gk")
        self.assertEqual(profile.title, "PI30 PIP-GK / ASCII Profile")
        self.assertEqual(profile.source_name, "pi30_ascii/models/pi30_pip_gk.json")
        self.assertTrue(profile.source_path.endswith("profiles/pi30_ascii/models/pi30_pip_gk.json"))
        self.assertEqual(len(profile.capabilities), 18)

    def test_loads_smartess_0925_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smartess_local/models/0925.json")

        self.assertEqual(profile.key, "smartess_0925")
        self.assertEqual(profile.title, "SmartESS 0925 Profile")
        self.assertEqual(profile.driver_key, "smartess_local")
        self.assertEqual(profile.protocol_family, "smartess_local")
        self.assertEqual(profile.source_name, "smartess_local/models/0925.json")
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(profile.source_path.endswith("profiles/smartess_local/models/0925.json"))
        self.assertEqual(len(profile.groups), 5)
        self.assertEqual(len(profile.capabilities), 30)
        self.assertEqual(len(profile.presets), 0)
        self.assertEqual(profile.get_capability("output_source_priority").enum_value_map[4], "SUF")
        self.assertEqual(profile.get_capability("input_voltage_range").enum_value_map[2], "Generator")
        self.assertEqual(profile.get_capability("battery_type").enum_value_map[6], "Li4")
        self.assertEqual(profile.get_capability("max_total_charge_current").register, 4541)
        self.assertEqual(profile.get_capability("power_saving_enabled").register, 5003)
        self.assertEqual(profile.get_capability("battery_equalization_mode").register, 5011)
        self.assertEqual(profile.get_capability("force_battery_equalization").register, 5012)
        self.assertEqual(profile.get_capability("restore_defaults").register, 5016)

    def test_loads_smartess_0921_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smartess_local/models/0921.json")

        self.assertEqual(profile.key, "smartess_0921")
        self.assertEqual(profile.title, "SmartESS 0921 Profile")
        self.assertEqual(profile.driver_key, "smartess_local")
        self.assertEqual(profile.protocol_family, "smartess_local")
        self.assertEqual(profile.source_name, "smartess_local/models/0921.json")
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(profile.source_path.endswith("profiles/smartess_local/models/0921.json"))
        self.assertEqual(len(profile.groups), 0)
        self.assertEqual(len(profile.capabilities), 0)
        self.assertEqual(len(profile.presets), 0)

    def test_loads_smartess_0912_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("smartess_local/models/0912.json")

        self.assertEqual(profile.key, "smartess_0912")
        self.assertEqual(profile.title, "SmartESS 0912 Profile")
        self.assertEqual(profile.driver_key, "smartess_local")
        self.assertEqual(profile.protocol_family, "smartess_local")
        self.assertEqual(profile.source_name, "smartess_local/models/0912.json")
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(profile.source_path.endswith("profiles/smartess_local/models/0912.json"))
        self.assertEqual(len(profile.groups), 0)
        self.assertEqual(len(profile.capabilities), 0)
        self.assertEqual(len(profile.presets), 0)

    def test_loads_anenji_profile_overlay(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile("modbus_smg/models/anenji_anj_11kw_48v_wifi_p.json")

        self.assertEqual(profile.key, "modbus_smg_anenji_anj_11kw_48v_wifi_p")
        self.assertEqual(profile.title, "Anenji ANJ-11KW-48V-WIFI-P")
        self.assertEqual(profile.driver_key, "modbus_smg")
        self.assertEqual(profile.protocol_family, "modbus_smg")
        self.assertEqual(profile.source_name, "modbus_smg/models/anenji_anj_11kw_48v_wifi_p.json")
        self.assertEqual(profile.source_scope, "builtin")
        self.assertTrue(
            profile.source_path.endswith(
                "profiles/modbus_smg/models/anenji_anj_11kw_48v_wifi_p.json"
            )
        )
        self.assertEqual(len(profile.groups), 4)
        self.assertEqual(len(profile.capabilities), 63)
        self.assertEqual(len(profile.presets), 0)

        self.assertEqual(profile.get_capability("output_mode").register, 600)
        self.assertEqual(profile.get_capability("output_mode").enum_value_map[6], "Split-Phase-P2")
        secondary_output = profile.get_capability("secondary_output_priority")
        self.assertEqual(secondary_output.register, 602)
        self.assertEqual(secondary_output.enum_value_map, {0: "OFF", 1: "SUB", 2: "SBU", 3: "SUF"})
        self.assertFalse(secondary_output.tested)
        self.assertEqual(secondary_output.provenance, "doc_backed")
        self.assertEqual(profile.get_capability("force_eq_charge").register, 656)
        self.assertEqual(profile.get_capability("input_mode").register, 677)
        self.assertEqual(profile.get_capability("input_mode").enum_value_map[2], "GNT")
        self.assertEqual(profile.get_capability("warning_mask_i").word_count, 2)
        self.assertEqual(profile.get_capability("warning_mask_i").combine, "u32_high_first")
        self.assertEqual(profile.get_capability("output_source_priority").register, 601)
        self.assertEqual(
            profile.get_capability("output_source_priority").enum_value_map[3],
            "PV-Utility-Battery (Grid-Tied PV)",
        )
        self.assertEqual(profile.get_capability("charge_source_priority").register, 632)
        self.assertEqual(
            profile.get_capability("charge_source_priority").enum_value_map[4],
            "PV Priority With Load Reserve",
        )
        self.assertEqual(profile.get_capability("op2_overload_alarm_setting").register, 608)
        self.assertEqual(profile.get_capability("secondary_charging_priority").register, 633)
        self.assertEqual(
            profile.get_capability("secondary_charging_priority").enum_value_map[4],
            "SOR",
        )
        self.assertEqual(
            profile.get_capability("constant_voltage_to_float_wait_time").register,
            639,
        )

        self.assertEqual(profile.get_capability("max_discharge_current_protection").register, 642)
        self.assertEqual(profile.get_capability("op1_offgrid_soc_protection_value").register, 649)
        self.assertEqual(profile.get_capability("battery_type").register, 630)
        self.assertEqual(profile.get_capability("battery_type").enum_value_map[8], "LiB")
        self.assertEqual(profile.get_capability("turn_on_mode").register, 693)
        self.assertEqual(profile.get_capability("remote_turn_on").register, 694)
        self.assertEqual(profile.get_capability("exit_fault_mode").register, 695)
        self.assertEqual(profile.get_capability("inverter_date_write").register, 696)
        self.assertEqual(profile.get_capability("inverter_date_write").word_count, 3)
        self.assertEqual(profile.get_capability("inverter_time_write").register, 699)
        self.assertEqual(profile.get_capability("inverter_time_write").word_count, 3)
        self.assertEqual(
            {capability.key for capability in profile.capabilities if not capability.tested},
            {
                "secondary_output_priority",
                "secondary_output_priority_start_time",
                "secondary_output_priority_end_time",
                "lithium_battery_automatic_activation_enabled",
                "lithium_battery_activation_once",
                "clear_generation_data",
                "reset_user_parameters",
                "op1_offgrid_low_voltage_protection",
                "secondary_charging_priority_start_time",
                "secondary_charging_priority_end_time",
                "op2_output_enabled",
                "op2_output_start_hour",
                "op2_output_end_hour",
            },
        )
        self.assertEqual(profile.get_capability("clear_generation_data").register, 705)
        self.assertEqual(profile.get_capability("reset_user_parameters").register, 706)
        self.assertEqual(profile.get_capability("ground_relay_enabled").register, 707)
        self.assertEqual(profile.get_capability("lithium_battery_activation_time").maximum, 300)
        self.assertEqual(profile.get_capability("battery_equalization_mode").register, 651)
        with self.assertRaises(KeyError):
            profile.get_capability("remote_switch")

    def test_anenji_8401_profile_treats_documented_non_destructive_surface_as_tested(
        self,
    ) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile(
            "modbus_smg/models/anenji_anj_11kw_48v_wifi_p_8401.json"
        )

        self.assertEqual(
            profile.key,
            "modbus_smg_anenji_anj_11kw_48v_wifi_p_8401",
        )
        self.assertEqual(len(profile.capabilities), 60)
        self.assertEqual(
            {cap.key for cap in profile.capabilities if not cap.tested},
            {"inverter_date_write", "inverter_time_write"},
        )
        self.assertTrue(profile.get_capability("op2_overload_alarm_setting").tested)
        self.assertTrue(profile.get_capability("secondary_output_priority").tested)
        self.assertTrue(profile.get_capability("lithium_battery_activation_once").tested)
        self.assertEqual(
            {
                capability.key
                for capability in profile.capabilities
                if capability.resolved_support_tier == "blocked"
            },
            {"clear_generation_data", "reset_user_parameters"},
        )

    def test_sandisolar_issue_13_profile_exposes_only_confirmed_writes_as_tested(self) -> None:
        profile_loader.load_driver_profile.cache_clear()

        profile = profile_loader.load_driver_profile(
            "modbus_smg/models/sandisolar_sd_11kp48v_wifi.json"
        )

        self.assertEqual(profile.key, "modbus_smg_sandisolar_sd_11kp48v_wifi")
        self.assertEqual(profile.title, "Sandisolar SD 11KP48V WIFI")
        self.assertEqual(profile.driver_key, "modbus_smg")
        self.assertEqual(profile.protocol_family, "modbus_smg")
        self.assertEqual(len(profile.capabilities), 63)
        self.assertEqual(profile.get_capability("output_source_priority").register, 601)
        secondary_output = profile.get_capability("secondary_output_priority")
        secondary_charging = profile.get_capability("secondary_charging_priority")
        self.assertEqual(secondary_output.register, 602)
        self.assertEqual(secondary_charging.register, 633)
        self.assertTrue(secondary_output.tested)
        self.assertTrue(secondary_charging.tested)
        self.assertEqual(secondary_output.provenance, "verified")
        self.assertEqual(secondary_charging.provenance, "verified")
        self.assertTrue(
            all(
                not capability.tested
                for capability in profile.capabilities
                if capability.key
                not in {"secondary_output_priority", "secondary_charging_priority"}
            )
        )

    def test_rejects_duplicate_capability_keys(self) -> None:
        raw = {
            "profile_key": "bad_profile",
            "title": "Bad Profile",
            "groups": [{"key": "system", "title": "System"}],
            "capabilities": [
                {
                    "key": "duplicate_capability",
                    "register": 100,
                    "value_kind": "bool",
                    "note": "first",
                    "group": "system",
                },
                {
                    "key": "duplicate_capability",
                    "register": 101,
                    "value_kind": "bool",
                    "note": "second",
                    "group": "system",
                },
            ],
            "presets": [],
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            profile_path = Path(temp_dir) / "bad_profile.json"
            profile_path.write_text(json.dumps(raw), encoding="utf-8")
            with mock.patch.object(profile_loader, "PROFILES_DIR", Path(temp_dir)):
                profile_loader.load_driver_profile.cache_clear()
                with self.assertRaisesRegex(
                    ValueError,
                    r"profile:bad_profile:duplicate_capability:duplicate_capability",
                ):
                    profile_loader.load_driver_profile("bad_profile.json")

    def test_rejects_unknown_support_tier(self) -> None:
        raw = {
            "profile_key": "bad_support_profile",
            "title": "Bad Support Profile",
            "groups": [{"key": "system", "title": "System"}],
            "capabilities": [
                {
                    "key": "invalid_support",
                    "register": 100,
                    "value_kind": "bool",
                    "note": "invalid support tier",
                    "group": "system",
                    "support_tier": "mystery",
                }
            ],
            "presets": [],
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            profile_path = Path(temp_dir) / "bad_support_profile.json"
            profile_path.write_text(json.dumps(raw), encoding="utf-8")
            with mock.patch.object(profile_loader, "PROFILES_DIR", Path(temp_dir)):
                profile_loader.load_driver_profile.cache_clear()
                with self.assertRaisesRegex(
                    ValueError,
                    r"profile:bad_support_profile:unsupported_support_tier:invalid_support:mystery",
                ):
                    profile_loader.load_driver_profile("bad_support_profile.json")

    def test_prefers_external_profile_root_when_configured(self) -> None:
        raw = {
            "profile_key": "smg_modbus",
            "title": "External SMG / Modbus",
            "driver_key": "modbus_smg",
            "protocol_family": "modbus_smg",
            "groups": [],
            "capabilities": [],
            "presets": [],
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            profile_path = Path(temp_dir) / "smg_modbus.json"
            profile_path.write_text(json.dumps(raw), encoding="utf-8")
            profile_loader.set_external_profile_roots((Path(temp_dir),))

            profile = profile_loader.load_driver_profile("smg_modbus.json")

        self.assertEqual(profile.title, "External SMG / Modbus")
        self.assertEqual(profile.source_scope, "external")
        self.assertEqual(profile.source_path, str(profile_path.resolve()))

    def test_external_profile_relative_extends_falls_back_to_builtin_parent(self) -> None:
        builtin_parent = {
            "profile_key": "pi30_ascii",
            "title": "Builtin PI30 / ASCII",
            "driver_key": "pi30",
            "protocol_family": "pi30",
            "groups": [{"key": "system", "title": "System"}],
            "capabilities": [
                {
                    "key": "output_source_priority",
                    "register": 1,
                    "value_kind": "enum",
                    "note": "builtin",
                    "group": "system",
                    "enum_map": {"1": "Utility first"},
                }
            ],
            "presets": [],
        }
        external_child = {
            "extends": "../../pi30_ascii.json",
            "profile_key": "pi30_ascii_smartess_0925_compat",
            "title": "External SmartESS 0925 Compat",
        }

        with tempfile.TemporaryDirectory() as builtin_dir, tempfile.TemporaryDirectory() as external_dir:
            builtin_root = Path(builtin_dir)
            external_root = Path(external_dir)
            (builtin_root / "pi30_ascii.json").write_text(json.dumps(builtin_parent), encoding="utf-8")
            child_path = external_root / "pi30_ascii" / "models" / "smartess_0925_compat.json"
            child_path.parent.mkdir(parents=True, exist_ok=True)
            child_path.write_text(json.dumps(external_child), encoding="utf-8")

            with mock.patch.object(profile_loader, "PROFILES_DIR", builtin_root):
                profile_loader.set_external_profile_roots((external_root,))
                profile_loader.load_driver_profile.cache_clear()

                profile = profile_loader.load_driver_profile(
                    "pi30_ascii/models/smartess_0925_compat.json"
                )

        self.assertEqual(profile.title, "External SmartESS 0925 Compat")
        self.assertEqual(profile.source_scope, "external")
        self.assertEqual(profile.source_path, str(child_path.resolve()))
        self.assertEqual(profile.driver_key, "pi30")
        self.assertEqual(profile.get_capability("output_source_priority").register, 1)

    def test_capability_templates_materialize_variant_capabilities(self) -> None:
        raw = {
            "profile_key": "templated_profile",
            "title": "Templated Profile",
            "driver_key": "modbus_smg",
            "protocol_family": "modbus_smg",
            "groups": [{"key": "system", "title": "System"}],
            "capability_templates": {
                "turn_on_mode": {
                    "value_kind": "enum",
                    "title": "Turn On Mode",
                    "group": "system",
                    "order": 100,
                    "requires_confirm": True,
                    "choices": [
                        {"value": 0, "label": "Local and Remote"},
                        {"value": 1, "label": "Local Only"},
                    ],
                }
            },
            "capabilities": [
                {
                    "key": "turn_on_mode",
                    "template": "turn_on_mode",
                    "register": 693,
                    "note": "Variant-specific register placement.",
                }
            ],
            "presets": [],
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            profile_path = Path(temp_dir) / "templated_profile.json"
            profile_path.write_text(json.dumps(raw), encoding="utf-8")
            with mock.patch.object(profile_loader, "PROFILES_DIR", Path(temp_dir)):
                profile_loader.load_driver_profile.cache_clear()
                profile = profile_loader.load_driver_profile("templated_profile.json")

        capability = profile.get_capability("turn_on_mode")

        self.assertEqual(capability.register, 693)
        self.assertEqual(capability.display_name, "Turn On Mode")
        self.assertTrue(capability.requires_confirm)
        self.assertEqual(capability.enum_value_map[0], "Local and Remote")
        self.assertEqual(capability.note, "Variant-specific register placement.")

    def test_capability_defaults_apply_to_template_and_non_template_capabilities(self) -> None:
        raw = {
            "profile_key": "defaulted_profile",
            "title": "Defaulted Profile",
            "driver_key": "modbus_smg",
            "protocol_family": "modbus_smg",
            "groups": [{"key": "system", "title": "System"}],
            "capability_defaults": {"tested": True},
            "capability_templates": {
                "templated_switch": {
                    "value_kind": "bool",
                    "title": "Templated Switch",
                    "group": "system",
                    "choices": [
                        {"value": 0, "label": "Off"},
                        {"value": 1, "label": "On"},
                    ],
                }
            },
            "capabilities": [
                {
                    "key": "templated_switch",
                    "template": "templated_switch",
                    "register": 10,
                },
                {
                    "key": "direct_action",
                    "register": 11,
                    "value_kind": "action",
                    "action_value": 1,
                    "title": "Direct Action",
                    "group": "system",
                },
            ],
            "presets": [],
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            profile_path = Path(temp_dir) / "defaulted_profile.json"
            profile_path.write_text(json.dumps(raw), encoding="utf-8")
            with mock.patch.object(profile_loader, "PROFILES_DIR", Path(temp_dir)):
                profile_loader.load_driver_profile.cache_clear()
                profile = profile_loader.load_driver_profile("defaulted_profile.json")

        self.assertTrue(profile.get_capability("templated_switch").tested)
        self.assertTrue(profile.get_capability("direct_action").tested)

    def test_capability_provenance_defaults_follow_tested_flag(self) -> None:
        raw = {
            "profile_key": "provenance_defaults_profile",
            "title": "Provenance Defaults Profile",
            "groups": [{"key": "system", "title": "System"}],
            "capabilities": [
                {
                    "key": "tested_capability",
                    "register": 100,
                    "value_kind": "bool",
                    "note": "tested",
                    "group": "system",
                    "tested": True,
                },
                {
                    "key": "untested_capability",
                    "register": 101,
                    "value_kind": "bool",
                    "note": "untested",
                    "group": "system",
                },
            ],
            "presets": [],
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            profile_path = Path(temp_dir) / "provenance_defaults_profile.json"
            profile_path.write_text(json.dumps(raw), encoding="utf-8")
            with mock.patch.object(profile_loader, "PROFILES_DIR", Path(temp_dir)):
                profile_loader.load_driver_profile.cache_clear()
                profile = profile_loader.load_driver_profile("provenance_defaults_profile.json")

        self.assertEqual(profile.get_capability("tested_capability").provenance, "verified")
        self.assertEqual(profile.get_capability("untested_capability").provenance, "inferred")

    def test_capability_provenance_parses_explicit_values(self) -> None:
        raw = {
            "profile_key": "provenance_values_profile",
            "title": "Provenance Values Profile",
            "groups": [{"key": "system", "title": "System"}],
            "capabilities": [
                {
                    "key": "verified_capability",
                    "register": 100,
                    "value_kind": "bool",
                    "note": "verified",
                    "group": "system",
                    "provenance": "verified",
                },
                {
                    "key": "doc_backed_capability",
                    "register": 101,
                    "value_kind": "bool",
                    "note": "doc",
                    "group": "system",
                    "provenance": "doc_backed",
                },
                {
                    "key": "inferred_capability",
                    "register": 102,
                    "value_kind": "bool",
                    "note": "inferred",
                    "group": "system",
                    "provenance": "inferred",
                },
                {
                    "key": "cloud_hint_capability",
                    "register": 103,
                    "value_kind": "bool",
                    "note": "hint",
                    "group": "system",
                    "provenance": "cloud_hint",
                },
            ],
            "presets": [],
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            profile_path = Path(temp_dir) / "provenance_values_profile.json"
            profile_path.write_text(json.dumps(raw), encoding="utf-8")
            with mock.patch.object(profile_loader, "PROFILES_DIR", Path(temp_dir)):
                profile_loader.load_driver_profile.cache_clear()
                profile = profile_loader.load_driver_profile("provenance_values_profile.json")

        self.assertEqual(profile.get_capability("verified_capability").provenance, "verified")
        self.assertEqual(profile.get_capability("doc_backed_capability").provenance, "doc_backed")
        self.assertEqual(profile.get_capability("inferred_capability").provenance, "inferred")
        self.assertEqual(profile.get_capability("cloud_hint_capability").provenance, "cloud_hint")
        self.assertFalse(
            profile.get_capability("cloud_hint_capability").allows_runtime_write_without_local_proof
        )

    def test_rejects_invalid_capability_provenance(self) -> None:
        raw = {
            "profile_key": "bad_provenance_profile",
            "title": "Bad Provenance Profile",
            "groups": [{"key": "system", "title": "System"}],
            "capabilities": [
                {
                    "key": "invalid_provenance",
                    "register": 100,
                    "value_kind": "bool",
                    "note": "invalid",
                    "group": "system",
                    "provenance": "runtime_guess",
                }
            ],
            "presets": [],
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            profile_path = Path(temp_dir) / "bad_provenance_profile.json"
            profile_path.write_text(json.dumps(raw), encoding="utf-8")
            with mock.patch.object(profile_loader, "PROFILES_DIR", Path(temp_dir)):
                profile_loader.load_driver_profile.cache_clear()
                with self.assertRaisesRegex(
                    ValueError,
                    r"invalid_capability_provenance:runtime_guess",
                ):
                    profile_loader.load_driver_profile("bad_provenance_profile.json")

    def test_capability_removal_is_exact_and_a_child_can_reintroduce_it(self) -> None:
        base = {
            "capabilities": [
                {"key": "keep", "register": 100},
                {"key": "version_specific", "register": 101},
            ]
        }

        narrowed = profile_loader._merge_raw_profile(
            base,
            {"capability_removals": ["version_specific"]},
        )
        self.assertEqual(
            [item["key"] for item in narrowed["capabilities"]],
            ["keep"],
        )
        self.assertNotIn("capability_removals", narrowed)

        exact_model = profile_loader._merge_raw_profile(
            narrowed,
            {
                "capabilities": [
                    {"key": "version_specific", "register": 201},
                ]
            },
        )
        self.assertEqual(
            [item["key"] for item in exact_model["capabilities"]],
            ["keep", "version_specific"],
        )
        self.assertEqual(exact_model["capabilities"][1]["register"], 201)

    def test_capability_removals_reject_malformed_duplicate_and_unknown_keys(self) -> None:
        base = {"capabilities": [{"key": "known", "register": 100}]}
        invalid_cases = (
            ({"capability_removals": "known"}, "invalid_capability_removals"),
            (
                {"capability_removals": [" known"]},
                "invalid_capability_removal",
            ),
            (
                {"capability_removals": ["known", "known"]},
                "duplicate_capability_removal:known",
            ),
            (
                {"capability_removals": ["missing"]},
                "unknown_capability_removal:missing",
            ),
        )
        for overlay, reason in invalid_cases:
            with self.subTest(reason=reason):
                with self.assertRaisesRegex(ValueError, reason):
                    profile_loader._merge_raw_profile(base, overlay)

    def test_preset_removal_is_explicit_and_can_be_reintroduced(self) -> None:
        base = {"presets": [{"key": "keep"}, {"key": "remove"}]}
        inherited = profile_loader._merge_raw_profile(base, {"presets": []})
        self.assertEqual(inherited["presets"], base["presets"])
        narrowed = profile_loader._merge_raw_profile(
            base, {"preset_removals": ["remove"]},
        )
        self.assertEqual(narrowed["presets"], [{"key": "keep"}])
        self.assertNotIn("preset_removals", narrowed)
        child = profile_loader._merge_raw_profile(
            narrowed, {"presets": [{"key": "remove", "title": "Model preset"}]},
        )
        self.assertEqual(len(child["presets"]), 2)
        self.assertEqual(child["presets"][1]["title"], "Model preset")
        self.assertEqual(len(base["presets"]), 2)

    def test_preset_removals_reject_invalid_duplicate_and_unknown_keys(self) -> None:
        base = {"presets": [{"key": "known"}]}
        for raw, reason in (
            ("known", "invalid_preset_removals"),
            ([" known"], "invalid_preset_removal"),
            ([1], "invalid_preset_removal"),
            (["known", "known"], "duplicate_preset_removal:known"),
            (["missing"], "unknown_preset_removal:missing"),
        ):
            with self.subTest(raw=raw), self.assertRaisesRegex(ValueError, reason):
                profile_loader._merge_raw_profile(base, {"preset_removals": raw})


if __name__ == "__main__":
    unittest.main()
