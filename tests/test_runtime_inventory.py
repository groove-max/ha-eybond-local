from __future__ import annotations

from pathlib import Path
import sys
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from custom_components.eybond_local.support.runtime_inventory import (  # noqa: E402
    build_runtime_profile_inventory,
    runtime_profile_names,
)


class RuntimeInventoryTests(unittest.TestCase):
    def test_profile_names_are_derived_from_compiled_runtime_surfaces(self) -> None:
        names = runtime_profile_names()

        self.assertEqual(len(names), 37)
        self.assertIn("modbus_catalog/gootu_b5c3.json", names)
        self.assertIn("modbus_catalog/fgi_5ku.json", names)
        self.assertIn("srne_modbus/smx_ii.json", names)
        self.assertIn("pi30_ascii/models/vmii_6200_31_07.json", names)
        self.assertIn("must_pv_ph18/base.json", names)
        self.assertIn("must_pv_ph18/pv3300.json", names)
        self.assertIn("modbus_catalog/hopewind_0237.json", names)
        self.assertIn("eybond_g_ascii/models/gootu_gt_h2436m14p5.json", names)
        self.assertIn("eybond_g_ascii/models/lvyuan_ty_sic_3_6kbe_w1.json", names)
        self.assertIn("modbus_smg/default.json", names)
        self.assertIn("modbus_smg/models/smg_6200.json", names)
        self.assertIn("modbus_smg/models/anenji_anj_6200_48pl.json", names)
        self.assertIn("modbus_smg/models/anenji_4200_protocol_1.json", names)
        self.assertIn("modbus_smg/models/anenji_anj_4200w_24v_w.json", names)
        self.assertIn("modbus_smg/models/anenji_anj_5kw_48v_wifi.json", names)
        self.assertIn("modbus_smg/models/anenji_anj_11kw_48v_wifi_p.json", names)
        self.assertIn(
            "modbus_smg/models/anenji_anj_11kw_48v_wifi_p_8401.json",
            names,
        )
        self.assertIn("modbus_smg/models/anenji_hhs_11kw_wifi_no_parallel.json", names)
        self.assertIn("modbus_smg/models/sandisolar_sd_11kp48v_wifi.json", names)
        self.assertIn("modbus_smg/models/anenji_op2_6200.json", names)
        for protocol_number in (1, 2, 3, 4, 5, 6, 11):
            self.assertIn(
                f"modbus_smg/protocols/communication_protocol_{protocol_number}.json",
                names,
            )
        self.assertIn("modbus_catalog/deye_3ph_high_80kw.json", names)
        self.assertIn("pi30_ascii/models/smartess_0925_compat.json", names)
        self.assertNotIn("modbus_smg/family_fallback.json", names)

    def test_build_runtime_profile_inventory(self) -> None:
        inventory = build_runtime_profile_inventory()
        summary = inventory["summary"]

        self.assertEqual(summary["profiles"], len(inventory["profiles"]))
        self.assertEqual(summary["profiles"], 37)
        self.assertEqual(summary["capabilities"], 1402)
        # The separate PV3300 surface adds 27 controls: four owner-confirmed,
        # 23 untested. The common MUST surface remains wholly untested.
        # W-Pro adds six numeric controls and OP2 permission, all conditional.
        # The two inherited 0x8401 clock writes have no hardware evidence.
        # The firmware-scoped PI30 surface inherits 20 existing MAX controls;
        # only its charger-priority enum differs, not validation of other maps.
        # Issue #88 adds nine model-scoped controls, retaining untested status.
        # The exact EASUN SMX-II restoration adds 35 legacy controls:
        # two previously tested and 33 conditional/untested. DF00 is deferred.
        # The 5KU write replay independently pins the tested subset.
        # Issue #112 adds 40 conditional controls and one blocked topology selector.
        self.assertEqual(summary["validation_state_counts"], {"tested": 501, "untested": 901})
        self.assertEqual(
            summary["support_tier_counts"],
            {"blocked": 32, "conditional": 901, "standard": 469},
        )

        profile_by_key = {item["profile_key"]: item for item in inventory["profiles"]}
        gootu = profile_by_key["modbus_catalog/gootu_b5c3.json"]
        self.assertEqual(gootu["validation_state_counts"], {"untested": 7})
        self.assertEqual(gootu["support_tier_counts"], {"conditional": 7})
        self.assertEqual(
            profile_by_key["modbus_catalog/fgi_5ku.json"]["validation_state_counts"],
            {"tested": 43, "untested": 31},
        )
        self.assertEqual(
            profile_by_key["srne_modbus/smx_ii.json"]["validation_state_counts"],
            {"tested": 2, "untested": 33},
        )
        self.assertEqual(
            profile_by_key["must_pv_ph18/base.json"]["validation_state_counts"],
            {"untested": 27},
        )
        self.assertEqual(
            profile_by_key["must_pv_ph18/pv3300.json"]["validation_state_counts"],
            {"tested": 4, "untested": 23},
        )
        self.assertEqual(profile_by_key["modbus_catalog/hopewind_0237.json"]["validation_state_counts"], {"untested": 3})
        self.assertIn("eybond_g_ascii_gootu_gt_h2436m14p5", profile_by_key)
        self.assertIn("eybond_g_ascii_lvyuan_ty_sic_3_6kbe_w1", profile_by_key)
        self.assertIn("smg_modbus", profile_by_key)
        self.assertIn("modbus_smg_6200", profile_by_key)
        self.assertIn("modbus_smg_anenji_4200_protocol_1", profile_by_key)
        self.assertEqual(
            profile_by_key["modbus_smg_anenji_anj_4200w_24v_w"]["validation_state_counts"],
            {"untested": 41},
        )
        self.assertIn("modbus_smg_anenji_anj_5kw_48v_wifi", profile_by_key)
        self.assertIn("modbus_smg_anenji_anj_11kw_48v_wifi_p", profile_by_key)
        self.assertIn("modbus_smg_anenji_anj_11kw_48v_wifi_p_8401", profile_by_key)
        self.assertIn("modbus_smg_anenji_hhs_11kw_wifi_no_parallel", profile_by_key)
        self.assertIn("modbus_smg_sandisolar_sd_11kp48v_wifi", profile_by_key)
        self.assertIn("modbus_smg_anenji_op2_6200", profile_by_key)
        self.assertIn("pi30_ascii_smartess_0925_compat", profile_by_key)
        self.assertIn("modbus_catalog/deye_3ph_high_80kw.json", profile_by_key)
        self.assertEqual(
            profile_by_key["modbus_catalog/deye_3ph_high_80kw.json"]["capabilities"],
            118,
        )
        self.assertEqual(
            profile_by_key["modbus_catalog/deye_3ph_high_80kw.json"][
                "validation_state_counts"
            ],
            {"untested": 118},
        )
        self.assertEqual(profile_by_key["smg_modbus"]["capabilities"], 33)
        self.assertEqual(profile_by_key["modbus_smg_6200"]["capabilities"], 38)
        self.assertEqual(
            profile_by_key["modbus_smg_anenji_anj_6200_48pl"]["validation_state_counts"],
            {"tested": 30, "untested": 8},
        )
        self.assertEqual(
            profile_by_key["modbus_smg_anenji_4200_protocol_1"]["capabilities"],
            39,
        )
        self.assertEqual(
            profile_by_key["modbus_smg_anenji_anj_5kw_48v_wifi"]["capabilities"],
            40,
        )
        self.assertEqual(
            profile_by_key["modbus_smg_anenji_anj_11kw_48v_wifi_p"]["capabilities"],
            63,
        )
        self.assertEqual(
            profile_by_key["modbus_smg_anenji_anj_11kw_48v_wifi_p_8401"][
                "validation_state_counts"
            ],
            {"tested": 58, "untested": 2},
        )
        self.assertEqual(
            profile_by_key["modbus_smg_anenji_hhs_11kw_wifi_no_parallel"]["capabilities"],
            53,
        )
        self.assertEqual(
            profile_by_key["modbus_smg_sandisolar_sd_11kp48v_wifi"]["capabilities"],
            63,
        )
        self.assertEqual(
            profile_by_key["modbus_smg_sandisolar_sd_11kp48v_wifi"][
                "validation_state_counts"
            ],
            {"tested": 2, "untested": 61},
        )
        self.assertEqual(profile_by_key["modbus_smg_anenji_op2_6200"]["capabilities"], 37)
        self.assertEqual(
            profile_by_key["eybond_g_ascii_gootu_gt_h2436m14p5"]["capabilities"],
            23,
        )
        self.assertEqual(
            profile_by_key["eybond_g_ascii_lvyuan_ty_sic_3_6kbe_w1"]["capabilities"],
            34,
        )
        self.assertEqual(profile_by_key["smg_modbus"]["driver_key"], "modbus_smg")
        self.assertEqual(
            profile_by_key["eybond_g_ascii_gootu_gt_h2436m14p5"]["driver_key"],
            "eybond_g_ascii",
        )
        self.assertEqual(
            profile_by_key["eybond_g_ascii_lvyuan_ty_sic_3_6kbe_w1"]["driver_key"],
            "eybond_g_ascii",
        )
        self.assertEqual(profile_by_key["smg_modbus"]["protocol_family"], "modbus_smg")

    def test_build_runtime_profile_inventory_accepts_explicit_names(self) -> None:
        inventory = build_runtime_profile_inventory(("modbus_smg/default.json",))

        self.assertEqual(inventory["summary"]["profiles"], 1)
        self.assertEqual(inventory["summary"]["capabilities"], 33)
        self.assertEqual(inventory["profiles"][0]["profile_key"], "smg_modbus")


if __name__ == "__main__":
    unittest.main()
