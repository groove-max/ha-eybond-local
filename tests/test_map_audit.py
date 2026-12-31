"""Synthetic XML and archives only: no credentials or device/cloud I/O."""
from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest
from zipfile import ZipFile

from tools.map_audit import audit, capture
from tools.map_agreement import parse

BASE = "must_pv_ph18/base.json"
DUAL = "must_pv_ph18/pv3900.json"

# Artificial three-word segment, deliberately NOT a redistributable cloud map.
SAMPLE = """
<device protype="mixed"><mixed>
  <segment rstart="25214" rend="25216" rfunc="0x03">
    <field offset="2" struct="sreg" optional="grid_active_sell_power"
           multiply="0.001" unit="W" standunit="kW"/>
    <field offset="2" struct="sreg" optional="ac_load"/>
    <field offset="2" struct="sreg" optional="load" unit="%"/>
  </segment>
  <segment rstart="16205" rend="16208" rfunc="0x03">
    <field offset="2" struct="sreg" optional="second_v" multiply="0.1" unit="V"/>
    <field offset="2" struct="ureg" optional="battery"/>
    <field offset="2" struct="sreg" optional="charger" multiply="0.1" unit="A"/>
    <field offset="2" struct="sreg" optional="watts" multiply="0.001" unit="W" standunit="kW"/>
    <field offset="0" struct="outputpower_1916" optional="sum"/>
  </segment>
</mixed><writeonly>
  <segment wstart="20105" wend="20105" wfunc="0x10">
    <field offset="2" struct="ureg" optional="not_in_ha"/>
  </segment>
</writeonly></device>"""


class MapAuditTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.xml = self.folder / "1916.vendor.xml"
        self.xml.write_text(SAMPLE, encoding="utf-8")
        self.zip = self.folder / "private.zip"

    def archive(self, ranges, *, duplicate=False):
        raw = {"capture_kind": "must_pv_ph18_modbus_register_dump", "driver_key": "must_pv_ph18",
               "serial_number": "private-marker", "devcode": 1, "captured_ranges": [
                   {"start": start, "count": len(words), "words": words} for start, words in ranges]}
        with ZipFile(self.zip, "w") as z:
            z.writestr("prefix/raw_capture.json", json.dumps(raw))
            if duplicate:
                z.writestr("other/raw_capture.json", json.dumps(raw))
            z.writestr("prefix/evidence/cloud_evidence.json", json.dumps({
                "device_identity": {"devcode": 6422, "sn": "private-marker"}}))
            z.writestr("prefix/support_bundle.json", "private-marker")

    def test_signed_direction_scale_virtual_writes_and_uncovered_addresses(self):
        result = audit(self.xml, schema_name=BASE)["comparison"]
        by_key = {row["xml"]: row for row in result["fields"]}
        self.assertIn("review_direction", by_key["grid_active_sell_power"]["flags"])
        self.assertIn("scale:xml=1,ha=0.01", by_key["load"]["flags"])
        self.assertEqual(by_key["watts"]["flags"], ["no_read_spec"])
        self.assertEqual(by_key["not_in_ha"]["flags"], ["no_control"])
        self.assertIn("model_prefix", result["ha_outside_xml"])
        self.assertEqual(result["computed"], ["sum"])
        self.assertNotIn("sum", by_key)
        current = audit(self.xml, schema_name=DUAL)["comparison"]
        fields = {r["xml"]: r for r in current["fields"]}
        self.assertEqual(fields["charger"]["ha"], "pv2_input_current")
        self.assertEqual(fields["watts"]["flags"], [])
        self.assertEqual(fields["battery"]["register"], 16206)
        self.assertEqual(fields["battery"]["flags"], ["no_read_spec"])

    def test_distinguish_holding_and_input_and_do_not_shift_after_bad_width(self):
        self.xml.write_text(SAMPLE.replace('rfunc="0x03"', 'rfunc="0x04"').replace('rend="25216"', 'rend="25217"'))
        detail = audit(self.xml, schema_name=DUAL)["comparison"]
        self.assertEqual(detail["skipped_segments"], ["mixed:0"])
        voltage = next(r for r in detail["fields"] if r["xml"] == "second_v")
        self.assertEqual(voltage["flags"], ["no_read_spec"])

    def test_driver_counters_and_write_policy_are_not_generic_words(self):
        self.xml.write_text("""<device protype="mixed"><mixed>
          <segment rstart="25249" rend="25250" rfunc="3">
            <field offset="4" struct="energy_mustsolar" optional="import"/>
          </segment>
          <segment rstart="20125" rend="20125" rfunc="3" wfunc="16">
            <field offset="2" struct="ureg" rw="true" optional="limit" unit="A"/>
          </segment>
        </mixed></device>""")
        result = audit(self.xml, schema_name="must_pv_ph18/pv18.json")
        self.assertEqual(result["candidates"][0]["schema_words"], 3)
        detail = result["comparison"]
        counters, _, write = detail["fields"]
        self.assertEqual(counters["ha"], "grid_import_energy_total")
        self.assertEqual(counters["flags"], ["driver_pair"])
        self.assertIn("write_function", write["flags"])
        self.assertNotIn("grid_max_charge_current", detail["controls_outside_xml"])
        self.assertIn("battery_type", detail["controls_outside_xml"])

    def test_pv1800_eco_direction_and_independent_charge_counters(self):
        self.archive([(20000, [0x5056, 1800, 0, 0, 10101, 23516]), (25203, [2000]),
                      (15215, [12]), (25273, [(-62) & 65535, (-4) & 65535]),
                      (25245, [0, 0, 0, 1246] + [0] * 11 + [2258])])
        result = audit(self.xml, archive=self.zip)["replay"]["numeric_values"]
        self.assertEqual((result["battery_power"], result["battery_current"]), (62, 4))
        self.assertEqual(result["battery_charge_energy_total"], 0)
        self.assertEqual(result["battery_discharge_energy_total"], 124.6)
        self.assertEqual(result["grid_charge_energy_total"], 225.8)

    def test_supplemental_archive_is_separate_from_bms_and_core(self):
        raw = {"capture_kind": "must_pv_ph18_modbus_register_dump", "driver_key": "must_pv_ph18",
               "captured_ranges": [{"start": 20000, "count": 2, "words": [0x5056, 3900]},
                                   {"start": 15207, "count": 3, "words": [355, 1950, 22]}],
               "pv2_read_diagnostics": {"captured_ranges": [
                   {"start": 16205, "count": 4, "words": [3681, 530, 357, 1890]}]}}
        with ZipFile(self.zip, "w") as z:
            z.writestr("raw_capture.json", json.dumps(raw))
        result = audit(self.xml, archive=self.zip)
        self.assertEqual(result["replay"]["numeric_values"]["pv_power"], 3840)
        self.assertIsNone(result["cloud_hint"])

    def test_replay_no_serial_leak_keep_ties_and_cloud_separate(self):
        self.archive([(20000, [0x5056, 3900]), (15207, [355, 1950, 34]),
                      (16205, [3681, 530, 357, 1890]), (25203, [12000])])
        (self.folder / "09C4.vendor.xml").write_text(SAMPLE)
        (self.folder / "099E.vendor.xml").write_text('<device protype="urtu"/>')
        result = audit(self.folder, archive=self.zip)
        self.assertEqual(result["cloud_hint"], "1916")
        self.assertEqual(result["replay"]["schema"], DUAL)
        self.assertEqual(result["replay"]["numeric_values"]["pv_power"], 3840)
        self.assertEqual(result["replay"]["identity"]["rated_w"], 12000)
        self.assertNotIn("private", json.dumps(result))
        self.assertEqual(result["skipped_files"], 1)
        self.assertEqual([c["captured_words"] for c in result["candidates"]], [4, 4])
        self.assertIsNone(result["comparison"])
        comparison = audit(self.folder, archive=self.zip, code="1916")["comparison"]
        self.assertEqual([r["register"] for r in comparison["fields"] if r.get("captured")],
                         [16205, 16206, 16207, 16208])

    def test_reject_invalid_and_overlapping_words_passive_or_ambiguous_capture(self):
        self.archive([(20001, [1800])])
        with self.assertRaises(ValueError):
            audit(self.xml, archive=self.zip)
        for ranges in ([(0, [False])], [(0, [-1])], [(0, [65536])], [(0, [1]), (0, [1])], []):
            self.archive(ranges)
            with self.assertRaises(ValueError):
                capture(self.zip)
        self.archive([(0, [0])], duplicate=True)
        with self.assertRaises(ValueError):
            capture(self.zip)
        with ZipFile(self.zip, "w") as z:
            z.writestr("raw_capture.json", '{"capture_kind":"not_requested"}')
        with self.assertRaises(ValueError):
            capture(self.zip)

    def test_no_dtd_or_arbitrary_schema_path(self):
        self.xml.write_text('<!DOCTYPE device><device protype="mixed"/>')
        with self.assertRaises(ValueError):
            parse(self.xml)
        with self.assertRaises(ValueError):
            audit(self.xml, schema_name="../local.json")

    def test_packed_fields_advance_bytes_without_inventing_registers(self):
        small = '<field offset="0" struct="bit(1,7)"/><field offset="0" struct="bit(7,0)"/>'
        self.xml.write_text(SAMPLE.replace('<field offset="2" struct="ureg" optional="battery"/>', small * 2))
        agreement = parse(self.xml)
        self.assertEqual(agreement.skipped, [])
        self.assertEqual([a for _, a, _, _ in agreement.reads][-2:], [16207, 16208])
        self.xml.write_text(self.xml.read_text().replace("bit(7,0)", "bit(7,1)"))
        self.assertEqual(parse(self.xml).skipped, ["mixed:1"])
