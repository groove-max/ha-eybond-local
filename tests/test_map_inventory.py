"""Offline catalog regressions. Only synthetic XML and in-memory instruments."""

import asyncio
from contextlib import redirect_stdout
from hashlib import sha256
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from custom_components.eybond_local.drivers.smg import SmgModbusDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransportError
from tools.map_agreement import parse
from tools.map_audit import audit, main
from tools.map_batch import batch, markdown as replay_markdown
from tools.map_capture import _Replay, _SmartEssReplay, capture, decode, replay
from tools.map_compare import resolve
from tools.map_inventory import inventory, load_maps, markdown


RW = """<device protype="rw">
 <cfg><segment rfunc="2" rstart="0" rend="0"><field offset="2" struct="ureg"/></segment></cfg>
 <dat><segment rfunc="4" rstart="12288" rend="12288" wstart="37" wend="37" wfunc="6" wmfunc="null">
  <field offset="2" struct="ureg" optional="voltage" multiply="0.1" unit="V" rw="true"/>
 </segment></dat>
</device>"""
OPAQUE = """<device protype="urtu"><urtu dev="example">
 <segment><field offset="0" struct="ascii_16" optional="battery"/></segment>
 <segment rfunc="3" rstart="111" rend="111"><field offset="2" struct="sreg"/></segment>
</urtu><writeonly><segment><field offset="1" struct="enum_char"/></segment></writeonly></device>"""


class InventoryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)

    def put(self, name, text):
        path = self.folder / name
        path.write_text(text, encoding="utf-8")
        return path

    def test_split_layout_fc04_and_non_register_configuration(self):
        xml = self.put("094B.vendor.xml", RW)
        a = parse(xml)
        self.assertEqual(a.windows, {(4, 12288, 1)})
        self.assertEqual(a.writes[0][:3], (6, 37, 1))
        self.assertEqual(a.segments[0]["status"], "unsupported_function")
        report = audit(xml, schema_name="xindun_094b/base.json")
        self.assertEqual(report["candidates"][0]["schema_words"], 1)
        self.assertEqual(report["comparison"]["fields"][0]["ha"], "grid_voltage")

    def test_urtu_fields_and_typed_width_are_not_addresses_or_virtual_fields(self):
        path = self.put("099E.vendor.xml", OPAQUE)
        a = parse(path)
        self.assertFalse(a.windows or a.reads or a.writes or a.computed)
        self.assertEqual([s["status"] for s in a.segments], ["opaque", "width_only", "declared_only"])
        self.assertEqual(a.segments[0]["fields"][0]["name"], "battery")
        self.assertEqual(a.segments[0]["fields"][0]["declared_offset"], "0")
        self.assertNotIn("bit_offset", a.segments[0]["fields"][0])
        report = audit(path, schema_name="xindun_094b/base.json")
        self.assertEqual(report["comparison"]["reason"], "no_comparable_windows")
        self.assertFalse(report["candidates"])

    def test_unaddressed_payloads_require_correct_code_decoder_index_and_size(self):
        for code, decoder, size in (("099E", "DevUrtu099E_06", 66), ("09C1", "DevUrtu09C1_01", 4)):
            xml = (f'<device protype="urtu"><urtu dev="com.eybond.dev.urtu.{decoder}">'
                   '<segment><field struct="uchar" offset="1"/>'
                   f'<field struct="string({size-1})" offset="{size-1}"/></segment></urtu></device>')
            a = parse(self.put(code + ".vendor.xml", xml))
            self.assertEqual(a.segments[0]["status"], "byte_layout")
            self.assertEqual(a.segments[0]["fields"][1]["bit_offset"], 8)
            self.assertFalse(a.reads or a.writes or a.windows)
            for wrong in (xml.replace(decoder, "Other"), xml.replace("<segment>", "<segment/><segment/>" * 3 + "<segment>")):
                self.assertEqual(parse(self.put(code + ".xml", wrong)).segments[-1]["status"], "declared_only")
            self.assertEqual(parse(self.put("FFFF.xml", xml)).segments[0]["status"], "declared_only")
            short = xml.replace('offset="1"', 'offset="2"')
            self.assertEqual(parse(self.put(code + ".xml", short)).skipped, ["urtu:0"])
        report = inventory(self.folder)
        self.assertEqual(report["no_comparable_windows"], ["099E", "09C1"])
        self.assertIn("0 = 66", markdown(report))
        self.assertFalse(report["no_schema_overlap"])

    def test_urtu_byte_layout_requires_exact_decoder_window_and_partition(self):
        bits = "".join(f'<field offset="0" struct="bit(1,{n})"/>' for n in range(8))
        xml = ('<device protype="urtu"><urtu dev="com.eybond.dev.urtu.DevUrtu09A1Modbus_01">'
               '<segment/><segment rfunc="3" rstart="15" rend="17">' + bits * 3 + '</segment></urtu></device>')
        a = parse(self.put("09A1.xml", xml))
        self.assertEqual(a.segments[1]["payload_bytes"], 3)
        self.assertFalse(a.windows)
        for s in (xml.replace("01", "02"), xml.replace(bits, "", 1), xml.replace("15", "16")):
            self.assertEqual(parse(self.put("09A1.xml", s)).skipped, ["urtu:1"])

    def test_complete_width_only_and_invalid_unknown_virtual_or_partial_bits(self):
        prefix = '<device protype="mixed"><mixed><segment rfunc="3" rstart="1" rend="1">'
        suffix = '</segment></mixed></device>'
        for fields in ('<field struct="bit(14,0)" offset="1"/><field struct="bit(7,1)" offset="0"/>',
                       '<field offset="0" struct="unknown"/><field offset="2" struct="ureg"/>',
                       '<field offset="1" struct="uchar"/><field struct="uchar"/>',
                       '<field struct="unknown"/>'):
            a = parse(self.put("0948.xml", prefix + fields + suffix))
            self.assertFalse(a.reads or a.windows or a.computed)
            self.assertEqual(a.skipped, ["mixed:0"])
        old = parse(self.put("1932.xml", prefix + '<field struct="ureg"/>' + suffix))
        self.assertEqual(old.windows, {(3, 1, 1)})

    def test_metadata_integrity_duplicate_codes_and_revision_differences(self):
        a = self.put("094B.vendor.xml", RW)
        self.put("ABCD.vendor.xml", RW)
        self.put("099E.vendor.xml", OPAQUE)
        alt = self.put("catalog-2379.xml", RW.replace("voltage", "label"))
        meta = self.put("094B.info.json", json.dumps({"name": "094B", "sha256": sha256(a.read_bytes()).hexdigest()}))
        report = inventory(self.folder, extras=[alt, alt])
        self.assertEqual(len(report["revisions"]), 2)
        self.assertEqual(markdown(report).count("2 copies"), 1)
        self.assertEqual((report["codes"], report["distinct_xml"], report["sidecars_matched"]), (3, 2, 1))
        self.assertEqual(report["duplicates"], [["094B", "ABCD"]])
        self.assertEqual(report["revisions"][0]["result"], "labels_changed")
        self.assertIn("xindun_094b/base.json", markdown(report))
        self.put("catalog-2379.xml", RW.replace("12288", "12289"))
        self.assertEqual(inventory(self.folder, extras=[alt])["revisions"][0]["result"], "windows_changed")
        meta.write_text('{"sha256":"mismatch"}')
        with self.assertRaises(ValueError):
            parse(a)

    def test_legacy_code_is_normalized_without_truncating_the_register(self):
        xml = RW.replace('wstart="37" wend="37"', 'wstart="0xDF01" wend="0x0DF01"')
        a = parse(self.put("090D.xml", xml))
        self.assertEqual(a.writes[0][1], 0xDF01)
        self.assertFalse(parse(self.put("090D.xml", xml.replace("0x0DF01", "0x1DF01"))).writes)

    def test_generic_capture_does_not_mix_targets_or_fc03_and_fc04(self):
        self.put("094B.vendor.xml", RW)
        raw = {"capture_kind": "generic_register_dump", "captures": [
            {"driver_key": "untrusted", "register_schema_name": "/secret",
             "captured_ranges": [{"start": 12288, "count": 1, "words": [9]}]},
            {"captured_ranges": [{"start": 12288, "count": 1, "function": f, "words": [f]} for f in (3, 4)]}]}
        path = self.folder / "capture.zip"
        with ZipFile(path, "w") as z:
            z.writestr("raw_capture.json", json.dumps(raw))
        with self.assertRaises(ValueError):
            capture(path)
        for index in (0, 1):
            report = audit(self.folder, archive=path, capture_index=index, code="094B")
            self.assertEqual(report["replay"]["status"], "probe_only")
            self.assertEqual(report["candidates"][0]["captured_words"], index)
            self.assertNotIn("/secret", json.dumps(report))

    def test_read_only_fixture_and_0925_order_and_routes(self):
        link = _SmartEssReplay({4501: 0x1234, 5004: 1})
        self.assertEqual(link._registers, {4501: 0x3412})
        self.assertEqual(link.config._registers, {5004: 1})
        for fc in (6, 16):
            with self.assertRaises(AssertionError):
                asyncio.run(link.async_send_forward(bytes([5, fc]), devcode=1, collector_addr=255))
        self.assertEqual(resolve("smartess_local/models/0925.json")[0].driver_key, "smartess_local")
        name = "modbus_smg/protocols/communication_protocol_4.json"
        self.assertEqual(resolve(name)[1], name)
        with patch("tools.map_compare.bindings", return_value={name: ("one.json", "two.json")}):
            self.assertIsNone(resolve(name)[2])

    def test_smg_current_support_capture_replays_without_fabricated_registers(self):
        async def check(model):
            driver = SmgModbusDriver()
            target = driver.probe_targets[0]
            registers = dict.fromkeys(range(800), 0)
            registers.update(dict.fromkeys(range(186, 198), 0x4142))
            registers.update({
                171: model, 184: 11, 201: 2, 320: 2300, 321: 5000, 354: 1,
                643: 6200 if model >= 0x7900 else 4200,
            })
            if model >= 0x8000 or model == 0x7300:
                registers.update({184: 3 if model == 0x7300 else 4, 606: 2300,
                                  607: 5000, 643: 550, 691: 11000, 694: 1})
            link = _Replay(registers=registers, command_responses=None, probe_target=target)
            inverter = await driver.async_probe(link, target)
            raw = await driver.async_capture_support_evidence(link, inverter)
            result = await replay(decode(raw, {}))
            self.assertEqual(result["status"], "replayed", result)
            self.assertEqual(result["schema"], inverter.register_schema_name)

        for model in (0x7801, 0x7803, 0x7903, 0x7904, 0x8003, 0x8000, 0x8401, 0x7300):
            with self.subTest(model=model):
                asyncio.run(check(model))

    def test_marsrock_comparison_never_overwrites_baseline_with_later_point_read(self):
        sample = decode({"capture_kind": "marsrock_read_only", "driver_key": "marsrock_grid_tie",
                         "captured_ranges": [{"start": 59, "count": 66, "words": [10] * 66},
                                             {"start": 70, "count": 1, "words": [23]}]}, {})
        self.assertEqual(sample.words[3, 70], 10)
        self.assertIsNone(resolve("marsrock/grid_tie.json")[2])

    def test_typed_driver_selection_and_incomplete_sample(self):
        for kind, driver in (("modbus_catalog_register_dump", "modbus_catalog"),
                             ("modbus_register_dump", "modbus_smg"),
                             ("srne_modbus_register_dump", "srne_modbus"),
                             ("smartess_0925_modbus_register_dump", "smartess_local")):
            raw = {"capture_kind": kind, "driver_key": driver, "captured_ranges": [
                   {"function": 3, "start": 171, "count": 1, "words": [0]}]}
            sample = decode(raw, {})
            self.assertEqual(sample.driver, driver)
            with self.assertRaises(ValueError):
                decode(dict(raw, driver_key="other"), {})
        with patch("tools.map_capture.SmartEssLocalDriver.async_probe",
                   side_effect=FixtureTransportError("missing_register:354")):
            self.assertEqual(asyncio.run(replay(sample)), {
                "status": "incomplete", "schema": None, "missing_register": 354})

    def test_batch_counts_distinct_dumps_and_drops_customer_metadata(self):
        self.put("094B.vendor.xml", RW)
        raw = {"capture_kind": "must_pv_ph18_modbus_register_dump", "driver_key": "must_pv_ph18",
               "serial_number": "confidential", "captured_ranges": [
                   {"start": 20000, "count": 2, "words": [0x5056, 1800]}]}
        path = self.folder / "private.zip"
        with ZipFile(path, "w") as z:
            z.writestr("raw_capture.json", json.dumps(raw))
        bad = self.put("bad.zip", "not a zip")
        report = asyncio.run(batch([path, bad, path], load_maps(self.folder)))
        self.assertEqual(report["excluded"], {"duplicates": 1, "rejected": 1})
        self.assertEqual(report["distinct_captures"], 1)
        output = io.StringIO()
        with redirect_stdout(output):
            main([str(self.folder), "--inventory", "--batch", str(path), "--json"])
        data = output.getvalue()
        self.assertEqual(json.loads(data)["batch"]["drivers"]["must_pv_ph18"]["replayed"], 1)
        for secret in ("confidential", "private.zip", str(self.folder)):
            self.assertNotIn(secret, data)

    def test_variable_fields_require_independent_words_and_consistent_hints(self):
        self.put("09C4.vendor.xml", """
            <device protype="mixed"><mixed><segment rfunc="3" rstart="30000" rend="30003">
             <field struct="sreg" unit="VA" multiply="0.001" standunit="kVA">
              <i18n><lang key="en_US" val=""/><lang key="zh_CN" val="SGrid"/></i18n>
             </field>
             <field struct="ureg" optional="reserved"/>
             <field struct="ureg" optional="constant"/>
             <field struct="ureg" optional="sentinel"/>
            </segment></mixed></device>""")
        maps = load_maps(self.folder)

        def sample(name, value, code=0x09C4):
            raw = {"capture_kind": "must_pv_ph18_modbus_register_dump", "driver_key": "must_pv_ph18",
                   "captured_ranges": [
                       {"start": 20000, "count": 2, "words": [0x5056, 1800]},
                       {"start": 30000, "count": 4, "words": [value, value, 1, 65535 if value == 7 else 0]}]}
            path = self.folder / name
            with ZipFile(path, "w") as z:
                z.writestr("raw_capture.json", json.dumps(raw))
                z.writestr("cloud_evidence.json", json.dumps({"device_identity": {"devcode": code}}))
            return path

        a, b, c = sample("a.zip", 7), sample("b.zip", 9), sample("c.zip", 9, 0x1916)
        report = asyncio.run(batch([a, b, b], maps))
        fields = report["pairs"][0]["variable_unmapped"]
        self.assertEqual([(x["register"], x["observations"]) for x in fields], [(30000, 2)])
        self.assertIn("SGrid | kVA | sreg", replay_markdown(report))
        for paths in ([a, b, c], [c, b, a]):
            report = asyncio.run(batch(paths, maps))
            self.assertEqual(report["conflicting_hints"], 1)
            self.assertEqual(len(report["pairs"]), 1)
            self.assertEqual(report["pairs"][0]["captures"], 1)
            self.assertFalse(report["pairs"][0]["variable_unmapped"])
