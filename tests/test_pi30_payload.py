from __future__ import annotations

import binascii
from pathlib import Path
import sys
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from custom_components.eybond_local.payload.pi30 import (
    Pi30Error,
    build_request,
    crc16_xmodem,
    parse_energy_counter,
    parse_extended_serial_number,
    parse_firmware_version,
    parse_protocol_id,
    parse_q1,
    parse_qflag,
    parse_qpigs,
    parse_qbeqi_sample,
    parse_qdi_sample,
    parse_qled_sample,
    parse_qpigs2_sample,
    parse_qpiri,
    parse_qpiri_max_sample,
    parse_qpiws,
    parse_qt_clock,
    parse_qmod,
    parse_response,
    parse_serial_number,
    qpigs_output_keys,
)


def _frame(payload: str) -> bytes:
    body = f"({payload}".encode("ascii")
    crc = crc16_xmodem(body)
    high = (crc >> 8) & 0xFF
    low = crc & 0xFF
    if high in {0x28, 0x0D, 0x0A}:
        high += 1
    if low in {0x28, 0x0D, 0x0A}:
        low += 1
    return body + bytes((high, low)) + b"\r"


class Pi30PayloadTests(unittest.TestCase):
    def test_qled_xml_sample_and_ambiguous_codes(self):
        self.assertEqual(build_request("QLED"), bytes.fromhex("514c4544913a0d"))
        wire = b"(1 1 2 5 3 148000211255255255000255255" + bytes.fromhex("da6a0d")
        self.assertEqual(parse_qled_sample(parse_response(wire)), {
            "enabled": True, "speed_code": 1, "effect_code": 2, "brightness_code": 5,
            "field5_code": 3, "rgb": ["#9400D3", "#FFFFFF", "#00FFFF"],
        })
        for colors in ("000000000", "000000000255255255"):
            sample = parse_qled_sample("0 2 3 1 4 " + colors)
            self.assertEqual(sample["brightness_code"], 1)
            self.assertEqual(sample["field5_code"], 4)
            self.assertEqual(len(sample["rgb"]), len(colors) // 9)
        for bad in ("NAK", "", "1 1 2 5 3 256000211", "1 1 2 5 3 255000",
                    "1 1 2 5 3 255000000 000000000", "1 1 2 5 3 " + "000" * 12,
                    "1 1 4 5 3 255000000", "2 1 2 5 3 255000000"):
            self.assertIsNone(parse_qled_sample(bad))

    def test_qdi_defaults_documented_fields_only(self):
        text = "230.0 50.0 0030 44.0 54.0 56.4 46.0 60 0 0 2 0 0 0 0 0 1 1 1 0 1 0 54.0 0 1 224"
        self.assertEqual(build_request("QDI"), bytes.fromhex("514449711b0d"))
        frame = b"(" + text.encode() + bytes.fromhex("ebbc0d")
        self.assertEqual(parse_qdi_sample(parse_response(frame)), {
            "output_voltage_v": 230.0, "output_frequency_hz": 50.0,
            "max_ac_charge_current_a": 30, "max_charge_current_a": 60,
            "battery_under_voltage_v": 44.0, "recharge_voltage_v": 46.0,
            "float_voltage_v": 54.0, "bulk_voltage_v": 56.4, "ac_input_range_code": 0,
        })
        for invalid in ("NAK", text + " 000", text[:-1], text.replace("0030", "30"),
                        text.replace("60 0", "60 2"), text.replace("54.0", "54X0")):
            self.assertIsNone(parse_qdi_sample(invalid))

    def test_qbeqi_example_excludes_reserved_values(self):
        self.assertEqual(build_request("QBEQI"), bytes.fromhex("51424551492ea90d"))
        example = b"(0 060 030 010 030 29.20 000 120 0 0000" + bytes.fromhex("7c940d")
        sample = parse_qbeqi_sample(parse_response(example))
        self.assertEqual(sample, {
            "enabled": False, "duration_min": 60, "period_days": 30, "max_current_a": 10,
            "voltage_v": 29.2, "timeout_min": 120, "active": False, "elapsed_h": 0,
        })
        self.assertEqual(parse_qbeqi_sample("0 060 030 010 737 29.20 123 120 0 0000"), sample)

    def test_qbeqi_unknown_layout_is_not_decoded(self):
        valid = "1 060 030 010 030 58.40 000 120 1 0012"
        self.assertIs(parse_qbeqi_sample(valid)["active"], True)
        for payload in ("", "NAK", valid[2:], valid + " 2", valid.replace(" 030 ", " "),
                        valid.replace("58.40", "58e40"), "2" + valid[1:], valid[:-1] + "\r",
                        valid.replace(" 1 0012", " 5 0012")):
            self.assertIsNone(parse_qbeqi_sample(payload))

    def test_qpigs2_example_requires_crc_over_final_space(self):
        self.assertEqual(build_request("QPIGS2"), bytes.fromhex("515049475332682d0d"))
        example = b"(00.0 000.0 00000 " + bytes.fromhex("45930d")
        self.assertEqual(parse_qpigs2_sample(parse_response(example)),
                         {"current_a": 0.0, "voltage_v": 0.0, "power_w": 0})
        with self.assertRaisesRegex(Pi30Error, "crc_mismatch"):
            parse_response(example[:-4] + example[-3:])

    def test_qpigs2_sample_does_not_guess_other_layouts(self):
        self.assertEqual(parse_qpigs2_sample("03.0 325.0 00975 "),
                         {"current_a": 3.0, "voltage_v": 325.0, "power_w": 975})
        for payload in ("NAK", "", "01.0 231.0", "01.0 230.0 00230 1",
                        "01.0 230.0 00230\r", "-1.0 230.0 00230", "01.0 230.0 1e003"):
            self.assertIsNone(parse_qpigs2_sample(payload))

    def test_qpigs_ownership_covers_every_layout_and_derived_field(self) -> None:
        fields = "239.5 49.9 239.5 49.9 0927 0924 015 396 27.30 000 100 0028 002.2 315.9 00.00 00000 00010000 00 00 00665 010 1 2 3".split()
        actual_keys = set()
        for count in (17, 21, 24):
            values = parse_qpigs(" ".join(fields[:count]))
            actual_keys.update(values)
            self.assertLessEqual(set(values), qpigs_output_keys())
        self.assertEqual(actual_keys, qpigs_output_keys())

    def test_build_request_appends_crc_and_cr(self) -> None:
        self.assertEqual(build_request("QPI"), b"QPI\xbe\xac\r")

    def test_flag_wire_case_is_preserved_and_included_in_crc(self) -> None:
        for command in ("PEa", "PDa", "PEA", "PDA"):
            with self.subTest(command=command):
                frame = build_request(command)
                self.assertEqual(frame[:-3], command.encode("ascii"))
                self.assertEqual(frame[-1:], b"\r")
                # Independent standard-library CRC implementation.
                crc = binascii.crc_hqx(command.encode("ascii"), 0)
                expected = bytes(b + 1 if b in (0x28, 0x0D, 0x0A) else b
                                 for b in crc.to_bytes(2, "big"))
                self.assertEqual(frame[-3:-1], expected)
        self.assertNotEqual(build_request("PEa")[-3:-1], build_request("PEA")[-3:-1])

    def test_parse_response_decodes_ascii_payload(self) -> None:
        self.assertEqual(parse_response(_frame("PI30")), "PI30")

    def test_parse_response_rejects_bad_crc(self) -> None:
        with self.assertRaises(Pi30Error):
            parse_response(b"(PI30\x00\x00\r")

    def test_parse_qpiri_decodes_base_layout(self) -> None:
        values = parse_qpiri(
            "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1"
        )

        self.assertEqual(values["output_rating_active_power"], 4200)
        self.assertEqual(values["battery_type_code"], 2)
        self.assertEqual(values["output_source_priority_code"], 2)
        self.assertEqual(values["battery_redischarge_voltage"], 27.0)

    def test_qpiri_alternate_tails_do_not_turn_decimals_into_max_settings(self) -> None:
        base = ("220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 23.0 22.0 27.8 27.7 "
                "2 030 060 1 1 2 1 01 0 0 27.0 0 1 ")
        for tail in ("23.0 10 22.0", "46.0 10 44.0", "50.0 22 51.2"):
            with self.subTest(tail=tail):
                values = parse_qpiri(base + tail)
                self.assertEqual(values["qpiri_field_count"], 28)
                self.assertEqual(values["battery_type_code"], 2)
                self.assertEqual(values["max_ac_charging_current"], 30)
                self.assertEqual(values["max_charging_current"], 60)
                self.assertIsNone(values["max_charging_time_cv_stage"])
                self.assertIsNone(values["operation_logic_code"])
                self.assertIsNone(values["max_discharging_current"])
        # Decimal encoding alone is not enough to reject a known layout.
        values = parse_qpiri(base + "120.0 1 80.0")
        self.assertEqual(values["max_charging_time_cv_stage"], 120)
        self.assertEqual(values["operation_logic_code"], 1)
        self.assertEqual(values["max_discharging_current"], 80)

    def test_qpiri_max_preview_requires_the_complete_48v_shape(self) -> None:
        base = ("230.0 31.3 230.0 60.0 31.3 7200 7200 48.0 51.0 44.0 56.4 54.0 "
                "0 10 010 0 0 2 9 01 0 0 54.0 0 1 ")
        self.assertEqual(build_request("QPIRI"), bytes.fromhex("5150495249f8540d"))
        self.assertEqual(parse_qpiri_max_sample(base + "480 0 000"), {
            "max_ac_charge_current_a": 10, "max_charge_current_a": 10,
            "cv_stage_limit_min": 480, "operation_logic_code": 0, "discharge_limit_a": None,
        })
        for tail, timer, limit in (("000 0 000", None, None), ("005 1 030", 5, 30), ("900 2 150", 900, 150)):
            sample = parse_qpiri_max_sample(base.replace("10 010", "100 120") + tail)
            self.assertEqual(sample["max_ac_charge_current_a"], 100)
            self.assertEqual(sample["max_charge_current_a"], 120)
            self.assertEqual(sample["cv_stage_limit_min"], timer)
            self.assertEqual(sample["discharge_limit_a"], limit)
        for tail in ("", "480 0", "480 0 000 0", "480 3 080", "001 0 000", "905 0 000",
                     "480 0 029", "480 0 151", "46.0 10 44.0", "50.0 22 51.2"):
            self.assertIsNone(parse_qpiri_max_sample(base + tail), tail)
        for text in (base.replace("48.0", "24.0"), base.replace("31.3", "NaN"), base.replace("10 010", "10 10")):
            self.assertIsNone(parse_qpiri_max_sample(text + "480 0 000"))

    def test_qpiri_dash_is_only_a_placeholder_for_the_parallel_limit(self) -> None:
        fields = (
            "230.0 13.0 230.0 50.0 13.0 3000 3000 24.0 24.5 24.0 "
            "28.2 27.2 2 15 30 1 1 2 0 01 1 0 27.5 0 0"
        ).split()
        for token, expected in (("0", 0), ("1", 1), ("2.0", 2), ("-", None)):
            fields[18] = token
            with self.subTest(token=token):
                self.assertEqual(parse_qpiri(" ".join(fields))["parallel_max_num"], expected)
        for index, token in ((18, "--"), (6, "-"), (7, "-"), (19, "-")):
            bad = fields.copy()
            bad[index] = token
            with self.subTest(index=index, token=token), self.assertRaises(ValueError):
                parse_qpiri(" ".join(bad))

    def test_parse_qpigs_decodes_live_layout_and_derives_pv_power(self) -> None:
        values = parse_qpigs(
            "239.5 49.9 239.5 49.9 0927 0924 015 396 26.60 000 100 0028 002.2 315.9 00.00 00000 00010000 00 00 00665 000"
        )

        self.assertEqual(values["output_active_power"], 924)
        self.assertEqual(values["battery_voltage"], 26.6)
        self.assertEqual(values["pv_input_current"], 2.2)
        self.assertEqual(values["pv_input_power"], 695.0)
        self.assertEqual(values["inverter_bus_temperature"], 28)

    def test_qpigs_preserves_unscaled_temperature_without_guessing_a_divisor(self) -> None:
        fields = (
            "236.0 50.0 236.0 50.0 0531 0438 017 450 27.22 000 100 "
            "0368 0000 000.0 26.54 00000 10011101"
        ).split()
        for raw, celsius in (("0000", 0), ("0028", 28), ("0199", 199), ("0200", None), ("0368", None)):
            fields[11] = raw
            with self.subTest(raw=raw):
                values = parse_qpigs(" ".join(fields))
                self.assertEqual(values["inverter_bus_temperature_raw"], int(raw))
                self.assertEqual(values["inverter_bus_temperature"], celsius)
                self.assertEqual(values["status_bits_raw"], "10011101")

    def test_parse_protocol_and_identity_fields(self) -> None:
        self.assertEqual(parse_protocol_id("PI30"), {"protocol_id": "PI30"})
        self.assertEqual(
            parse_serial_number("553555355535552"),
            {"serial_number": "553555355535552"},
        )
        self.assertEqual(
            parse_extended_serial_number("20ABC12345678901234567"),
            {"serial_number": "ABC12345678901234567"},
        )

    def test_extended_serial_rejects_malformed_length_and_padding(self) -> None:
        for payload in (
            "14ABC12345678901000000",
            # Real V0010/PI30 response: claims a 14-character serial but leaves
            # six non-zero bytes in the supposedly invalid QSID tail.
            "1455355535553555355535",
            "20ABC123",
            "15ABC123456789012XXXXX",
            " 20ABC12345678901234567 ",
        ):
            with self.subTest(payload=payload), self.assertRaises(Pi30Error):
                parse_extended_serial_number(payload)

    def test_qid_serial_rejects_normalization_and_type_coercion(self) -> None:
        for payload in (" 55355535553555 ", "55355535553555\n", ""):
            with self.subTest(payload=payload), self.assertRaises(Pi30Error):
                parse_serial_number(payload)
        with self.assertRaises(TypeError):
            parse_serial_number(55355535553555)  # type: ignore[arg-type]

    def test_parse_firmware_version(self) -> None:
        self.assertEqual(
            parse_firmware_version("00012.09", key="main_cpu_firmware_version"),
            {"main_cpu_firmware_version": "00012.09"},
        )

    def test_parse_qflag_decodes_enabled_and_disabled_capabilities(self) -> None:
        values = parse_qflag("EazDbjkuvxy")

        self.assertTrue(values["buzzer_enabled"])
        self.assertTrue(values["record_fault_code_enabled"])
        self.assertFalse(values["overload_bypass_enabled"])
        self.assertEqual(values["capability_flags_enabled"], "az")
        self.assertEqual(values["capability_flags_disabled"], "bjkuvxy")

    def test_parse_qpiws_decodes_alarm_bits(self) -> None:
        values = parse_qpiws("00000100000000000000000000000000")

        self.assertTrue(values["alarm_active"])
        self.assertEqual(values["alarm_bits_raw"], "00000100000000000000000000000000")

    def test_parse_q1_decodes_extended_layout(self) -> None:
        values = parse_q1(
            "00001 16971 01 00 00 026 033 022 029 02 00 000 0036 0000 0000 49.95 10 0 060 030 100 030 58.40 000 120 0 0000"
        )

        self.assertTrue(values["scc_flag"])
        self.assertFalse(values["allow_scc_on_flag"])
        self.assertEqual(values["tracker_temperature"], 26)
        self.assertEqual(values["fan_speed"], 36)
        self.assertEqual(values["sync_frequency"], 49.95)
        self.assertEqual(values["inverter_charge_state_code"], 10)

    def test_parse_energy_counter_and_qt_clock(self) -> None:
        self.assertEqual(parse_energy_counter("12345", key="pv_generation_sum"), {"pv_generation_sum": 12345})
        self.assertEqual(parse_qt_clock("20260407113059"), {"clock_token": "20260407"})

    def test_qt_clock_requires_a_real_calendar_date_for_dated_queries(self) -> None:
        self.assertEqual(parse_qt_clock("20240229"), {"clock_token": "20240229"})
        for value in ("00000000000000", "20260229000000", "20261301", "20260431", "20260X08", "2026010"):
            with self.subTest(value=value), self.assertRaisesRegex(Pi30Error, "qt_clock_format"):
                parse_qt_clock(value)

    def test_parse_qmod_returns_mode_code(self) -> None:
        self.assertEqual(
            parse_qmod("L"),
            {"operating_mode_code": "L"},
        )


if __name__ == "__main__":
    unittest.main()
