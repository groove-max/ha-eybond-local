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
    parse_qpiri,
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

    def test_parse_qpiri_accepts_decimal_encoded_integer_fields(self) -> None:
        values = parse_qpiri(
            "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 23.0 22.0 27.8 27.7 2 030 060 1 1 2 1 01 0 0 27.0 0 1 23.0 10 22.0"
        )

        self.assertEqual(values["battery_type_code"], 2)
        self.assertEqual(values["max_ac_charging_current"], 30)
        self.assertEqual(values["max_charging_time_cv_stage"], 23)
        self.assertEqual(values["operation_logic_code"], 10)
        self.assertEqual(values["max_discharging_current"], 22)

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

    def test_parse_qmod_returns_mode_code(self) -> None:
        self.assertEqual(
            parse_qmod("L"),
            {"operating_mode_code": "L"},
        )


if __name__ == "__main__":
    unittest.main()
