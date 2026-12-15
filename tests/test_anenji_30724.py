"""Issue #112: model-scoped EyeBond 1972 mapping, not hardware write evidence."""

from pathlib import Path
import sys
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from custom_components.eybond_local.drivers.capability_codec import encode_capability_words
from custom_components.eybond_local.drivers.registry import measurements_for_runtime
from custom_components.eybond_local.drivers.smg import SmgModbusDriver
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.metadata.profile_loader import load_driver_profile
from custom_components.eybond_local.metadata.register_schema_loader import load_register_schema
from custom_components.eybond_local.models import ProbeTarget
from custom_components.eybond_local.payload.modbus import ModbusError
from custom_components.eybond_local.schema import capability_write_exposure_allowed


VARIANT = "anenji_anj_4200w_24v_w"
PROFILE = f"modbus_smg/models/{VARIANT}.json"
# The local target in the support fixture is 1; 6514 identifies the cloud map.
TARGET = ProbeTarget(devcode=1, collector_addr=255, device_addr=1)
EXTENSIONS = {
    235: 8, 236: 12, 237: 150, 238: 176, 239: 210, 240: 264,
    242: 4, 243: 5, 244: 2214,
}

# Issue #112: three FC03 samples, only the output words. No device identifiers.
# 210–214, 225, 235–240, 242–244. Other fixture registers are synthetic.
OUTPUT_SAMPLES = (
    ((2081, 100, 5002, 2052, 2081), 49, (95, 6, 1964, 1988, 94, 125), (47, 2, 2082)),
    ((2070, 103, 5000, 2105, 2132), 50, (96, 8, 1968, 1987, 143, 165), (47, 3, 2070)),
    ((2081, 102, 4995, 2111, 2122), 50, (95, 8, 1963, 1976, 139, 166), (47, 3, 2080)),
)


def _registers():
    # Synthetic device with the ranges available in the original capture.
    registers = {start + i: 0 for start, count in (
        (100, 10), (201, 34), (300, 54), (406, 1), (420, 1), (643, 2),
    ) for i in range(count)}
    registers.update(dict.fromkeys(range(186, 198), 0x4142))
    registers.update({
        171: 0x7804, 184: 11, 201: 2, 202: 2210, 203: 5000,
        210: 2209, 211: 20, 212: 5000, 213: 360, 214: 440, 215: 264,
        225: 9, 228: 15, 229: 90, 231: 0x0255, 301: 4,
        320: 2300, 321: 5000, 322: 4, 330: 30, 331: 2, 338: 0, 339: 1,
        341: 95, 342: 96, 343: 94, 344: 3, 351: 120, 352: 259, 353: 80,
        643: 4200, 644: 2,
    })
    return registers


class Device(FixtureTransport):
    def __init__(self, overrides=None):
        super().__init__(
            registers=_registers() | (overrides or {}), command_responses=None, probe_target=TARGET,
        )
        self.reads = []
        self.writes = []
        self.failures = {}

    async def async_send_forward(self, payload, *, devcode, collector_addr):
        if payload[1] == 3:
            start = int.from_bytes(payload[2:4], "big")
            self.reads.append((start, int.from_bytes(payload[4:6], "big")))
            if start in self.failures:
                raise self.failures[start]
        else:
            self.writes.append(payload)
        return await super().async_send_forward(payload, devcode=devcode, collector_addr=collector_addr)


class Anenji30724Tests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.driver = SmgModbusDriver()
        self.profile = load_driver_profile(PROFILE)

    async def test_exact_match_requires_layout_model_and_power_not_devcode(self):
        for overrides, expected in (
            ({}, VARIANT), ({171: 30721, 354: 0}, "smg_variant_4200"),
            ({643: 6200}, "protocol_11_family_fallback"),
            ({643: 0}, "protocol_11_family_fallback"),
            ({184: 1}, "protocol_1_family_fallback"),
        ):
            with self.subTest(overrides=overrides):
                device = Device(overrides)
                inverter = await self.driver.async_probe(device, TARGET)
                self.assertEqual(inverter.variant_key, expected)
                self.assertFalse(any(s <= r < s + n for s, n in device.reads for r in EXTENSIONS))
                if expected != VARIANT:
                    await self.driver.async_read_values(device, inverter)
                    self.assertNotIn((235, 6), device.reads)
                    self.assertNotIn((242, 3), device.reads)
                self.assertFalse(device.writes)

    async def test_totals_and_independent_outputs(self):
        device = Device(EXTENSIONS | {100: 0x80, 108: 0xE0, 231: 0x1555})
        inverter = await self.driver.async_probe(device, TARGET)
        self.assertEqual(inverter.register_schema_name, PROFILE)
        self.assertEqual(inverter.profile_name, PROFILE)
        device.reads.clear()
        values = (await self.driver.async_read_values(device, inverter)).values
        for key, expected in {
            "output_voltage": 220.9, "output_current": 2, "output_power": 360,
            "output_va": 440, "load_percent": 9, "output2_voltage": 221.4,
            "output1_current": 0.8, "output2_current": 1.2,
            "output1_power": 150, "output1_va": 176, "output2_power": 210, "output2_va": 264,
            "output1_load_percent": 4, "output2_load_percent": 5, "pv_temperature": 15,
            "lcd_battery_icon": "Off", "lcd_grid_icon": "Off", "lcd_pv_icon": "On",
            "lcd_load_icon": "On", "output_source_priority": "SUF", "battery_type": "Li2",
            "automatic_mains_output_enabled": "Manual Boot Required", "float_charge_wait_time": 30,
            "lithium_auto_activation": "Enabled", "low_dc_protection_soc_ac_mode": 95,
            "low_dc_recovery_soc_ac_mode": 96, "op1_offgrid_soc_protection": 94,
            "battery_low_cutoff_soc": 3, "max_discharge_current_protection": 120,
            "op1_offgrid_battery_low_voltage": 25.9, "op2_overload_warning_percent": 80,
            "output_rating_voltage": 230,
            "output_rating_voltage_setting": "230 V", "output_rating_frequency_setting": "50 Hz",
        }.items():
            self.assertEqual(values[key], expected, key)
        self.assertEqual(values["fault_descriptions"], "Output 2 Current Offset Too High")
        self.assertEqual(values["warning_count"], 3)
        self.assertIn("Main Output Overload", values["warning_descriptions"])
        self.assertIn("Output 2 Load Above Configured Threshold", values["warning_descriptions"])
        self.assertIn("Output 2 Overload", values["warning_descriptions"])
        self.assertEqual(device.reads[-2:], [(235, 6), (242, 3)])
        self.assertFalse(device.writes)

    async def test_reported_output_words_survive_repeated_polls_without_op2_permission(self):
        device = Device()
        # Even an attempted read here would time out and spoil a good poll.
        device.failures[354] = TimeoutError("request_timeout")
        inverter = await self.driver.async_probe(device, TARGET)
        self.assertEqual(inverter.variant_key, VARIANT)
        expected = (
            ((208.1, 9.5, 1964, 1988, 47), (208.2, 0.6, 94, 125, 2), (10.0, 2052, 2081, 49)),
            ((207.0, 9.6, 1968, 1987, 47), (207.0, 0.8, 143, 165, 3), (10.3, 2105, 2132, 50)),
            ((208.1, 9.5, 1963, 1976, 47), (208.0, 0.8, 139, 166, 3), (10.2, 2111, 2122, 50)),
        )
        self.assertFalse(any(s <= 354 < s + n for s, n in device.reads))
        for sample, outputs in zip(OUTPUT_SAMPLES, expected, strict=True):
            base, load, power, tail = sample
            device._registers.update(enumerate(base, 210))
            device._registers[225] = load
            device._registers.update(enumerate(power, 235))
            device._registers.update(enumerate(tail, 242))
            device.reads.clear()
            values = (await self.driver.async_read_values(device, inverter)).values
            for keys, readings in zip((
                ("output_voltage", "output1_current", "output1_power", "output1_va", "output1_load_percent"),
                ("output2_voltage", "output2_current", "output2_power", "output2_va", "output2_load_percent"),
                ("output_current", "output_power", "output_va", "load_percent"),
            ), outputs, strict=True):
                self.assertEqual(tuple(values[key] for key in keys), readings)
            self.assertEqual(device.reads.count((235, 6)), 1)
            self.assertEqual(device.reads.count((242, 3)), 1)
            self.assertFalse(any(s <= 354 < s + n for s, n in device.reads))
            self.assertNotIn("output2_allow_output", values)
        self.assertFalse(device.writes)

    async def test_missing_ranges_do_not_hide_base_or_trigger_individual_probes(self):
        device = Device({242: 0, 243: 5, 244: 2214})
        device.failures[235] = ModbusError("exception_code:2")
        inverter = await self.driver.async_probe(device, TARGET)
        values = (await self.driver.async_read_values(device, inverter)).values
        self.assertEqual(values["output_power"], 360)
        self.assertEqual(values["output1_load_percent"], 0)
        self.assertEqual(values["output2_voltage"], 221.4)
        self.assertNotIn("output2_power", values)
        self.assertNotIn("output2_allow_output", values)
        self.assertEqual([(s, n) for s, n in device.reads if s in EXTENSIONS],
                         [(235, 6), (242, 3)])
        self.assertFalse(device.writes)
        device.failures[235] = TimeoutError("request_timeout")
        with self.assertRaisesRegex(ModbusError, "request_timeout"):
            await self.driver.async_read_values(device, inverter)
        self.assertEqual(device.reads[-1], (235, 6))

    async def test_diagnostics_retain_base_when_a_range_is_missing(self):
        device = Device(EXTENSIONS)
        device.failures[242] = ModbusError("exception_code:2")
        inverter = await self.driver.async_probe(device, TARGET)
        result = await self.driver.async_capture_support_evidence(device, inverter)
        captured = {block["start"]: len(block["words"]) for block in result["captured_ranges"]}
        self.assertEqual({start: captured[start] for start in (201, 235, 300)},
                         {201: 34, 235: 6, 300: 54})
        self.assertFalse(any(start <= 354 < start + n for start, n in device.reads))
        self.assertIn(242, {err["start"] for err in result["range_failures"]})
        self.assertFalse(any(start <= 241 < start + n for start, n in device.reads))
        self.assertFalse(device.writes)

    async def test_sentinels_and_signed_noise_do_not_create_phantom_power(self):
        device = Device(EXTENSIONS | {228: 65535, 231: 65535, 237: 65533, 239: 65535})
        inverter = await self.driver.async_probe(device, TARGET)
        values = (await self.driver.async_read_values(device, inverter)).values
        self.assertEqual(values["output1_power"], 0)
        for key in ("pv_temperature", "lcd_grid_icon", "output2_power"):
            self.assertIsNone(values.get(key), key)

    def test_model_scope_and_sensor_defaults(self):
        descriptions = measurements_for_runtime(
            driver_key="modbus_smg", register_schema_name=PROFILE, variant_key=VARIANT,
        )
        sensors = {d.key: d for d in descriptions}
        self.assertEqual(sensors["output_voltage"].name, "Output 1 Voltage")
        for key in (
            "output_voltage", "output1_current", "output1_power", "output1_va", "output1_load_percent",
            "output2_voltage", "output2_current", "output2_power", "output2_va", "output2_load_percent",
            "output_current", "output_power", "output_va", "load_percent",
        ):
            self.assertTrue(sensors[key].enabled_default, key)
        self.assertFalse(sensors["pv_temperature"].enabled_default)
        self.assertNotIn("output2_allow_output", sensors)
        other = load_register_schema("modbus_smg/models/anenji_op2_6200.json")
        self.assertEqual({s.key: s.register for s in other.spec_set("live")}["output2_power"], 240)
        self.assertNotIn("supplemental", other.spec_sets)

    def test_xml_controls_and_write_policy_do_not_inherit_verified_sibling(self):
        controls = self.profile.capabilities
        self.assertEqual(len(controls), 41)  # Remote on and off share register 420.
        self.assertEqual({c.register for c in controls}, {
            300, 301, 302, 303, 305, 306, 308, 309, 310, 313, 320, 321, 322, 323,
            324, 325, 326, 327, 329, 330, 331, 332, 333, 334, 335, 336, 337, 338,
            339, 341, 342, 343, 344, 351, 352, 353, 406, 420, 425, 426,
        })
        for cap in controls:
            self.assertFalse(cap.tested, cap.key)
            self.assertEqual(cap.write_function, 16)
            for mode in ("auto", "read_only", "full"):
                self.assertEqual(capability_write_exposure_allowed(
                    cap, control_mode=mode, detection_confidence="high", variant_key=VARIANT,
                    profile_source_scope="builtin", schema_source_scope="builtin", profile_name=PROFILE,
                ), mode == "full" and cap.register != 300, cap.key)
        get = self.profile.get_capability
        self.assertEqual(encode_capability_words(get("op1_offgrid_battery_low_voltage"), 25.9), [259])
        self.assertEqual(encode_capability_words(get("output_source_priority"), "SUF"), [4])
        eq = get("equalization_activate_now")
        for battery in ("USER", "Li2", "Li4", "LiB", "AGM", None):
            self.assertFalse(eq.runtime_state({
                "battery_type": battery, "battery_equalization_enabled": True,
            }).editable)
        self.assertFalse(eq.runtime_state({"battery_type": "FLD"}).editable)
        self.assertTrue(eq.runtime_state({
            "battery_type": "FLD", "battery_equalization_enabled": True,
        }).editable)

    async def test_synthetic_setting_write_uses_fc16_and_normal_poll_readback(self):
        device = Device(EXTENSIONS)
        inverter = await self.driver.async_probe(device, TARGET)
        await self.driver.async_write_capability(
            device, inverter, "output_source_priority", "Solar-Utility-Battery (SUB)"
        )
        self.assertEqual([p[:-2] for p in device.writes], [bytes.fromhex("0110012d0001020003")])
        values = (await self.driver.async_read_values(device, inverter)).values
        self.assertEqual(values["output_source_priority"], "Solar-Utility-Battery (SUB)")


if __name__ == "__main__":
    unittest.main()
