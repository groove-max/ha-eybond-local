"""Protocol-level fallbacks must not borrow another model's write evidence."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from custom_components.eybond_local.drivers.smg import SmgModbusDriver, _decode_block
from custom_components.eybond_local.drivers.write_confirmation import WRITE_CONFIRMATION_DIAGNOSTIC_KEY
from custom_components.eybond_local.fixtures.transport import FixtureTransport
from custom_components.eybond_local.metadata.profile_loader import load_driver_profile
from custom_components.eybond_local.metadata.register_schema_loader import load_register_schema
from custom_components.eybond_local.models import ProbeTarget
from custom_components.eybond_local.payload.modbus import ModbusError, decode_write_request
from custom_components.eybond_local.schema import capability_write_exposure_allowed


def _name(protocol: int) -> str:
    return f"modbus_smg/protocols/communication_protocol_{protocol}.json"


def _issue_41_registers() -> dict[int, int]:
    raw = json.loads((REPO_ROOT / "tests/fixtures/smg_protocol_11_7904.json").read_text())
    return {
        item["start"] + offset: value
        for item in raw["ranges"]
        for offset, value in enumerate(item["values"])
    }


def _w_pro_registers() -> dict[int, int]:
    registers = dict.fromkeys(range(800), 0)
    registers.update(dict.fromkeys(range(186, 198), 0x4142))
    registers.update({171: 30723, 184: 11, 201: 2, 320: 2300, 321: 5000, 643: 4200})
    return registers


def _document_protocol_2_registers() -> dict[int, int]:
    """Synthetic GM6200 values at addresses defined by the July 2024 document."""
    registers = _issue_41_registers()
    registers.update({171: 0x9999, 184: 2, 300: 0, 301: 3, 331: 4})
    registers.update({235: 0xFFFF, 236: 0xFF9C})  # Signed CT power: -100 W.
    registers.update({344: 2500, 345: 655, 346: 1805, 347: 730, 348: 2300})
    registers.update({434: 2026, 435: 9, 436: 7, 437: 8, 438: 9, 439: 10})
    registers.update({443: 1234, 444: 1, 445: 100})
    return registers


class RecordingTransport(FixtureTransport):
    def __init__(self, registers: dict[int, int]) -> None:
        super().__init__(
            registers=registers, command_responses=None,
            probe_target=ProbeTarget(devcode=1, collector_addr=255, device_addr=1),
        )
        self.requests: list[bytes] = []

    async def async_send_forward(self, payload, *, devcode, collector_addr):
        self.requests.append(payload)
        return await super().async_send_forward(
            payload, devcode=devcode, collector_addr=collector_addr,
        )


class CompatibleProtocolProfileTests(unittest.TestCase):
    def test_generic_profiles_require_full_control_and_never_inherit_tested(self) -> None:
        for protocol, count in ((1, 30), (2, 54), (11, 30)):
            profile = load_driver_profile(_name(protocol))
            self.assertEqual(len(profile.capabilities), count)
            for capability in profile.capabilities:
                with self.subTest(protocol=protocol, capability=capability.key):
                    self.assertFalse(capability.tested)
                    self.assertEqual(capability.provenance, "doc_backed")
                    policy = dict(
                        detection_confidence="high",
                        variant_key=f"protocol_{protocol}_family_fallback",
                        profile_source_scope="builtin", schema_source_scope="builtin",
                        profile_name=_name(protocol),
                    )
                    for mode in ("auto", "read_only"):
                        self.assertFalse(capability_write_exposure_allowed(
                            capability, control_mode=mode, **policy,
                        ))
                    self.assertEqual(
                        capability_write_exposure_allowed(capability, control_mode="full", **policy),
                        capability.resolved_support_tier != "blocked",
                    )

    def test_protocol_2_matrix_excludes_reserved_and_other_protocol_extensions(self) -> None:
        profile = load_driver_profile(_name(2))
        self.assertEqual({cap.register for cap in profile.capabilities}, {
            300, 301, 302, 303, 305, 306, 307, 308, 309, 310, 311, 312, 313,
            314, 318, 319, 320, 321, 322, 323, 324, 325, 326, 327, 329,
            330, 331, 332, 333, 334, 335, 336, 337, 338, 341, 342, 343,
            344, 345, 346, 347, 348, 351, 352, 406, 420, 425, 426,
            434, 437, 459, 460, 461,
        })
        for protocol in (1, 11):
            other = load_driver_profile(_name(protocol))
            self.assertTrue(all(c.register < 434 for c in other.capabilities))
            self.assertNotIn(344, {c.register for c in other.capabilities})
            self.assertNotIn(354, {c.register for c in other.capabilities})
            self.assertNotIn(322, {c.register for c in other.capabilities})
        for protocol in (1, 2):
            schema = load_register_schema(_name(protocol))
            self.assertNotIn("dry_contact_mode", {s.key for s in schema.spec_set("config")})

    def test_protocol_2_enums_replace_rather_than_extend_classic_modes(self) -> None:
        profile = load_driver_profile(_name(2))
        schema = load_register_schema(_name(2))
        specs = {spec.key: spec for spec in schema.spec_set("config")}
        for key, expected in (
            ("output_source_priority", {1, 2, 3, 4}),
            ("charge_source_priority", {1, 2, 3, 4}),
            ("output_mode", {0, 1, 2, 3, 4}),
        ):
            cap = profile.get_capability(key)
            self.assertEqual({c.value for c in cap.choices}, expected)
            self.assertEqual(set(specs[key].enum_map), expected)
            for choice in cap.choices:
                values = _decode_block(cap.register, [choice.value], (specs[key],))
                self.assertEqual(values[key], choice.label)
        self.assertNotEqual(
            profile.get_capability("output_source_priority").choices,
            load_driver_profile(_name(1)).get_capability("output_source_priority").choices,
        )
        # 344 on a specific OP2 model is SOC, not the GM6200 grid-feed limit.
        op2 = load_driver_profile("modbus_smg/models/anenji_op2_6200.json")
        op2_keys = {c.key for c in op2.capabilities if c.register == 344}
        gm_keys = {c.key for c in profile.capabilities if c.register == 344}
        self.assertTrue(op2_keys)
        self.assertTrue(op2_keys.isdisjoint(gm_keys))


class CompatibleProtocolReplayTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.force_patch = patch(
            "custom_components.eybond_local.metadata.device_catalog_loader.FORCE_UNSUPPORTED_MODELS",
            False,
        )
        self.force_patch.start()
        self.addCleanup(self.force_patch.stop)
        self.driver = SmgModbusDriver()
        self.target = ProbeTarget(devcode=1, collector_addr=255, device_addr=1)

    async def test_issue_41_detects_generic_11_without_guessing_brand_or_op2(self) -> None:
        transport = RecordingTransport(_issue_41_registers())
        inverter = await self.driver.async_probe(transport, self.target)
        self.assertIsNotNone(inverter)
        self.assertEqual(inverter.variant_key, "protocol_11_family_fallback")
        self.assertEqual(inverter.model_name, "SMG Protocol 11 (Unverified Variant)")
        self.assertEqual(inverter.profile_name, _name(11))
        self.assertEqual(inverter.details["protocol_number"], 11)
        self.assertEqual(inverter.details["device_type"], 0x7904)
        self.assertEqual(inverter.details["rated_power"], 6200)
        self.assertEqual(len(inverter.capabilities), 30)
        values = (await self.driver.async_read_values(transport, inverter)).values
        self.assertEqual(values["battery_voltage"], 49.5)
        self.assertEqual(values["output_power"], 2979)
        self.assertEqual(values["output_frequency"], 50)
        self.assertEqual(values["charge_source_priority"], "PV and Utility")
        self.assertTrue(all(request[1] == 3 for request in transport.requests))
        starts = {int.from_bytes(request[2:4], "big") for request in transport.requests}
        self.assertNotIn(600, starts)
        self.assertNotIn(696, starts)
        self.assertNotIn(354, starts)

    async def test_protocol_2_clock_schedule_and_measurements_use_their_own_addresses(self) -> None:
        transport = RecordingTransport(_document_protocol_2_registers())
        inverter = await self.driver.async_probe(transport, self.target)
        self.assertIsNotNone(inverter)
        self.assertEqual(inverter.variant_key, "protocol_2_family_fallback")
        values = (await self.driver.async_read_values(transport, inverter)).values
        self.assertEqual(values["external_ct_power"], -100)
        self.assertEqual(values["pv_generation_day"], 12.34)
        self.assertEqual(values["pv_generation_sum"], 656.36)
        self.assertEqual(values["inverter_date"], "2026-09-07")
        self.assertEqual(values["inverter_time"], "08:09:10")
        self.assertEqual(values["output_source_priority"], "PV-Utility-Battery (Grid-Tied PV)")
        self.assertEqual(values["charge_source_priority"], "PV Priority With Load Reserve")
        self.assertTrue(all(request[1] == 3 for request in transport.requests))
        for cap in inverter.capabilities:
            if cap.value_kind != "time_hhmm":
                continue
            await self.driver.async_write_capability(transport, inverter, cap.key, "06:55")
            self.assertEqual(transport._registers[cap.register], 655)
            values = (await self.driver.async_read_values(transport, inverter)).values
            self.assertEqual(values[cap.value_key], "06:55")
        await self.driver.async_write_capability(
            transport, inverter, "inverter_date_write", "2026-09-08",
        )
        await self.driver.async_write_capability(
            transport, inverter, "inverter_time_write", "12:34:56",
        )
        values = (await self.driver.async_read_values(transport, inverter)).values
        self.assertEqual(values["inverter_date"], "2026-09-08")
        self.assertEqual(values["inverter_time"], "12:34:56")
        write_starts = {
            int.from_bytes(request[2:4], "big") for request in transport.requests
            if request[1] in (6, 16)
        }
        self.assertEqual(write_starts, {345, 346, 347, 348, 434, 437})

    async def test_1972_readbacks_use_existing_pages_and_do_not_promote_writes(self) -> None:
        keys = ("pv_temperature", "low_dc_protection_soc_ac_mode",
                "low_dc_recovery_soc_ac_mode", "op1_offgrid_soc_protection")
        device = RecordingTransport(_issue_41_registers() | {228: 27, 341: 22, 342: 60, 343: 18})
        inverter = await self.driver.async_probe(device, self.target)
        self.assertTrue(set(keys).isdisjoint(c.key for c in inverter.capabilities))
        device.requests.clear()
        result = await self.driver.async_read_values(device, inverter)
        self.assertEqual(tuple(result.values[k] for k in keys), (27, 22, 60, 18))
        spans = [(int.from_bytes(p[2:4], "big"), int.from_bytes(p[4:6], "big")) for p in device.requests]
        for address in (228, 341, 342, 343):
            self.assertEqual(sum(start <= address < start + count for start, count in spans), 1)
        device._registers.update({228: 65535, 341: 65535, 342: 101, 343: 100})
        result = await self.driver.async_read_values(device, inverter)
        self.assertIsNone(result.values["pv_temperature"])
        self.assertIsNone(result.values["low_dc_protection_soc_ac_mode"])
        self.assertIsNone(result.values["low_dc_recovery_soc_ac_mode"])
        self.assertEqual(result.values["op1_offgrid_soc_protection"], 100)

    async def test_undocumented_numbers_do_not_reuse_a_lower_protocol_map(self) -> None:
        for protocol in (0, 7, 8, 9, 10, 12, 255, 65535):
            with self.subTest(protocol=protocol):
                registers = _issue_41_registers()
                registers.update({171: 0x9999, 184: protocol})
                transport = RecordingTransport(registers)
                self.assertIsNone(await self.driver.async_probe(transport, self.target))
                self.assertTrue(all(request[1] == 3 for request in transport.requests))

    async def test_known_model_descriptors_keep_precedence_and_tested_evidence(self) -> None:
        for protocol, model, power, expected in (
            (1, 0x1E00, 6200, "default"),
            (11, 0x7801, 4200, "smg_variant_4200"),
            (11, 0x7901, 5000, "anenji_anj_5kw_48v_wifi"),
            (11, 0x7903, 6200, "anenji_op2_6200"),
            (11, 0x7803, 4200, "aninerel_anl_4200t_24l_w_pro"),
        ):
            with self.subTest(expected=expected):
                registers = _issue_41_registers()
                registers.update({171: model, 184: protocol, 643: power, 644: 8 if power == 4200 else 16})
                # Complete the exact OP2 model's larger live block in this synthetic test.
                registers.update({address: 0 for address in range(235, 245)})
                registers.update({address: 0 for address in range(354, 357)})
                transport = RecordingTransport(registers)
                inverter = await self.driver.async_probe(transport, self.target)
                self.assertIsNotNone(inverter)
                self.assertEqual(
                    inverter.variant_key, "default" if expected == "anenji_op2_6200" else expected,
                )
                if expected == "anenji_op2_6200":
                    self.assertEqual(inverter.profile_name, "modbus_smg/models/anenji_op2_6200.json")
                self.assertTrue(any(c.tested for c in inverter.capabilities))

    async def test_1972_thresholds_and_distinct_op2_permission_capture(self) -> None:
        for model in (0x7801, 0x7803, 0x7903, 0x7904):
            with self.subTest(model=model):
                registers = _w_pro_registers() | {
                    171: model, 643: 6200 if model >= 0x7900 else 4200,
                    339: 1, 341: 22, 342: 35, 343: 16, 344: 10, 351: 160, 352: 244, 353: 80, 354: 1,
                }
                device = RecordingTransport(registers)
                inverter = await self.driver.async_probe(device, self.target)
                device.requests.clear()
                values = (await self.driver.async_read_values(device, inverter)).values
                if model in (0x7801, 0x7803):
                    self.assertEqual(values["lithium_auto_activation"], "Enabled")
                    self.assertEqual(values["battery_low_cutoff_soc"], 10)
                    self.assertEqual(values["max_discharge_current_protection"], 160)
                    self.assertEqual(values["op1_offgrid_battery_low_voltage"], 24.4)
                    self.assertEqual(values["op2_overload_warning_percent"], 80)
                    for address in (344, 351, 352, 353):
                        self.assertEqual(sum(
                            0 <= address - int.from_bytes(p[2:4], "big") < int.from_bytes(p[4:6], "big")
                            for p in device.requests
                        ), 1)
                    device._registers.update({344: 101, 351: 65535})
                    missing = (await self.driver.async_read_values(device, inverter)).values
                    self.assertIsNone(missing["battery_low_cutoff_soc"])
                    self.assertIsNone(missing["max_discharge_current_protection"])
                if model == 0x7903:
                    self.assertEqual(values["low_dc_protection_soc_grid_mode"], 22)
                    self.assertEqual(values["solar_battery_utility_return_soc_threshold"], 35)
                    self.assertEqual(values["low_dc_cutoff_soc"], 16)
                    self.assertNotIn("op1_offgrid_soc_protection", values)
                evidence = await self.driver.async_capture_support_evidence(device, inverter)
                windows = [(item["start"], item["count"]) for item in evidence["captured_ranges"]
                           if item["start"] <= 354 < item["start"] + item["count"]]
                self.assertEqual(windows, [] if model == 0x7904 else [(354, 1)])
                self.assertTrue(all(p[1] == 3 for p in device.requests))

    async def test_w_pro_30723_independent_outputs_and_read_boundaries(self) -> None:
        # Issue #113: FC03 with OP2 off, then at low and higher load.
        # Program 43 was verified separately as a one-word read.
        samples = (
            ((13, 0, 211, 306, 0, 0), (7, 0, 0), (1.3, 0, 211, 306, 0, 0, 7, 0, 0)),
            ((13, 0, 218, 310, 8, 0), (7, 0, 2392), (1.3, 0, 218, 310, 8, 0, 7, 0, 239.2)),
            ((14, 42, 202, 330, 866, 991), (6, 23, 2359), (1.4, 4.2, 202, 330, 866, 991, 6, 23, 235.9)),
        )
        keys = (
            "output1_current", "output2_current", "output1_power", "output1_va",
            "output2_power", "output2_va", "output1_load_percent", "output2_load_percent", "output2_voltage",
        )
        registers = _w_pro_registers()
        registers.update({352: 223, 353: 50})
        device = RecordingTransport(registers)
        groups = [(235, 6), (242, 3), (352, 2)]

        def extension_reads():
            reads = []
            for request in device.requests:
                self.assertEqual(request[1], 3)
                start = int.from_bytes(request[2:4], "big")
                count = int.from_bytes(request[4:6], "big")
                if (start <= 244 and start + count > 235) or (start <= 354 and start + count > 352):
                    reads.append((start, count))
            return reads

        inverter = await self.driver.async_probe(device, self.target)
        self.assertEqual(inverter.variant_key, "aninerel_anl_4200t_24l_w_pro")
        self.assertEqual(extension_reads(), [])
        self.assertEqual(len(inverter.capabilities), 37)
        self.assertNotIn(353, (c.register for c in inverter.capabilities))
        for index, (words, load, expected) in enumerate(samples):
            device._registers.update(enumerate(words, 235))
            device._registers.update(enumerate(load, 242))
            device.requests.clear()
            if index == len(samples) - 1:
                device._registers.update({210: 2350, 211: 52, 213: 1061, 214: 1222, 225: 29})
            values = (await self.driver.async_read_values(device, inverter)).values
            self.assertEqual(tuple(values[k] for k in keys), expected)
            self.assertEqual(values["op1_offgrid_battery_low_voltage"], 22.3)
            self.assertEqual(values["op2_overload_warning_percent"], 50)
            self.assertNotIn("output2_allow_output", values)
            self.assertEqual(extension_reads(), [*groups, (354, 1)])
        # Aggregate readings are not sums of the two asynchronous samples.
        totals = ("output_voltage", "output_current", "output_power", "output_va", "load_percent")
        self.assertEqual(tuple(values[k] for k in totals), (235, 5.2, 1061, 1222, 29))
        device.requests.clear()
        await self.driver.async_capture_support_evidence(device, inverter)
        self.assertEqual(extension_reads(), [*groups, (354, 1)])

    async def test_w_pro_program_43_uses_exact_fc16_and_observed_state(self) -> None:
        device = RecordingTransport(_w_pro_registers())
        inverter = await self.driver.async_probe(device, self.target)
        key = "op2_output_permission"
        state = {}
        for enable, label in ((True, "Allow"), (False, "Prohibit")):
            device.requests.clear()
            await self.driver.async_write_capability(device, inverter, key, enable, runtime_state=state)
            self.assertEqual([p[1] for p in device.requests], [16, 3])
            write = decode_write_request(device.requests[0])
            self.assertEqual((write.slave_id, write.address, write.values), (1, 354, (int(enable),)))
            self.assertEqual(device.requests[1][2:6], bytes.fromhex("0162 0001"))
            result = await self.driver.async_read_values(device, inverter, runtime_state=state)
            self.assertEqual(result.values[key], label)
            trace = result.diagnostics[WRITE_CONFIRMATION_DIAGNOSTIC_KEY]
            self.assertEqual(trace["immediate_status"], "matched")
            self.assertEqual(trace["first_full_poll_status"], "matched")

        # ACK without changing the setting is not confirmation. Never retry the write.
        original = device._handle_write_multiple

        def ignore_write(payload):
            reply = original(payload)
            device._registers[354] = 0
            return reply

        device.requests.clear()
        with patch.object(device, "_handle_write_multiple", ignore_write):
            await self.driver.async_write_capability(device, inverter, key, True, runtime_state=state)
            result = await self.driver.async_read_values(device, inverter, runtime_state=state)
        self.assertEqual(result.values[key], "Prohibit")
        trace = result.diagnostics[WRITE_CONFIRMATION_DIAGNOSTIC_KEY]
        self.assertEqual(trace["immediate_status"], "mismatched")
        self.assertEqual(trace["first_full_poll_status"], "mismatched")
        self.assertEqual(sum(p[1] != 3 for p in device.requests), 1)

    async def test_w_pro_program_31_one_word_and_readback(self) -> None:
        device = RecordingTransport(_w_pro_registers())
        device._registers.update({322: 2, 327: 230, 329: 210, 352: 223})
        inverter = await self.driver.async_probe(device, self.target)
        cap = inverter.get_capability("op1_offgrid_battery_low_voltage")
        result = await self.driver.async_read_values(device, inverter)
        self.assertTrue(cap.runtime_state(result.values).editable)
        self.assertEqual(cap.number_bounds(result.values), (21.1, 22.9))
        await self.driver.async_write_capability(device, inverter, cap.key, 22.4)
        self.assertEqual([p[1:9] for p in device.requests if p[1] != 3],
                         [bytes.fromhex("10 0160 0001 02 00e0")])
        result = await self.driver.async_read_values(device, inverter)
        self.assertEqual(result.values[cap.key], 22.4)
        self.assertEqual(result.values["battery_under_voltage_off_grid"], 21.0)

    async def test_w_pro_program_43_requires_a_known_permission_word(self) -> None:
        device = RecordingTransport(_w_pro_registers())
        inverter = await self.driver.async_probe(device, self.target)
        cap = next(c for c in inverter.capabilities if c.register == 354)
        self.assertFalse(cap.enabled_default)
        for raw in (0, 1, 2, 65535):
            device._registers[354] = raw
            result = await self.driver.async_read_values(device, inverter)
            self.assertEqual(cap.runtime_state(result.values).editable, raw in (0, 1))
            if raw not in (0, 1):
                self.assertEqual(result.values[cap.value_key], f"Unknown ({raw})")
        self.assertTrue(all(p[1] == 3 for p in device.requests))

    async def test_w_pro_optional_threshold_rejection_preserves_telemetry(self) -> None:
        registers = _w_pro_registers()
        registers.update({213: 226, 239: 8})
        device = RecordingTransport(registers)
        inverter = await self.driver.async_probe(device, self.target)
        original = device.async_send_forward

        async def reject_settings(payload, **kwargs):
            if int.from_bytes(payload[2:4], "big") in (352, 354):
                raise ModbusError("exception_code:2")
            return await original(payload, **kwargs)

        with patch.object(device, "async_send_forward", reject_settings):
            values = (await self.driver.async_read_values(device, inverter)).values
        self.assertEqual(values["output_power"], registers[213])
        self.assertEqual(values["output2_power"], 8)
        self.assertNotIn("op1_offgrid_battery_low_voltage", values)
        self.assertNotIn("op2_overload_warning_percent", values)
        self.assertNotIn("op2_output_permission", values)
        self.assertFalse(next(c for c in inverter.capabilities if c.register == 354).runtime_state(values).editable)

    async def test_invalid_telemetry_cannot_activate_a_number_only_profile(self) -> None:
        for protocol in (1, 2, 11):
            with self.subTest(protocol=protocol):
                registers = _document_protocol_2_registers()
                registers.update({184: protocol, 320: 0, 321: 0})
                self.assertIsNone(await self.driver.async_probe(RecordingTransport(registers), self.target))


if __name__ == "__main__":
    unittest.main()
