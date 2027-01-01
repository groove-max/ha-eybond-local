"""Experimental VPHB decoder, manual admission and read-only route contracts."""

import asyncio
import json
from pathlib import Path
import unittest

from custom_components.eybond_local.drivers.eybond_099e import Eybond099EDriver
from custom_components.eybond_local.drivers.read_result import DriverReadMode
from custom_components.eybond_local.drivers.registry import (
    driver_options, iter_drivers, measurements_for_runtime, serial_is_stable,
)
from custom_components.eybond_local.link_models import EybondLinkRoute, RawSerialLinkRoute
from custom_components.eybond_local.payload.vphb import (
    PROTOCOL_ID, STATUS_REQUEST, VphbError, VphbSession, VphbStatus,
)
from custom_components.eybond_local.canonical_telemetry import apply_canonical_measurements
from custom_components.eybond_local.derived_energy import derived_energy_descriptions_for_keys

FIXTURES = Path(__file__).parent / "fixtures/protocol_candidates"
OWNER = bytes.fromhex(json.loads((FIXTURES / "issue82_099e_status.json").read_text())["response_hex"])
MANYI_FIXTURE = json.loads((FIXTURES / "issue121_099e_status.json").read_text())
MANYI_8KW = bytes.fromhex(MANYI_FIXTURE["response_hex"])
REFERENCE = bytes.fromhex(json.loads((FIXTURES / "fivestar_vphb_status.json").read_text())["response_hex"])


class Replay:
    connected = True

    def __init__(self, response=OWNER):
        self.response = response
        self.calls = []

    async def async_send_payload(self, payload, *, route, request_timeout=None):
        assert payload == STATUS_REQUEST
        assert route == EybondLinkRoute(devcode=1, collector_addr=255)
        self.calls.append((payload, route, request_timeout))
        if isinstance(self.response, BaseException):
            raise self.response
        return self.response

    def select_payload_route(self, *args, **kwargs):
        raise AssertionError("No implicit raw/AT route change")


class PayloadTests(unittest.TestCase):
    def check_sample(self, raw, expected, active_flags):
        values = VphbStatus(raw).values()
        flags = {key for key, value in values.items() if type(value) is bool}
        self.assertEqual(len(flags), 29)
        self.assertEqual({key for key in flags if values[key]}, active_flags)
        self.assertEqual({k: v for k, v in values.items() if k not in flags}, expected)

    def test_public_sample(self):
        self.assertEqual(len(REFERENCE), 78)
        self.check_sample(REFERENCE, {
            "protocol_id": PROTOCOL_ID,
            "grid_voltage": 235.4, "grid_frequency": 49.9,
            "output_voltage": 230.3, "output_frequency": 50.0,
            "battery_voltage": 26.3, "battery_soc": 100,
            "load_percent": 18, "temperature": 36,
            "system_running_time": 1351.3,
            "pv_voltage": 75, "solar_charger_temperature": 31,
            "operating_mode": "Inverter", "controller_charging_current": 3,
            "inverter_version_main": 1, "inverter_version_secondary": 4, "machine_type_code": 30,
            "inverter_status_code": 20, "reported_battery_count": 2, "controller_version_main": 1,
            "controller_version_secondary": 1, "controller_status_code": 20,
        }, {"solar_controller_connected", "solar_controller_charging"})

    def test_owner_sample_is_offline_arithmetic_not_hardware_qualification(self):
        self.assertEqual(len(OWNER), 84)
        self.check_sample(OWNER, {
            "protocol_id": PROTOCOL_ID,
            "grid_voltage": 0, "grid_frequency": 0,
            "output_voltage": 230.2, "output_frequency": 50,
            "battery_voltage": 53.4, "battery_soc": 82,
            "load_percent": 4, "temperature": 22,
            "system_running_time": 5344.8,
            "pv_voltage": 0, "solar_charger_temperature": 16,
            "operating_mode": "Inverter", "controller_charging_current": 0,
            "inverter_version_main": 1, "inverter_version_secondary": 10, "machine_type_code": 100,
            "inverter_status_code": 20, "reported_battery_count": 4, "controller_version_main": 1,
            "controller_version_secondary": 1, "controller_status_code": 20,
        }, {"solar_controller_connected"})

    def test_manyi_8kw_extended_sample(self):
        self.assertEqual(len(MANYI_8KW), 86)
        self.check_sample(MANYI_8KW, {
            "protocol_id": PROTOCOL_ID,
            "grid_voltage": 0, "grid_frequency": 0,
            "output_voltage": 230.4, "output_frequency": 50,
            "battery_voltage": 53.4, "battery_soc": 56,
            "load_percent": 1, "temperature": 26,
            "system_running_time": 10196.7,
            "pv_voltage": 0, "solar_charger_temperature": 23,
            "operating_mode": "Inverter", "controller_charging_current": 0,
            "inverter_version_main": 1, "inverter_version_secondary": 12, "machine_type_code": 100,
            "inverter_status_code": 20, "reported_battery_count": 4, "controller_version_main": 1,
            "controller_version_secondary": 1, "controller_status_code": 20,
        }, {"solar_controller_connected"})

    def test_manyi_running_time_hour_rollover(self):
        # These are three-byte observations, not four new full captures.
        for reading in MANYI_FIXTURE["running_time_samples"]["readings"]:
            with self.subTest(time=reading["time"]):
                raw = bytearray(MANYI_8KW)
                raw[32:35] = bytes.fromhex(reading["hex"])
                raw[-1] = sum(raw[5:-1]) & 0xff
                self.assertEqual(VphbStatus(bytes(raw)).values()["system_running_time"], reading["hours"])

    def test_running_time_zero_and_invalid_fraction_are_distinct(self):
        for original in (REFERENCE, OWNER, MANYI_8KW):
            original_values = VphbStatus(original).values()
            for fraction, expected in ((0, 0.0), (9, 0.9), (10, None), (255, None)):
                with self.subTest(length=len(original), fraction=fraction):
                    raw = bytearray(original)
                    raw[32:35] = bytes((fraction, 0, 0))
                    raw[-1] = sum(raw[5:-1]) & 0xff
                    self.assertEqual(VphbStatus(bytes(raw)).values(),
                                     {**original_values, "system_running_time": expected})

    def test_independent_fields_sentinels_and_ambiguous_bits(self):
        for original in (REFERENCE, OWNER, MANYI_8KW):
            raw = bytearray(original)
            raw[5:14] = bytes(9)
            raw[8], raw[11], raw[13] = 0x28, 0x04, 0x40
            raw[27:31] = bytes((60, 50, 12, 255))
            raw[35], raw[41], raw[42] = 0xff, 7, 0xff
            raw[-1] = sum(raw[5:-1]) & 0xff
            values = VphbStatus(bytes(raw)).values()
            self.assertEqual((values["battery_soc"], values["load_percent"]), (60, 12))
            self.assertEqual(values["controller_charging_current"], 7)
            self.assertIsNone(values["temperature"])
            self.assertIsNone(values["solar_charger_temperature"])
            self.assertIsNone(values["operating_mode"])
            self.assertEqual({k for k, v in values.items() if v is True},
                             {"load_timeout_warning", "overload_fault", "current_sensing_fault"})
            for code, mode in ((4, "Standby"), (5, "Mains")):
                raw[35] = code
                raw[-1] = sum(raw[5:-1]) & 0xff
                self.assertEqual(VphbStatus(bytes(raw)).values()["operating_mode"], mode)

    def test_complete_raw_evidence_includes_all_extension_variants(self):
        for raw, extra_size in ((REFERENCE, 6), (OWNER, 12), (MANYI_8KW, 14)):
            evidence = VphbStatus(raw).evidence()
            self.assertEqual(bytes.fromhex(evidence["response_hex"]), raw)
            self.assertEqual(bytes.fromhex(evidence["vendor_window"]["payload_hex"]), raw[5:71])
            self.assertEqual(len(bytes.fromhex(evidence["unparsed_extension"]["payload_hex"])), extra_size)
            self.assertEqual(evidence["field_map_verification"], "experimental_replay_only")

    def test_reject_wrong_types_lengths_echo_nak_and_other_protocols(self):
        for raw in (None, OWNER.hex(), bytearray(OWNER), b"", OWNER[:-1], OWNER + b"\r",
                    OWNER * 2, OWNER[:72], REFERENCE[:72], STATUS_REQUEST, b"NAK\r",
                    b"(000.0 000.0 230.2 004 50.0 2.22 30.0 10000000\r"):
            with self.subTest(raw=raw), self.assertRaises(VphbError):
                VphbStatus(raw)

    def test_other_lengths_rejected_even_with_valid_header_and_checksum(self):
        for size in (85, 87):
            body = MANYI_8KW[5:size - 1]
            raw = b"VPHB" + bytes([size - 5]) + body + bytes([sum(body) & 255])
            with self.assertRaises(VphbError):
                VphbStatus(raw)

    def test_every_single_byte_corruption_rejected_including_unknown_tail(self):
        for original in (REFERENCE, OWNER, MANYI_8KW):
            for offset in range(len(original)):
                raw = bytearray(original)
                raw[offset] ^= 1
                with self.subTest(length=len(raw), offset=offset), self.assertRaises(VphbError):
                    VphbStatus(bytes(raw))

    def test_no_battery_factor_or_derived_power_from_capacity_load_or_pv(self):
        for raw in (REFERENCE, OWNER):
            values = VphbStatus(raw).values()
            self.assertEqual(values["battery_voltage"], int.from_bytes(raw[25:27], "little") / 10)
            self.assertNotIn("pv_current", values)
            self.assertNotIn("solar_charge_current", values)
            self.assertNotIn("battery_current", values)
            self.assertNotIn("serial_number", values)
            canonical = apply_canonical_measurements("eybond_099e", values)
            for key in ("pv_power", "output_power", "battery_power", "grid_power"):
                self.assertNotIn(key, canonical)
            self.assertFalse(derived_energy_descriptions_for_keys(tuple(values)))

    def test_schema_and_registration_are_manual_without_controls(self):
        driver = Eybond099EDriver()
        self.assertIn(driver.key, driver_options())
        self.assertEqual([d.key for d in iter_drivers(driver.key)], [driver.key])
        self.assertNotIn(driver.key, {d.key for d in iter_drivers("auto")})
        self.assertFalse(serial_is_stable(driver.key))
        self.assertEqual(driver.write_capabilities, ())
        self.assertFalse(driver.cloud_learning_supported)
        self.assertEqual(driver.support_marker().verification, "experimental_replay_only")
        keys = {d.key for d in driver.measurements}
        binary_keys = {d.key for d in driver.binary_sensors}
        self.assertTrue(keys.isdisjoint(binary_keys))
        self.assertEqual(keys | binary_keys, set(VphbStatus(OWNER).values()))
        runtime_keys = {d.key for d in measurements_for_runtime(driver_key=driver.key)}
        self.assertTrue(keys <= runtime_keys)


class DriverTests(unittest.IsolatedAsyncioTestCase):
    async def test_manyi_load_changes_on_the_same_session(self):
        driver, transport = Eybond099EDriver(), Replay(MANYI_8KW)
        inverter = await driver.async_probe(transport, driver.probe_targets[0])
        for sample, load, voltage, soc, temperature, hours in (
            ("low_hex", 1, 53.2, 45, 33, 10294.4),
            ("higher_hex", 26, 52.6, 44, 38, 10294.6),
        ):
            with self.subTest(sample=sample):
                raw = bytes.fromhex(MANYI_FIXTURE["load_samples"][sample])
                transport.response = raw
                result = await driver.async_read_values(transport, inverter)
                values = result.values
                self.assertEqual(values["load_percent"], load)
                self.assertEqual(values["battery_voltage"], voltage)
                self.assertEqual(values["battery_soc"], soc)
                self.assertEqual(values["temperature"], temperature)
                self.assertEqual(values["system_running_time"], hours)
                self.assertEqual(values["solar_charger_temperature"], 26)
                self.assertEqual(values["operating_mode"], "Inverter")
                self.assertEqual((values["grid_voltage"], values["pv_voltage"]), (0, 0))
                self.assertNotIn("output_power", values)
                evidence = result.diagnostics["vphb_status_evidence"]
                self.assertEqual(evidence["response_length"], 86)
                self.assertEqual(evidence["response_hex"], raw.hex())
                self.assertEqual(evidence["unparsed_extension"]["payload_hex"], MANYI_8KW[71:-1].hex())
        self.assertEqual(len(transport.calls), 3)  # One probe, two polls.

    async def test_actual_manual_detection_pipeline_never_uses_cloud_code_as_route(self):
        from custom_components.eybond_local.runtime.driver_detection import async_detect_inverter
        transport = Replay()
        context = await async_detect_inverter(transport, driver_hint="eybond_099e")
        self.assertEqual(context.inverter.driver_key, "eybond_099e")
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(context.inverter.probe_target.devcode, 1)
        self.assertEqual(context.inverter.probe_target.collector_addr, 255)
        self.assertEqual(context.inverter.serial_number, "")
        for key in (*VphbStatus(OWNER).values(), "response_hex"):
            if key != "protocol_id":
                self.assertNotIn(key, context.inverter.details)

    async def test_one_status_request_per_probe_poll_capture_and_no_writes(self):
        driver, transport = Eybond099EDriver(), Replay()
        inverter = await driver.async_probe(transport, driver.probe_targets[0])
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(inverter.capabilities, ())
        result = await driver.async_read_values(transport, inverter)
        self.assertEqual(result.mode, DriverReadMode.FULL)
        self.assertEqual(result.values, VphbStatus(OWNER).values())
        self.assertEqual(result.diagnostics["vphb_status_evidence"]["response_hex"], OWNER.hex())
        self.assertEqual(len(transport.calls), 2)
        capture = await driver.async_capture_support_evidence(transport, inverter)
        self.assertEqual(capture["responses_hex"], {"status": OWNER.hex()})
        self.assertEqual(capture["failures"], {})
        self.assertEqual(len(transport.calls), 3)
        with self.assertRaises(NotImplementedError):
            await driver.async_write_capability(transport, inverter, "anything", 1)
        self.assertEqual(len(transport.calls), 3)

    async def test_invalid_and_failed_reads_never_fallback_or_replay_old_values(self):
        driver, transport = Eybond099EDriver(), Replay()
        inverter = await driver.async_probe(transport, driver.probe_targets[0])
        state = {}
        await driver.async_read_values(transport, inverter, runtime_state=state)
        for response, error in ((b"", VphbError), (OWNER[:-1], VphbError),
                                (ConnectionError(), ConnectionError), (TimeoutError(), TimeoutError)):
            transport.response = response
            before = len(transport.calls)
            with self.subTest(response=response), self.assertRaises(error):
                await driver.async_read_values(transport, inverter, runtime_state=state)
            self.assertEqual(len(transport.calls), before + 1)
            self.assertIsNone(await driver.async_probe(transport, driver.probe_targets[0]))
        self.assertEqual(state, {})
        transport.response = REFERENCE
        self.assertEqual((await driver.async_read_values(transport, inverter)).values["battery_voltage"], 26.3)

    async def test_capture_preserves_rejected_packet_and_failure(self):
        driver, transport = Eybond099EDriver(), Replay()
        inverter = await driver.async_probe(transport, driver.probe_targets[0])
        transport.response = OWNER[:-1]
        capture = await driver.async_capture_support_evidence(transport, inverter)
        self.assertEqual(capture["responses_hex"]["status"], OWNER[:-1].hex())
        self.assertEqual(capture["failures"], {"status": "VphbError"})
        self.assertEqual(capture["response_length"], len(OWNER) - 1)
        self.assertEqual(len(transport.calls), 2)  # probe and capture, no poll retry
        self.assertNotIn("vphb_status_evidence", capture)

    async def test_cancel_propagates_from_probe_poll_and_capture(self):
        driver, transport = Eybond099EDriver(), Replay()
        inverter = await driver.async_probe(transport, driver.probe_targets[0])
        transport.response = asyncio.CancelledError()
        for call in (lambda: driver.async_probe(transport, driver.probe_targets[0]),
                     lambda: driver.async_read_values(transport, inverter),
                     lambda: driver.async_capture_support_evidence(transport, inverter)):
            with self.assertRaises(asyncio.CancelledError):
                await call()

    async def test_raw_route_is_rejected_before_any_transmission(self):
        transport = Replay()
        with self.assertRaisesRegex(VphbError, "requires_fc4"):
            await VphbSession(transport, RawSerialLinkRoute()).read_status()
        self.assertEqual(transport.calls, [])

    async def test_timeout_does_not_retry_probe_or_capture_or_hide_retired_link(self):
        from custom_components.eybond_local.link_transport import RetiredReadTimeout

        driver, transport = Eybond099EDriver(), Replay()
        target = driver.probe_targets[0]
        inverter = await driver.async_probe(transport, target)
        transport.calls.clear()
        transport.response = TimeoutError()
        self.assertIsNone(await driver.async_probe(transport, target))
        capture = await driver.async_capture_support_evidence(transport, inverter)
        self.assertEqual(capture["failures"], {"status": "TimeoutError"})
        self.assertEqual(len(transport.calls), 2)
        transport.response = RetiredReadTimeout()
        with self.assertRaises(RetiredReadTimeout):
            await driver.async_read_values(transport, inverter)

    async def test_hung_sender_is_cancelled_without_retry(self):
        cancelled = asyncio.Event()
        calls = []

        class Hung:
            async def async_send_payload(self, payload, *, route, request_timeout=None):
                calls.append(payload)
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()

        with self.assertRaisesRegex(TimeoutError, "^request_timeout$"):
            await VphbSession(Hung(), Eybond099EDriver.probe_targets[0].link_route, timeout=0.01).read_status()
        self.assertTrue(cancelled.is_set())
        self.assertEqual(calls, [STATUS_REQUEST])
