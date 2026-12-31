from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
import sys
import unittest


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from custom_components.eybond_local.drivers.pi30 import Pi30Driver, _apply_flag_command_case, _build_write_command
from custom_components.eybond_local.metadata.profile_loader import load_driver_profile
from custom_components.eybond_local.drivers.read_result import (
    DriverReadMode,
    DriverReadResult,
)
from custom_components.eybond_local.drivers.registry import driver_options, get_driver
from custom_components.eybond_local.models import CollectorInfo, ProbeTarget
from custom_components.eybond_local.payload.pi30 import Pi30Error, crc16_xmodem


async def _read_values(driver, *args, **kwargs):
    """Return the legacy broad projection used by these decoder tests."""

    result = await driver.async_read_values(*args, **kwargs)
    if isinstance(result, DriverReadResult):
        return {**result.values, **result.diagnostics}
    return result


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


class _FakeTransport:
    def __init__(
        self,
        responses: dict[tuple[int, int, str], str],
        *,
        missing_delays: dict[str, float] | None = None,
    ) -> None:
        self._responses = responses
        self._missing_delays = missing_delays or {}
        self.collector_info = CollectorInfo(remote_ip="192.168.1.14")
        self.connected = True
        self.commands: list[str] = []
        self.detection_evidence_providers = {}

    async def wait_until_connected(self, timeout: float) -> bool:
        return True

    async def wait_until_heartbeat(self, timeout: float) -> bool:
        return True

    async def async_send_payload(
        self,
        payload: bytes,
        *,
        route,
    ) -> bytes:
        command = payload[:-3].decode("ascii")
        self.commands.append(command)
        key = (route.devcode, route.collector_addr, command)
        if key not in self._responses:
            delay = self._missing_delays.get(command, 0)
            if delay > 0:
                await asyncio.sleep(delay)
            raise asyncio.TimeoutError()
        return _frame(self._responses[key])

    async def async_send_collector(self, *, fcode: int, payload: bytes = b"", devcode: int = 0, collector_addr: int = 1):
        raise NotImplementedError


VMII_11K_QPIRI = (
    "230.0 47.8 230.0 50.0 47.8 1000 1000 48.0 46.0 44.0 "
    "56.4 54.0 2 40 060 1 0 1 9 01 0 0 54.0 1 1"
)


class Pi30DriverTests(unittest.IsolatedAsyncioTestCase):
    async def test_sun_d_0956_detects_and_polls_with_unknown_parallel_limit(self):
        # Issue #117: the cloud profile is 0x0956, but the four local FC4
        # exchanges were captured on the collector's 0x0102 / 255 route.
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0102, collector_addr=255, device_addr=0)
        transport = _FakeTransport({
            (0x0102, 255, "QPI"): "PI30",
            (0x0102, 255, "QPIRI"): (
                "230.0 13.0 230.0 50.0 13.0 3000 3000 24.0 24.5 24.0 "
                "28.2 27.2 2 15 30 1 1 2 - 01 1 0 27.5 0 0"
            ),
            (0x0102, 255, "QPIGS"): (
                "236.0 50.0 236.0 50.0 0531 0438 017 450 27.22 000 100 "
                "0368 0000 000.0 26.54 00000 10011101 00 03 00000 100"
            ),
            (0x0102, 255, "QMOD"): "L",
        })
        inverter = await driver.async_probe(transport, target)
        self.assertIsNotNone(inverter)
        self.assertEqual(inverter.model_name, "PI30 3000")
        self.assertEqual(inverter.details["battery_rating_voltage"], 24.0)
        self.assertEqual(inverter.details["qpiri_field_count"], 25)
        self.assertIsNone(inverter.details["parallel_max_num"])
        self.assertEqual(inverter.details["machine_type_code"], 1)
        self.assertEqual(inverter.details["battery_redischarge_voltage"], 27.5)
        self.assertEqual(inverter.details["max_ac_charging_current"], 15)
        self.assertEqual(inverter.details["max_charging_current"], 30)
        # Readbacks alone aren't advertised charge-current choices.
        keys = {cap.key for cap in inverter.capabilities}
        self.assertNotIn("max_ac_charging_current", keys)
        self.assertNotIn("max_charging_current", keys)
        onboarding = await driver.async_read_onboarding_values(transport, inverter)
        live = await _read_values(driver, transport, inverter)
        for values in (onboarding, live):
            self.assertEqual(values["operating_mode_code"], "L")
            self.assertEqual(values["input_voltage"], 236.0)
            self.assertEqual(values["output_active_power"], 438)
            self.assertEqual(values["battery_voltage"], 27.22)
            self.assertEqual(values["battery_percent"], 100)
            self.assertIsNone(values["inverter_bus_temperature"])
            self.assertEqual(values["inverter_bus_temperature_raw"], 368)
        self.assertTrue(all(command.startswith("Q") for command in transport.commands))

    async def test_vmii_truncated_ratings_keep_wire_identity_and_live_watts(self):
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=1, device_addr=0)
        replies = {
            (0x0994, 1, "QPI"): "PI30",
            (0x0994, 1, "QMN"): "VMII-1000",
            (0x0994, 1, "QPIRI"): VMII_11K_QPIRI,
            (0x0994, 1, "QMOD"): "L",
            (0x0994, 1, "QPIGS"): (
                "230.0 50.0 230.0 50.0 1710 1623 014 377 52.60 000 080 "
                "0029 00.6 336.9 00.00 00000 10010000 00 00 00220 010"
            ),
        }
        transport = _FakeTransport(replies)
        inverter = await driver.async_probe(transport, target)
        self.assertEqual(inverter.model_name, "VMII-1000")
        self.assertEqual(inverter.details["model_number"], "VMII-1000")
        self.assertEqual(inverter.details["pi30_reported_output_rating_active_power"], 1000)
        self.assertEqual(inverter.details["pi30_reported_output_rating_apparent_power"], 1000)
        self.assertEqual(inverter.details["output_rating_active_power"], 11000)
        self.assertEqual(inverter.details["output_rating_apparent_power"], 11000)
        self.assertEqual(inverter.profile_name, "pi30_ascii/models/smartess_0925_compat.json")
        self.assertEqual(transport.commands.count("QPIRI"), 1)
        live = await _read_values(driver, transport, inverter)
        self.assertEqual(live["output_active_power"], 1623)
        self.assertNotIn("output_rating_active_power", live)

        # A previous detection without QMN would have generated PI30 1000.
        del replies[0x0994, 1, "QMN"]
        old = await driver.async_probe(_FakeTransport(replies), target)
        self.assertEqual(old.model_name, "PI30 1000")
        self.assertTrue(driver.model_name_refines(old, inverter))
        self.assertFalse(driver.model_name_refines(replace(old, model_name="PI30 11000"), inverter))

    async def test_vmii_rating_not_inferred_from_name_or_va_alone(self):
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=1, device_addr=0)
        for model, qpiri in (
            ("VMII-1000", VMII_11K_QPIRI.replace("47.8", "04.3")),
            ("VMII-1000", VMII_11K_QPIRI.replace("47.8", "04.3", 1)),
            ("VMII-1000", VMII_11K_QPIRI.replace("48.0", "24.0")),
            ("VMII-1000", VMII_11K_QPIRI.replace("1000 1000", "11000 1000")),
            ("VMII-1000", VMII_11K_QPIRI + " 46.0 10 44.0"),
            ("OTHER", VMII_11K_QPIRI),
        ):
            with self.subTest(model=model, qpiri=qpiri):
                inverter = await driver.async_probe(_FakeTransport({
                    (0x0994, 1, "QPI"): "PI30",
                    (0x0994, 1, "QMN"): model,
                    (0x0994, 1, "QPIRI"): qpiri,
                }), target)
                self.assertEqual(inverter.details["output_rating_active_power"], 1000)
                self.assertEqual(inverter.details["output_rating_apparent_power"], int(qpiri.split()[5]))

    def test_explicit_flag_case_preserves_default_and_exact_nonflag_commands(self):
        for profile_name, default_letter in (
            ("pi30_ascii/models/smartess_0925_compat.json", "A"),
            ("pi30_ascii/models/pi30_max.json", "a"),
        ):
            profile = load_driver_profile(profile_name)
            cap = profile.get_capability("buzzer_enabled")
            for value, prefix in ((0, "PD"), (1, "PE")):
                command = _build_write_command(cap, value)
                self.assertEqual(_apply_flag_command_case(cap, command, "profile"), prefix + default_letter)
                self.assertEqual(_apply_flag_command_case(cap, command, "lower"), prefix + "a")
                self.assertEqual(_apply_flag_command_case(cap, command, "upper"), prefix + "A")
                self.assertEqual(_build_write_command(cap, value), prefix + default_letter)
            for command in ("CUSTOM0", "PEAB", "PEb", "PEA0"):
                self.assertEqual(_apply_flag_command_case(cap, command, "lower"), command)
            numeric = profile.get_capability("battery_bulk_voltage")
            command = _build_write_command(numeric, 279)
            self.assertEqual(_apply_flag_command_case(numeric, command, "lower"), command)
            learned = replace(cap, experimental=True, metadata_scope="device")
            self.assertEqual(_apply_flag_command_case(learned, "PEA", "lower"), "PEA")
        for invalid in (None, [], True, "LOWER", "guess"):
            with self.assertRaisesRegex(ValueError, "invalid_pi30_flag_command_case"):
                _apply_flag_command_case(cap, "PEa", invalid)

    async def test_issue58_profile_can_explicitly_use_lowercase_buzzer_and_backlight(self):
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0102, collector_addr=255, device_addr=0)
        transport = _FakeTransport({
            (0x0102, 255, "QPI"): "PI30",
            (0x0102, 255, "QPIRI"): "220.0 14.5 220.0 60.0 13.9 3200 3000 24.0 22.0 24.0 28.8 27.0 2 10 050 1 0 2 6 01 0 0 00.0 0 1",
            (0x0102, 255, "QFLAG"): "EbzDajkuvxy",
            **{(0x0102, 255, command): "ACK" for command in ("PEa", "PDa", "PEx", "PDx")},
        })
        inverter = await driver.async_probe(transport, target)
        self.assertIsNotNone(inverter)
        self.assertEqual(inverter.profile_name, "pi30_ascii/models/smartess_0925_compat.json")
        transport.commands.clear()
        for key in ("buzzer_enabled", "lcd_backlight_enabled"):
            for value in (True, False):
                await driver.async_write_capability(
                    transport, inverter, key, value,
                    runtime_state={"pi30_flag_command_case": "lower"},
                )
        self.assertEqual(transport.commands, ["PEa", "PDa", "PEx", "PDx"])

    async def test_generic_pi30_uses_own_current_choices_without_retail_guess(self):
        """Issue58 response shapes; identity is deliberately synthetic/absent."""
        target = ProbeTarget(devcode=0x0994, collector_addr=1, device_addr=0)
        replies = {
            "QPI": "PI30", "QID": "NAK", "QSID": "NAK", "QMN": "NAK",
            "QPIRI": "220.0 14.5 220.0 60.0 13.9 3200 3000 24.0 25.3 24.0 28.7 27.0 2 10 050 1 0 2 6 01 0 0 00.0 0 1",
            "QFLAG": "EabxzDjkuvy",
            "QMCHGCR": "010 020 030 040 050 060 070 080 090 100 110",
            "QMUCHGCR": "002 010 020 030 040 050 060 070 080",
            "MCHGC040": "ACK", "MUCHGC002": "ACK", "PDA": "NAK",
        }
        transport = _FakeTransport({(target.devcode, 1, k): v for k, v in replies.items()})
        driver = Pi30Driver()
        inverter = await driver.async_probe(transport, target)
        self.assertIsNotNone(inverter)
        self.assertEqual(inverter.model_name, "PI30 3000")
        caps = {cap.key: cap for cap in inverter.capabilities}
        for key in ("max_charging_current", "max_ac_charging_current"):
            self.assertFalse(caps[key].tested)
            self.assertEqual(caps[key].provenance, "doc_backed")
        self.assertEqual(list(caps["max_charging_current"].enum_value_map), list(range(10, 111, 10)))
        self.assertEqual(list(caps["max_ac_charging_current"].enum_value_map), [2, *range(10, 81, 10)])
        self.assertEqual(inverter.details["max_charging_current"], 50)
        self.assertTrue(all(command.startswith("Q") for command in transport.commands))
        self.assertEqual(await driver.async_write_capability(
            transport, inverter, "max_charging_current", "40 A",
        ), "40 A")
        self.assertEqual(await driver.async_write_capability(
            transport, inverter, "max_ac_charging_current", "2 A",
        ), "2 A")
        before = len(transport.commands)
        with self.assertRaises(ValueError):
            await driver.async_write_capability(transport, inverter, "max_charging_current", "120 A")
        self.assertEqual(len(transport.commands), before)
        # A reported flag does not prove that the write is accepted.
        with self.assertRaises(Pi30Error):
            await driver.async_write_capability(transport, inverter, "buzzer_enabled", False)

    async def test_probe_uses_optional_smartess_evidence_provider(self) -> None:
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "553555355535552",
                (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
            }
        )
        calls = []

        async def _smartess_provider(action):
            calls.append(action.key)
            return {"protocol_asset_id": "0925"}

        transport.detection_evidence_providers = {
            "smartess.protocol_asset": _smartess_provider,
        }

        inverter = await Pi30Driver().async_probe(transport, target)

        assert inverter is not None
        self.assertEqual(calls, ["pi30.smartess.asset"])
        self.assertEqual(
            inverter.details["catalog_detection"]["candidate_keys"],
            ["pi30_smartess_query_0925_compatible"],
        )
        self.assertEqual(
            inverter.details["catalog_detection"]["surface_key"],
            "pi30_default_full",
        )

    async def test_probe_detects_pi30_inverter(self) -> None:
        driver = Pi30Driver()
        self.assertEqual(driver.profile_name, "pi30_ascii/models/smartess_0925_compat.json")
        self.assertEqual(driver.register_schema_name, "pi30_ascii/models/smartess_0925_compat.json")
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "553555355535552",
                (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                (0x0994, 0x01, "QFLAG"): "EazDbjkuvxy",
                (0x0994, 0x01, "QVFW"): "00012.09",
            }
        )

        inverter = await driver.async_probe(transport, target)

        assert inverter is not None
        self.assertEqual(inverter.driver_key, "pi30")
        self.assertEqual(inverter.protocol_family, "pi30")
        self.assertEqual(inverter.serial_number, "553555355535552")
        self.assertEqual(inverter.model_name, "PI30 4200")
        self.assertEqual(inverter.variant_key, "default")
        self.assertEqual(inverter.profile_name, "pi30_ascii/models/smartess_0925_compat.json")
        self.assertEqual(inverter.register_schema_name, "pi30_ascii/models/smartess_0925_compat.json")
        self.assertEqual(inverter.details["battery_type"], "User")
        self.assertEqual(inverter.details["output_source_priority"], "SBU first")
        self.assertEqual(inverter.details["machine_type"], "Hybrid")
        self.assertTrue(inverter.details["buzzer_enabled"])
        self.assertNotIn("main_cpu_firmware_version", inverter.details)
        self.assertNotIn("QVFW", transport.commands)
        self.assertEqual(inverter.details["catalog_detection"]["resolution"], "family")
        self.assertEqual(driver.profile_metadata.source_name, "pi30_ascii/models/smartess_0925_compat.json")
        self.assertEqual(driver.register_schema_metadata.source_name, "pi30_ascii/models/smartess_0925_compat.json")
        self.assertEqual(driver.measurements, driver.register_schema_metadata.measurement_descriptions)
        self.assertEqual(driver.binary_sensors, driver.register_schema_metadata.binary_sensor_descriptions)
        self.assertTrue(any(cap.key == "output_source_priority" for cap in inverter.capabilities))
        self.assertTrue(any(cap.key == "battery_bulk_voltage" for cap in inverter.capabilities))

    async def test_known_placeholder_is_diagnostic_not_canonical_identity(self) -> None:
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "55355535553555",
                (0x0994, 0x01, "QPIRI"): "230.0 18.2 230.0 50.0 18.2 4200 4200 24.0 23.0 22.4 29.2 27.2 2 070 100 1 0 1 1 01 0 0 27.0 0 1 23.0 10 22.0",
            }
        )

        inverter = await Pi30Driver().async_probe(transport, target)

        assert inverter is not None
        self.assertEqual(inverter.variant_key, "default")
        self.assertEqual(inverter.serial_number, "")
        self.assertEqual(
            inverter.details["reported_serial_number"],
            "55355535553555",
        )
        self.assertEqual(inverter.details["serial_identity_source"], "qid")
        self.assertEqual(inverter.details["serial_identity_trust"], "untrusted")
        self.assertEqual(
            inverter.details["serial_identity_reason"],
            "known_placeholder",
        )
        self.assertNotIn("QSID", transport.commands)

    async def test_qsid_replaces_untrusted_qid_for_pi30_max(self) -> None:
        target = ProbeTarget(devcode=0x0994, collector_addr=0xFF, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0xFF, "QPI"): "PI30",
                (0x0994, 0xFF, "QID"): "55355535553555",
                (0x0994, 0xFF, "QSID"): "20ABC12345678901234567",
                (0x0994, 0xFF, "QPIRI"): "230.0 26.9 230.0 50.0 26.9 6200 6200 48.0 46.0 42.0 56.4 54.0 2 030 010 1 1 1 1 01 0 0 54.0 0 1 46.0 10 44.0",
                (0x0994, 0xFF, "QPIGS"): "224.5 49.9 224.5 49.9 0314 0210 005 377 01.60 000 000 0029 00.6 336.9 00.00 00000 10010000 00 00 00220 010",
                (0x0994, 0xFF, "QFLAG"): "ExzDabjkuvygld",
                (0x0994, 0xFF, "QPIWS"): "00000000000000000000000000000000",
            }
        )

        inverter = await Pi30Driver().async_probe(transport, target)

        assert inverter is not None
        self.assertEqual(inverter.serial_number, "ABC12345678901234567")
        self.assertEqual(
            inverter.details["reported_serial_number"],
            "ABC12345678901234567",
        )
        self.assertEqual(inverter.details["serial_identity_source"], "qsid")
        self.assertEqual(inverter.details["serial_identity_trust"], "trusted")

    async def test_trusted_qid_does_not_pay_qsid_timeout(self) -> None:
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "8092809280929054",
                (0x0994, 0x01, "QPIRI"): "230.0 26.9 230.0 50.0 26.9 6200 6200 48.0 46.0 42.0 56.4 54.0 2 030 010 1 1 1 1 01 0 0 54.0 0 1 46.0 10 44.0",
                (0x0994, 0x01, "QPIWS"): "00000000000000000000000000000000",
            }
        )

        inverter = await Pi30Driver().async_probe(transport, target)

        assert inverter is not None
        self.assertEqual(inverter.serial_number, "8092809280929054")
        self.assertEqual(inverter.details["serial_identity_source"], "qid")
        self.assertEqual(inverter.details["serial_identity_trust"], "trusted")
        self.assertNotIn("QSID", transport.commands)

    async def test_serial_queries_are_optional_for_pi30_detection(self) -> None:
        target = ProbeTarget(devcode=0x0994, collector_addr=0xFF, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0xFF, "QPI"): "PI30",
                (0x0994, 0xFF, "QPIRI"): "230.0 26.9 230.0 50.0 26.9 6200 6200 48.0 46.0 42.0 56.4 54.0 2 030 010 1 1 1 1 01 0 0 54.0 0 1 46.0 10 44.0",
                (0x0994, 0xFF, "QPIGS"): "224.5 49.9 224.5 49.9 0314 0210 005 377 01.60 000 000 0029 00.6 336.9 00.00 00000 10010000 00 00 00220 010",
                (0x0994, 0xFF, "QFLAG"): "ExzDabjkuvygld",
                (0x0994, 0xFF, "QPIWS"): "00000000000000000000000000000000",
            }
        )

        inverter = await Pi30Driver().async_probe(transport, target)

        assert inverter is not None
        self.assertEqual(inverter.model_name, "PI30 6200")
        self.assertEqual(inverter.serial_number, "")
        self.assertEqual(inverter.details["serial_identity_trust"], "unavailable")
        self.assertEqual(
            inverter.details["serial_identity_reason"],
            "serial_query_unavailable",
        )
        self.assertIn("QID", transport.commands)
        self.assertIn("QSID", transport.commands)

    async def test_probe_scales_numeric_capabilities_for_24v_units(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        inverter = await driver.async_probe(
            _FakeTransport(
                {
                    (0x0994, 0x01, "QPI"): "PI30",
                    (0x0994, 0x01, "QID"): "553555355535552",
                    (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                }
            ),
            target,
        )

        assert inverter is not None
        capabilities = {cap.key: cap for cap in inverter.capabilities}
        self.assertEqual(capabilities["battery_bulk_voltage"].native_minimum, 24.0)
        self.assertEqual(capabilities["battery_bulk_voltage"].native_maximum, 29.2)
        self.assertEqual(capabilities["battery_under_voltage"].native_minimum, 20.0)
        self.assertEqual(capabilities["battery_under_voltage"].native_maximum, 24.0)

    async def test_probe_maps_vmii_model_number_to_display_name(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "553555355535552",
                (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                (0x0994, 0x01, "QMN"): "VMII-NXPW5KW",
            }
        )

        inverter = await driver.async_probe(transport, target)

        assert inverter is not None
        self.assertEqual(inverter.model_name, "PI30 VMII-NXPW5KW")
        self.assertEqual(inverter.details["model_number"], "VMII-NXPW5KW")
        self.assertEqual(inverter.profile_name, "pi30_ascii/models/vmii_nxpw5kw.json")
        self.assertEqual(inverter.register_schema_name, "pi30_ascii/models/vmii_nxpw5kw.json")

    async def test_yingfa_6200_support_archive_replays_as_pi30_max(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0xFF, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0xFF, "QPI"): "PI30",
                (0x0994, 0xFF, "QID"): "8092809280929054",
                (0x0994, 0xFF, "QPIRI"): (
                    "230.0 26.9 230.0 50.0 26.9 6200 6200 48.0 46.0 42.0 "
                    "56.4 54.0 2 030 010 1 1 1 1 01 0 0 54.0 0 1 46.0 10 44.0"
                ),
                (0x0994, 0xFF, "QMN"): "VMII-NXPW5KW",
                (0x0994, 0xFF, "QFLAG"): "ExzDabjkuvygld",
                (0x0994, 0xFF, "QMOD"): "L",
                (0x0994, 0xFF, "QPIWS"): "00000000000000000000000000000000",
                (0x0994, 0xFF, "QPIGS"): (
                    "224.5 49.9 224.5 49.9 0314 0210 005 377 01.60 000 000 "
                    "0029 00.6 336.9 00.00 00000 10010000 00 00 00220 010"
                ),
                (0x0994, 0xFF, "QVFW"): "VERFW:00074.09",
                (0x0994, 0xFF, "QVFW2"): "VERFW2:00000.00",
                (0x0994, 0xFF, "Q1"): "01 00 00 000 027 008 029 00 00 000 0030 0000 11",
            }
        )

        inverter = await driver.async_probe(transport, target)

        assert inverter is not None
        # Firmware-scoped refinement now reads QMN/QVFW, but this older
        # firmware must retain its original MAX controls.
        self.assertEqual(inverter.model_name, "VMII-NXPW5KW")
        self.assertEqual(inverter.variant_key, "pi30_max")
        self.assertEqual(inverter.profile_name, "pi30_ascii/models/pi30_max.json")
        self.assertEqual(inverter.register_schema_name, "pi30_ascii/models/pi30_max.json")
        self.assertEqual(inverter.details["output_rating_active_power"], 6200)

        from custom_components.eybond_local.runtime.hub.common import _inverter_identities_conflict

        # This support replay used to keep the generated power label forever
        # when no canonical serial was stored (#6). The QMN label is stronger
        # evidence, but does not authorize selecting another control surface.
        old_responses = {key: value for key, value in transport._responses.items() if key[2] != "QMN"}
        generic = await driver.async_probe(_FakeTransport(old_responses), target)
        self.assertIsNotNone(generic)
        self.assertEqual(generic.model_name, "PI30 6200")
        self.assertEqual(generic.profile_name, inverter.profile_name)
        durable = replace(generic, serial_number="", details={})
        live = replace(inverter, serial_number="")
        self.assertFalse(_inverter_identities_conflict(durable, live))
        self.assertTrue(_inverter_identities_conflict(
            durable, replace(live, profile_name="pi30_ascii/models/vmii_nxpw5kw.json"),
        ))

        values = await _read_values(driver, transport, inverter)
        self.assertEqual(values["operating_mode"], "Line")
        self.assertEqual(values["output_active_power"], 210)
        self.assertEqual(values["battery_voltage"], 1.6)
        self.assertEqual(values["pv_input_voltage"], 336.9)

    async def test_probe_selects_vmii_model_overlay_when_model_number_matches(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "553555355535552",
                (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 5000 5000 48.0 54.0 42.0 56.4 54.0 2 30 80 0 2 2 1 10 0 0 54.0 0 1",
                (0x0994, 0x01, "QMN"): "VMII-NXPW5KW",
            }
        )

        inverter = await driver.async_probe(transport, target)

        assert inverter is not None
        self.assertEqual(inverter.model_name, "PI30 VMII-NXPW5KW")
        self.assertEqual(inverter.variant_key, "vmii_nxpw5kw")
        self.assertEqual(inverter.profile_name, "pi30_ascii/models/vmii_nxpw5kw.json")
        self.assertEqual(inverter.register_schema_name, "pi30_ascii/models/vmii_nxpw5kw.json")

    async def test_victor_6200_vmii_rating_and_telemetry_do_not_infer_retail_brand(self) -> None:
        """Issue54 response shape, with a synthetic serial and no live writes."""
        from custom_components.eybond_local.metadata.profile_loader import load_driver_profile

        target = ProbeTarget(devcode=0x0994, collector_addr=1, device_addr=0)
        replies = {
            "QPI": "PI30", "QID": "99000000000054", "QMN": "VMII-NXPW5KW",
            "QPIRI": "230.0 26.9 230.0 50.0 26.9 6200 6200 48.0 46.0 42.0 55.2 54.6 2 030 030 1 0 1 1 01 0 0 54.0 0 1",
            "QFLAG": "EabkuxzDjvy", "QMOD": "L",
            "QPIWS": "10000000000000000000000000000000",
            "QVFW": "VERFW:00021.12", "QVFW2": "VERFW2:00000.00",
            "QPIGS": "232.1 50.0 232.1 50.0 0440 0227 007 429 54.60 000 100 0043 00.0 000.0 00.00 00000 00010101 00 00 00000 110",
            "Q1": "00 00 00 000 042 030 043 00 00 000 0030 0000 13",
            "QVFW3": "NAK", "QET": "NAK", "QLT": "NAK", "QT": "NAK",
        }
        transport = _FakeTransport({(target.devcode, target.collector_addr, k): v for k, v in replies.items()})
        driver = Pi30Driver()
        inverter = await driver.async_probe(transport, target)
        self.assertIsNotNone(inverter)
        self.assertEqual(inverter.model_name, "PI30 VMII-NXPW5KW")
        self.assertEqual(inverter.variant_key, "vmii_nxpw5kw")
        self.assertEqual(inverter.details["output_rating_active_power"], 6200)
        self.assertEqual(inverter.details["battery_rating_voltage"], 48)
        profile = load_driver_profile("pi30_ascii/models/vmii_nxpw5kw.json")
        self.assertEqual({c.key for c in inverter.capabilities}, {c.key for c in profile.capabilities})
        values = await _read_values(driver, transport, inverter)
        self.assertEqual(values["battery_voltage"], 54.6)
        self.assertEqual(values["output_active_power"], 227)
        self.assertEqual(values["operating_mode"], "Line")
        self.assertTrue(all(command.startswith("Q") for command in transport.commands))

    async def test_vmii_partial_archive_keeps_qmod_q1_without_inventing_qpigs(self) -> None:
        """Issue59 response shape; no serial, brand or rating inferred from cloud labels."""
        target = ProbeTarget(devcode=0x0994, collector_addr=1, device_addr=0)
        replies = {
            "QPI": "PI30", "QID": "NAK", "QSID": "NAK", "QMN": "VMII-NXPW5KW",
            "QPIRI": (
                "230.0 44.3 230.0 50.0 44.3 0200 0200 48.0 48.0 46.0 "
                "56.5 52.0 4 080 080 0 2 0 1 01 0 0 54.0 0 1 48.0 10 44.0"
            ),
            "QMOD": "B", "Q1": "01 00 59 000 037 023 044 00 00 000 0100 0000 12",
            "QPIGS": "NAK", "QFLAG": "", "QPIWS": "",
            "QVFW": "NAK", "QVFW2": "NAK", "QVFW3": "NAK",
            "QET": "NAK", "QLT": "NAK", "QT": "NAK",
        }
        transport = _FakeTransport({(target.devcode, target.collector_addr, k): v for k, v in replies.items()})
        driver = Pi30Driver()
        inverter = await driver.async_probe(transport, target)
        self.assertIsNotNone(inverter)
        self.assertEqual(inverter.variant_key, "vmii_nxpw5kw")
        self.assertEqual(inverter.model_name, "PI30 VMII-NXPW5KW")
        self.assertEqual(inverter.serial_number, "")
        state = {}
        for now in (100, 110, 120, 300):
            result = await driver.async_read_values(
                transport, inverter, runtime_state=state,
                poll_interval=10, now_monotonic=now,
            )
            self.assertEqual(result.values["operating_mode"], "Battery")
            self.assertEqual(result.values["inverter_temperature"], 37)
            self.assertEqual(result.values["fan_speed"], 100)
            for key in ("battery_voltage", "output_active_power", "pv_input_power"):
                self.assertNotIn(key, result.values)
                self.assertIn(key, result.removed_keys)
            self.assertNotIn("QPIGS", result.diagnostics.get("driver_unsupported_commands", ""))
        self.assertTrue(all(command.startswith("Q") for command in transport.commands))

    async def test_probe_collects_variant_detection_facts(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "553555355535552",
                (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 5000 5000 48.0 54.0 42.0 56.4 54.0 2 30 80 0 2 2 1 10 0 0 54.0 0 1 120 1 80",
                (0x0994, 0x01, "QFLAG"): "EadzDbjkuvxy",
                (0x0994, 0x01, "QPIGS"): "239.5 49.9 239.5 49.9 0927 0924 015 396 26.60 000 100 0028 002.2 315.9 00.00 00000 00010000 00 00 00665 000",
                (0x0994, 0x01, "QPIWS"): "000000000000000000000000000000000000",
            }
        )

        inverter = await driver.async_probe(transport, target)

        assert inverter is not None
        self.assertEqual(inverter.details["qpiri_field_count"], 28)
        self.assertEqual(inverter.details["qpiws_bit_count"], 36)
        self.assertNotIn("QMOD", transport.commands)
        self.assertEqual(inverter.variant_key, "pi30_pip_gk")

    async def test_probe_bounds_optional_model_number_timeout(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "55355535553555",
                (0x0994, 0x01, "QPIRI"): "230.0 18.2 230.0 50.0 18.2 4200 3500 24.0 23.0 22.2 28.4 27.2 2 40 060 1 0 2 2 01 0 0 26.5 0 1",
                (0x0994, 0x01, "QPIGS"): "209.7 50.0 209.7 50.0 0042 0012 001 430 27.20 001 100 0036 0000 000.0 00.00 00000 00010101 00 00 00000 110",
                (0x0994, 0x01, "QPIWS"): "00000000000000000000000000000000",
                (0x0994, 0x01, "QFLAG"): "EbxzDajkuvy",
            },
            missing_delays={"QMN": 10.0},
        )

        inverter = await asyncio.wait_for(
            driver.async_probe(transport, target),
            timeout=4.0,
        )

        assert inverter is not None
        self.assertEqual(inverter.driver_key, "pi30")
        self.assertEqual(inverter.serial_number, "")
        self.assertEqual(inverter.details["serial_identity_trust"], "untrusted")
        self.assertIn("QMN", transport.commands)
        self.assertIn("QID", transport.commands)
        timings = inverter.details["catalog_detection"]["probe_actions"]["timings"]
        self.assertTrue(timings)
        timing_by_command = {
            item.get("command"): item
            for item in timings
            if item.get("command")
        }
        self.assertNotIn("QID", timing_by_command)
        self.assertEqual(timing_by_command["QMN"]["outcome"], "failed")
        self.assertIn(timing_by_command["QMN"].get("error"), {"timeout", "Pi30Error"})
        self.assertEqual(
            inverter.details["catalog_detection"]["probe_actions"]["failed"],
            ["pi30.qmn"],
        )

    async def test_warning_bit_meaning_depends_on_bound_schema_and_nominal_battery(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(0x0994, 1, 0)
        replies = {
            "QPI": "PI30", "QID": "NAK", "QFLAG": "EakuxyzlDbjvgd",
            "QPIRI": ("230.0 31.3 230.0 60.0 31.3 7200 7200 48.0 51.0 44.0 56.4 54.0 "
                      "0 10 010 0 0 2 9 01 0 0 54.0 0 1 480 0 000"),
            "QMOD": "L", "QPIWS": "00000100000000000000000000000000",
            "QPIGS": ("239.5 49.9 239.5 49.9 0927 0924 015 396 52.60 000 100 0028 "
                      "002.2 315.9 00.00 00000 00010000 00 00 00665 000"),
        }
        transport = _FakeTransport({(0x0994, 1, k): v for k, v in replies.items()})
        inverter = await driver.async_probe(transport, target)
        self.assertEqual(inverter.variant_key, "pi30_max")
        for profile, nominal, index, expected in (
            ("pi30_max", 48, 5, "Line fail warning"),
            ("pi30_max", 48, 15, "Battery derating warning"),
            ("pi30_max", 24, 16, "Overload"),
            ("pi30_max", 24, 31, "Unknown alarm bit 31"),
            ("pi30_max", None, 31, "Unknown alarm bit 31"),
            ("pi30_max", 48, 31, "Battery weak warning"),
            ("pi30_max", 48, 35, "Battery equalization warning"),
            ("pi30_pip_gk", 48, 15, "Battery derating warning"),
            ("pi30_pip_gk", 48, 24, "Battery short fault"),
            ("pi30_pip_gk", 48, 31, "Fault code bit 31"),
            ("default", 48, 15, "Unknown alarm bit 15"),
            ("default", 48, 27, "MPPT overload fault"),
            *(("pi30_max", 48, i, f"Unknown alarm bit {i}") for i in (*range(24, 31), 33, 34)),
        ):
            with self.subTest(profile=profile, nominal=nominal, index=index):
                bound = replace(
                    inverter, variant_key=profile, register_schema_name=f"pi30_ascii/models/{profile}.json",
                    details={**inverter.details, "battery_rating_voltage": nominal},
                )
                bits = ("0" * index + "1").ljust(32 if index < 32 and profile != "pi30_pip_gk" else 36, "0")
                transport._responses[(0x0994, 1, "QPIWS")] = bits
                transport.commands.clear()
                values = await _read_values(driver, transport, bound, runtime_state={})
                self.assertTrue(values["alarm_active"])
                self.assertEqual(values["alarm_bits_raw"], bits)
                self.assertEqual(values["alarm_status"], expected)
                self.assertEqual(transport.commands.count("QPIWS"), 1)
                self.assertTrue(all(cmd.startswith("Q") for cmd in transport.commands))

    async def test_invalid_clock_keeps_totals_without_dated_queries(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=1, device_addr=0)
        replies = {
            "QPI": "PI30", "QID": "NAK", "QFLAG": "EakuxyzlDbjvgd",
            "QPIRI": ("230.0 31.3 230.0 60.0 31.3 7200 7200 48.0 51.0 44.0 56.4 54.0 "
                      "0 10 010 0 0 2 9 01 0 0 54.0 0 1 480 0 000"),
            "QMOD": "L", "QPIWS": "00000000000000000000000000000000",
            "QPIGS": ("239.5 49.9 239.5 49.9 0927 0924 015 396 52.60 000 100 0028 "
                      "002.2 315.9 00.00 00000 00010000 00 00 00665 000"),
            "QT": "20260407113059", "QET": "01234567", "QLT": "00123000",
            "QEY2026": "00010000", "QEM202604": "00009000", "QED20260407": "00000001",
            "QLY2026": "00015000", "QLM202604": "00003000", "QLD20260407": "00000000",
        }
        transport = _FakeTransport({(0x0994, 1, k): v for k, v in replies.items()})
        inverter = await driver.async_probe(transport, target)
        self.assertEqual(inverter.variant_key, "pi30_max")
        values = await _read_values(driver, transport, inverter)
        self.assertIn("pv_generation_day", values)

        # An unset inverter clock must not turn into six queries for year zero.
        replies["QT"] = "00000000000000"
        bad_clock = _FakeTransport({(0x0994, 1, k): v for k, v in replies.items()})
        totals = await _read_values(driver, bad_clock, inverter)
        self.assertIn("QT", bad_clock.commands)
        self.assertEqual(totals["pv_generation_sum"], values["pv_generation_sum"])
        self.assertEqual(totals["ac_in_generation_sum"], values["ac_in_generation_sum"])
        self.assertFalse(any(q.startswith(("QEY", "QEM", "QED", "QLY", "QLM", "QLD"))
                             for q in bad_clock.commands))

    async def test_read_values_decodes_live_metrics(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPIGS"): "239.5 49.9 239.5 49.9 0927 0924 015 396 26.60 000 100 0028 002.2 315.9 00.00 00000 00010000 00 00 00665 000",
                (0x0994, 0x01, "QMOD"): "L",
                (0x0994, 0x01, "QPIWS"): "00000100000000000000000000000000",
                (0x0994, 0x01, "Q1"): "00001 16971 01 00 00 026 033 022 029 02 00 000 0036 0000 0000 49.95 10 0 060 030 100 030 58.40 000 120 0 0000",
                (0x0994, 0x01, "QET"): "12345",
                (0x0994, 0x01, "QLT"): "2345",
                (0x0994, 0x01, "QT"): "20260407113059",
                (0x0994, 0x01, "QEY2026"): "456",
                (0x0994, 0x01, "QEM202604"): "78",
                (0x0994, 0x01, "QED20260407"): "9",
                (0x0994, 0x01, "QLY2026"): "54",
                (0x0994, 0x01, "QLM202604"): "7",
                (0x0994, 0x01, "QLD20260407"): "1",
            }
        )
        inverter = await Pi30Driver().async_probe(
            _FakeTransport(
                {
                    (0x0994, 0x01, "QPI"): "PI30",
                    (0x0994, 0x01, "QID"): "553555355535552",
                    (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                }
            ),
            target,
        )

        assert inverter is not None
        values = await _read_values(driver, transport, inverter)

        self.assertEqual(values["operating_mode"], "Line")
        self.assertEqual(values["output_active_power"], 924)
        self.assertEqual(values["battery_voltage"], 26.6)
        self.assertEqual(values["pv_input_power"], 695.0)
        self.assertTrue(values["alarm_active"])
        self.assertEqual(values["alarm_status"], "Line fail warning")
        self.assertEqual(values["tracker_temperature"], 26)
        self.assertEqual(values["inverter_charge_state"], "No charging")
        self.assertEqual(values["pv_generation_sum"], 12345)
        self.assertEqual(values["ac_in_generation_day"], 1)

    async def test_read_values_ignores_missing_optional_runtime_commands(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPIGS"): "239.5 49.9 239.5 49.9 0927 0924 015 396 26.60 000 100 0028 002.2 315.9 00.00 00000 00010000 00 00 00665 000",
                (0x0994, 0x01, "QMOD"): "L",
                (0x0994, 0x01, "QET"): "12345",
            }
        )
        inverter = await Pi30Driver().async_probe(
            _FakeTransport(
                {
                    (0x0994, 0x01, "QPI"): "PI30",
                    (0x0994, 0x01, "QID"): "553555355535552",
                    (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                }
            ),
            target,
        )

        assert inverter is not None
        values = await _read_values(driver, transport, inverter)

        self.assertEqual(values["operating_mode"], "Line")
        self.assertNotIn("alarm_status", values)
        self.assertEqual(values["pv_generation_sum"], 12345)
        self.assertNotIn("tracker_temperature", values)

    async def test_read_values_runs_single_sequential_cycle_every_poll(self) -> None:
        # Batch 2: no fast/medium/slow grouping. Every runtime poll runs ONE
        # sequential cycle of all reachable, not-unsupported commands -- there are
        # no empty cycles and no fast-only cycles.
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        inverter = await Pi30Driver().async_probe(
            _FakeTransport(
                {
                    (0x0994, 0x01, "QPI"): "PI30",
                    (0x0994, 0x01, "QID"): "553555355535552",
                    (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                }
            ),
            target,
        )

        assert inverter is not None
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPIGS"): "239.5 49.9 239.5 49.9 0927 0924 015 396 26.60 000 100 0028 002.2 315.9 00.00 00000 00010000 00 00 00665 000",
                (0x0994, 0x01, "QMOD"): "L",
                (0x0994, 0x01, "QPIWS"): "00000100000000000000000000000000",
                (0x0994, 0x01, "Q1"): "00001 16971 01 00 00 026 033 022 029 02 00 000 0036 0000 0000 49.95 10 0 060 030 100 030 58.40 000 120 0 0000",
                (0x0994, 0x01, "QET"): "12345",
                (0x0994, 0x01, "QLT"): "2345",
                (0x0994, 0x01, "QT"): "20260407113059",
                (0x0994, 0x01, "QEY2026"): "456",
                (0x0994, 0x01, "QEM202604"): "78",
                (0x0994, 0x01, "QED20260407"): "9",
                (0x0994, 0x01, "QLY2026"): "54",
                (0x0994, 0x01, "QLM202604"): "7",
                (0x0994, 0x01, "QLD20260407"): "1",
            }
        )
        runtime_state: dict[str, object] = {}

        full_sequence = [
            "QPIGS", "QMOD", "QPIWS", "Q1",
            "QET", "QLT", "QT",
            "QEY2026", "QEM202604", "QED20260407",
            "QLY2026", "QLM202604", "QLD20260407",
        ]

        # Telemetry stays identical on every poll. Separate optional capability
        # acquisition tries fresh QPIRI at most three times, then stops for this
        # session (this fixture has no runtime QPIRI reply).
        for attempt, t in enumerate((100.0, 110.0, 130.0, 140.0)):
            transport.commands.clear()
            values = await _read_values(
                driver, transport, inverter,
                runtime_state=runtime_state, poll_interval=10.0, now_monotonic=t,
            )
            self.assertEqual(transport.commands, full_sequence + (["QPIRI"] if attempt < 3 else []))
            self.assertEqual(values["pi30_poll_commands"], ", ".join(full_sequence))
            # All command families present in every cycle.
            self.assertIn("alarm_status", values)  # QPIWS
            self.assertIn("inverter_charge_state", values)  # Q1
            self.assertIn("pv_generation_sum", values)  # energy
            self.assertEqual(values["operating_mode"], "Line")

        # No grouped scheduler state remains.
        self.assertNotIn("pi30_group_last_polled", runtime_state)

    async def test_read_values_stops_retrying_unsupported_commands(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        inverter = await Pi30Driver().async_probe(
            _FakeTransport(
                {
                    (0x0994, 0x01, "QPI"): "PI30",
                    (0x0994, 0x01, "QID"): "553555355535552",
                    (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                }
            ),
            target,
        )
        assert inverter is not None
        # An inverter that only answers the core pair: every other command
        # times out (like a PowMr behind an EyeBond collector).
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPIGS"): "239.5 49.9 239.5 49.9 0927 0924 015 396 26.60 000 100 0028 002.2 315.9 00.00 00000 00010000 00 00 00665 000",
                (0x0994, 0x01, "QMOD"): "L",
            }
        )
        runtime_state: dict[str, object] = {}

        # Four full cycles collect the failure strikes.
        for index in range(4):
            await _read_values(driver,
                transport, inverter, runtime_state=runtime_state,
                poll_interval=10.0, now_monotonic=100.0 * (index + 1),
            )

        transport.commands.clear()
        values = await _read_values(driver,
            transport, inverter, runtime_state=runtime_state,
            poll_interval=10.0, now_monotonic=500.0,
        )

        # Fifth cycle: only the supported telemetry pair plus one due settings
        # read. Settings refresh has an independent bounded retry policy.
        self.assertEqual(transport.commands, ["QPIGS", "QMOD", "QPIRI"])
        self.assertEqual(values["driver_unsupported_commands"], "Q1, QET, QPIWS")

        # The telemetry set is permanent: no timer-based re-probe. An explicit re-check
        # (the diagnostic button) clears the cache and probes everything again.
        transport.commands.clear()
        await _read_values(driver,
            transport, inverter, runtime_state=runtime_state,
            poll_interval=10.0, now_monotonic=500.0 + 100_000.0,
        )
        self.assertEqual(transport.commands, ["QPIGS", "QMOD", "QFLAG"])

        from custom_components.eybond_local.drivers.command_support import (
            clear_unsupported_commands,
        )

        clear_unsupported_commands(runtime_state)
        transport.commands.clear()
        await _read_values(driver,
            transport, inverter, runtime_state=runtime_state,
            poll_interval=10.0, now_monotonic=500.0 + 100_100.0,
        )
        self.assertIn("QPIWS", transport.commands)
        self.assertIn("Q1", transport.commands)
        self.assertIn("QET", transport.commands)

    async def test_write_enum_capability_sends_pi30_command(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "553555355535552",
                (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                (0x0994, 0x01, "POP00"): "ACK",
            }
        )
        inverter = await driver.async_probe(transport, target)

        assert inverter is not None
        written = await driver.async_write_capability(
            transport,
            inverter,
            "output_source_priority",
            "Utility first",
        )

        self.assertEqual(written, "Utility first")
        # An ACK must not optimistically replace the last observed setting.
        self.assertEqual(inverter.details["output_source_priority"], "SBU first")
        self.assertIn("POP00", transport.commands)

    async def test_write_bool_capability_sends_enable_disable_command(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "553555355535552",
                (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                (0x0994, 0x01, "PEA"): "ACK",
                (0x0994, 0x01, "PDA"): "ACK",
            }
        )
        inverter = await driver.async_probe(transport, target)

        assert inverter is not None
        enabled = await driver.async_write_capability(transport, inverter, "buzzer_enabled", True)
        disabled = await driver.async_write_capability(transport, inverter, "buzzer_enabled", False)

        self.assertTrue(enabled)
        self.assertFalse(disabled)
        self.assertIn("PEA", transport.commands)
        self.assertIn("PDA", transport.commands)

    async def test_pi30_max_flag_writes_preserve_case_for_all_existing_switches(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=1, device_addr=0)
        flags = {
            "buzzer_enabled": "a",
            "overload_bypass_enabled": "b",
            "power_saving_enabled": "j",
            "lcd_reset_to_default_enabled": "k",
            "overload_restart_enabled": "u",
            "over_temperature_restart_enabled": "v",
            "lcd_backlight_enabled": "x",
            "primary_source_interrupt_alarm_enabled": "y",
            "record_fault_code_enabled": "z",
        }
        replies = {
            "QPI": "PI30",
            "QID": "99000000000064",
            "QPIRI": (
                "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 "
                "28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1 23.0 10 22.0"
            ),
            "QFLAG": "EakuxyzlDbjvgd",
        }
        for flag in flags.values():
            for prefix in ("PE", "PD"):
                replies[prefix + flag] = "ACK"
                replies[prefix + flag.upper()] = "NAK"
        transport = _FakeTransport({(0x0994, 1, k): v for k, v in replies.items()})
        inverter = await driver.async_probe(transport, target)
        self.assertIsNotNone(inverter)
        self.assertEqual(inverter.variant_key, "pi30_max")
        self.assertEqual(inverter.profile_name, "pi30_ascii/models/pi30_max.json")
        transport.commands.clear()
        expected = []
        for key, flag in flags.items():
            for enabled, prefix in ((True, "PE"), (False, "PD")):
                with self.subTest(key=key, enabled=enabled):
                    self.assertIs(await driver.async_write_capability(
                        transport, inverter, key, enabled,
                    ), enabled)
                    expected.append(prefix + flag)
        self.assertEqual(transport.commands, expected)

    def test_exact_command_maps_override_prefix_and_never_fall_back(self) -> None:
        cap = load_driver_profile("pi30_ascii/models/pi30_max.json").get_capability("buzzer_enabled")
        cap = replace(cap, command="LEGACY", command_map={1: "PEa"})
        self.assertEqual(_build_write_command(cap, 1), "PEa")
        with self.assertRaisesRegex(ValueError, "unsupported_write_value:buzzer_enabled:0"):
            _build_write_command(cap, 0)

    async def test_write_numeric_capability_formats_scaled_voltage_command(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "553555355535552",
                (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                (0x0994, 0x01, "PBFT27.2"): "ACK",
            }
        )
        inverter = await driver.async_probe(transport, target)

        assert inverter is not None
        written = await driver.async_write_capability(
            transport,
            inverter,
            "battery_float_voltage",
            27.2,
        )

        self.assertEqual(written, 27.2)
        self.assertEqual(inverter.details["battery_float_voltage"], 27.0)
        self.assertIn("PBFT27.2", transport.commands)

    async def test_pi30_max_exposes_and_writes_charge_current_controls(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        transport = _FakeTransport(
            {
                (0x0994, 0x01, "QPI"): "PI30",
                (0x0994, 0x01, "QID"): "553555355535552",
                (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 70 100 0 2 2 1 10 0 0 27.0 0 1 23.0 10 22.0",
                (0x0994, 0x01, "QMN"): "VMII-NXPW5KW",
                (0x0994, 0x01, "MCHGC100"): "ACK",
                (0x0994, 0x01, "MUCHGC070"): "ACK",
            }
        )
        inverter = await driver.async_probe(transport, target)

        assert inverter is not None
        self.assertEqual(inverter.variant_key, "vmii_nxpw5kw")
        self.assertEqual(inverter.details["max_charging_current"], 100)
        self.assertEqual(inverter.details["max_ac_charging_current"], 70)
        capability_keys = {item.key for item in inverter.capabilities}
        self.assertIn("max_charging_current", capability_keys)
        self.assertIn("max_ac_charging_current", capability_keys)

        total = await driver.async_write_capability(
            transport,
            inverter,
            "max_charging_current",
            "100 A",
        )
        utility = await driver.async_write_capability(
            transport,
            inverter,
            "max_ac_charging_current",
            "70 A",
        )

        self.assertEqual(total, "100 A")
        self.assertEqual(utility, "70 A")
        self.assertIn("MCHGC100", transport.commands)
        self.assertIn("MUCHGC070", transport.commands)

    async def test_support_capture_includes_dynamic_energy_commands(self) -> None:
        driver = Pi30Driver()
        target = ProbeTarget(devcode=0x0994, collector_addr=0x01, device_addr=0)
        inverter = await driver.async_probe(
            _FakeTransport(
                {
                    (0x0994, 0x01, "QPI"): "PI30",
                    (0x0994, 0x01, "QID"): "553555355535552",
                    (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                }
            ),
            target,
        )

        assert inverter is not None
        evidence = await driver.async_capture_support_evidence(
            _FakeTransport(
                {
                    (0x0994, 0x01, "QPI"): "PI30",
                    (0x0994, 0x01, "QID"): "553555355535552",
                    (0x0994, 0x01, "QPIRI"): "220.0 19.0 220.0 50.0 19.0 4200 4200 24.0 27.0 21.0 28.2 27.0 2 30 80 0 2 2 1 10 0 0 27.0 0 1",
                    (0x0994, 0x01, "QPIGS"): "239.5 49.9 239.5 49.9 0927 0924 015 396 26.60 000 100 0028 002.2 315.9 00.00 00000 00010000 00 00 00665 000",
                    (0x0994, 0x01, "QMOD"): "L",
                    (0x0994, 0x01, "Q1"): "00001 16971 01 00 00 026 033 022 029 02 00 000 0036 0000 0000 49.95 10 0 060 030 100 030 58.40 000 120 0 0000",
                    (0x0994, 0x01, "QET"): "12345",
                    (0x0994, 0x01, "QLT"): "2345",
                    (0x0994, 0x01, "QT"): "20260407113059",
                    (0x0994, 0x01, "QEY2026"): "456",
                    (0x0994, 0x01, "QEM202604"): "78",
                    (0x0994, 0x01, "QED20260407"): "9",
                    (0x0994, 0x01, "QLY2026"): "54",
                    (0x0994, 0x01, "QLM202604"): "7",
                    (0x0994, 0x01, "QLD20260407"): "1",
                    (0x0994, 0x01, "QMCHGCR"): "010 020 030 040 050 060 070 080 090 100 110 120",
                    (0x0994, 0x01, "QMUCHGCR"): "002 010 020 030 040 050 060 070 080 090 100",
                }
            ),
            inverter,
        )

        self.assertEqual(evidence["responses"]["QET"], "12345")
        self.assertEqual(evidence["responses"]["QEY2026"], "456")
        self.assertEqual(evidence["responses"]["QLD20260407"], "1")
        self.assertIn("QMCHGCR", evidence["responses"])
        self.assertIn("QMUCHGCR", evidence["responses"])

    def test_registry_exposes_pi30_driver(self) -> None:
        self.assertIn("pi30", driver_options())
        self.assertEqual(get_driver("pi30").name, "PI30 / ASCII")


class ReplaceVoltageRangeTests(unittest.TestCase):
    def test_rescaling_a_capability_preserves_every_other_field(self) -> None:
        # The voltage-range rescaler must change ONLY minimum/maximum; dropping
        # provenance/word_count/bitmask/etc. (the old field-by-field rebuild)
        # silently changed write-gating and would clobber shared-register bits.
        from custom_components.eybond_local.drivers.pi30 import _replace_voltage_range
        from custom_components.eybond_local.models import WriteCapability

        capability = WriteCapability(
            key="battery_bulk_voltage",
            register=0,
            value_kind="scaled_u16",
            note="n",
            word_count=2,
            combine="u32_high_first",
            bitmask=0x00FF,
            provenance="cloud_hint",
            experimental=True,
            metadata_scope="device",
            divisor=10,
            minimum=400,
            maximum=600,
        )

        rescaled = _replace_voltage_range(capability, scale=10.0, minimum=44, maximum=58)

        self.assertEqual(rescaled.minimum, 440)
        self.assertEqual(rescaled.maximum, 580)
        # Everything else is preserved.
        self.assertEqual(rescaled.word_count, 2)
        self.assertEqual(rescaled.combine, "u32_high_first")
        self.assertEqual(rescaled.bitmask, 0x00FF)
        self.assertEqual(rescaled.provenance, "cloud_hint")
        self.assertTrue(rescaled.experimental)
        self.assertEqual(rescaled.metadata_scope, "device")


if __name__ == "__main__":
    unittest.main()
