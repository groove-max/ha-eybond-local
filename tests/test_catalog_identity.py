from __future__ import annotations

from pathlib import Path
import sys
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


from custom_components.eybond_local.drivers.catalog_identity import (  # noqa: E402
    ERROR_INVERTER_LINK_DOWN,
    InverterIdentityNoDataError,
    async_probe_catalog_identity,
    async_probe_catalog_identity_attempt,
    probe_indicates_link_down,
)
from custom_components.eybond_local.drivers.smg import SmgModbusDriver  # noqa: E402
from custom_components.eybond_local.fixtures.transport import FixtureTransport  # noqa: E402
from custom_components.eybond_local.metadata.device_catalog_loader import (  # noqa: E402
    MATCH_DEVICE,
    MATCH_NO_DATA,
    clear_device_catalog_cache,
)
from custom_components.eybond_local.models import (  # noqa: E402
    DetectedInverter,
    ProbeTarget,
)
from custom_components.eybond_local.payload.modbus import ModbusError  # noqa: E402
from custom_components.eybond_local.runtime.driver_detection import (  # noqa: E402
    async_detect_inverter,
    async_detect_inverter_candidates,
)


def _ascii_words(text: str, *, word_count: int) -> dict[int, int]:
    padded = text.encode("ascii").ljust(word_count * 2, b"\x00")
    return {
        offset: int.from_bytes(padded[offset * 2 : offset * 2 + 2], "big")
        for offset in range(word_count)
    }


class _RegisterSession:
    """Minimal modbus session over a register dict; gaps read as zero."""

    def __init__(self, registers: dict[int, int]) -> None:
        self._registers = registers
        self.reads: list[tuple[int, int]] = []

    async def read_holding(self, register: int, count: int) -> list[int]:
        self.reads.append((register, count))
        return [self._registers.get(register + offset, 0) for offset in range(count)]


class _FailingSession:
    async def read_holding(self, register: int, count: int) -> list[int]:
        raise RuntimeError("transport_down")


class _PointIdentityOnlySession(_RegisterSession):
    """Model a device that rejects the former sparse 171..184 block read."""

    async def read_holding(self, register: int, count: int) -> list[int]:
        if register in {171, 184} and count != 1:
            self.reads.append((register, count))
            raise RuntimeError("illegal_data_address")
        return await super().read_holding(register, count)


def _smg_6200_identity_registers() -> dict[int, int]:
    registers = {171: 7680, 184: 1, 643: 6200, 644: 4}
    for offset, value in _ascii_words("92632500000001", word_count=12).items():
        registers[186 + offset] = value
    return registers


class CatalogIdentityProbeTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        _force_patch = patch(
            "custom_components.eybond_local.metadata.device_catalog_loader."
            "FORCE_UNSUPPORTED_MODELS",
            False,
        )
        _force_patch.start()
        self.addCleanup(_force_patch.stop)
        clear_device_catalog_cache()
        self.addCleanup(clear_device_catalog_cache)

    async def test_probe_matches_corpus_smg_6200(self) -> None:
        session = _RegisterSession(_smg_6200_identity_registers())
        probe = await async_probe_catalog_identity(session)
        self.assertIsNotNone(probe)
        self.assertEqual(probe.match.kind, MATCH_DEVICE)
        self.assertEqual(probe.match.entry.entry_key, "smg_6200")
        self.assertEqual(probe.layout_code, 1)
        self.assertEqual(probe.model_code, 7680)
        self.assertIsNone(probe.rated_power)
        self.assertEqual(probe.serial_ascii, "")
        self.assertFalse(probe_indicates_link_down(probe))
        # Fingerprint registers are intentionally read as independent points:
        # some confirmed SMG-family devices reject the sparse 171..184 block.
        self.assertEqual(session.reads, [(171, 1), (184, 1)])
        self.assertEqual(
            probe.probe_action_keys,
            ("modbus_smg.identity.171", "modbus_smg.identity.184"),
        )
        self.assertEqual(probe.failed_probe_action_keys, ())
        self.assertIsNotNone(probe.compiled_resolution)
        self.assertEqual(probe.compiled_resolution.resolution, "exact")
        self.assertEqual(probe.compiled_resolution.candidate_keys, ("smg_6200",))

    async def test_point_identity_reads_restore_confirmed_anenji_11kw(self) -> None:
        session = _PointIdentityOnlySession({171: 32768, 184: 4})

        probe = await async_probe_catalog_identity(session)

        self.assertIsNotNone(probe)
        assert probe is not None
        self.assertEqual(probe.match.kind, MATCH_DEVICE)
        self.assertEqual(probe.match.entry.entry_key, "anenji_anj_11kw")
        self.assertEqual(probe.layout_code, 4)
        self.assertEqual(probe.model_code, 32768)
        self.assertEqual(session.reads, [(171, 1), (184, 1)])
        self.assertEqual(
            probe.probe_action_keys,
            ("modbus_smg.identity.171", "modbus_smg.identity.184"),
        )

    async def test_point_identity_reads_match_issue_13_anenji_8401_variant(self) -> None:
        session = _PointIdentityOnlySession({171: 0x8401, 184: 4})

        probe = await async_probe_catalog_identity(session)

        self.assertIsNotNone(probe)
        assert probe is not None
        self.assertEqual(probe.match.kind, MATCH_DEVICE)
        self.assertEqual(probe.match.entry.entry_key, "anenji_anj_11kw_8401")
        self.assertEqual(probe.match.entry.model_name, "Anenji ANJ-11KW-48V-WIFI")
        self.assertEqual(
            probe.match.entry.binding.variant_key,
            "anenji_anj_11kw_48v_wifi_p_8401",
        )
        self.assertEqual(
            probe.match.entry.binding.profile_name,
            "modbus_smg/models/anenji_anj_11kw_48v_wifi_p_8401.json",
        )
        self.assertEqual(
            probe.match.entry.binding.register_schema_name,
            "modbus_smg/protocols/communication_protocol_4_outputs.json",
        )
        self.assertEqual(probe.layout_code, 4)
        self.assertEqual(probe.model_code, 0x8401)
        self.assertEqual(session.reads, [(171, 1), (184, 1)])

    async def test_point_identity_reads_match_hhs_11kw_protocol_3_variant(self) -> None:
        session = _PointIdentityOnlySession({171: 29440, 184: 3})

        probe = await async_probe_catalog_identity(session)

        self.assertIsNotNone(probe)
        assert probe is not None
        self.assertEqual(probe.match.kind, MATCH_DEVICE)
        self.assertEqual(probe.match.entry.entry_key, "anenji_hhs_11kw")
        self.assertEqual(probe.layout_code, 3)
        self.assertEqual(probe.model_code, 29440)
        self.assertEqual(probe.match.entry.tier, "full")
        self.assertEqual(
            probe.match.entry.binding.profile_name,
            "modbus_smg/models/anenji_hhs_11kw_wifi_no_parallel.json",
        )
        self.assertEqual(
            probe.match.entry.binding.register_schema_name,
            "modbus_smg/models/anenji_hhs_11kw_wifi_no_parallel.json",
        )

    async def test_force_unsupported_uses_compiled_family_resolution(self) -> None:
        with patch(
            "custom_components.eybond_local.metadata.device_catalog_loader."
            "FORCE_UNSUPPORTED_MODELS",
            True,
        ):
            probe = await async_probe_catalog_identity(
                _RegisterSession(_smg_6200_identity_registers())
            )

        assert probe is not None
        self.assertEqual(probe.match.kind, "family")
        self.assertEqual(probe.compiled_resolution.resolution, "family")
        self.assertEqual(
            probe.compiled_resolution.surface_key,
            "smg_protocol_1_family_fallback",
        )

    async def test_zero_identity_region_is_link_down(self) -> None:
        probe = await async_probe_catalog_identity(_RegisterSession({}))
        self.assertIsNotNone(probe)
        self.assertEqual(probe.match.kind, MATCH_NO_DATA)
        self.assertTrue(probe_indicates_link_down(probe))

    async def test_unreadable_transport_yields_no_opinion(self) -> None:
        probe = await async_probe_catalog_identity(_FailingSession())
        self.assertIsNone(probe)
        self.assertFalse(probe_indicates_link_down(probe))

    async def test_unreadable_fingerprint_block_yields_no_opinion(self) -> None:
        # Only the serial block is readable (a foreign layout rejecting the
        # 171-window read): the probe must abstain, not report link-down.
        class _SerialOnlySession:
            async def read_holding(self, register: int, count: int) -> list[int]:
                if register != 186:
                    raise RuntimeError("illegal_address")
                return [0x3932] * count

        probe = await async_probe_catalog_identity(_SerialOnlySession())
        self.assertIsNone(probe)
        self.assertFalse(probe_indicates_link_down(probe))

    async def test_unknown_fingerprint_retains_typed_identity_evidence(self) -> None:
        attempt = await async_probe_catalog_identity_attempt(
            _PointIdentityOnlySession({171: 0x4321, 184: 9})
        )

        self.assertIsNotNone(attempt.probe)
        evidence = attempt.no_match_evidence
        self.assertIsNotNone(evidence)
        assert evidence is not None
        self.assertTrue(evidence.has_wire_evidence)
        self.assertEqual(evidence.status, "unresolved_identity")
        self.assertEqual(evidence.layout_code, 9)
        self.assertEqual(evidence.model_code, 0x4321)
        self.assertEqual(evidence.resolution, "unresolved")
        self.assertEqual(
            evidence.executed_actions,
            ("modbus_smg.identity.171", "modbus_smg.identity.184"),
        )

    async def test_partial_identity_retains_explicit_modbus_rejection(self) -> None:
        class _PartialSession:
            async def read_holding(self, register: int, count: int) -> list[int]:
                if register == 171:
                    return [0x4321]
                raise ModbusError("exception_code:2")

        attempt = await async_probe_catalog_identity_attempt(_PartialSession())

        self.assertIsNone(attempt.probe)
        evidence = attempt.no_match_evidence
        self.assertIsNotNone(evidence)
        assert evidence is not None
        self.assertTrue(evidence.has_wire_evidence)
        self.assertEqual(evidence.status, "partial_identity")
        self.assertIsNone(evidence.layout_code)
        self.assertEqual(evidence.model_code, 0x4321)
        self.assertEqual(
            evidence.action_failures[0].as_public_dict(),
            {
                "action": "modbus_smg.identity.184",
                "reason": "modbus_exception",
                "exception_code": 2,
            },
        )

    async def test_short_identity_response_is_retained_as_partial(self) -> None:
        class _ShortReadSession:
            async def read_holding(self, register: int, count: int) -> list[int]:
                return []

        attempt = await async_probe_catalog_identity_attempt(_ShortReadSession())

        self.assertIsNone(attempt.probe)
        evidence = attempt.no_match_evidence
        self.assertIsNotNone(evidence)
        assert evidence is not None
        self.assertTrue(evidence.has_wire_evidence)
        self.assertEqual(evidence.status, "partial_identity")
        self.assertIsNone(evidence.layout_code)
        self.assertIsNone(evidence.model_code)
        self.assertTrue(evidence.executed_actions)

    async def test_as_details_serializes_match(self) -> None:
        probe = await async_probe_catalog_identity(
            _RegisterSession(_smg_6200_identity_registers())
        )
        details = probe.as_details()
        self.assertEqual(details["kind"], MATCH_DEVICE)
        self.assertEqual(details["entry_key"], "smg_6200")
        self.assertEqual(details["tier"], "full")
        self.assertEqual(details["confidence_signals"], ["layout_code", "model_code"])
        descriptor_decision = details["descriptor_decision"]
        self.assertEqual(descriptor_decision["kind"], "descriptor_decision_shadow")
        self.assertEqual(descriptor_decision["agreement"], "match")
        self.assertEqual(
            descriptor_decision["evaluation"]["resolved_key"],
            "smg_6200",
        )
        compiled_resolution = details["compiled_resolution"]
        self.assertEqual(compiled_resolution["resolution"], "exact")
        self.assertEqual(compiled_resolution["candidate_keys"], ["smg_6200"])
        self.assertTrue(compiled_resolution["surface_key"])
        self.assertTrue(compiled_resolution["catalog_version"])
        self.assertTrue(compiled_resolution["descriptor_revisions"])
        self.assertTrue(compiled_resolution["evidence_fingerprint"])


class SmgProbeCatalogAuthorityTest(unittest.IsolatedAsyncioTestCase):
    """Driver-level behavior: catalog decides, details attach, zeros stop the probe."""
    def setUp(self) -> None:
        _force_patch = patch(
            "custom_components.eybond_local.metadata.device_catalog_loader."
            "FORCE_UNSUPPORTED_MODELS",
            False,
        )
        _force_patch.start()
        self.addCleanup(_force_patch.stop)


    def _smg_family_registers(self, *, rated_power: int = 6200) -> dict[int, int]:
        registers: dict[int, int] = {
            register: 0
            for start, stop in (
                (100, 110),
                (171, 185),
                (186, 198),
                (201, 235),
                (300, 344),
                (351, 352),
                (406, 407),
                (420, 421),
                (626, 645),
            )
            for register in range(start, stop)
        }
        for offset, value in _ascii_words("SMG II 6200", word_count=12).items():
            registers[172 + offset] = value
        for offset, value in _ascii_words("SMG11K240001", word_count=12).items():
            registers[186 + offset] = value
        registers.update(
            {
                171: 0x1E00,
                184: 1,
                201: 3,
                202: 2300,
                203: 5000,
                210: 2295,
                212: 5000,
                215: 512,
                301: 1,
                303: 3,
                313: 1,
                320: 2300,
                321: 5000,
                322: 2,
                323: 620,
                324: 560,
                325: 540,
                326: 520,
                327: 480,
                329: 470,
                331: 1,
                332: 600,
                341: 25,
                342: 45,
                343: 15,
                643: rated_power,
                644: 16,
            }
        )
        return registers

    async def test_probe_attaches_catalog_match_details(self) -> None:
        driver = SmgModbusDriver()
        target = ProbeTarget(devcode=0x0001, collector_addr=0xFF, device_addr=0x01)
        transport = FixtureTransport(
            registers=self._smg_family_registers(),
            command_responses=None,
            probe_target=target,
        )
        inverter = await driver.async_probe(transport, target)

        assert inverter is not None
        shadow = inverter.details.get("device_catalog")
        self.assertIsInstance(shadow, dict)
        self.assertEqual(shadow["kind"], MATCH_DEVICE)
        self.assertEqual(shadow["entry_key"], "smg_6200")
        descriptor_decision = shadow["descriptor_decision"]
        self.assertEqual(descriptor_decision["kind"], "descriptor_decision_shadow")
        self.assertEqual(descriptor_decision["agreement"], "match")
        self.assertEqual(descriptor_decision["evaluation"]["resolved_key"], "smg_6200")
        self.assertEqual(
            inverter.details["descriptor_decision_shadow"],
            descriptor_decision,
        )
        self.assertEqual(
            descriptor_decision["selection"]["source"],
            "compiled_catalog_exact",
        )
        self.assertTrue(descriptor_decision["selection"]["safe_switch_active"])
        # The binding now comes FROM the catalog entry itself.
        self.assertEqual(inverter.variant_key, "default")
        self.assertEqual(inverter.register_schema_name, "modbus_smg/models/smg_6200.json")
        self.assertEqual(inverter.profile_name, "modbus_smg/models/smg_6200.json")

    async def test_probe_raises_link_down_on_zero_identity(self) -> None:
        driver = SmgModbusDriver()
        target = ProbeTarget(devcode=0x0001, collector_addr=0xFF, device_addr=0x01)
        registers = {
            register: 0
            for start, stop in ((100, 110), (171, 198), (201, 235), (300, 344), (626, 645))
            for register in range(start, stop)
        }
        transport = FixtureTransport(
            registers=registers,
            command_responses=None,
            probe_target=target,
        )
        with self.assertRaises(InverterIdentityNoDataError):
            await driver.async_probe(transport, target)


class DetectionLinkDownTest(unittest.IsolatedAsyncioTestCase):
    async def test_unknown_smg_fingerprint_reaches_driver_probe_log(self) -> None:
        target = ProbeTarget(devcode=1, collector_addr=0xFF, device_addr=1)
        transport = FixtureTransport(
            registers={171: 0x4321, 184: 9},
            command_responses=None,
            probe_target=target,
        )

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(SmgModbusDriver(),),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                await async_detect_inverter(transport, driver_hint="auto")

        self.assertEqual(str(ctx.exception), "modbus_smg:no_match")
        self.assertEqual(
            ctx.exception.probe_log[0]["diagnostic"],
            {
                "kind": "catalog_identity",
                "status": "unresolved_identity",
                "protocol": "modbus_smg",
                "layout_code": 9,
                "model_code": 0x4321,
                "resolution": "unresolved",
                "executed_actions": [
                    "modbus_smg.identity.171",
                    "modbus_smg.identity.184",
                ],
            },
        )

    async def test_full_scan_retains_unknown_smg_fingerprint_evidence(self) -> None:
        target = ProbeTarget(devcode=1, collector_addr=0xFF, device_addr=1)
        transport = FixtureTransport(
            registers={171: 0x4321, 184: 9},
            command_responses=None,
            probe_target=target,
        )

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(SmgModbusDriver(),),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                await async_detect_inverter_candidates(
                    transport,
                    driver_hint="auto",
                )

        diagnostic = ctx.exception.probe_log[0]["diagnostic"]
        self.assertEqual(diagnostic["status"], "unresolved_identity")
        self.assertEqual(diagnostic["layout_code"], 9)
        self.assertEqual(diagnostic["model_code"], 0x4321)

    async def test_probe_log_records_only_the_typed_link_route(self) -> None:
        class _Transport:
            async def async_send_payload(self, payload, *, route):
                return b"response"

        class _MatchingDriver:
            key = "typed_route"
            protocol_family = "test"
            probe_timeout = 0
            signature_timeout = 0
            probe_targets = (
                ProbeTarget(
                    devcode=0x0994,
                    collector_addr=0x01,
                    device_addr=0,
                ),
            )

            async def async_probe(self, transport, target):
                await transport.async_send_payload(
                    b"probe",
                    route=target.link_route,
                )
                return DetectedInverter(
                    driver_key=self.key,
                    protocol_family=self.protocol_family,
                    model_name="Typed route test",
                    serial_number="TEST01",
                    probe_target=target,
                )

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(_MatchingDriver(),),
        ):
            context = await async_detect_inverter(_Transport(), driver_hint="auto")

        self.assertEqual(
            context.inverter.details["probe_log"][0]["routes"],
            [
                {
                    "family": "eybond",
                    "attempts": 1,
                    "responses": 1,
                    "devcode": 0x0994,
                    "collector_addr": 0x01,
                }
            ],
        )

    async def test_detection_surfaces_link_down_instead_of_no_driver(self) -> None:
        class _LinkDownDriver:
            key = "modbus_smg"
            probe_targets = (ProbeTarget(devcode=1, collector_addr=0xFF, device_addr=1),)
            probe_timeout = 0
            signature_timeout = 0

            async def async_probe(self, transport, target):
                raise InverterIdentityNoDataError()

            async def async_probe_signature(self, transport, target):
                return False

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(_LinkDownDriver(),),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                await async_detect_inverter(object(), driver_hint="auto")
        self.assertEqual(str(ctx.exception), ERROR_INVERTER_LINK_DOWN)

    async def test_fast_detection_budget_exhaustion_skips_driver_with_probe_log(self) -> None:
        class _NeverProbedDriver:
            key = "pi30"
            protocol_family = "pi30"
            probe_targets = (ProbeTarget(devcode=0x0994, collector_addr=0xFF, device_addr=1),)
            probe_timeout = 10
            signature_timeout = 0

            async def async_probe(self, transport, target):
                raise AssertionError("must not probe with exhausted budget")

            async def async_probe_signature(self, transport, target):
                return False

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(_NeverProbedDriver(),),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                await async_detect_inverter(
                    object(),
                    driver_hint="auto",
                    remaining_seconds=lambda: 0.0,
                )

        self.assertEqual(str(ctx.exception), "detection_budget_exhausted")
        self.assertEqual(
            [(entry["driver"], entry["outcome"]) for entry in ctx.exception.probe_log],
            [("pi30", "skipped_budget_exhausted")],
        )

    async def test_link_down_does_not_mask_a_real_match_by_another_driver(self) -> None:
        sentinel = object()

        class _LinkDownDriver:
            key = "modbus_smg"
            probe_targets = (ProbeTarget(devcode=1, collector_addr=0xFF, device_addr=1),)
            probe_timeout = 0
            signature_timeout = 0

            async def async_probe(self, transport, target):
                raise InverterIdentityNoDataError()

            async def async_probe_signature(self, transport, target):
                return False

        class _MatchingDriver:
            key = "pi30"
            probe_targets = (ProbeTarget(devcode=0x0994, collector_addr=0xFF, device_addr=1),)
            probe_timeout = 0
            signature_timeout = 0

            async def async_probe(self, transport, target):
                from custom_components.eybond_local.models import DetectedInverter

                return DetectedInverter(
                    driver_key="pi30",
                    protocol_family="pi30",
                    model_name="PI30 Unit",
                    serial_number="X1",
                    probe_target=target,
                )

            async def async_probe_signature(self, transport, target):
                return False

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(_LinkDownDriver(), _MatchingDriver()),
        ):
            context = await async_detect_inverter(object(), driver_hint="auto")
        self.assertEqual(context.driver.key, "pi30")

    async def test_candidate_detection_returns_all_successful_drivers(self) -> None:
        class _MatchingDriver:
            probe_timeout = 0
            signature_timeout = 0

            def __init__(self, key: str, protocol_family: str, devcode: int) -> None:
                self.key = key
                self.protocol_family = protocol_family
                self.probe_targets = (
                    ProbeTarget(devcode=devcode, collector_addr=0xFF, device_addr=1),
                )

            async def async_probe(self, transport, target):
                from custom_components.eybond_local.models import DetectedInverter

                return DetectedInverter(
                    driver_key=self.key,
                    protocol_family=self.protocol_family,
                    model_name=f"{self.key} Unit",
                    serial_number="X1",
                    probe_target=target,
                )

            async def async_probe_signature(self, transport, target):
                return False

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(
                _MatchingDriver("pi30", "pi30", 0x0994),
                _MatchingDriver("modbus_smg", "modbus_smg", 1),
            ),
        ):
            scan = await async_detect_inverter_candidates(object(), driver_hint="auto")

        contexts = scan.candidates
        self.assertFalse(scan.budget_exhausted)
        self.assertEqual(
            [(entry["driver"], entry["outcome"]) for entry in scan.probe_log],
            [("pi30", "matched"), ("modbus_smg", "matched")],
        )
        self.assertTrue(all(entry["elapsed_ms"] >= 0 for entry in scan.probe_log))
        self.assertEqual([context.driver.key for context in contexts], ["pi30", "modbus_smg"])
        self.assertEqual(
            [context.match.driver_key for context in contexts],
            ["pi30", "modbus_smg"],
        )

    async def test_candidate_detection_returns_partial_candidates_when_budget_runs_out(self) -> None:
        class _MatchingDriver:
            probe_timeout = 0
            signature_timeout = 0

            def __init__(self, key: str, protocol_family: str, devcode: int) -> None:
                self.key = key
                self.protocol_family = protocol_family
                self.probe_targets = (
                    ProbeTarget(devcode=devcode, collector_addr=0xFF, device_addr=1),
                )

            async def async_probe(self, transport, target):
                from custom_components.eybond_local.models import DetectedInverter

                return DetectedInverter(
                    driver_key=self.key,
                    protocol_family=self.protocol_family,
                    model_name=f"{self.key} Unit",
                    serial_number="X1",
                    probe_target=target,
                )

            async def async_probe_signature(self, transport, target):
                return False

        remaining_values = iter([5.0, 0.0])

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(
                _MatchingDriver("pi30", "pi30", 0x0994),
                _MatchingDriver("modbus_smg", "modbus_smg", 1),
            ),
        ):
            scan = await async_detect_inverter_candidates(
                object(),
                driver_hint="auto",
                remaining_seconds=lambda: next(remaining_values, 0.0),
            )

        self.assertTrue(scan.budget_exhausted)
        self.assertEqual(
            [context.driver.key for context in scan.candidates],
            ["pi30"],
        )

    async def test_candidate_detection_probes_metadata_hinted_driver_first(self) -> None:
        class _MatchingDriver:
            probe_timeout = 0
            # Non-zero signature budget: the signature pre-pass would call
            # async_probe_signature if it ran; the hint must skip it entirely.
            signature_timeout = 4.0

            def __init__(self, key: str, protocol_family: str, devcode: int) -> None:
                self.key = key
                self.protocol_family = protocol_family
                self.probe_targets = (
                    ProbeTarget(devcode=devcode, collector_addr=0xFF, device_addr=1),
                )

            async def async_probe(self, transport, target):
                from custom_components.eybond_local.models import DetectedInverter

                return DetectedInverter(
                    driver_key=self.key,
                    protocol_family=self.protocol_family,
                    model_name=f"{self.key} Unit",
                    serial_number="X1",
                    probe_target=target,
                )

            async def async_probe_signature(self, transport, target):
                raise AssertionError("signature pre-pass must be skipped when hinted")

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(
                _MatchingDriver("modbus_smg", "modbus_smg", 1),
                _MatchingDriver("pi30", "pi30", 0x0994),
            ),
        ):
            scan = await async_detect_inverter_candidates(
                object(),
                driver_hint="auto",
                preferred_driver_keys=("pi30",),
            )

        self.assertEqual(
            [context.driver.key for context in scan.candidates],
            ["pi30", "modbus_smg"],
        )

    async def test_signature_pre_pass_stops_after_first_match(self) -> None:
        signature_calls: list[str] = []

        class _Driver:
            probe_timeout = 0
            signature_timeout = 4.0

            def __init__(self, key: str, signature_match: bool) -> None:
                self.key = key
                self.protocol_family = key
                self.signature_match = signature_match
                self.probe_targets = (
                    ProbeTarget(devcode=0x0994, collector_addr=0xFF, device_addr=1),
                )

            async def async_probe(self, transport, target):
                from custom_components.eybond_local.models import DetectedInverter

                return DetectedInverter(
                    driver_key=self.key,
                    protocol_family=self.protocol_family,
                    model_name=f"{self.key} Unit",
                    serial_number="X1",
                    probe_target=target,
                )

            async def async_probe_signature(self, transport, target):
                signature_calls.append(self.key)
                return self.signature_match

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(
                _Driver("modbus_smg", False),
                _Driver("pi30", True),
                _Driver("eybond_g_ascii", True),
                _Driver("smartess_local", True),
            ),
        ):
            context = await async_detect_inverter(object(), driver_hint="auto")

        self.assertEqual(signature_calls, ["modbus_smg", "pi30"])
        self.assertEqual(context.driver.key, "pi30")

    async def test_allowed_driver_keys_restrict_before_signature_pre_pass(self) -> None:
        signature_calls: list[str] = []

        class _MatchingDriver:
            probe_timeout = 0
            # Non-zero signature budget: excluded drivers must not even reach
            # the signature pre-pass — a restricted baud-sweep re-scan cannot
            # afford wire probes for drivers it will never run.
            signature_timeout = 4.0

            def __init__(self, key: str, protocol_family: str, devcode: int) -> None:
                self.key = key
                self.protocol_family = protocol_family
                self.probe_targets = (
                    ProbeTarget(devcode=devcode, collector_addr=0xFF, device_addr=1),
                )

            async def async_probe(self, transport, target):
                from custom_components.eybond_local.models import DetectedInverter

                return DetectedInverter(
                    driver_key=self.key,
                    protocol_family=self.protocol_family,
                    model_name=f"{self.key} Unit",
                    serial_number="X1",
                    probe_target=target,
                )

            async def async_probe_signature(self, transport, target):
                signature_calls.append(self.key)
                return False

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(
                _MatchingDriver("pi30", "pi30", 0x0994),
                _MatchingDriver("modbus_smg", "modbus_smg", 1),
            ),
        ):
            scan = await async_detect_inverter_candidates(
                object(),
                driver_hint="auto",
                allowed_driver_keys=("modbus_smg",),
            )

        self.assertEqual(signature_calls, ["modbus_smg"])
        self.assertEqual(
            [context.driver.key for context in scan.candidates],
            ["modbus_smg"],
        )

    def test_driver_keys_for_profile_prefixes_maps_catalog_and_direct_keys(self) -> None:
        from custom_components.eybond_local.runtime.driver_detection import (
            driver_keys_for_profile_prefixes,
        )

        self.assertEqual(
            driver_keys_for_profile_prefixes(
                (
                    "pi30_ascii/models/smartess_0925_compat.json",
                    "smartess_local/models/0925.json",
                    "unknown_family/models/x.json",
                    "",
                )
            ),
            ("pi30", "smartess_local"),
        )

    async def test_candidate_detection_returns_empty_exhausted_scan_with_probe_log(self) -> None:
        class _NeverProbedDriver:
            key = "pi30"
            protocol_family = "pi30"
            probe_timeout = 0
            signature_timeout = 0
            probe_targets = (ProbeTarget(devcode=0x0994, collector_addr=0xFF, device_addr=1),)

            async def async_probe(self, transport, target):
                raise AssertionError("must not probe with exhausted budget")

            async def async_probe_signature(self, transport, target):
                return False

        with patch(
            "custom_components.eybond_local.runtime.driver_detection.iter_drivers",
            return_value=(_NeverProbedDriver(),),
        ):
            scan = await async_detect_inverter_candidates(
                object(),
                driver_hint="auto",
                remaining_seconds=lambda: 0.0,
            )

        self.assertEqual(scan.candidates, ())
        self.assertTrue(scan.budget_exhausted)
        self.assertEqual(
            [(entry["driver"], entry["outcome"]) for entry in scan.probe_log],
            [("pi30", "skipped_budget_exhausted")],
        )


if __name__ == "__main__":
    unittest.main()
