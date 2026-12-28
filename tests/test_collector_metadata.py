"""Tests for the collector-metadata boundary (Phase 4 + ownership hardening).

Covers the wire-layer readers (structured outcomes on the REAL production
readers, not just synthetic route thunks), the metadata health model, and the
runtime service: cadence, merge precedence, force-liveness, dirty/invalidation,
collector-only bootstrap, dead-channel learning (delivered-but-empty, NOT
timeout), transport-vs-command outcome, durable-identity-aware cache, and the
generation pre/postflight guard.
"""

from __future__ import annotations

import asyncio
import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from custom_components.eybond_local.collector.at import CollectorAtResponse  # noqa: E402
from custom_components.eybond_local.collector.at_runtime import (  # noqa: E402
    read_runtime_collector_at_values,
)
from custom_components.eybond_local.collector.metadata import (  # noqa: E402
    AT_METADATA_CHANNEL,
    FRAMED_HARDWARE_BOOTSTRAP_CHANNEL,
    FRAMED_METADATA_CHANNEL,
    CollectorMetadataRoute,
    CollectorMetadataRouteSet,
    async_read_at_metadata,
    async_read_framed_metadata,
    build_collector_metadata_routes,
)
from custom_components.eybond_local.collector.metadata_result import (  # noqa: E402
    OUTCOME_COMMAND_ERROR,
    OUTCOME_EMPTY,
    OUTCOME_PARTIAL,
    OUTCOME_SUCCESS,
    OUTCOME_TRANSPORT_ERROR,
    CollectorMetadataChannelReadResult,
)
from custom_components.eybond_local.collector.parameter_registry import (  # noqa: E402
    FramedMetadataReadCursor,
    RUNTIME_COLLECTOR_PARAMETERS,
)
from custom_components.eybond_local.runtime.collector_metadata import (  # noqa: E402
    STATUS_CACHED,
    STATUS_RETRY_WAIT,
    STATUS_COMMAND_ERROR,
    STATUS_EMPTY,
    STATUS_FRESH,
    STATUS_SKIPPED_DEAD,
    STATUS_STALE_GENERATION,
    STATUS_TRANSPORT_ERROR,
    CollectorMetadataService,
)
from custom_components.eybond_local.runtime.metadata_health import (  # noqa: E402
    UNSUPPORTED_METADATA_CHANNEL_STRIKES,
    CollectorMetadataHealth,
)


# --- reader test doubles -----------------------------------------------------


class _ProgrammableAtTransport:
    """AT transport whose per-command behavior is scripted."""

    def __init__(self, script: dict[str, object]) -> None:
        # value: str -> blank/real value; "TIMEOUT"/"OSERROR" -> raise
        self._script = dict(script)
        self.queries: list[str] = []

    async def async_query(self, command: str) -> CollectorAtResponse:
        self.queries.append(command)
        behavior = self._script.get(command, "")
        if behavior == "TIMEOUT":
            raise asyncio.TimeoutError()
        if behavior == "OSERROR":
            raise OSError("socket down")
        return CollectorAtResponse(command=command, value=str(behavior), raw=f"AT+{command}:{behavior}")


class _FramedTransport:
    """Framed FC transport whose per-parameter behavior is scripted."""

    def __init__(self, responses: dict[int, bytes], *, raise_on: dict[int, Exception] | None = None) -> None:
        self._responses = dict(responses)
        self._raise_on = dict(raise_on or {})
        self.queries: list[int] = []

    async def async_send_collector(self, *, fcode, payload=b"", devcode=0, collector_addr=1):
        parameter = payload[0]
        self.queries.append(parameter)
        if parameter in self._raise_on:
            raise self._raise_on[parameter]
        if parameter in self._responses:
            return (None, self._responses[parameter])
        # well-formed "unsupported" -> non-zero code
        return (None, bytes((1, parameter)))


# --- service route helpers ---------------------------------------------------


def _reader(values=None, *, outcome=None, calls=None, raise_exc=None):
    values = dict(values or {})
    resolved = outcome if outcome is not None else (OUTCOME_SUCCESS if values else OUTCOME_EMPTY)

    async def _read():
        if calls is not None:
            calls.append(1)
        if raise_exc is not None:
            raise raise_exc
        return CollectorMetadataChannelReadResult(
            values=values if resolved in (OUTCOME_SUCCESS, OUTCOME_PARTIAL) else {},
            outcome=resolved,
        )

    return _read


def _framed_route(reader, *, generation=0):
    return CollectorMetadataRoute(
        channel_id=FRAMED_METADATA_CHANNEL, reader=reader, provenance="live", generation=generation
    )


def _at_route(reader, *, generation=0):
    return CollectorMetadataRoute(
        channel_id=AT_METADATA_CHANNEL, reader=reader, provenance="live", generation=generation
    )


def _bootstrap_route(reader, *, generation=0):
    return CollectorMetadataRoute(
        channel_id=FRAMED_HARDWARE_BOOTSTRAP_CHANNEL,
        reader=reader,
        provenance="live",
        generation=generation,
        is_bootstrap=True,
    )


def _routeset(*, framed=None, at=None, bootstrap=None, generation=0, provenance="live", identity=""):
    return CollectorMetadataRouteSet(
        generation=generation,
        provenance=provenance,
        identity=identity,
        framed=framed,
        at=at,
        bootstrap=bootstrap,
    )


# --- production reader outcome tests (item 2) --------------------------------


class AtReaderOutcomeTests(unittest.TestCase):
    def test_first_command_timeout_is_transport_error_no_values(self) -> None:
        transport = _ProgrammableAtTransport({"DTUPN": "TIMEOUT"})
        result = asyncio.run(read_runtime_collector_at_values(transport))
        self.assertEqual(result.outcome, OUTCOME_TRANSPORT_ERROR)
        self.assertTrue(result.timed_out)
        self.assertFalse(result.has_values)
        self.assertFalse(result.is_strike)
        self.assertEqual(result.safe_error_code, "at_response_timeout")
        # The sweep ended on the first timeout (not twelve).
        self.assertEqual(len(transport.queries), 1)

    def test_partial_then_timeout_is_partial_fresh_no_strike(self) -> None:
        transport = _ProgrammableAtTransport({"DTUPN": "E123", "ATVER": "TIMEOUT"})
        result = asyncio.run(read_runtime_collector_at_values(transport))
        self.assertEqual(result.outcome, OUTCOME_PARTIAL)
        self.assertTrue(result.is_fresh)
        self.assertFalse(result.is_strike)
        self.assertEqual(result.values.get("collector_pn"), "E123")

    def test_disconnect_is_transport_error_no_strike(self) -> None:
        transport = _ProgrammableAtTransport({"DTUPN": "OSERROR"})
        result = asyncio.run(read_runtime_collector_at_values(transport))
        self.assertEqual(result.outcome, OUTCOME_TRANSPORT_ERROR)
        self.assertFalse(result.is_strike)
        self.assertEqual(result.safe_error_code, "OSError")

    def test_all_answered_blank_is_empty_strike(self) -> None:
        transport = _ProgrammableAtTransport({})  # every command -> blank value
        result = asyncio.run(read_runtime_collector_at_values(transport))
        self.assertEqual(result.outcome, OUTCOME_EMPTY)
        self.assertTrue(result.is_strike)
        self.assertFalse(result.has_values)
        self.assertGreater(len(transport.queries), 1)  # whole sweep delivered

    def test_real_values_are_success(self) -> None:
        transport = _ProgrammableAtTransport({"DTUPN": "E123", "ATVER": "2.05"})
        result = asyncio.run(read_runtime_collector_at_values(transport))
        self.assertEqual(result.outcome, OUTCOME_SUCCESS)
        self.assertTrue(result.is_fresh)
        self.assertEqual(result.values.get("collector_pn"), "E123")

class FramedReaderOutcomeTests(unittest.TestCase):
    def test_silent_sweeps_are_bounded_and_eventually_retry_every_parameter(self) -> None:
        async def _run():
            parameters = [item.parameter for item in RUNTIME_COLLECTOR_PARAMETERS]
            transport = _FramedTransport({}, raise_on={p: TimeoutError() for p in parameters})
            cursor = FramedMetadataReadCursor()
            batches = []
            while True:
                before = len(transport.queries)
                result = await async_read_framed_metadata(transport, cursor=cursor)
                batches.append(result)
                self.assertLessEqual(len(transport.queries) - before, 2)
                self.assertEqual(result.outcome, OUTCOME_TRANSPORT_ERROR)
                self.assertTrue(result.timed_out)
                self.assertFalse(result.unsupported_semantic_fields)
                self.assertFalse(result.is_strike)
                if not cursor.next_index:
                    break
                self.assertLess(len(batches), len(parameters))
            self.assertEqual(transport.queries, parameters)
            await async_read_framed_metadata(transport, cursor=cursor)
            self.assertEqual(transport.queries[-2:], parameters[:2])
        asyncio.run(_run())

    def test_partial_timeout_sweep_resumes_without_starving_later_fields(self) -> None:
        async def _run():
            transport = _FramedTransport(
                {2: b"\x00\x02Q0000000000001", 6: b"\x00\x066.0"},
                raise_on={4: TimeoutError(), 5: TimeoutError()},
            )
            cursor = FramedMetadataReadCursor()
            first = await async_read_framed_metadata(transport, cursor=cursor)
            self.assertEqual(transport.queries, [2, 4, 5])
            self.assertGreater(first.deferred_commands, 0)
            self.assertEqual(first.values, {"collector_pn": "Q0000000000001"})
            second = await async_read_framed_metadata(transport, cursor=cursor)
            self.assertEqual(transport.queries[3], 6)
            self.assertEqual(second.values["collector_hardware_version"], "6.0")
            self.assertEqual(second.outcome, OUTCOME_PARTIAL)
            self.assertEqual(cursor.next_index, 0)
            self.assertFalse(second.deferred_commands)
        asyncio.run(_run())

    def test_explicit_unsupported_responses_do_not_spend_timeout_budget(self) -> None:
        transport = _FramedTransport({55: b"\x00\x37-60"})
        result = asyncio.run(async_read_framed_metadata(transport))
        self.assertEqual(len(transport.queries), len(RUNTIME_COLLECTOR_PARAMETERS))
        self.assertEqual(result.values["collector_signal_strength"], -60)
        self.assertEqual(result.outcome, OUTCOME_SUCCESS)
        self.assertFalse(result.timed_out)

    def test_disconnect_stops_immediately_and_cancellation_keeps_cursor(self) -> None:
        for error in (OSError("gone"), EOFError(), asyncio.CancelledError()):
            with self.subTest(error=type(error).__name__):
                cursor = FramedMetadataReadCursor(next_index=1)
                transport = _FramedTransport({}, raise_on={4: error})
                if isinstance(error, asyncio.CancelledError):
                    with self.assertRaises(asyncio.CancelledError):
                        asyncio.run(async_read_framed_metadata(transport, cursor=cursor))
                    self.assertEqual(cursor.next_index, 1)
                else:
                    result = asyncio.run(async_read_framed_metadata(transport, cursor=cursor))
                    self.assertEqual(result.outcome, OUTCOME_TRANSPORT_ERROR)
                    self.assertEqual(cursor.next_index, 2)
                self.assertEqual(transport.queries, [4])

    def test_delivery_failure_is_transport_error(self) -> None:
        transport = _FramedTransport({}, raise_on={2: OSError("down"), 5: OSError("down")})
        result = asyncio.run(async_read_framed_metadata(transport))
        self.assertEqual(result.outcome, OUTCOME_TRANSPORT_ERROR)
        self.assertFalse(result.has_values)

    def test_partial_success_when_some_answer(self) -> None:
        transport = _FramedTransport(
            {6: b"\x00\x06esp-collector/0.1.5/ESP32"},
            raise_on={2: TimeoutError()},
        )
        result = asyncio.run(async_read_framed_metadata(transport))
        self.assertEqual(result.outcome, OUTCOME_PARTIAL)
        self.assertEqual(result.values.get("collector_hardware_version"), "esp-collector/0.1.5/ESP32")

    def test_all_answered_is_success(self) -> None:
        transport = _FramedTransport({6: b"\x00\x06esp-collector/0.1.5/ESP32"})
        result = asyncio.run(async_read_framed_metadata(transport))
        self.assertEqual(result.outcome, OUTCOME_SUCCESS)

    def test_success_omits_blank_sibling_metadata(self) -> None:
        transport = _FramedTransport(
            {
                2: b"\x00\x02V0000000000001",
                41: b"\x00\x29",
            }
        )
        result = asyncio.run(async_read_framed_metadata(transport))
        self.assertEqual(result.outcome, OUTCOME_SUCCESS)
        self.assertEqual(result.values["collector_pn"], "V0000000000001")
        self.assertNotIn("collector_ssid", result.values)


class MetadataHealthModelTests(unittest.TestCase):
    def test_at_capability_probe_runs_once_per_session_generation(self) -> None:
        async def _run():
            calls: list[int] = []

            async def _probe():
                calls.append(1)
                return CollectorMetadataChannelReadResult(outcome=OUTCOME_EMPTY)

            service = CollectorMetadataService(dead_threshold=2)
            for _ in range(4):
                await service.async_refresh(
                    _routeset(
                        framed=_framed_route(_reader({"fc": 1}), generation=1),
                        at=CollectorMetadataRoute(
                            channel_id=AT_METADATA_CHANNEL,
                            reader=_probe,
                            provenance="live",
                            generation=1,
                            capability_probe=True,
                        ),
                        generation=1,
                    ),
                    poll_interval=1.0,
                )
            first_generation_calls = len(calls)
            await service.async_refresh(
                _routeset(
                    framed=_framed_route(_reader({"fc": 1}), generation=2),
                    at=CollectorMetadataRoute(
                        channel_id=AT_METADATA_CHANNEL,
                        reader=_probe,
                        provenance="live",
                        generation=2,
                        capability_probe=True,
                    ),
                    generation=2,
                ),
                poll_interval=1.0,
            )
            return first_generation_calls, len(calls), service.dead_channels()

        first, total, dead = asyncio.run(_run())
        self.assertEqual(first, 1)
        self.assertEqual(total, 2)
        self.assertNotIn(AT_METADATA_CHANNEL, dead)

    def test_empty_strikes_then_dead_then_revived(self) -> None:
        health = CollectorMetadataHealth()
        for _ in range(UNSUPPORTED_METADATA_CHANNEL_STRIKES - 1):
            health.record_empty(AT_METADATA_CHANNEL)
            self.assertFalse(health.is_dead(AT_METADATA_CHANNEL))
        health.record_empty(AT_METADATA_CHANNEL)
        self.assertTrue(health.is_dead(AT_METADATA_CHANNEL))
        health.record_alive(AT_METADATA_CHANNEL)
        self.assertFalse(health.is_dead(AT_METADATA_CHANNEL))

    def test_seed_and_clear(self) -> None:
        health = CollectorMetadataHealth()
        health.seed_dead((AT_METADATA_CHANNEL,))
        self.assertTrue(health.is_dead(AT_METADATA_CHANNEL))
        self.assertEqual(
            health.failure_count(AT_METADATA_CHANNEL),
            UNSUPPORTED_METADATA_CHANNEL_STRIKES,
        )
        self.assertEqual(health.dead_channels(), (AT_METADATA_CHANNEL,))
        health.clear()
        self.assertFalse(health.is_dead(AT_METADATA_CHANNEL))


# --- service tests -----------------------------------------------------------


class CadenceAndMergeTests(unittest.TestCase):
    def test_failed_sweep_cooldown_starts_at_completion_even_without_cache(self) -> None:
        async def _run():
            clock = [100.0]
            calls = []
            service = CollectorMetadataService()
            service._now = lambda: clock[0]

            async def _slow_failure():
                calls.append(clock[0])
                clock[0] += 40
                return CollectorMetadataChannelReadResult.transport_error("TimeoutError")

            routes = _routeset(framed=_framed_route(_slow_failure))
            failed = await service.async_refresh(routes, poll_interval=10)
            self.assertEqual(failed.channel_status[FRAMED_METADATA_CHANNEL], STATUS_TRANSPORT_ERROR)
            clock[0] = 169
            waiting = await service.async_refresh(routes, poll_interval=10)
            self.assertEqual(calls, [100])
            self.assertEqual(waiting.channel_status[FRAMED_METADATA_CHANNEL], STATUS_RETRY_WAIT)
            self.assertFalse(waiting.fresh)
            self.assertFalse(waiting.used_cached_channels)
            clock[0] = 170
            await service.async_refresh(routes, poll_interval=10)
            self.assertEqual(calls, [100, 170])
        asyncio.run(_run())

    def test_issue70_partial_loss_retains_cache_and_resumes_after_cooldown(self) -> None:
        async def _run():
            clock = [100.0]
            service = CollectorMetadataService()
            service._now = lambda: clock[0]
            service.framed_values = {"collector_ssid": "Lab"}
            transport = _FramedTransport(
                {2: b"\x00\x02Q0000000000001", 6: b"\x00\x066.0"},
                raise_on={4: TimeoutError(), 5: TimeoutError()},
            )
            routes = build_collector_metadata_routes(framed_transport=transport, generation=1)
            first = await service.async_refresh(routes, poll_interval=10)
            self.assertEqual(first.partial_channels, (FRAMED_METADATA_CHANNEL,))
            self.assertEqual(first.merged_values["collector_ssid"], "Lab")
            self.assertEqual(transport.queries, [2, 4, 5])
            await service.async_refresh(routes, poll_interval=10)
            self.assertEqual(transport.queries, [2, 4, 5])
            clock[0] = 130
            second = await service.async_refresh(routes, poll_interval=10)
            self.assertEqual(second.merged_values["collector_pn"], "Q0000000000001")
            self.assertEqual(second.merged_values["collector_hardware_version"], "6.0")
            # Explicit unsupported reply on resumed parameter 41 removes its old cache.
            self.assertNotIn("collector_ssid", second.merged_values)
            self.assertFalse(service.dead_channels())
        asyncio.run(_run())

    def test_new_generation_and_explicit_liveness_bypass_failure_cooldown(self) -> None:
        async def _run():
            calls = []
            service = CollectorMetadataService()
            service._now = lambda: 100.0
            routes = _routeset(generation=1, framed=_framed_route(
                _reader(outcome=OUTCOME_TRANSPORT_ERROR, calls=calls)))
            await service.async_refresh(routes, poll_interval=10)
            await service.async_refresh(routes, poll_interval=10)
            self.assertEqual(len(calls), 1)
            await service.async_refresh(routes, poll_interval=10, force_liveness=True)
            self.assertEqual(len(calls), 2)
            routes = _routeset(generation=2, framed=routes.framed)
            await service.async_refresh(routes, poll_interval=10)
            self.assertEqual(len(calls), 3)
            service.invalidate()
            await service.async_refresh(routes, poll_interval=10)
            self.assertEqual(len(calls), 4)
        asyncio.run(_run())

    def test_partial_blank_clears_only_observed_fields(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            service.framed_values = {"collector_ssid": "old", "version": "keep"}

            async def _partial():
                return CollectorMetadataChannelReadResult(
                    values={"collector_pn": "Q0000000000001"},
                    outcome=OUTCOME_PARTIAL,
                    observed_semantic_fields=frozenset({"collector_pn", "collector_ssid"}),
                )

            result = await service.async_refresh(_routeset(framed=_framed_route(_partial)), poll_interval=10)
            self.assertNotIn("collector_ssid", result.merged_values)
            self.assertEqual(result.merged_values["version"], "keep")
        asyncio.run(_run())

    def test_framed_cadence_skips_within_interval(self) -> None:
        async def _run():
            calls = []
            service = CollectorMetadataService()
            routes = _routeset(framed=_framed_route(_reader({"a": 1}, calls=calls)))
            await service.async_refresh(routes, poll_interval=10.0)
            first = len(calls)
            result = await service.async_refresh(routes, poll_interval=10.0)
            return first, len(calls), result

        first, second, result = asyncio.run(_run())
        self.assertEqual(first, 1)
        self.assertEqual(second, 1)
        self.assertIn(FRAMED_METADATA_CHANNEL, result.used_cached_channels)

    def test_dual_channel_defensive_merge_keeps_framed_primary(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            routes = _routeset(
                framed=_framed_route(_reader({"collector_server_endpoint": "fc", "fc_only": 1})),
                at=_at_route(_reader({"collector_server_endpoint": "at", "at_only": 2})),
            )
            return await service.async_refresh(routes, poll_interval=10.0)

        result = asyncio.run(_run())
        self.assertEqual(result.merged_values["collector_server_endpoint"], "fc")
        self.assertEqual(result.merged_values["fc_only"], 1)
        self.assertEqual(result.merged_values["at_only"], 2)

    def test_real_dual_readers_keep_framed_ssid_when_at_query_is_blank(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            framed_transport = _FramedTransport(
                {
                    2: b"\x00\x02V0000000000001",
                    41: b"\x00\x29Droid",
                }
            )
            at_transport = _ProgrammableAtTransport(
                {
                    "DTUPN": "V0000000000001",
                    "WFSS": "-40",
                    "INTPARA41": "",
                }
            )
            routes = _routeset(
                framed=_framed_route(
                    lambda: async_read_framed_metadata(framed_transport)
                ),
                at=_at_route(lambda: async_read_at_metadata(at_transport)),
            )
            return await service.async_refresh(routes, poll_interval=10.0)

        result = asyncio.run(_run())
        self.assertEqual(result.merged_values["collector_ssid"], "Droid")
        self.assertEqual(result.merged_values["collector_signal_strength"], -40)

    def test_force_liveness_reReads_framed(self) -> None:
        async def _run():
            calls = []
            service = CollectorMetadataService()
            routes = _routeset(framed=_framed_route(_reader({"a": 1}, calls=calls)))
            await service.async_refresh(routes, poll_interval=10.0)
            await service.async_refresh(routes, poll_interval=10.0, force_liveness=True)
            return len(calls)

        self.assertEqual(asyncio.run(_run()), 2)

    def test_invalidate_forces_reRead(self) -> None:
        async def _run():
            calls = []
            service = CollectorMetadataService()
            routes = _routeset(framed=_framed_route(_reader({"a": 1}, calls=calls)))
            await service.async_refresh(routes, poll_interval=10.0)
            service.invalidate()
            await service.async_refresh(routes, poll_interval=10.0)
            return len(calls)

        self.assertEqual(asyncio.run(_run()), 2)


class BootstrapTests(unittest.TestCase):
    def test_bootstrap_reads_identity_then_skips_once_known(self) -> None:
        async def _run():
            calls = []
            service = CollectorMetadataService()
            routes = _routeset(
                bootstrap=_bootstrap_route(
                    _reader({"collector_hardware_version": "esp-collector/0.1.5/ESP32"}, calls=calls)
                ),
            )
            result = await service.async_refresh(routes, poll_interval=10.0)
            first = len(calls)
            service._framed_bootstrap_last_attempt = -1000.0
            await service.async_refresh(routes, poll_interval=10.0)
            return first, len(calls), result

        first, second, result = asyncio.run(_run())
        self.assertEqual(first, 1)
        self.assertEqual(second, 1)
        self.assertEqual(
            result.merged_values["collector_hardware_version"], "esp-collector/0.1.5/ESP32"
        )


class DeadChannelTests(unittest.TestCase):
    def test_at_channel_learned_dead_on_empty_then_revived(self) -> None:
        async def _run():
            calls = []
            service = CollectorMetadataService()
            routes = _routeset(at=_at_route(_reader({}, outcome=OUTCOME_EMPTY, calls=calls)))
            for _ in range(UNSUPPORTED_METADATA_CHANNEL_STRIKES):
                service.at_last_attempt_monotonic = -1000.0
                service.dirty = True
                await service.async_refresh(routes, poll_interval=10.0)
            learned = len(calls)
            # Dead: skipped even with cadence forced open.
            service.at_last_attempt_monotonic = -1000.0
            service.dirty = True
            result = await service.async_refresh(routes, poll_interval=10.0)
            after_dead = len(calls)
            # Explicit recheck revives.
            service.clear_channel_health()
            service.at_last_attempt_monotonic = -1000.0
            service.dirty = True
            await service.async_refresh(routes, poll_interval=10.0)
            after_revive = len(calls)
            return learned, after_dead, after_revive, result

        learned, after_dead, after_revive, result = asyncio.run(_run())
        self.assertEqual(learned, UNSUPPORTED_METADATA_CHANNEL_STRIKES)
        self.assertEqual(after_dead, learned)
        self.assertEqual(result.channel_status[AT_METADATA_CHANNEL], STATUS_SKIPPED_DEAD)
        self.assertEqual(after_revive, learned + 1)

    def test_transport_error_preserves_cache_and_stages_no_strike(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            good = _routeset(at=_at_route(_reader({"collector_link_status": "up"})))
            await service.async_refresh(good, poll_interval=10.0)
            service.at_last_attempt_monotonic = -1000.0
            service.dirty = True
            bad = _routeset(at=_at_route(_reader({}, outcome=OUTCOME_TRANSPORT_ERROR)))
            result = await service.async_refresh(bad, poll_interval=10.0)
            return service.merged_values(), result, service.at_channel_disabled()

        merged, result, disabled = asyncio.run(_run())
        self.assertEqual(merged.get("collector_link_status"), "up")
        self.assertEqual(result.channel_status[AT_METADATA_CHANNEL], STATUS_TRANSPORT_ERROR)
        self.assertFalse(disabled)

    def test_command_error_stages_no_strike(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            routes = _routeset(at=_at_route(_reader({}, outcome=OUTCOME_COMMAND_ERROR)))
            for _ in range(UNSUPPORTED_METADATA_CHANNEL_STRIKES + 1):
                service.at_last_attempt_monotonic = -1000.0
                service.dirty = True
                await service.async_refresh(routes, poll_interval=10.0)
            return service.at_channel_disabled()

        self.assertFalse(asyncio.run(_run()))

    def test_reader_raise_is_treated_as_transport_error(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            routes = _routeset(at=_at_route(_reader({}, raise_exc=ConnectionError("boom"))))
            result = await service.async_refresh(routes, poll_interval=10.0)
            return result, service.at_channel_disabled()

        result, disabled = asyncio.run(_run())
        self.assertEqual(result.channel_status[AT_METADATA_CHANNEL], STATUS_TRANSPORT_ERROR)
        self.assertFalse(disabled)


class GenerationGuardTests(unittest.TestCase):
    def test_failed_obsolete_reader_does_not_throttle_new_session(self) -> None:
        async def _run():
            generation = [1]
            service = CollectorMetadataService(generation_provider=lambda: generation[0])
            service._now = lambda: 100.0

            async def _old_failure():
                generation[0] = 2
                raise TimeoutError()

            old = await service.async_refresh(
                _routeset(generation=1, framed=_framed_route(_old_failure)),
                poll_interval=10,
            )
            self.assertEqual(old.channel_status[FRAMED_METADATA_CHANNEL], STATUS_STALE_GENERATION)
            self.assertIsNone(service._framed_last_attempt)
            new = await service.async_refresh(
                _routeset(generation=2, framed=_framed_route(_reader({"version": "new"}))),
                poll_interval=10,
            )
            self.assertEqual(new.merged_values, {"version": "new"})
            self.assertTrue(new.fresh)
        asyncio.run(_run())

    def test_stale_unsupported_result_does_not_change_field_ownership(self) -> None:
        async def _run():
            generation = [1]
            service = CollectorMetadataService(generation_provider=lambda: generation[0])
            service.framed_values = {"collector_ssid": "keep"}

            async def _old_result():
                generation[0] = 2
                return CollectorMetadataChannelReadResult(
                    outcome=OUTCOME_EMPTY,
                    unsupported_semantic_fields=frozenset({"collector_ssid"}),
                )

            result = await service.async_refresh(
                _routeset(generation=1, framed=_framed_route(_old_result)), poll_interval=10,
            )
            self.assertEqual(result.merged_values["collector_ssid"], "keep")
            self.assertFalse(service._framed_unsupported_semantic_fields)
        asyncio.run(_run())

    def test_stale_generation_postflight_discards_result(self) -> None:
        async def _run():
            generation = {"value": 1}
            service = CollectorMetadataService(generation_provider=lambda: generation["value"])

            async def _slow():
                generation["value"] = 2
                return CollectorMetadataChannelReadResult(
                    values={"collector_server_endpoint": "stale"}, outcome=OUTCOME_SUCCESS
                )

            routes = _routeset(framed=_framed_route(_slow, generation=1), generation=1)
            result = await service.async_refresh(routes, poll_interval=10.0)
            return result, service.merged_values()

        result, merged = asyncio.run(_run())
        self.assertEqual(result.channel_status[FRAMED_METADATA_CHANNEL], STATUS_STALE_GENERATION)
        self.assertNotIn("collector_server_endpoint", merged)
        self.assertIsNone(result.observed_endpoint)

    def test_generation_preflight_skips_second_reader(self) -> None:
        async def _run():
            generation = {"value": 5}
            service = CollectorMetadataService(generation_provider=lambda: generation["value"])
            framed_calls = []
            at_calls = []

            async def _framed():
                framed_calls.append(1)
                generation["value"] = 6  # session moves on after the framed read
                return CollectorMetadataChannelReadResult(values={"a": 1}, outcome=OUTCOME_SUCCESS)

            routes = _routeset(
                framed=_framed_route(_framed, generation=5),
                at=_at_route(_reader({"b": 2}, calls=at_calls)),
                generation=5,
            )
            result = await service.async_refresh(routes, poll_interval=10.0)
            return framed_calls, at_calls, result

        framed_calls, at_calls, result = asyncio.run(_run())
        self.assertEqual(len(framed_calls), 1)
        self.assertEqual(at_calls, [])  # stale route never queried
        self.assertEqual(result.channel_status[AT_METADATA_CHANNEL], STATUS_STALE_GENERATION)


class IdentityAwareCacheTests(unittest.TestCase):
    def test_same_pn_reconnect_preserves_cache(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            r1 = _routeset(framed=_framed_route(_reader({"x": 1})), identity="PN-FULL-1")
            await service.async_refresh(r1, poll_interval=10.0)
            # reconnect, same PN, cadence not due -> cache preserved
            r2 = _routeset(framed=_framed_route(_reader({"x": 2})), identity="PN-FULL-1")
            result = await service.async_refresh(r2, poll_interval=10.0)
            return result.merged_values

        merged = asyncio.run(_run())
        self.assertEqual(merged.get("x"), 1)  # cached, not re-read

    def test_short_to_full_pn_enrichment_preserves_cache(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            # Synthetic short PN (exactly the 10-char prefix-match minimum) that is
            # a prefix of the fuller allowlisted synthetic PN read later.
            r1 = _routeset(framed=_framed_route(_reader({"x": 1})), identity="V000000000")
            await service.async_refresh(r1, poll_interval=10.0)
            short_identity = service.identity
            r2 = _routeset(framed=_framed_route(_reader({"x": 2})), identity="V0000000000001")
            result = await service.async_refresh(r2, poll_interval=10.0)
            return short_identity, service.identity, result.merged_values

        short_identity, full_identity, merged = asyncio.run(_run())
        self.assertEqual(merged.get("x"), 1)  # cache preserved across enrichment
        # identity enriched to the fuller PN (not cleared)
        self.assertTrue(full_identity)

    def test_different_pn_invalidates_cache_and_health(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            r1 = _routeset(
                framed=_framed_route(_reader({"x": 1})),
                at=_at_route(_reader({}, outcome=OUTCOME_EMPTY)),
                identity="PN-DEVICE-A",
            )
            # drive AT dead for device A
            for _ in range(UNSUPPORTED_METADATA_CHANNEL_STRIKES):
                service.at_last_attempt_monotonic = -1000.0
                service.dirty = True
                await service.async_refresh(r1, poll_interval=10.0)
            was_dead = service.at_channel_disabled()
            # device swap: different durable PN
            r2 = _routeset(framed=_framed_route(_reader({"y": 9})), identity="PN-DEVICE-B")
            result = await service.async_refresh(r2, poll_interval=10.0)
            return was_dead, service.at_channel_disabled(), result.merged_values

        was_dead, still_dead, merged = asyncio.run(_run())
        self.assertTrue(was_dead)
        self.assertFalse(still_dead)  # health cleared on identity change
        self.assertNotIn("x", merged)  # device A's values gone
        self.assertEqual(merged.get("y"), 9)

    def test_provisional_pn_less_session_does_not_overwrite_durable_cache(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            r1 = _routeset(framed=_framed_route(_reader({"x": 1})), identity="PN-DURABLE")
            await service.async_refresh(r1, poll_interval=10.0)
            # a PN-less provisional session must not overwrite the durable cache
            service.dirty = True
            r2 = _routeset(framed=_framed_route(_reader({"x": 999})), identity="")
            result = await service.async_refresh(r2, poll_interval=10.0)
            return result.merged_values, service.identity

        merged, identity = asyncio.run(_run())
        self.assertEqual(merged.get("x"), 1)  # durable cache preserved
        self.assertEqual(identity, "PN-DURABLE")

    def test_conflict_does_not_publish_cache_as_new_device_metadata(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            r1 = _routeset(framed=_framed_route(_reader({"x": 1})), identity="PN-DURABLE")
            await service.async_refresh(r1, poll_interval=10.0)
            conflict = CollectorMetadataRouteSet(provenance="conflict", identity="")
            result = await service.async_refresh(conflict, poll_interval=10.0)
            # cache preserved internally, but not published in the conflict result
            return result.merged_values, service.merged_values()

        published, internal = asyncio.run(_run())
        self.assertEqual(published, {})
        self.assertEqual(internal.get("x"), 1)


class AuthoritativeOverlayTests(unittest.TestCase):
    def test_uart_observation_is_only_the_fresh_framed_field(self):
        async def run():
            service = CollectorMetadataService()
            key = "collector_serial_baudrate"
            routes = _routeset(framed=_framed_route(_reader({key: "2400-8-1-0"})))
            first = await service.async_refresh(routes, poll_interval=10)
            self.assertEqual(first.observed_framed_baud, 2400)
            cached = await service.async_refresh(routes, poll_interval=10)
            self.assertIsNone(cached.observed_framed_baud)
            partial = _routeset(framed=_framed_route(_reader({"x": 1}, outcome=OUTCOME_PARTIAL)))
            other = await service.async_refresh(partial, poll_interval=10, force_liveness=True)
            self.assertTrue(other.fresh)
            self.assertEqual(other.merged_values[key], "2400-8-1-0")
            self.assertIsNone(other.observed_framed_baud)
            for routes in (
                _routeset(at=_at_route(_reader({key: "2400"}))),
                _routeset(framed=_framed_route(_reader({key: "2400,broken"}))),
            ):
                result = await service.async_refresh(routes, poll_interval=10, force_liveness=True)
                self.assertIsNone(result.observed_framed_baud)

        asyncio.run(run())

    def test_overlay_survives_next_cadence_gated_sweep(self) -> None:
        async def _run():
            calls = []
            service = CollectorMetadataService()
            routes = _routeset(
                framed=_framed_route(_reader({"collector_server_endpoint": "swept"}, calls=calls))
            )
            first = await service.async_refresh(routes, poll_interval=10.0)
            self.assertEqual(first.observed_endpoint, "swept")
            service.apply_authoritative_values({"collector_server_endpoint": "written"})
            result = await service.async_refresh(routes, poll_interval=10.0)
            self.assertIsNone(result.observed_endpoint)
            return result.merged_values["collector_server_endpoint"], len(calls)

        endpoint, calls = asyncio.run(_run())
        self.assertEqual(endpoint, "written")
        self.assertEqual(calls, 1)

    def test_partial_sweep_with_other_fresh_values_does_not_confirm_endpoint(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            service.apply_authoritative_values({"collector_server_endpoint": "written"})
            routes = _routeset(framed=_framed_route(_reader({"x": 1}, outcome=OUTCOME_PARTIAL)))
            result = await service.async_refresh(routes, poll_interval=10, force_liveness=True)
            self.assertTrue(result.fresh)
            self.assertEqual(result.merged_values["collector_server_endpoint"], "written")
            self.assertIsNone(result.observed_endpoint)

        asyncio.run(_run())


class DiagnosticsTests(unittest.TestCase):
    def test_diagnostics_report_counts_and_dead_channels_without_secrets(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            service.seed_dead_channels((AT_METADATA_CHANNEL,))
            routes = _routeset(
                framed=_framed_route(_reader({"collector_server_endpoint": "secret"}), generation=3),
                at=_at_route(_reader({}, outcome=OUTCOME_EMPTY), generation=3),
                generation=3,
                identity="PN-X",
            )
            await service.async_refresh(routes, poll_interval=10.0)
            return service.diagnostics(routes)

        diag = asyncio.run(_run())
        self.assertEqual(diag["route_provenance"], "live")
        self.assertEqual(diag["session_generation"], 3)
        self.assertTrue(diag["identity_known"])
        dead = {entry["channel_id"] for entry in diag["dead_channels"]}
        self.assertIn(AT_METADATA_CHANNEL, dead)
        for entry in diag["dead_channels"]:
            self.assertIn("threshold", entry)
            self.assertIn("consecutive_failures", entry)
        framed_row = next(r for r in diag["routes"] if r["channel_id"] == FRAMED_METADATA_CHANNEL)
        self.assertIn("attempted_commands", framed_row)
        self.assertIn("outcome", framed_row)
        # No secrets anywhere in the diagnostics payload.
        self.assertNotIn("secret", str(diag))


class RouteBuilderTests(unittest.TestCase):
    def test_explicit_framed_unsupported_moves_ssid_owner_to_at_for_generation(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            framed_transport = _FramedTransport(
                {2: b"\x00\x02V0000000000001"}
            )
            at_transport = _ProgrammableAtTransport(
                {
                    "DTUPN": "V0000000000001",
                    "INTPARA41": "LegacyWiFi",
                }
            )
            routes = build_collector_metadata_routes(
                framed_transport=framed_transport,
                at_transport=at_transport,
                generation=7,
                identity="V0000000000001",
                at_capability_confirmed=True,
            )
            first = await service.async_refresh(routes, poll_interval=1.0)
            service.dirty = True
            second = await service.async_refresh(routes, poll_interval=1.0)
            return (
                first,
                second,
                framed_transport.queries.count(41),
                at_transport.queries.count("INTPARA41"),
            )

        first, second, framed_41, at_41 = asyncio.run(_run())
        self.assertEqual(first.merged_values["collector_ssid"], "LegacyWiFi")
        self.assertEqual(second.merged_values["collector_ssid"], "LegacyWiFi")
        self.assertEqual(framed_41, 1)
        self.assertEqual(at_41, 2)

    def test_builder_omits_bootstrap_when_framed_present(self) -> None:
        routes = build_collector_metadata_routes(
            framed_transport=object(),
            at_transport=object(),
            bootstrap_transport=object(),
            at_capability_confirmed=True,
        )
        self.assertIsNotNone(routes.framed)
        self.assertIsNotNone(routes.at)
        self.assertIsNone(routes.bootstrap)
        assert routes.at is not None
        self.assertIn("collector_ssid", routes.at.excluded_semantic_fields)
        assert routes.framed is not None
        self.assertIn(
            "collector_signal_strength",
            routes.framed.excluded_semantic_fields,
        )
        self.assertNotIn(
            "collector_signal_strength",
            routes.at.excluded_semantic_fields,
        )

    def test_unconfirmed_at_facade_is_one_identity_probe_not_a_full_sweep(self) -> None:
        async def _run():
            at_transport = _ProgrammableAtTransport(
                {"DTUPN": "E50000200000000001"}
            )
            routes = build_collector_metadata_routes(
                framed_transport=object(),
                at_transport=at_transport,
                at_capability_confirmed=False,
            )
            assert routes.at is not None
            result = await routes.at.reader()
            return routes.at, at_transport.queries, result

        route, queries, result = asyncio.run(_run())
        self.assertTrue(route.capability_probe)
        self.assertEqual(queries, ["DTUPN"])
        self.assertEqual(result.outcome, OUTCOME_SUCCESS)
        self.assertEqual(result.values, {})

    def test_dual_route_queries_ssid_only_through_framed_owner(self) -> None:
        async def _run():
            at_transport = _ProgrammableAtTransport(
                {
                    "DTUPN": "V0000000000001",
                    "INTPARA41": "LegacyWiFi",
                    "INTPARA49": "ssid,-50",
                }
            )
            routes = build_collector_metadata_routes(
                framed_transport=object(),
                at_transport=at_transport,
                at_capability_confirmed=True,
            )
            assert routes.at is not None
            result = await routes.at.reader()
            return at_transport.queries, result

        queries, result = asyncio.run(_run())
        self.assertNotIn("INTPARA41", queries)
        self.assertNotIn("collector_ssid", result.values)
        self.assertNotIn("INTPARA49", queries)
        self.assertNotIn("collector_wifi_scan_list", result.values)

    def test_framed_delivery_failure_does_not_transfer_ssid_owner(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            framed_transport = _FramedTransport(
                {2: b"\x00\x02V0000000000001"},
                raise_on={41: TimeoutError()},
            )
            at_transport = _ProgrammableAtTransport(
                {
                    "DTUPN": "V0000000000001",
                    "INTPARA41": "LegacyWiFi",
                }
            )
            routes = build_collector_metadata_routes(
                framed_transport=framed_transport,
                at_transport=at_transport,
                generation=8,
                identity="V0000000000001",
                at_capability_confirmed=True,
            )
            result = await service.async_refresh(routes, poll_interval=1.0)
            return result, at_transport.queries, service.diagnostics(routes)

        result, queries, diagnostics = asyncio.run(_run())
        self.assertNotIn("collector_ssid", result.merged_values)
        self.assertNotIn("INTPARA41", queries)
        at_owned = set(diagnostics["semantic_ownership"]["at_owned_fields"])
        self.assertNotIn("collector_ssid", at_owned)
        self.assertTrue(
            {
                "collector_signal_strength",
                "collector_signal_strength_raw",
                "collector_signal_strength_source",
            }.issubset(at_owned)
        )

    def test_new_session_generation_renegotiates_ssid_owner(self) -> None:
        async def _run():
            service = CollectorMetadataService()
            legacy_framed = _FramedTransport(
                {2: b"\x00\x02V0000000000001"}
            )
            at_transport = _ProgrammableAtTransport(
                {
                    "DTUPN": "V0000000000001",
                    "INTPARA41": "LegacyWiFi",
                }
            )
            first_routes = build_collector_metadata_routes(
                framed_transport=legacy_framed,
                at_transport=at_transport,
                generation=9,
                identity="V0000000000001",
                at_capability_confirmed=True,
            )
            await service.async_refresh(first_routes, poll_interval=1.0)

            current_framed = _FramedTransport(
                {
                    2: b"\x00\x02V0000000000001",
                    41: b"\x00\x29CurrentWiFi",
                }
            )
            second_routes = build_collector_metadata_routes(
                framed_transport=current_framed,
                at_transport=at_transport,
                generation=10,
                identity="V0000000000001",
                at_capability_confirmed=True,
            )
            service.dirty = True
            result = await service.async_refresh(second_routes, poll_interval=1.0)
            return result, current_framed.queries, service.diagnostics(second_routes)

        result, framed_queries, diagnostics = asyncio.run(_run())
        self.assertEqual(result.merged_values["collector_ssid"], "CurrentWiFi")
        self.assertIn(41, framed_queries)
        self.assertNotIn(
            "collector_ssid",
            diagnostics["semantic_ownership"]["at_owned_fields"],
        )

    def test_at_only_route_keeps_intpara41_as_ssid_owner(self) -> None:
        async def _run():
            at_transport = _ProgrammableAtTransport(
                {"DTUPN": "V0000000000001", "INTPARA41": "LegacyWiFi"}
            )
            routes = build_collector_metadata_routes(at_transport=at_transport)
            assert routes.at is not None
            result = await routes.at.reader()
            return at_transport.queries, result

        queries, result = asyncio.run(_run())
        self.assertIn("INTPARA41", queries)
        self.assertEqual(result.values["collector_ssid"], "LegacyWiFi")

    def test_builder_offers_bootstrap_only_without_framed(self) -> None:
        routes = build_collector_metadata_routes(
            at_transport=object(), bootstrap_transport=object(), identity="PN"
        )
        self.assertIsNone(routes.framed)
        self.assertIsNotNone(routes.bootstrap)
        self.assertEqual(routes.identity, "PN")


if __name__ == "__main__":
    unittest.main()
