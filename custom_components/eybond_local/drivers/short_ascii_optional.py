"""Bounded optional FC4 reads, with per-runtime freshness and negative caching."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Callable

from ..models import DetectedInverter
from ..payload.short_ascii import (
    RB_CURRENT_POWER_KEYS, ShortAsciiError, ShortAsciiSession,
    parse_f, parse_mp, parse_rb, parse_rh,
)
from .command_support import (
    command_skipped_as_unsupported, commit_cycle_failures, record_command_failure,
    record_command_success, unsupported_commands,
)
from .short_ascii_battery_dc import battery_dc_power_values
from .short_ascii_mppt_held import mppt_held_for
from .short_ascii_mppt_optional import (
    ADMIT_OPTION_KEY, COMMAND as MPPT_COMMAND, HEALTH_HEALTHY, HEALTH_POISONED,
    INTERVAL as MPPT_INTERVAL, SETTINGS_INTERVAL, STRUCTURAL_BACKOFF, TTL as MPPT_TTL,
    MpptPollDiag, is_admitted, mppt_health_for, peek_mppt_framing_failure_latch,
    request_runtime_sample, request_settings_sample, should_poison_mppt_aux,
    take_mppt_framing_failure_latch,
)
from .short_ascii_rb_filter import RbPublishFilter

STATE_KEY = "short_ascii_optional_reads"
_PREFIX = "short_ascii:"
# Envelope/transport soft errors. MPPT soft-handles ConnectionError (fence);
# FC4 re-raises disconnect so Q1 wipe stays correct.
_SOFT_ERRORS = (ShortAsciiError, asyncio.TimeoutError, ConnectionError, ValueError, TypeError)


@dataclass
class OptionalSample:
    command: str
    interval: float
    ttl: float
    parser: Callable[[bytes], dict[str, object]]
    next_due: float = 0
    sampled_at: float | None = None
    values: dict[str, object] = field(default_factory=dict)
    outcome: str = "not_checked"

    def clear(self) -> None:
        self.values.clear()
        self.sampled_at = None

    def fresh_values(self, now: float) -> dict[str, object]:
        if self.sampled_at is not None and not 0 <= now - self.sampled_at < self.ttl:
            self.clear()
            self.outcome = "expired"
        return dict(self.values)


@dataclass
class OptionalReads:
    # These references are runtime scope, not a second source of device identity.
    # The hub clears runtime_state on recovery/rebinding. Never persist samples.
    transport: object
    inverter: object
    last_clock: float
    samples: tuple[OptionalSample, ...] = field(default_factory=lambda: (
        OptionalSample("RB", interval=30, ttl=60, parser=parse_rb),
        OptionalSample("F", interval=900, ttl=900, parser=parse_f),
        # Settings block; same cadence as F. Gate for RB current ÷10 publish.
        OptionalSample("RH", interval=900, ttl=900, parser=parse_rh),
        # Aux 0200 only when admitted; parser unused — request path special-cased.
        OptionalSample(MPPT_COMMAND, interval=MPPT_INTERVAL, ttl=MPPT_TTL, parser=dict),
    ))
    rb_filter: RbPublishFilter = field(default_factory=RbPublishFilter)
    # True only when this refresh parsed a new live RB sample (not a TTL replay).
    rb_live_read: bool = False
    # Quiet stuck-aux counters. Survive optional.clear() on a Q1 miss.
    mppt_diag: MpptPollDiag = field(default_factory=MpptPollDiag)
    # 0202 is not a sample in ``samples``: it must not take the one FC4/0200 slot
    # and must not mark the 0200 channel poisoned. The next-due deadline lives
    # on MpptHealth, which clear() and a hub reset both keep. The aux socket
    # is still shared.
    mppt_settings_sampled_at: float | None = None
    mppt_settings_values: dict[str, object] = field(default_factory=dict)
    # Device Control menu. Idle only, and only when admit_short_ascii_mppt is
    # true, so RB keeps the 30 s slot. Held for three intervals, same shape
    # as 0202. A failure is not "unsupported": it is due again in ~30 s, but
    # the next idle cycle where 0202 is eligible is left for that one settings
    # read. Without admission the hold is left as-is, MP is not queried, and
    # neither hold is copied into the published values.
    mp_next_due: float = 0
    mp_sampled_at: float | None = None
    mp_values: dict[str, object] = field(default_factory=dict)

    def clear(self) -> None:
        for sample in self.samples:
            sample.clear()
            sample.next_due = 0
            sample.outcome = "not_checked"
        self.rb_filter.clear()
        self.mppt_settings_values.clear()
        self.mppt_settings_sampled_at = None
        self.mp_values.clear()
        self.mp_sampled_at = None
        self.mp_next_due = 0

    def _sample(self, command: str) -> OptionalSample | None:
        for sample in self.samples:
            if sample.command == command:
                return sample
        return None

    def _fresh_sample(self, command: str, now: float) -> OptionalSample | None:
        sample = self._sample(command)
        if sample is None or sample.sampled_at is None:
            return None
        if not 0 <= now - sample.sampled_at < sample.ttl:
            return None
        return sample

    def _f_ratings(self, now: float) -> tuple[float | None, float | None, float | None]:
        sample = self._fresh_sample("F", now)
        if sample is None:
            return None, None, None
        rated_v = sample.values.get("short_ascii_rated_voltage")
        rated_a = sample.values.get("short_ascii_rated_current")
        rated_bat = sample.values.get("short_ascii_rated_battery_voltage")
        return (
            float(rated_v) if isinstance(rated_v, (int, float)) else None,
            float(rated_a) if isinstance(rated_a, (int, float)) else None,
            float(rated_bat) if isinstance(rated_bat, (int, float)) else None,
        )

    def _f_ratings_complete(self, now: float) -> bool:
        rated_v, rated_a, rated_bat = self._f_ratings(now)
        return (
            rated_v is not None and rated_v > 0
            and rated_a is not None and rated_a > 0
            and rated_bat is not None and rated_bat > 0
        )

    def _rh_decimals_enabled(self, now: float) -> bool:
        """True only while a fresh RH sample reports accuracy == 1 (with decimals)."""
        sample = self._fresh_sample("RH", now)
        if sample is None:
            return False
        return sample.values.get("short_ascii_bms_current_display_accuracy") == 1

    def _currents_publishable(self, now: float) -> bool:
        # RH=1 is the scale discriminator. F must be present for I/P bound evidence.
        return self._rh_decimals_enabled(now) and self._f_ratings_complete(now)

    def _strip_ungated_currents(
        self, values: dict[str, object], now: float,
    ) -> dict[str, object]:
        if self._currents_publishable(now):
            return values
        out = dict(values)
        for key in RB_CURRENT_POWER_KEYS:
            out.pop(key, None)
        return out

    async def _request_mppt(self) -> dict[str, object]:
        """Solicit documented 0200 only via the shared facade; never 0202."""

        return await request_runtime_sample(self.transport)

    def _apply_rb_parse(self, sample: OptionalSample, parsed: dict[str, object], now: float) -> None:
        rated_v, rated_a, rated_bat = self._f_ratings(now)
        candidate = self._strip_ungated_currents(dict(parsed), now)
        # Derive measured DC only when I keys remain (RH=1 + F present).
        candidate.update(battery_dc_power_values(candidate))
        decision = self.rb_filter.decide(
            candidate, now=now,
            rated_voltage=rated_v, rated_current=rated_a, rated_battery_voltage=rated_bat,
        )
        sample.outcome = decision.outcome
        sample.next_due = now + sample.interval
        if decision.keep_previous:
            # Hard-reject: leave prior values + sampled_at for ~60 s TTL.
            return
        sample.values = dict(decision.values or ())
        if decision.refresh_sampled_at:
            sample.sampled_at = now

    async def refresh_one(
        self, session: ShortAsciiSession, runtime_state: dict,
        clock: Callable[[], float],
    ) -> tuple[dict[str, object], dict[str, object]]:
        """At most one extra query per successful Q1 cycle; no discovery budget."""
        now = clock()
        self.rb_live_read = False
        mppt_just_read = False
        mppt_admitted = is_admitted(runtime_state)
        diag = self.mppt_diag
        health = mppt_health_for(runtime_state)
        for sample in self.samples:
            if sample.command == MPPT_COMMAND and not mppt_admitted:
                # Stock installs must not poll aux 0200.
                sample.clear()
                sample.outcome = "not_admitted"
                sample.next_due = now + sample.interval
                diag.note_not_admitted(self.transport)
                continue
            if command_skipped_as_unsupported(runtime_state, _PREFIX + sample.command):
                sample.clear()
                sample.outcome = "unsupported"
            elif sample.outcome == "unsupported":
                # The existing explicit re-check action cleared negative facts.
                sample.next_due = now
                sample.outcome = "not_checked"
            elif sample.outcome == "not_admitted" and mppt_admitted:
                sample.next_due = now
                sample.outcome = "not_checked"
        if mppt_admitted:
            diag.note_due(any(
                sample.command == MPPT_COMMAND and sample.outcome != "unsupported"
                and now >= sample.next_due
                for sample in self.samples
            ))
        due = [sample for sample in self.samples
               if sample.outcome not in ("unsupported", "not_admitted")
               and now >= sample.next_due]
        # Oldest due first within the chosen set. Prefer FC4 (RB/F/RH) over aux
        # MPPT when both are due so a virgin MPPT next_due=0 cannot starve an
        # intentional RB refresh; MPPT still runs when it is the only due sample.
        # While MPPT is stale and the channel is not poisoned, the first RB
        # collision takes MPPT. Poison blocks that force. F/RH still prefer FC4.
        fc4_due = [sample for sample in due if sample.command != MPPT_COMMAND]
        prefer_fc4 = bool(fc4_due) and any(s.command == MPPT_COMMAND for s in due)
        rb_contending = any(s.command == "RB" for s in fc4_due)
        mppt_sample = next((s for s in due if s.command == MPPT_COMMAND), None)
        mppt_stale = (
            mppt_sample is None
            or mppt_sample.sampled_at is None
            or (now - mppt_sample.sampled_at) > MPPT_TTL
        )
        poisoned = health.is_poisoned()
        force_mppt = bool(
            prefer_fc4 and rb_contending and mppt_stale and mppt_sample is not None
            and not poisoned
        )
        if poisoned:
            # Structural/framing backoff: do not solicit 0200 until deadline.
            candidates = fc4_due
        elif force_mppt:
            candidates = [mppt_sample]
        else:
            candidates = fc4_due or due
        sample = min(candidates, key=lambda item: item.next_due) if candidates else None
        if force_mppt:
            diag.note_forced_anti_starve()
        elif prefer_fc4 and sample is not None and sample.command != MPPT_COMMAND:
            diag.note_prefer_fc4_skip(contending_rb=rb_contending)
        if sample is not None:
            key = _PREFIX + sample.command
            mppt_retried = False
            framing_latch = ""
            latch_before = ""
            try:
                if sample.command == MPPT_COMMAND:
                    diag.note_attempt(self.transport)
                    # Snapshot before solicit — success must not take-clear a
                    # latch that appeared *during* the good 0200 (follow-on
                    # MIXED kill after accept).
                    latch_before = peek_mppt_framing_failure_latch(self.transport)
                    try:
                        parsed = await self._request_mppt()
                    except _SOFT_ERRORS as first_exc:
                        # Framing kills and structural TypeError poison the
                        # channel; flaky aux may retry once in-cycle.
                        framing_latch = take_mppt_framing_failure_latch(self.transport)
                        if should_poison_mppt_aux(first_exc, framing_latch):
                            health.mark_poisoned()
                            raise
                        if not session.transport.connected:
                            health.mark_healthy()
                            raise
                        health.mark_retry_once()
                        mppt_retried = True
                        latch_before = peek_mppt_framing_failure_latch(
                            self.transport,
                        )
                        try:
                            parsed = await self._request_mppt()
                        except _SOFT_ERRORS as second_exc:
                            # Second attempt: framing/structural kill must
                            # poison — never mark_healthy() over a latch.
                            framing_latch = take_mppt_framing_failure_latch(
                                self.transport,
                            )
                            if should_poison_mppt_aux(second_exc, framing_latch):
                                health.mark_poisoned()
                            else:
                                # Second flaky fail: due again next Q1 cycle,
                                # not a tight-loop force inside this refresh.
                                health.mark_healthy()
                            raise
                else:
                    frame = await session.request(sample.command)
                    parsed = sample.parser(frame)
            except _SOFT_ERRORS as exc:
                # Envelope/transport failure: drop; do not invent a hold.
                sample.clear()
                if sample.command == "RB":
                    self.rb_filter.clear()
                sample.outcome = (
                    "timeout"
                    if isinstance(exc, (asyncio.TimeoutError, ConnectionError))
                    else "invalid_response"
                )
                if sample.command == MPPT_COMMAND:
                    diag.note_fail(self.transport, exc)
                    if framing_latch and not diag.last_fail_disconnect_reason:
                        diag.last_fail_disconnect_reason = framing_latch
                    if health.state == HEALTH_POISONED:
                        sample.next_due = clock() + STRUCTURAL_BACKOFF
                    else:
                        # Flaky: due again next poll. Soft fail must not feed
                        # the unsupported cache or wipe Q1 via raise.
                        sample.next_due = clock()
                        if health.state != HEALTH_HEALTHY:
                            health.mark_healthy()
                else:
                    sample.next_due = clock() + 30
                    if isinstance(exc, ConnectionError) or not session.transport.connected:
                        raise ConnectionError("short_ascii_optional_connection_lost") from None
                    record_command_failure(runtime_state, key)
            else:
                if sample.command == "RB":
                    self._apply_rb_parse(sample, parsed, clock())
                    self.rb_live_read = sample.outcome == "ok"
                else:
                    sample.values = dict(parsed)
                    sample.sampled_at = clock()
                    sample.next_due = sample.sampled_at + sample.interval
                    sample.outcome = (
                        "no_data" if parsed.get("short_ascii_bms_data_available") is False else "ok"
                    )
                    if sample.command == MPPT_COMMAND:
                        # Checksum-valid 0200 always publishes. Drain only a
                        # stale latch unchanged since solicit start; a new
                        # non-empty latch means the session died after the
                        # good frame — leave it and poison the next attempt.
                        latch_now = peek_mppt_framing_failure_latch(
                            self.transport,
                        )
                        if latch_now and latch_now != latch_before:
                            health.mark_poisoned()
                            sample.next_due = clock() + STRUCTURAL_BACKOFF
                        else:
                            take_mppt_framing_failure_latch(self.transport)
                            health.mark_healthy()
                        diag.note_ok(sample.sampled_at, retried=mppt_retried)
                        mppt_just_read = True
                record_command_success(runtime_state, key)
        # No staged strike survives a failed/cancelled cycle. Q1 was confirmed
        # by our caller, and from here to commit there are no suspension points.
        record_command_success(runtime_state, _PREFIX + "Q1")
        commit_cycle_failures(runtime_state)
        queried = sample
        now = clock()
        self.last_clock = now
        values, diagnostics = {}, {}
        for sample in self.samples:
            fresh = sample.fresh_values(now)
            if sample.command == "RB":
                # Re-gate every cycle: RH/F expiry must strip I/P from held RB.
                fresh = self._strip_ungated_currents(fresh, now)
            elif sample.command == "RH":
                # Accuracy stays on the sample for the RB decimal gate.
                # Publish the named RH rows only.
                fresh.pop("short_ascii_bms_current_display_accuracy", None)
            if sample.command == MPPT_COMMAND:
                held = mppt_held_for(runtime_state)
                # Cached TTL replay must not restamp age to 0 / mode live.
                if fresh and mppt_just_read:
                    held.observe(fresh, now)
                values.update(held.project(now))
            if sample.sampled_at is not None:
                diagnostics[f"short_ascii_{sample.command.lower()}_age_seconds"] = round(
                    now - sample.sampled_at, 3,
                )
            values.update(fresh)
        diagnostics["short_ascii_optional_status"] = "; ".join(
            f"{sample.command}={sample.outcome}" for sample in self.samples
        )
        diagnostics["driver_unsupported_commands"] = ", ".join(
            key for key in unsupported_commands(runtime_state) if key.startswith(_PREFIX)
        )
        diagnostics.update(self.rb_filter.diagnostic_counters())
        diagnostics.update(diag.as_diagnostics(now))
        settings_due = (
            queried is None
            and mppt_admitted
            and not health.is_poisoned()
            and now >= health.settings_next_due
        )
        # One extra idle query, only when MPPT is admitted. When it is not,
        # leave the MP hold untouched and do not query. When it is, MP still
        # goes first, including after a success that waits out its longer
        # interval. A failed MP is due again in ~30 s and is not marked
        # unsupported; yield that later idle slot to 0202 when the settings
        # read is eligible so a device that keeps failing MP still sends 0202.
        if (
            mppt_admitted
            and queried is None
            and now >= self.mp_next_due
            and (health.mp_retry_at is None or (now >= health.mp_retry_at and not settings_due))
        ):
            try:
                parsed = parse_mp(await session.request("MP"))
            except _SOFT_ERRORS as exc:
                self.mp_values.clear()
                self.mp_sampled_at = None
                # A link failure immediately clears OptionalReads. Keep this
                # deadline with the 0202 schedule before propagating the loss.
                lost = isinstance(exc, ConnectionError) or not session.transport.connected
                health.mp_retry_at = clock() + health.idle_delay("MP", 30, disconnected=lost)
                diagnostics["mp_outcome"] = "failed"
                if lost:
                    raise ConnectionError("short_ascii_optional_connection_lost") from None
            else:
                parsed.pop("short_ascii_mp_length", None)
                self.mp_values = parsed
                self.mp_sampled_at = now
                self.mp_next_due = now + health.idle_delay("MP", SETTINGS_INTERVAL)
                health.mp_retry_at = None
                diagnostics["mp_outcome"] = "ok"
        elif settings_due:
            # Own backoff. Do not touch 0200 health or the framing latch: a
            # settings failure must not add the 0200 structural backoff. The
            # transport still closes the shared aux socket if the exchange fails.
            try:
                parsed = await request_settings_sample(self.transport)
            except _SOFT_ERRORS as exc:
                self.mppt_settings_values.clear()
                self.mppt_settings_sampled_at = None
                # Before any raise. clear() and a hub reset keep MpptHealth.
                lost = isinstance(exc, ConnectionError) or not session.transport.connected
                health.settings_next_due = clock() + health.idle_delay(
                    "0202", SETTINGS_INTERVAL, disconnected=lost,
                )
                diagnostics["mppt_settings_outcome"] = "failed"
                # Shared aux socket: a disconnect must not return as a healthy
                # poll. Do not poison 0200 or touch the framing latch.
                if lost:
                    raise ConnectionError("short_ascii_optional_connection_lost") from None
            else:
                self.mppt_settings_values = dict(parsed)
                self.mppt_settings_sampled_at = now
                health.settings_next_due = now + health.idle_delay("0202", SETTINGS_INTERVAL)
                diagnostics["mppt_settings_outcome"] = "ok"
        if (
            mppt_admitted
            and self.mppt_settings_sampled_at is not None
            and 0 <= now - self.mppt_settings_sampled_at < SETTINGS_INTERVAL * 3
        ):
            values.update(self.mppt_settings_values)
        if (
            mppt_admitted
            and self.mp_sampled_at is not None
            and 0 <= now - self.mp_sampled_at < 900
        ):
            values.update(self.mp_values)
        if not mppt_admitted:
            diagnostics["short_ascii_mppt_admission"] = ADMIT_OPTION_KEY
        return values, diagnostics


def optional_reads_for(
    runtime_state: dict, transport: object, inverter: DetectedInverter, now: float,
) -> OptionalReads:
    # Short ASCII often has no serial. In that case scope the retry to the
    # collector and its detected route, not the lifetime of a TCP connection.
    pn = getattr(getattr(transport, "collector_info", None), "collector_pn", "")
    owner = (
        pn or inverter.serial_number or id(inverter), inverter.probe_target,
        inverter.driver_key, inverter.variant_key, inverter.model_name, inverter.serial_number,
        inverter.details.get("short_ascii_firmware"),
    )
    changed = mppt_health_for(runtime_state).bind_settings(owner, now)
    reads = runtime_state.get(STATE_KEY)
    if (
        changed
        or type(reads) is not OptionalReads
        or reads.transport is not transport
        or reads.inverter is not inverter
        or now < reads.last_clock
    ):
        reads = OptionalReads(transport, inverter, now)
        runtime_state[STATE_KEY] = reads
    return reads
