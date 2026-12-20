"""Bounded evidence from existing SMG clock reads, never an extra request."""

from __future__ import annotations

from dataclasses import dataclass, field
from time import monotonic
from typing import Any

from ..models import DetectedInverter, ProbeTarget, RegisterValueSpec

_STATE = "smg_clock_history"
_FIELDS = ("inverter_clock_hour", "inverter_clock_minute", "inverter_clock_second")


@dataclass(frozen=True, slots=True)
class _Sample:
    started: float
    words: tuple[int, int, int]
    read: str


@dataclass(slots=True)
class _History:
    scope: tuple[str, ProbeTarget, str, int]
    recent: tuple[_Sample, ...] = ()
    event: tuple[_Sample, ...] = ()


def reset_clock_history(state: dict[str, Any] | None) -> None:
    """Never interpret a clock adjustment as a rollover."""
    if state is not None:
        state.pop(_STATE, None)


@dataclass(slots=True)
class ClockPoll:
    """Observe only the three consecutive H/M/S words declared by the schema."""

    start: int
    started: float
    history: _History
    previous: tuple[_Sample, ...]
    words: dict[int, int] = field(default_factory=dict)
    grouped: bool = False

    @classmethod
    def begin(
        cls,
        specs: tuple[RegisterValueSpec, ...],
        inverter: DetectedInverter,
        state: dict[str, Any] | None,
        now_monotonic: float | None,
    ) -> ClockPoll | None:
        if state is None:
            return None
        addresses = {s.key: s.register for s in specs if s.key in _FIELDS and s.word_count == 1}
        start = addresses.get(_FIELDS[0])
        if start is None or any(addresses.get(key) != start + i for i, key in enumerate(_FIELDS)):
            reset_clock_history(state)
            return None
        scope = (inverter.variant_key, inverter.probe_target, inverter.serial_number, start)
        history = state.get(_STATE)
        if not isinstance(history, _History) or history.scope != scope:
            history = state[_STATE] = _History(scope)
        # A failed/cancelled poll must break the sequence, even before the
        # optional registers are reached. Commit new samples only at finish().
        previous, history.recent = history.recent, ()
        started = monotonic() if now_monotonic is None else now_monotonic
        return cls(start, started, history, previous)

    def observe(self, start: int, words: list[int]) -> None:
        """Copy raw words only; do not retain the rest of the Modbus payload."""
        end = start + len(words)
        if end <= self.start or start >= self.start + 3:
            return
        self.grouped = start <= self.start and end >= self.start + 3
        for address in range(max(start, self.start), min(end, self.start + 3)):
            self.words[address] = words[address - start]

    def finish(self) -> dict[str, Any]:
        """Publish the most recent completed window, never bits of two different events."""
        self._remember_sample()
        event = self.history.event
        if not event:
            return {}
        samples = [
            {
                "elapsed_ms": round((sample.started - event[0].started) * 1000),
                "words": list(sample.words),
                "read": sample.read,
            }
            for sample in event
        ]
        return {"smg_clock_rollover": {"start_register": self.start, "samples": samples}}

    def _remember_sample(self) -> None:
        if len(self.words) != 3:
            return
        h, m, s = (self.words[self.start + i] for i in range(3))
        if not (0 <= h < 24 and 0 <= m < 60 and 0 <= s < 60):
            return
        current = _Sample(self.started, (h, m, s), "block" if self.grouped else "individual")
        previous = self.previous
        if previous and not 0 < current.started - previous[-1].started < 60:
            previous = ()
        if len(previous) == 2:
            before, during = previous
            if before.words[:2] == during.words[:2] and during.words[2] < before.words[2]:
                self.history.event = (before, during, current)
        self.history.recent = (*previous[-1:], current)
