"""Runtime inverter-driver probing independent of one physical transport."""

from __future__ import annotations

import logging
import asyncio
from dataclasses import dataclass, field
from typing import Any, Callable

from ..drivers.base import DriverProbeAttempt, InverterDriver
from ..drivers.catalog_identity import (
    ERROR_INVERTER_LINK_DOWN,
    InverterIdentityNoDataError,
)
from ..drivers.probe_evidence import DriverProbeIncomplete, DriverProbeNoMatchError
from ..drivers.registry import iter_drivers
from ..metadata.compiled_detection_catalog import (
    CompiledDeviceDescriptor,
    CompiledSurfaceDescriptor,
    load_compiled_detection_catalog,
)
from ..link_models import AtMixedLinkRoute, EybondLinkRoute, RawSerialLinkRoute
from ..link_transport import RetiredReadTimeout
from ..models import DetectedInverter, DriverMatch, ProbeTarget

logger = logging.getLogger(__name__)


def _require_detection_link(transport: Any) -> None:
    """A closed link cannot establish a negative protocol match.

    Recovery belongs to the session owner, not the driver sweep. Transports
    without a connectivity signal (e.g. offline replay) keep their semantics.
    """

    if getattr(transport, "connected", None) is False:
        raise RuntimeError("collector_disconnected")


@dataclass(slots=True)
class DetectedDriverContext:
    """The concrete matched driver plus a serializable match summary."""

    driver: InverterDriver
    inverter: DetectedInverter
    match: DriverMatch


@dataclass(slots=True)
class DriverCandidateScan:
    """All driver candidates found by one deep probe plus budget status.

    ``probe_log`` records what each driver probe actually cost and how it
    ended, so real installations produce the evidence needed to tune the
    per-driver budgets instead of guessing.
    """

    candidates: tuple[DetectedDriverContext, ...] = field(default_factory=tuple)
    budget_exhausted: bool = False
    probe_log: tuple[dict[str, object], ...] = field(default_factory=tuple)


@dataclass(frozen=True, slots=True)
class DriverCandidateSelection:
    """One catalog-authorized resolution of overlapping driver probes."""

    context: DetectedDriverContext
    catalog_entry_key: str
    superseded_protocols: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _CandidateProtocolContext:
    """Validated protocol/transport identity for one runtime candidate."""

    context: DetectedDriverContext
    protocol_key: str
    transport_key: str
    probe_target: ProbeTarget


def resolve_catalog_driver_candidate_overlap(
    candidates: tuple[DetectedDriverContext, ...],
) -> DriverCandidateSelection | None:
    """Resolve only an explicitly declared cross-protocol probe overlap.

    A successful response is not by itself enough to choose a driver: several
    Modbus maps can return plausible values for the same register addresses.
    The offline device catalog may therefore let one *exact* fingerprint state
    that it supersedes known false-positive protocol matches.  The declaration
    is admitted only when every candidate uses the same physical probe target
    and catalog transport, and one declaration covers every competing
    protocol.  Unknown combinations remain ambiguous for explicit user intent.
    """

    if len(candidates) < 2:
        return None
    catalog = load_compiled_detection_catalog()
    validated: list[_CandidateProtocolContext] = []
    for context in candidates:
        driver_key = getattr(context.driver, "key", None)
        inverter = context.inverter
        match = context.match
        if (
            type(driver_key) is not str
            or not driver_key
            or driver_key != match.driver_key
            or driver_key != inverter.driver_key
            or type(match.protocol_family) is not str
            or not match.protocol_family
            or match.protocol_family != inverter.protocol_family
            or match.probe_target != inverter.probe_target
        ):
            return None
        protocol = catalog.protocols.get(match.protocol_family)
        if protocol is None:
            return None
        validated.append(
            _CandidateProtocolContext(
                context=context,
                protocol_key=match.protocol_family,
                transport_key=protocol.transport_key,
                probe_target=match.probe_target,
            )
        )

    first = validated[0]
    if any(
        item.transport_key != first.transport_key
        or item.probe_target != first.probe_target
        for item in validated[1:]
    ):
        return None

    selections: list[DriverCandidateSelection] = []
    for item in validated:
        descriptor = _exact_catalog_descriptor_for_candidate(item.context)
        if descriptor is None or not descriptor.detection_supersedes_protocols:
            continue
        competing_protocols = tuple(
            sorted(
                {
                    other.protocol_key
                    for other in validated
                    if other is not item
                }
            )
        )
        if not competing_protocols or not set(competing_protocols).issubset(
            descriptor.detection_supersedes_protocols
        ):
            continue
        selections.append(
            DriverCandidateSelection(
                context=item.context,
                catalog_entry_key=descriptor.key,
                superseded_protocols=competing_protocols,
            )
        )

    return selections[0] if len(selections) == 1 else None


@dataclass(slots=True)
class DriverDetectionDeadline:
    """Shared deadline for driver ordering and probing.

    Per-driver signature/probe timeouts are still authoritative upper bounds;
    this object clamps them to the caller's remaining detection budget so a
    newly added protocol cannot silently add another full timeout chain to one
    target scan.
    """

    remaining_seconds: Callable[[], float | None] | None = None

    def remaining(self) -> float | None:
        if self.remaining_seconds is None:
            return None
        value = self.remaining_seconds()
        if value is None:
            return None
        return max(0.0, float(value))

    def expired(self) -> bool:
        remaining = self.remaining()
        return remaining is not None and remaining <= 0

    def timeout(self, configured: float | None) -> float | None:
        base = float(configured or 0.0)
        remaining = self.remaining()
        if remaining is None:
            return base if base > 0 else None
        if base <= 0:
            return remaining
        return min(base, remaining)


@dataclass(slots=True)
class _ProbeRouteCounter:
    """Non-sensitive counts for one exact typed payload route."""

    family: str
    devcode: int | None = None
    collector_addr: int | None = None
    protocol: str = ""
    attempts: int = 0
    responses: int = 0

    def as_record(self) -> dict[str, object]:
        record: dict[str, object] = {
            "family": self.family,
            "attempts": self.attempts,
            "responses": self.responses,
        }
        if self.devcode is not None:
            record["devcode"] = self.devcode
        if self.collector_addr is not None:
            record["collector_addr"] = self.collector_addr
        if self.protocol:
            record["protocol"] = self.protocol
        return record


def driver_keys_for_profile_prefixes(profile_names: Any) -> tuple[str, ...]:
    """Map catalog profile paths to registered driver keys, order-preserving.

    SmartESS collector metadata names the protocol profile (for example
    ``pi30_ascii/models/smartess_0925_compat.json``); the path prefix
    identifies the local driver that speaks it.
    """

    catalog = load_compiled_detection_catalog()
    surface_map: dict[str, str] = {}
    for surface in catalog.surfaces.values():
        prefix = str(surface.profile_name or "").split("/", 1)[0]
        if prefix:
            surface_map.setdefault(prefix, surface.driver_key)
    registered = {driver.key for driver in iter_drivers("auto")}
    keys: list[str] = []
    for name in profile_names or ():
        prefix = str(name or "").split("/", 1)[0]
        if not prefix:
            continue
        key = surface_map.get(prefix) or (prefix if prefix in registered else "")
        if key and key not in keys:
            keys.append(key)
    return tuple(keys)


@dataclass(slots=True)
class FirstMatchProgress:
    """One Auto pass. Only untried driver keys may outlive the socket."""

    pending: tuple[str, ...] = ()
    deferred: set[str] = field(default_factory=set)
    answered: bool = False
    resume: tuple[str, ...] = ()

    def observe(
        self,
        tracked: _ResponseTrackingTransport,
        untried: tuple[tuple[InverterDriver, tuple[ProbeTarget, ...]], ...],
        *,
        signature: str = "",
    ) -> None:
        self.answered |= tracked.saw_response
        if self.answered:
            return
        # An AT signature may have spent its entire short deadline waiting
        # for FC4, never reaching raw RTU. Give it a full probe next time.
        if signature and tracked.attempted_mixed_modbus:
            self.deferred.add(signature)
        if not tracked.retired_read:
            return
        # Do not put previously exhausted drivers back into the queue.
        remaining = [d.key for d, _ in untried if not self.pending or d.key in self.pending]
        self.resume = tuple(sorted(remaining, key=lambda key: key not in self.deferred))


async def _ordered_driver_targets(
    transport: Any,
    *,
    driver_hint: str,
    preferred_driver_keys: tuple[str, ...] = (),
    allowed_driver_keys: tuple[str, ...] = (),
    deadline: DriverDetectionDeadline | None = None,
    probe_target: ProbeTarget | None = None,
    progress: FirstMatchProgress | None = None,
) -> tuple[tuple[InverterDriver, tuple[ProbeTarget, ...]], ...]:
    """Return the probe order, seeded by collector metadata when available.

    A metadata hint (SmartESS protocol profile) names the driver the collector
    itself reports, so it outranks the signature pre-pass — and skipping that
    pre-pass saves its per-driver probe budget, which matters inside the
    shared full-driver-scan deadline.

    ``allowed_driver_keys`` must restrict the set BEFORE the signature
    pre-pass: a restricted re-sweep (the link baud walk) would otherwise
    still spend wire probes signing drivers it is never going to run.
    """

    driver_targets = tuple(
        (driver, (probe_target,) if probe_target is not None else _ordered_probe_targets(driver, transport))
        for driver in iter_drivers(driver_hint)
        if not allowed_driver_keys or driver.key in allowed_driver_keys
    )
    preferred = {key for key in preferred_driver_keys if key}
    if preferred and any(driver.key in preferred for driver, _ in driver_targets):
        logger.debug("Driver order seeded by collector metadata hint: %s", sorted(preferred))
        return tuple(
            sorted(
                driver_targets,
                key=lambda item: 0 if item[0].key in preferred else 1,
            )
        )
    if progress is not None and progress.pending:
        rank = {key: index for index, key in enumerate(progress.pending)}
        return tuple(sorted(driver_targets, key=lambda item: rank.get(item[0].key, len(rank))))
    return await _ordered_driver_targets_by_signature(
        driver_targets,
        transport,
        deadline=deadline,
        progress=progress,
    )


class DriverSweepNoMatch(RuntimeError):
    """No driver matched; carries a structured verdict about the failure.

    ``silent`` is computed from what the sweep actually observed — True only
    when NO probe saw an inverter response (every attempt timed out or the
    identity region read as zeros).  Consumers must prefer this attribute
    over parsing the error string: a future outcome like
    ``answered_then_probe_timeout`` would fool a string suffix check but not
    the tracked verdict.
    """

    def __init__(
        self,
        message: str,
        *,
        silent: bool,
        probe_log: tuple[dict[str, object], ...] = (),
    ) -> None:
        super().__init__(message)
        self.silent = silent
        self.probe_log = probe_log


async def async_detect_inverter(
    transport: Any,
    *,
    driver_hint: str,
    depth: str = "fast",
    preferred_driver_keys: tuple[str, ...] = (),
    remaining_seconds: Callable[[], float | None] | None = None,
    probe_target: ProbeTarget | None = None,
    progress: FirstMatchProgress | None = None,
) -> DetectedDriverContext:
    """Probe all drivers against one active transport and return the first match."""

    errors: list[str] = []
    probe_log: list[dict[str, object]] = []
    inverter_link_down = False
    deadline = DriverDetectionDeadline(remaining_seconds)
    logger.debug("Starting inverter driver detection depth=%s hint=%s", depth, driver_hint)
    if probe_target is not None and driver_hint == "auto":
        raise ValueError("explicit_probe_target_requires_driver")
    if driver_hint != "auto" or preferred_driver_keys:
        progress = None
    driver_targets = await _ordered_driver_targets(
        transport,
        driver_hint=driver_hint,
        preferred_driver_keys=preferred_driver_keys,
        deadline=deadline,
        progress=progress,
        **({"probe_target": probe_target} if probe_target is not None else {}),
    )

    loop = asyncio.get_running_loop()
    saw_any_response = False
    for index, (driver, targets) in enumerate(driver_targets):
        _require_detection_link(transport)
        if deadline.expired():
            probe_log.extend(
                {"driver": pending.key, "elapsed_ms": 0, "outcome": "skipped_budget_exhausted"}
                for pending, _ in driver_targets[index:]
            )
            raise DriverProbeIncomplete("detection_budget_exhausted", probe_log=tuple(probe_log))
        probe_started = loop.time()
        tracked = _ResponseTrackingTransport(transport)
        try:
            inverter = await _async_probe_driver_with_budget(
                driver,
                tracked,
                targets,
                deadline=deadline,
            )
        except asyncio.TimeoutError:
            saw_any_response = saw_any_response or tracked.saw_response
            errors.append(f"{driver.key}:probe_timeout")
            _append_probe_log(
                probe_log,
                driver=driver,
                started=probe_started,
                outcome="probe_timeout",
                saw_response=tracked.saw_response,
                routes=tracked.route_records,
                loop=loop,
            )
            logger.debug("Probe timed out driver=%s timeout=%s", driver.key, driver.probe_timeout)
            if deadline.expired():
                raise DriverProbeIncomplete("detection_budget_exhausted", probe_log=tuple(probe_log))
            continue
        except DriverProbeIncomplete:
            _append_probe_log(probe_log, driver=driver, started=probe_started,
                              outcome="probe_incomplete", saw_response=tracked.saw_response,
                              routes=tracked.route_records, loop=loop)
            continue
        except InverterIdentityNoDataError:
            # The identity registers read as zeros: the collector currently has
            # no inverter link. Remaining drivers still get their chance, but a
            # fully failed detection must surface the link problem instead of
            # the misleading "no supported driver" verdict.
            errors.append(f"{driver.key}:{ERROR_INVERTER_LINK_DOWN}")
            inverter_link_down = True
            _append_probe_log(
                probe_log,
                driver=driver,
                started=probe_started,
                outcome=ERROR_INVERTER_LINK_DOWN,
                saw_response=False,
                routes=tracked.route_records,
                loop=loop,
            )
            logger.debug("Identity region read as zeros driver=%s", driver.key)
            continue
        except DriverProbeNoMatchError as exc:
            saw_any_response = saw_any_response or tracked.saw_response
            _append_probe_log(
                probe_log,
                driver=driver,
                started=probe_started,
                outcome="no_match",
                saw_response=tracked.saw_response,
                routes=tracked.route_records,
                diagnostic=exc.evidence.as_public_dict(),
                loop=loop,
            )
            logger.debug(
                "Probe returned typed no-match evidence driver=%s status=%s",
                driver.key,
                exc.evidence.status,
            )
            continue
        except Exception as exc:
            if tracked.retired_read:
                raise RuntimeError("collector_disconnected") from exc
            saw_any_response = saw_any_response or tracked.saw_response
            errors.append(f"{driver.key}:{exc}")
            _append_probe_log(
                probe_log,
                driver=driver,
                started=probe_started,
                outcome=f"error:{str(exc)[:80]}",
                saw_response=tracked.saw_response,
                routes=tracked.route_records,
                loop=loop,
            )
            logger.debug("Probe failed driver=%s error=%s", driver.key, exc)
            continue
        finally:
            if progress is not None:
                progress.observe(tracked, driver_targets[index + 1:])

        _require_detection_link(tracked)
        saw_any_response = saw_any_response or tracked.saw_response
        if inverter is not None:
            elapsed_ms = _append_probe_log(
                probe_log,
                driver=driver,
                started=probe_started,
                outcome="matched",
                saw_response=True,
                routes=tracked.route_records,
                loop=loop,
            )
            inverter.details["probe_elapsed_ms"] = elapsed_ms
            inverter.details["probe_log"] = list(probe_log)
            return DetectedDriverContext(
                driver=driver,
                inverter=inverter,
                match=_build_driver_match(driver, inverter),
            )
        _append_probe_log(
            probe_log,
            driver=driver,
            started=probe_started,
            outcome="no_match",
            saw_response=tracked.saw_response,
            routes=tracked.route_records,
            loop=loop,
        )

    _require_detection_link(transport)
    silent = not saw_any_response
    if any(e["outcome"] == "probe_incomplete" for e in probe_log):
        raise DriverProbeIncomplete("detection_incomplete", probe_log=tuple(probe_log),
                                    silent=not any(e.get("saw_response") for e in probe_log))
    if inverter_link_down:
        raise DriverSweepNoMatch(
            ERROR_INVERTER_LINK_DOWN,
            silent=silent,
            probe_log=tuple(probe_log),
        )
    answered_no_match = next(
        (
            str(entry.get("driver") or "")
            for entry in probe_log
            if entry.get("outcome") == "no_match"
            and entry.get("saw_response") is True
        ),
        "",
    )
    raise DriverSweepNoMatch(
        (
            f"{answered_no_match}:no_match"
            if answered_no_match
            else (errors[-1] if errors else "no_supported_driver_matched")
        ),
        silent=silent,
        probe_log=tuple(probe_log),
    )


async def async_detect_inverter_candidates(
    transport: Any,
    *,
    driver_hint: str,
    depth: str = "deep",
    remaining_seconds: Callable[[], float | None] | None = None,
    preferred_driver_keys: tuple[str, ...] = (),
    allowed_driver_keys: tuple[str, ...] = (),
) -> DriverCandidateScan:
    """Probe all drivers and return every successful driver candidate.

    ``remaining_seconds`` exposes the shared onboarding deadline. When it runs
    out mid-scan, the candidates found so far are returned with
    ``budget_exhausted=True`` instead of being discarded by the outer timeout.
    """

    errors: list[str] = []
    candidates: list[DetectedDriverContext] = []
    probe_log: list[dict[str, object]] = []
    inverter_link_down = False
    budget_exhausted = False
    deadline = DriverDetectionDeadline(remaining_seconds)
    logger.debug("Starting multi-candidate inverter detection depth=%s hint=%s", depth, driver_hint)
    # Restricted re-sweeps (the link baud walk) probe only the drivers whose
    # protocol family is expected at the current link speed; the restriction
    # applies before the signature pre-pass inside.
    driver_targets = await _ordered_driver_targets(
        transport,
        driver_hint=driver_hint,
        preferred_driver_keys=preferred_driver_keys,
        allowed_driver_keys=allowed_driver_keys,
        deadline=deadline,
    )

    loop = asyncio.get_running_loop()

    def _log_probe(
        driver: InverterDriver,
        started: float,
        outcome: str,
        *,
        saw_response: bool = False,
        routes: tuple[dict[str, object], ...] = (),
        diagnostic: dict[str, object] | None = None,
    ) -> int:
        elapsed_ms = int(round(max(0.0, loop.time() - started) * 1000.0))
        record: dict[str, object] = {
            "driver": driver.key,
            "elapsed_ms": elapsed_ms,
            "outcome": outcome,
            "saw_response": saw_response,
        }
        if routes:
            record["routes"] = list(routes)
        if diagnostic is not None:
            record["diagnostic"] = dict(diagnostic)
        probe_log.append(record)
        return elapsed_ms

    for index, (driver, targets) in enumerate(driver_targets):
        _require_detection_link(transport)
        remaining = deadline.remaining()
        if remaining is not None and remaining <= 0:
            budget_exhausted = True
            logger.debug("Deep detection budget exhausted before driver=%s", driver.key)
            probe_log.extend(
                {"driver": pending.key, "elapsed_ms": 0, "outcome": "skipped_budget_exhausted"}
                for pending, _ in driver_targets[index:]
            )
            break
        probe_started = loop.time()
        tracked = _ResponseTrackingTransport(transport)
        try:
            probe = _async_probe_driver_with_budget(
                driver,
                tracked,
                targets,
                deadline=deadline,
            )
            if remaining is not None:
                inverter = await asyncio.wait_for(probe, timeout=remaining)
            else:
                inverter = await probe
        except asyncio.TimeoutError:
            errors.append(f"{driver.key}:probe_timeout")
            _log_probe(
                driver,
                probe_started,
                "probe_timeout",
                saw_response=tracked.saw_response,
                routes=tracked.route_records,
            )
            logger.debug("Probe timed out driver=%s timeout=%s", driver.key, driver.probe_timeout)
            if deadline.expired():
                budget_exhausted = True
            continue
        except DriverProbeIncomplete:
            _log_probe(driver, probe_started, "probe_incomplete", saw_response=tracked.saw_response,
                       routes=tracked.route_records)
            continue
        except InverterIdentityNoDataError:
            errors.append(f"{driver.key}:{ERROR_INVERTER_LINK_DOWN}")
            inverter_link_down = True
            # The collector answered with zeros — the INVERTER did not speak;
            # this must never count as a link-level response.
            _log_probe(
                driver,
                probe_started,
                ERROR_INVERTER_LINK_DOWN,
                saw_response=False,
                routes=tracked.route_records,
            )
            logger.debug("Identity region read as zeros driver=%s", driver.key)
            continue
        except DriverProbeNoMatchError as exc:
            _log_probe(
                driver,
                probe_started,
                "no_match",
                saw_response=tracked.saw_response,
                routes=tracked.route_records,
                diagnostic=exc.evidence.as_public_dict(),
            )
            logger.debug(
                "Probe returned typed no-match evidence driver=%s status=%s",
                driver.key,
                exc.evidence.status,
            )
            continue
        except Exception as exc:
            errors.append(f"{driver.key}:{exc}")
            _log_probe(
                driver,
                probe_started,
                f"error:{str(exc)[:80]}",
                saw_response=tracked.saw_response,
                routes=tracked.route_records,
            )
            logger.debug("Probe failed driver=%s error=%s", driver.key, exc)
            continue

        _require_detection_link(transport)
        if inverter is not None:
            elapsed_ms = _log_probe(
                driver,
                probe_started,
                "matched",
                saw_response=True,
                routes=tracked.route_records,
            )
            # Measured identification time: the driver-choice step shows it so
            # the user can compare candidates on something real.
            inverter.details["probe_elapsed_ms"] = elapsed_ms
            candidates.append(
                DetectedDriverContext(
                    driver=driver,
                    inverter=inverter,
                    match=_build_driver_match(driver, inverter),
                )
            )
            logger.debug("Deep detection found candidate driver=%s elapsed_ms=%d; "
                         "selection pending", driver.key, elapsed_ms)
        else:
            # None from async_probe is NOT evidence of an answer: drivers
            # swallow read timeouts internally. Only the transport-observed
            # response counter may claim the inverter spoke.
            _log_probe(
                driver,
                probe_started,
                "no_match",
                saw_response=tracked.saw_response,
                routes=tracked.route_records,
            )

    _require_detection_link(transport)
    if candidates or budget_exhausted:
        return DriverCandidateScan(
            candidates=tuple(candidates),
            budget_exhausted=budget_exhausted,
            probe_log=tuple(probe_log),
        )
    silent = not any(entry.get("saw_response") for entry in probe_log)
    if any(e["outcome"] == "probe_incomplete" for e in probe_log):
        raise DriverProbeIncomplete("detection_incomplete", probe_log=tuple(probe_log), silent=silent)
    if inverter_link_down:
        raise DriverSweepNoMatch(
            ERROR_INVERTER_LINK_DOWN, silent=silent, probe_log=tuple(probe_log)
        )
    answered_no_match = next(
        (
            str(entry.get("driver") or "")
            for entry in probe_log
            if entry.get("outcome") == "no_match"
            and entry.get("saw_response") is True
        ),
        "",
    )
    raise DriverSweepNoMatch(
        (
            f"{answered_no_match}:no_match"
            if answered_no_match
            else (errors[-1] if errors else "no_supported_driver_matched")
        ),
        silent=silent,
        probe_log=tuple(probe_log),
    )


async def _ordered_driver_targets_by_signature(
    driver_targets: tuple[tuple[InverterDriver, tuple[ProbeTarget, ...]], ...],
    transport: Any,
    *,
    deadline: DriverDetectionDeadline | None = None,
    progress: FirstMatchProgress | None = None,
) -> tuple[tuple[InverterDriver, tuple[ProbeTarget, ...]], ...]:
    unsigned: list[tuple[InverterDriver, tuple[ProbeTarget, ...]]] = []

    for index, (driver, targets) in enumerate(driver_targets):
        _require_detection_link(transport)
        signature_timeout = getattr(driver, "signature_timeout", None)
        if signature_timeout is None or signature_timeout <= 0:
            unsigned.append((driver, targets))
            continue
        if deadline is not None and deadline.expired():
            return tuple((*unsigned, *driver_targets[index:]))
        tracked = _ResponseTrackingTransport(transport) if progress is not None else None
        try:
            matched = await _async_probe_driver_signature(
                driver,
                tracked or transport,
                targets,
                deadline=deadline,
            )
        except Exception as exc:
            logger.debug("Signature probe failed driver=%s error=%s", driver.key, exc)
            matched = False
        finally:
            if progress is not None and tracked is not None:
                progress.observe(tracked, driver_targets, signature=driver.key)
        _require_detection_link(tracked or transport)
        if matched:
            remaining = driver_targets[index + 1 :]
            logger.debug("Driver signature matched driver=%s; prioritizing without probing remaining signatures", driver.key)
            return tuple(((driver, targets), *unsigned, *remaining))
        unsigned.append((driver, targets))

    return tuple(unsigned)


async def _async_probe_driver_signature(
    driver: InverterDriver,
    transport: Any,
    targets: tuple[ProbeTarget, ...],
    *,
    deadline: DriverDetectionDeadline | None = None,
) -> bool:
    configured_timeout = getattr(driver, "signature_timeout", None)
    timeout = (
        deadline.timeout(configured_timeout)
        if deadline is not None
        else configured_timeout
    )
    if timeout is None or timeout <= 0:
        return False
    try:
        return await asyncio.wait_for(
            _async_probe_driver_signature_targets(driver, transport, targets),
            timeout=timeout,
        )
    except asyncio.TimeoutError:
        logger.debug("Signature probe timed out driver=%s timeout=%s", driver.key, timeout)
        return False


async def _async_probe_driver_signature_targets(
    driver: InverterDriver,
    transport: Any,
    targets: tuple[ProbeTarget, ...],
) -> bool:
    for target in targets:
        _require_detection_link(transport)
        try:
            if await driver.async_probe_signature(transport, target):
                return True
        except Exception as exc:
            logger.debug("Signature probe failed driver=%s target=%s error=%s", driver.key, target, exc)
        _require_detection_link(transport)
    return False


class _ResponseTrackingTransport:
    """Delegating transport proxy that records observed payload responses.

    Drivers swallow read timeouts internally and return ``None`` from
    ``async_probe``, so "no match" alone is NOT evidence that the inverter
    ever answered.  The proxy watches the payload-level send methods: any
    non-empty response means bytes actually came back over the link during
    this probe.  This is the ground truth the silence verdict is built from.
    """

    _WATCHED = ("async_send_forward", "async_send_payload", "async_send_collector")

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.responses = 0
        self.retired_read = False
        self._route_counters: dict[tuple[object, ...], _ProbeRouteCounter] = {}

    @property
    def saw_response(self) -> bool:
        return self.responses > 0

    @property
    def connected(self) -> bool:
        return not self.retired_read and getattr(self._inner, "connected", True)

    @property
    def attempted_mixed_modbus(self) -> bool:
        return any(
            route.family == "at_mixed" and route.protocol == "modbus_rtu"
            for route in self._route_counters.values()
        )

    @property
    def route_records(self) -> tuple[dict[str, object], ...]:
        """Return attempts grouped by exact typed route, never by endpoint."""

        return tuple(counter.as_record() for counter in self._route_counters.values())

    def _route_counter(self, route: object) -> _ProbeRouteCounter | None:
        if type(route) is EybondLinkRoute:
            key = ("eybond", route.devcode, route.collector_addr)
            return self._route_counters.setdefault(
                key,
                _ProbeRouteCounter(
                    family="eybond",
                    devcode=route.devcode,
                    collector_addr=route.collector_addr,
                ),
            )
        if type(route) is RawSerialLinkRoute:
            key = ("raw_serial", route.protocol)
            return self._route_counters.setdefault(
                key,
                _ProbeRouteCounter(
                    family="raw_serial",
                    protocol=route.protocol,
                ),
            )
        if type(route) is AtMixedLinkRoute:
            key = (
                "at_mixed",
                route.devcode,
                route.collector_addr,
                route.protocol,
            )
            return self._route_counters.setdefault(
                key,
                _ProbeRouteCounter(
                    family="at_mixed",
                    devcode=route.devcode,
                    collector_addr=route.collector_addr,
                    protocol=route.protocol,
                ),
            )
        return None

    def __getattr__(self, name: str):
        attr = getattr(self._inner, name)
        if name not in self._WATCHED or not callable(attr):
            return attr

        async def _watched(*args: Any, **kwargs: Any):
            if self.retired_read:
                raise ConnectionError("collector_disconnected")
            route_counter = self._route_counter(kwargs.get("route"))
            if route_counter is not None:
                route_counter.attempts += 1
            try:
                result = await attr(*args, **kwargs)
            except RetiredReadTimeout as exc:
                # A Modbus retry must not follow a new socket during this probe.
                self.retired_read = True
                raise ConnectionError("collector_disconnected") from exc
            payload = result[1] if isinstance(result, tuple) and len(result) > 1 else result
            if payload:
                self.responses += 1
                if route_counter is not None:
                    route_counter.responses += 1
            return result

        return _watched


async def _async_probe_driver_with_budget(
    driver: InverterDriver,
    transport: Any,
    targets: tuple[ProbeTarget, ...],
    *,
    deadline: DriverDetectionDeadline | None = None,
) -> DetectedInverter | None:
    configured_timeout = getattr(driver, "probe_timeout", None)
    timeout = (
        deadline.timeout(configured_timeout)
        if deadline is not None
        else configured_timeout
    )
    if timeout is None or timeout <= 0:
        return await _async_probe_driver_targets(driver, transport, targets)
    return await asyncio.wait_for(
        _async_probe_driver_targets(driver, transport, targets),
        timeout=timeout,
    )


async def _async_probe_driver_targets(
    driver: InverterDriver,
    transport: Any,
    targets: tuple[ProbeTarget, ...],
) -> DetectedInverter | None:
    typed_no_match: DriverProbeNoMatchError | None = None
    incomplete: DriverProbeIncomplete | None = None
    for target in targets:
        _require_detection_link(transport)
        try:
            probe_with_evidence = getattr(driver, "async_probe_with_evidence", None)
            if callable(probe_with_evidence):
                attempt = await probe_with_evidence(transport, target)
                if type(attempt) is not DriverProbeAttempt:
                    raise TypeError("invalid_driver_probe_attempt")
                inverter = attempt.inverter
                if attempt.no_match_evidence is not None:
                    typed_no_match = DriverProbeNoMatchError(
                        attempt.no_match_evidence
                    )
            else:
                inverter = await driver.async_probe(transport, target)
        except InverterIdentityNoDataError:
            raise
        except DriverProbeNoMatchError as exc:
            typed_no_match = exc
            continue
        except DriverProbeIncomplete as exc:
            incomplete = exc
            continue
        except Exception as exc:
            logger.debug("Probe failed driver=%s target=%s error=%s", driver.key, target, exc)
            continue

        _require_detection_link(transport)
        if inverter is not None:
            return inverter
    _require_detection_link(transport)
    if incomplete is not None:
        raise incomplete
    if typed_no_match is not None:
        raise typed_no_match
    return None


def _ordered_probe_targets(driver: InverterDriver, transport: Any) -> tuple[ProbeTarget, ...]:
    probe_targets = tuple(getattr(driver, "probe_targets", ()))
    if not probe_targets:
        return ()
    collector_info = getattr(transport, "collector_info", None)
    preferred_devcodes: tuple[int, ...] = ()
    if collector_info is not None:
        seen_devcodes: list[int] = []
        for attribute in ("heartbeat_devcode", "last_devcode"):
            value = getattr(collector_info, attribute, None)
            if isinstance(value, int) and value not in seen_devcodes:
                seen_devcodes.append(value)
        preferred_devcodes = tuple(seen_devcodes)

    original_order = {
        (target.devcode, target.collector_addr, target.device_addr): index
        for index, target in enumerate(probe_targets)
    }

    def _sort_key(target: ProbeTarget) -> tuple[int, int, int]:
        original_index = original_order[(target.devcode, target.collector_addr, target.device_addr)]
        devcode_rank = 0
        if preferred_devcodes:
            devcode_rank = 0 if target.devcode in preferred_devcodes else 1
        return (devcode_rank, original_index, original_index)

    return tuple(sorted(probe_targets, key=_sort_key))


def _append_probe_log(
    probe_log: list[dict[str, object]],
    *,
    driver: InverterDriver,
    started: float,
    outcome: str,
    saw_response: bool,
    routes: tuple[dict[str, object], ...] = (),
    diagnostic: dict[str, object] | None = None,
    loop,
) -> int:
    elapsed_ms = int(round(max(0.0, loop.time() - started) * 1000.0))
    record: dict[str, object] = {
        "driver": driver.key,
        "elapsed_ms": elapsed_ms,
        "outcome": outcome,
        "saw_response": bool(saw_response),
    }
    if routes:
        record["routes"] = list(routes)
    if diagnostic is not None:
        record["diagnostic"] = dict(diagnostic)
    probe_log.append(record)
    return elapsed_ms


def _build_driver_match(driver: InverterDriver, inverter: DetectedInverter) -> DriverMatch:
    reasons = []
    confidence = "medium"
    if inverter.protocol_family:
        reasons.append("protocol_family_present")
    if inverter.model_name:
        reasons.append("model_name_present")
    if inverter.serial_number:
        reasons.append("serial_number_present")
    if inverter.details.get("rated_power"):
        reasons.append("rated_power_present")
    surface, candidates = _catalog_surface_context(inverter)
    if str(inverter.variant_key or "").strip().endswith("family_fallback"):
        reasons.append("family_fallback_variant")
    elif candidates and all(
        candidate.provenance_confidence == "rule-migrated"
        for candidate in candidates
    ):
        reasons.append("unverified_variant")
    elif (
        (surface is not None and surface.read_only)
        or str(inverter.profile_name or "").strip().endswith("/family_fallback.json")
    ):
        reasons.append("read_only_profile")
    elif inverter.protocol_family and inverter.model_name and inverter.serial_number:
        confidence = "high"

    return DriverMatch(
        driver_key=driver.key,
        protocol_family=inverter.protocol_family,
        model_name=inverter.model_name,
        variant_key=inverter.variant_key,
        serial_number=inverter.serial_number,
        probe_target=inverter.probe_target,
        confidence=confidence,
        reasons=tuple(reasons),
        details=dict(inverter.details),
    )


def _catalog_surface_context(
    inverter: DetectedInverter,
) -> tuple[
    CompiledSurfaceDescriptor | None,
    tuple[CompiledDeviceDescriptor, ...],
]:
    catalog = load_compiled_detection_catalog()
    surfaces = tuple(
        surface
        for surface in catalog.surfaces.values()
        if surface.driver_key == inverter.driver_key
        and surface.variant_key == inverter.variant_key
        and surface.profile_name == inverter.profile_name
        and (
            not inverter.register_schema_name
            or surface.register_schema_name == inverter.register_schema_name
        )
    )
    if len(surfaces) != 1:
        return None, ()
    surface = surfaces[0]
    candidates = tuple(
        catalog.devices[key]
        for key in catalog.devices_by_surface.get(surface.key, ())
        if key in catalog.devices
    )
    return surface, candidates


def _exact_catalog_descriptor_for_candidate(
    context: DetectedDriverContext,
) -> CompiledDeviceDescriptor | None:
    """Return the one exact descriptor proved by a candidate, fail-closed."""

    inverter = context.inverter
    surface, _surface_candidates = _catalog_surface_context(inverter)
    if surface is None:
        return None
    details = inverter.details
    if type(details) is not dict:
        return None

    resolution: dict[str, object] | None = None
    device_catalog = details.get("device_catalog")
    if type(device_catalog) is dict:
        compiled = device_catalog.get("compiled_resolution")
        if type(compiled) is dict:
            resolution = compiled
    catalog_detection = details.get("catalog_detection")
    if resolution is None and type(catalog_detection) is dict:
        resolution = catalog_detection
    if (
        resolution is None
        or resolution.get("resolution") != "exact"
        or resolution.get("surface_key") != surface.key
        or resolution.get("confidence") != "high"
    ):
        return None

    catalog = load_compiled_detection_catalog()
    raw_candidate_keys = resolution.get("candidate_keys")
    if type(raw_candidate_keys) is list:
        if (
            len(raw_candidate_keys) != 1
            or type(raw_candidate_keys[0]) is not str
        ):
            return None
        candidate_keys = (raw_candidate_keys[0],)
    elif raw_candidate_keys is None:
        candidate_keys = catalog.devices_by_surface.get(surface.key, ())
        if len(candidate_keys) != 1:
            return None
    else:
        return None

    descriptor = catalog.devices.get(candidate_keys[0])
    if (
        descriptor is None
        or descriptor.protocol_key != context.match.protocol_family
        or descriptor.surface_key != surface.key
    ):
        return None
    return descriptor
