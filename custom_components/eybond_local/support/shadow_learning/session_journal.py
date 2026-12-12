"""Atomic recovery records and historical finalization diagnostics.

A finalization receipt records a local lifecycle decision, never cloud telemetry
availability or settlement of queued commands. It cannot authorize mutations.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
from datetime import datetime
from pathlib import Path
import tempfile


FINALIZATION_OUTCOMES = frozenset({
    "endpoint_verified", "restore_not_required", "start_not_mutated",
    "start_rollback_verified", "explicit_discard",
})

_START_STAGES = frozenset({
    "save_intent", "local_handoff", "start_route", "disconnect", "wait_ready", "save_ready",
})
_START_REASONS = frozenset({
    "cancelled", "timeout", "unknown", "io_error",
    "shadow_learning_route_stopped", "shadow_learning_collector_reconnect_timeout",
    "shadow_learning_cloud_protocol_not_confirmed", "shadow_learning_upstream_connect_failed",
    "shadow_learning_protocol_preparation_failed", "cloud_learning_hold_local_unverified",
    "cloud_learning_hold_local_identity_unavailable", "cloud_learning_hold_local_session_unavailable",
    "cloud_learning_hold_local_session_changed", "cloud_learning_hold_local_record_changed",
    "cloud_learning_hold_local_proof_invalid", "cloud_learning_hold_local_activation_failed",
    "cloud_learning_hold_local_endpoint_unverified", "cloud_learning_hold_local_payload_unverified",
    "transition_endpoint_required", "transition_endpoint_write_failed",
    "transition_management_unavailable", "transition_session_unavailable",
    "transition_owner_certification_stale", "transition_inbound_rollback_persist_failed",
    "strong_identity_timeout", "restart_not_supported", "restart_not_confirmed",
    "disconnect_not_observed", "inbound_reconnect_timeout", "udp_trigger_during_verification",
    "collector_session_unavailable", "session_claimed_by_other_owner", "verification_causality_busy",
    "reconnected_session_untrusted", "inbound_proof_invalid", "recovery_ownership_unavailable",
    "recovery_silent_session_ambiguous", "recovery_identity_mismatch",
    "recovery_silent_probe_failed", "recovery_silent_probe_unavailable",
})


def start_failure_code(stage: str, exc: BaseException) -> str:
    """Retain only a known local reason, never exception text or signed URLs."""
    if isinstance(exc, asyncio.CancelledError):
        reason = "cancelled"
    else:
        message = exc.args[0] if exc.args and type(exc.args[0]) is str else ""
        reason, _, detail = message.partition(":")
        if reason == "cloud_learning_hold_local_unverified" and detail in _START_REASONS:
            reason = detail
        if reason not in _START_REASONS:
            reason = "timeout" if isinstance(exc, TimeoutError) else (
                "io_error" if isinstance(exc, OSError) else "unknown"
            )
    return validated_start_failure(f"{stage}:{reason}")


def validated_start_failure(value: object) -> str:
    """Revalidate persisted codes before projecting them into support data."""
    if type(value) is str:
        stage, _, reason = value.partition(":")
        if stage in _START_STAGES and reason in _START_REASONS:
            return value
    return ""


def session_fingerprint(owner: object) -> str:
    """Correlate a local receipt/active owner with the raw trace before masking."""
    if type(owner) is not str:
        return ""
    session = owner.removeprefix("shadow_learning:").strip()
    return hashlib.sha256(session.encode(errors="surrogatepass")).hexdigest()[:32] if session else ""


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_record(path: Path, payload: dict) -> None:
    """Publish a complete record; failed pre-replace writes keep the old one."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def finalization_path(root: Path, *, entry_id: str, collector_pn: str) -> Path:
    key = hashlib.sha256(f"{entry_id}\0{collector_pn}".encode()).hexdigest()
    return root / f"finalization_{key}.json"


def inspect_finalization(root: Path, *, entry_id: str, collector_pn: str) -> dict[str, object]:
    """Export only bounded, allowlisted historical facts for this exact owner."""
    if not entry_id or not collector_pn:
        return {}
    path = finalization_path(root, entry_id=entry_id, collector_pn=collector_pn)
    try:
        with path.open("rb") as stream:
            raw = stream.read(4097)
        if len(raw) > 4096:
            return {}
        record = json.loads(raw)
    except (OSError, ValueError, RecursionError):
        return {}
    if (
        type(record) is not dict
        or record.get("entry_id") != entry_id
        or record.get("collector_pn") != collector_pn
        or record.get("schema_version") != 1
        or type(record.get("outcome")) is not str
        or record["outcome"] not in FINALIZATION_OUTCOMES
    ):
        return {}
    prefix = "shadow_learning_recovery_last_finalization_"
    result: dict[str, object] = {prefix + "outcome": record["outcome"]}
    fingerprint = record.get("session_fingerprint")
    if type(fingerprint) is str and re.fullmatch("[0-9a-f]{32}", fingerprint):
        result[prefix + "session_fingerprint"] = fingerprint
    if failure := validated_start_failure(record.get("start_failure")):
        result[prefix + "start_failure"] = failure
    # Do not export arbitrary contents from a malformed on-disk timestamp.
    stamp = record.get("completed_at")
    if type(stamp) is str and len(stamp) <= 40:
        try:
            parsed = datetime.fromisoformat(stamp)
        except ValueError:
            return result
        if parsed.tzinfo is not None:
            result[prefix + "at"] = parsed.isoformat()
    return result
