"""Bound automatic callback retries after a managed redirect to HA.

An endpoint readback is a reason to give the listener a head start, never
evidence of how a socket arrived. Nothing here commits a connection strategy.
"""

from __future__ import annotations

from dataclasses import dataclass
from time import monotonic

from ..collector_endpoint import resolve_collector_server_endpoint

_PASSIVE_RECONNECT_SECONDS = 120.0


@dataclass(frozen=True, slots=True)
class ManagedCallbackTarget:
    """Scope one runtime observation to this collector, destination and write."""

    collector_pn: str
    endpoint: tuple[str, int, str]
    cloud_family: str
    written_at: str


class ManagedCallbackGrace:
    """One non-blocking window per outage; no persistent or shared state."""

    def __init__(self) -> None:
        self.target: ManagedCallbackTarget | None = None
        self._matched = False
        self._healthy = False
        self._deadline: float | None = None

    def configure(self, target: ManagedCallbackTarget | None) -> None:
        if target != self.target:
            self.target = target
            self.invalidate()

    def invalidate(self) -> None:
        self._matched = False
        self._healthy = False
        self._deadline = None

    def observe(self, endpoint: object) -> None:
        """Accept only wire reads, never a cached or requested address."""

        if self.target is None:
            return
        if type(endpoint) is str and endpoint == endpoint.strip():
            try:
                parts = resolve_collector_server_endpoint(
                    endpoint, require_explicit_port=False, require_explicit_protocol=False,
                    require_tcp=True, cloud_family=self.target.cloud_family,
                )
            except ValueError:
                pass
            else:
                if parts == self.target.endpoint:
                    self._matched = True
                    return
        self.invalidate()

    def record_poll_success(self) -> None:
        """Only fresh inverter values end an outage, not a new TCP session."""

        self._healthy = True
        self._deadline = None

    def defer_trigger(self) -> bool:
        """Called on disconnected background attempts, not manual triggers."""

        if self._healthy:
            self._healthy = False
            if self._matched:
                self._deadline = monotonic() + _PASSIVE_RECONNECT_SECONDS
                self._matched = False
        return self.remaining_seconds > 0

    @property
    def remaining_seconds(self) -> float:
        if self._deadline is None:
            return 0.0
        return max(0.0, self._deadline - monotonic())
