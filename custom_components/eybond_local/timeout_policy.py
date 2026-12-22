"""Neutral shared timeout policy -- the single source of default timeout values.

The recovery execution layer (``connection/recovery``) and the onboarding scan
layer share ONE timeout policy type and ONE default object, defined here. This
module is a dependency leaf (stdlib only): it imports nothing from
``onboarding``, ``connection``, ``runtime`` or ``config_flow``, so neutral
recovery can take the policy without any back-dependency on onboarding.

Onboarding-specific deadline / scan helpers stay in ``onboarding/timeouts.py``
and import the policy from here; connection / runtime import it from here
directly.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class OnboardingTimeoutPolicy:
    """Central timeout policy for onboarding flow wrappers and probe phases."""

    discovery_timeout: float = 1.5
    connect_timeout: float = 5.0
    connect_timeout_without_udp_reply: float = 0.75
    heartbeat_timeout: float = 2.0
    manual_total_timeout: float = 45.0
    # LINK budget for one callback identity transaction: how long we wait for the
    # collector to actually open a socket after our callback trigger. It
    # is not a detection budget -- no driver work happens inside it. A silent
    # collector may keep its previous socket for ~35s before reconnecting; 20s
    # can miss the entire reconnect cycle (issue #75). This is only a ceiling.
    callback_identity_session_wait: float = 60.0
    # Give a new silent socket a short chance to volunteer its identity, then
    # offer the explicit query while it is still alive instead of waiting out
    # the link deadline. Never authorizes a probe or a pre-existing socket.
    callback_identity_silent_settle: float = 2.0
    # A baseline silent socket can block the initial trigger until it closes.
    # Repeat only after positive closure evidence, within the SAME link budget
    # and causality lease. Coalesce closures and never run a periodic announcer.
    callback_identity_retrigger_limit: int = 2
    callback_identity_retrigger_spacing: float = 2.0
    # How long one attempt may wait for the exclusive causality lease before
    # giving up. The wire carries no correlation token, so attempts are
    # serialized; this bounds the queue rather than letting a caller hang.
    callback_causality_lease_wait: float = 30.0
    # Inbound recovery verification budgets (the reboot/reconnect transaction).
    # How long the observed session may take to become strongly identified
    # after the consented read-only identity probe.
    inbound_strong_identity_timeout: float = 30.0
    # How long after a confirmed reboot the OLD socket may take to actually
    # close. E500 hardware has been observed applying the acknowledged restart
    # on its one-minute device cadence (60.1s in production). Keep a small
    # scheduler/polling margin beyond that cadence; the collector itself must
    # drop the socket and we never close it on its behalf.
    inbound_restart_disconnect_timeout: float = 65.0
    # Autonomous recovery uses the same bounded session-observation mechanism
    # as callback recovery. One minute is enough for the slow E500 reboot seen
    # in production without making every failed discovery flow block for three
    # minutes. This is an upper bound; a session ends the wait immediately.
    inbound_reconnect_timeout: float = 60.0
    # A missing restart acknowledgement already failed verification. Allow
    # only a short overlap window, including one read-only identity query,
    # to keep an arriving replacement usable by the existing runtime.
    inbound_unconfirmed_restart_observation: float = 3.0
    # Bounds the operator prompt under the process-wide callback inhibitor.
    inbound_operator_confirm_timeout: float = 45.0
    # Callback-session establishment: how long one causally-owned callback
    # operation may wait for the collector to dial the advertised endpoint.
    # Shared by callback recovery after restart and the callback->inbound
    # transition preflight; both are the same physical set>server -> TCP-session
    # mechanism. LINK budget only -- no inverter detection runs here.
    #
    # E500 hardware observed in production may accept the reboot, take roughly
    # 30 seconds to drop the old socket, and then need another ~30 seconds after
    # the callback trigger before opening the replacement socket.  The disconnect
    # phase has its own budget above; this value must still cover the latter dial
    # delay instead of declaring a timeout while the proven collector is booting.
    # This is only an upper bound: a faster collector completes immediately.
    callback_recovery_session_wait: float = 60.0
    # The detector owns the manual onboarding work budget above.  A wrapper may
    # wait this little bit longer only so the detector can materialize and
    # return its partial result after its own deadline expires.  This is not
    # additional probe/driver-detection time.
    result_finalization_grace: float = 2.0
    # One collector inventory: broadcast/addressed discovery, callback-session
    # observation, exact-session identity and a bounded local /24 unicast
    # fallback. Inverter drivers are runtime work and consume none of this
    # budget.
    auto_total_timeout: float = 30.0


DEFAULT_ONBOARDING_TIMEOUT_POLICY = OnboardingTimeoutPolicy()


__all__ = ["DEFAULT_ONBOARDING_TIMEOUT_POLICY", "OnboardingTimeoutPolicy"]
