"""Payload protocol package."""


class RetryablePayloadError(ValueError):
    """A rejected reply for which repeating this read-only poll is safe.

    The runtime owns the single retry, shared with payload timeouts. Probes,
    explicit support captures and writes do not opt into that policy.
    """
