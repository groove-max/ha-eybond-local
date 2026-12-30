"""Load HA-only modules once, in the setup worker, not from live callbacks.

Keep this graph out of package imports: standalone tools run without HA.
The entry and learning paths can now resolve their local imports from cache.
"""

from .. import dashboard, passive_discovery, services
from ..support import download
from .coordinator import (  # noqa: F401
    EybondLocalCoordinator,
    learning_completion,
    learning_dispatch,
    learning_recovery,
    learning_retry,
    learning_reviewed_recovery,
    startup,
)

__all__ = ["dashboard", "passive_discovery", "services", "download"]
