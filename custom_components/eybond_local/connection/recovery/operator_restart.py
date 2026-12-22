"""One-shot rendezvous for a separately restartable collector, never an inverter."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable


class OperatorRestart:
    """Arm only after the verifier has frozen its no-trigger baseline.

    A user's acknowledgement is not a proof: the original connection must
    disappear and a different, independently identified connection must arrive.
    """

    def __init__(self) -> None:
        loop = asyncio.get_running_loop()
        self.ready: asyncio.Future[None] = loop.create_future()
        self._answer: asyncio.Future[bool] = loop.create_future()

    def answer(self, restarted: bool) -> None:
        if not self._answer.done():
            self._answer.set_result(restarted is True and self.ready.done())

    async def wait(
        self, timeout: float, *, poll_interval: float, observe: Callable[[], Awaitable[None]],
    ) -> bool:
        if self.ready.done() or self._answer.done():
            return False
        self.ready.set_result(None)
        try:
            # A new socket can arrive while the user is still at the prompt.
            # Don't leave same-PN arbitration blind until they press Continue.
            async with asyncio.timeout(timeout):
                while not self._answer.done():
                    done, _ = await asyncio.wait((self._answer,), timeout=poll_interval)
                    if not done:
                        await observe()
        except TimeoutError:
            if not self._answer.done():
                self._answer.cancel()
                return False
        return self._answer.result()
