"""One-shot rendezvous for a separately restartable collector, never an inverter."""

from __future__ import annotations

import asyncio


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

    async def wait(self, timeout: float) -> bool:
        if self.ready.done() or self._answer.done():
            return False
        self.ready.set_result(None)
        try:
            return await asyncio.wait_for(self._answer, timeout=timeout)
        except TimeoutError:
            return False
