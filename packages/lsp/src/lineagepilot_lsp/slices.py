"""Work run on the server's event loop a slice at a time, so requests are answered meanwhile
(LP-uf9, LP-qji).

The work is steps (``lineagepilot_core.steps``): the rules after a graph loads, and each reader's
scan as it is linked. A step itself is not cut, so each must be short.

The runs take turns: one slice at each turn of the event loop, however many are running. A
request takes several turns to come in: pygls reads a message's header and its body on a thread,
and each read comes back to the loop. Were each run given a slice at each turn, a request would
wait for a slice of every run at each of those turns: with the rules and a link running, CodeLens
waited 128-227 ms at 5,000 models.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from typing import Any, TypeVar

from lineagepilot_core.steps import Steps

# About how long a slice holds the event loop
SLICE_S = 0.01

T = TypeVar("T")


class Slices:
    """Runs steps a slice of about ``budget`` seconds at a time, one run's slice at each turn of
    the event loop, the runs in turn."""

    def __init__(self, budget: float = SLICE_S) -> None:
        self.budget = budget
        self._runs: deque[tuple[Steps[Any], asyncio.Future[Any]]] = deque()
        self._task: asyncio.Task[None] | None = None

    async def run(self, steps: Steps[T]) -> T:
        """Run ``steps`` to their end, and return what they return, or raise what they raise.
        If this is cancelled, the steps are taken no further, and the caller closes them."""
        future: asyncio.Future[T] = asyncio.get_running_loop().create_future()
        self._runs.append((steps, future))
        if self._task is None or self._task.done():
            self._task = asyncio.ensure_future(self._turns())
            self._task.add_done_callback(self._ended)
        return await future

    def running(self) -> int:
        """How many runs are waiting for their next slice."""
        return sum(not future.done() for _, future in self._runs)

    async def _turns(self) -> None:
        while self._runs:
            steps, future = self._runs.popleft()
            if future.done():  # its caller was cancelled
                continue
            deadline = time.perf_counter() + self.budget
            try:
                while True:
                    next(steps)
                    if time.perf_counter() >= deadline:
                        break
            except StopIteration as done:
                future.set_result(done.value)
            except Exception as e:
                future.set_exception(e)
            else:
                self._runs.append((steps, future))
            await asyncio.sleep(0)

    def _ended(self, task: asyncio.Task[None]) -> None:
        """Cancelled, at shutdown, perhaps before it started: no run is left waiting for a slice
        that will not come. A task that ended as runs ran out may have been followed by one for
        the next run already."""
        if task is self._task:
            for _, future in self._runs:
                future.cancel()
            self._runs.clear()
