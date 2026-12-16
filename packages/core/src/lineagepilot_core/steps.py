"""Work done a step at a time.

A long piece of work is written as a generator that yields between steps and returns its
result. A language server runs it a slice at a time and answers requests between slices, since
evaluating the rules and placing their diagnostics takes about a second at 5,000 models
(LP-uf9). Anything else runs it whole with ``finish``.

Between two steps the caller may let other work run, so a generator must not be in the middle
of iterating over something that work can change.
"""

from __future__ import annotations

from collections.abc import Generator
from typing import TypeVar

T = TypeVar("T")

Steps = Generator[None, None, T]


def finish(steps: Steps[T]) -> T:
    """Run ``steps`` to the end, and give its result."""
    while True:
        try:
            next(steps)
        except StopIteration as done:
            return done.value
