"""Text between an opening and a closing, such as ``{{ … }}``, found in time linear in the text.

A lazy pattern such as ``\\{\\{.*?\\}\\}`` looks from each opening to the end of the text for a
closing, so a text of openings and no closing took time quadratic in it: 3.3 s for 40 KB of
``{{`` (12.3). Here each kind of opening is found with ``str.find``, then its first closing, and
once an opening has no closing after it, no later opening of that kind has one either.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence


def spans(text: str, pairs: Sequence[tuple[str, str]]) -> Iterator[tuple[int, int]]:
    """Where each ``opening … closing`` of ``pairs`` is in ``text``, left to right, as
    ``re.finditer`` finds the lazy pattern ``opening.*?closing`` (with ``re.S``) of the pairs, in
    alternation: the earliest opening, then its first closing, the next search after it."""
    at, done = 0, set()
    while True:
        first: tuple[int, str, str] | None = None
        for opening, closing in pairs:
            if opening in done:
                continue
            start = text.find(opening, at)
            if start < 0:
                done.add(opening)
            elif first is None or start < first[0]:
                first = (start, opening, closing)
        if first is None:
            return
        start, opening, closing = first
        end = text.find(closing, start + len(opening))
        if end < 0:
            done.add(opening)  # nor is a later one closed
            continue
        yield start, end + len(closing)
        at = end + len(closing)


def found(text: str, pairs: Sequence[tuple[str, str]]) -> bool:
    """Whether ``text`` holds an ``opening … closing`` of ``pairs``."""
    return next(spans(text, pairs), None) is not None


def sub(text: str, pairs: Sequence[tuple[str, str]], swap: Callable[[str], str]) -> str:
    """``text`` with each ``opening … closing`` of ``pairs`` swapped for what ``swap`` gives."""
    pieces, at = [], 0
    for start, end in spans(text, pairs):
        pieces += [text[at:start], swap(text[start:end])]
        at = end
    return "".join(pieces) + text[at:] if pieces else text
