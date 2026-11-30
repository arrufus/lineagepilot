"""Liquid in LookML SQL (task 9.2, D-h).

Looker fills in Liquid, ``{% … %}`` tags and ``{{ … }}`` output, when it runs a query, so what such
SQL reads cannot be known from the files. Each value that has any is an unknown, under the
category ``liquid``, at the line of its first tag.

**Templated filters** are the exception: they only filter rows, so the reader sets them aside and
reads the SQL around them.

- ``{% condition f %} … {% endcondition %}`` always becomes a logical expression, and is read as
  ``1=1``. So is ``{% incrementcondition %} … {% endincrementcondition %}``, which filters an
  incremental derived table's rows in the same way.
- ``{% date_start f %}`` and ``{% date_end f %}`` become a date, and are read as ``NULL``. Written
  against a name, as in ``events_{% date_start f %}``, they choose a table, and are Liquid like any
  other.

Liquid parameters (``{% parameter p %}``) insert a value as it is, which may be a table or a
column, and are an unknown. Tags may trim whitespace, as in ``{%- … -%}``.

The scan is linear in the text: a tag that is never closed takes the rest of the value with it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

# What templated filters are read as, in any dialect
_CONDITION = "1=1"
_DATE = "NULL"
_FILTERS = {"condition": "endcondition", "incrementcondition": "endincrementcondition"}
_DATES = frozenset({"date_start", "date_end"})
_OPEN = re.compile(r"\{[%{]")
_NAME = re.compile(r"-?\s*([A-Za-z_]\w*)")
_IDENTIFIER = re.compile(r"\w")
# How much of a tag a reason quotes
_QUOTED = 60


@dataclass(frozen=True, slots=True)
class Tag:
    """A Liquid tag or output, from ``start`` to ``end`` in the text, and its name: ``if``,
    ``parameter``; None for output (``{{ … }}``)."""

    start: int
    end: int
    name: str | None
    text: str

    def quoted(self) -> str:
        """The tag as a reason shows it, cut short."""
        text = " ".join(self.text.split())
        return text if len(text) <= _QUOTED else text[: _QUOTED - 1] + "…"


@dataclass
class Template:
    """A value with its templated filters set aside (``text``), and the Liquid left in it, at its
    places in the value as written (``liquid``)."""

    text: str
    liquid: list[Tag] = field(default_factory=list)
    filters: int = 0  # how many templated filters were set aside


def tags(text: str) -> list[Tag]:
    """Every tag and output in ``text``, in order. One that is never closed runs to the end."""
    found: list[Tag] = []
    pos = 0
    while True:
        opened = _OPEN.search(text, pos)
        if opened is None:
            return found
        start = opened.start()
        closer = "%}" if text[start + 1] == "%" else "}}"
        close = text.find(closer, start + 2)
        end = len(text) if close < 0 else close + 2
        name = None
        if closer == "%}":
            named = _NAME.match(text, start + 2)
            name = named.group(1) if named else ""
        found.append(Tag(start, end, name, text[start:end]))
        if close < 0:
            return found
        pos = end


def read(text: str) -> Template:
    """``text`` with its templated filters set aside, and the Liquid that is left."""
    found = tags(text)
    if not found:
        return Template(text)
    closing = _closing(found)
    out: list[str] = []
    liquid: list[Tag] = []
    pos = 0
    filters = 0
    i = 0
    while i < len(found):
        tag = found[i]
        if tag.name in _FILTERS:
            end = closing[i]
            if end is not None:
                out.append(text[pos : tag.start] + _CONDITION)
                pos = found[end].end
                filters += 1
                i = end + 1
                continue
        elif tag.name in _DATES and not _against_a_name(text, tag):
            out.append(text[pos : tag.start] + _DATE)
            pos = tag.end
            filters += 1
            i += 1
            continue
        liquid.append(tag)
        i += 1
    out.append(text[pos:])
    return Template("".join(out), liquid, filters)


def _closing(found: list[Tag]) -> list[int | None]:
    """For each templated filter that opens, where the first tag that closes it is, or None. Tags
    between are set aside with it: whatever is in a filter's condition only filters rows. Found
    from the end, so the work is linear in the number of tags."""
    closing: list[int | None] = [None] * len(found)
    after: dict[str, int] = {}
    for i in range(len(found) - 1, -1, -1):
        name = found[i].name
        if name in _FILTERS:
            closing[i] = after.get(_FILTERS[name])
        if name is not None:
            after[name] = i
    return closing


def _against_a_name(text: str, tag: Tag) -> bool:
    """Whether the tag is written against a name, as part of it: ``events_{% date_start f %}``."""
    before = text[tag.start - 1] if tag.start else ""
    after = text[tag.end] if tag.end < len(text) else ""
    return bool(_IDENTIFIER.match(before) or _IDENTIFIER.match(after))
