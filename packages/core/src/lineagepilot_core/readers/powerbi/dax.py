"""The names a DAX expression reads, inside its model (task 9.6).

DAX names a model's objects in three ways (learn.microsoft.com/dax/dax-syntax-reference):

- ``'Sales Targets'[Target Amount]`` and ``Orders[Amount]``: a column of a table, or a measure,
  which may be written with its table. Single quotes are needed for a table's name with spaces or
  other characters, ``''`` being one quote; in brackets, ``]]`` is one bracket;
- ``[Total Sales]``: a measure, or a column of the table the expression is evaluated over;
- ``'Sales Targets'`` or ``Orders`` alone: a table, as ``COUNTROWS(Orders)`` reads its rows; a
  measure reads such a table at node level (``scan``, LP-ngf).

Strings (``"..."``, with ``""``) and comments (``//``, ``--`` and ``/* */``) are skipped first, so a
name in them is not read. A word followed by ``(`` is a function. Which object each name is, the
caller decides with the model in hand (``readers.powerbi.scan``).

An expression over ``MAX_CHARS`` characters is a ``DaxError`` with ``limit`` set; a string,
comment, quote or bracket that is not closed is a ``DaxError``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

MAX_CHARS = 200_000
_TOKEN = re.compile(
    r"(?P<space>\s+)"
    r"|(?P<comment>(?://|--)[^\n]*)"
    r'|(?P<string>"[^"]*(?:""[^"]*)*")'
    r"|(?P<table>'[^']*(?:''[^']*)*')"
    r"|(?P<column>\[[^\]]*(?:\]\][^\]]*)*\])"
    r"|(?P<word>[^\W\d]\w*(?:\.\w+)*)"
    r"|(?P<number>(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)"
    r"|(?P<op>[^\s\"'\[])",
)


class DaxError(Exception):
    def __init__(self, message: str, limit: bool = False) -> None:
        super().__init__(message)
        self.message = message
        self.limit = limit


@dataclass
class DaxNames:
    """What an expression names: ``(table, name)`` pairs, where ``quoted`` says the table's name
    was in quotes, so it cannot be a variable; bracketed names alone; and tables alone, quoted
    (``tables``) or as bare words that may be tables (``words``)."""

    qualified: list[tuple[str, str, bool]] = field(default_factory=list)
    bare: list[str] = field(default_factory=list)
    tables: list[str] = field(default_factory=list)
    words: list[str] = field(default_factory=list)


def names(text: str) -> DaxNames:
    if len(text) > MAX_CHARS:
        raise DaxError(f"the DAX is over {MAX_CHARS:,} characters", limit=True)
    tokens: list[tuple[str, str]] = []
    pos, size = 0, len(text)
    while pos < size:
        if text.startswith("/*", pos):
            end = text.find("*/", pos + 2)
            if end < 0:
                raise DaxError("a comment is not closed")
            pos = end + 2
            continue
        found = _TOKEN.match(text, pos)
        if found is None:
            what = {'"': "a string", "'": "a table's quote", "[": "a bracket"}.get(
                text[pos], "a name"
            )
            raise DaxError(f"{what} is not closed")
        kind = found.lastgroup or ""
        if kind not in ("space", "comment", "string"):
            tokens.append((kind, found.group(0)))
        pos = found.end()
    out = DaxNames()
    i = 0
    while i < len(tokens):
        kind, value = tokens[i]
        following = tokens[i + 1] if i + 1 < len(tokens) else ("", "")
        if kind == "table":
            table = value[1:-1].replace("''", "'")
            if following[0] == "column":
                out.qualified.append((table, _column(following[1]), True))
                i += 2
                continue
            out.tables.append(table)
        elif kind == "word":
            if following[0] == "column":
                out.qualified.append((value, _column(following[1]), False))
                i += 2
                continue
            if following != ("op", "("):
                out.words.append(value)
        elif kind == "column":
            out.bare.append(_column(value))
        i += 1
    return out


def _column(token: str) -> str:
    return token[1:-1].replace("]]", "]")
