"""A line-oriented reader of TMDL, the Tabular Model Definition Language (task 9.6).

TMDL has no grammar published as a file; this follows Microsoft's TMDL overview
(learn.microsoft.com/analysis-services/tmdl/tmdl-overview) and the projects Power BI Desktop saves,
as the fixtures' README records. A file is a tree of objects, by indentation:

- **An object** is declared by its type and its name: ``table Orders``, ``column 'Order ID'``.
  A name with whitespace or any of ``.=:'`` is in single quotes, ``''`` being one quote. An object
  may have a default property after ``=``: a measure's or a calculated column's DAX, a shared
  expression's M, a partition's source type (``partition Orders = m``).
- **A property** is ``name: value``, on one line; double quotes around a value are taken off, with
  ``""`` as one quote. A property that is an expression is ``name = expression``, as a partition's
  ``source =``. A boolean property can be its name alone (``isHidden``).
- **Children** are one level deeper than their object, and so are its properties. A level is one
  tab, as Desktop writes it; four spaces are read as one too.
- **An expression** after ``=`` is on the same line, or on the lines after it, indented deeper than
  the object's properties, with blank lines kept and trailing ones dropped. Between ```` ``` ````
  fences it is read verbatim.
- ``///`` lines describe the object after them, and ``ref`` lines fix the order of a collection.
  Neither says anything of lineage, so both are skipped.

Types and property names are read without regard to case, as the TMDL API reads them.

The reader is linear in the file's size and never recurses. Its caps: ``MAX_DEPTH`` levels of
objects, and ``MAX_VALUE`` characters in one value. A cap reached is a ``TmdlError`` with ``limit``
set; any other fault is a ``TmdlError`` at the line that causes it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

MAX_DEPTH = 50
MAX_VALUE = 1_000_000
_PROPERTY = re.compile(r"([A-Za-z_]\w*)\s*:(.*)")
_EXPRESSION_PROPERTY = re.compile(r"([A-Za-z_]\w*)\s*=(.*)")
_DECLARATION = re.compile(r"([A-Za-z_]\w*)\s+(\S.*)")
_FLAG = re.compile(r"[A-Za-z_]\w*")
_FENCE = "```"


class TmdlError(Exception):
    def __init__(self, message: str, line: int, limit: bool = False) -> None:
        super().__init__(message)
        self.message = message
        self.line = line
        self.limit = limit


@dataclass
class Expression:
    text: str
    line: int  # the line its text starts on


@dataclass
class TmdlObject:
    """One object: its type in lower case, its name, its default property, its properties by
    name in lower case, and its children, in order."""

    type: str
    name: str | None
    line: int
    default: Expression | None = None
    properties: dict[str, tuple[str, int]] = field(default_factory=dict)
    expressions: dict[str, Expression] = field(default_factory=dict)
    children: list[TmdlObject] = field(default_factory=list)

    def of_type(self, kind: str) -> list[TmdlObject]:
        return [c for c in self.children if c.type == kind]

    def property(self, name: str) -> str | None:
        found = self.properties.get(name.lower())
        return found[0] if found is not None else None


def parse(text: str) -> TmdlObject:
    """The objects of one TMDL file, as the children of a root with no type."""
    if "\0" in text:
        raise TmdlError("the file holds a NUL character", text[: text.index("\0")].count("\n") + 1)
    lines = text.lstrip("﻿").replace("\r\n", "\n").replace("\r", "\n").split("\n")
    root = TmdlObject("", None, 0)
    stack: list[tuple[int, TmdlObject]] = [(-1, root)]
    i = 0
    while i < len(lines):
        raw = lines[i]
        content = raw.strip()
        if not content or content.startswith("///"):
            i += 1
            continue
        level = _level(raw)
        if level > MAX_DEPTH:
            raise TmdlError(f"objects nest deeper than {MAX_DEPTH} levels", i + 1, limit=True)
        while stack[-1][0] >= level:
            stack.pop()
        parent = stack[-1][1]
        number = i + 1
        if (found := _PROPERTY.fullmatch(content)) is not None:
            parent.properties.setdefault(found.group(1).lower(), (_unquote(found.group(2)), number))
            i += 1
            continue
        if (found := _EXPRESSION_PROPERTY.fullmatch(content)) is not None:
            expression, i = _expression(lines, i, found.group(2), level)
            parent.expressions.setdefault(found.group(1).lower(), expression)
            continue
        if (found := _DECLARATION.fullmatch(content)) is not None:
            kind = found.group(1).lower()
            if kind == "ref":
                i += 1
                continue
            name, rest = _name(found.group(2), number)
            item = TmdlObject(kind, name, number)
            parent.children.append(item)
            stack.append((level, item))
            if rest.startswith("="):
                item.default, i = _expression(lines, i, rest[1:], level + 1)
            elif rest:
                raise TmdlError(f"{content!r} is not a TMDL declaration", number)
            else:
                i += 1
            continue
        if _FLAG.fullmatch(content) is not None:
            # A boolean property, or an object with no name, such as an entity partition's source
            parent.properties.setdefault(content.lower(), ("true", number))
            item = TmdlObject(content.lower(), None, number)
            parent.children.append(item)
            stack.append((level, item))
            i += 1
            continue
        raise TmdlError(f"{_shown(content)} is not a TMDL line", number)
    return root


def _level(line: str) -> int:
    """A line's indentation in levels: a tab is one, and so are four spaces."""
    tabs = spaces = 0
    for char in line:
        if char == "\t":
            tabs += 1
        elif char == " ":
            spaces += 1
        else:
            break
    return tabs + spaces // 4


def _name(text: str, line: int) -> tuple[str, str]:
    """An object's name at the start of ``text``, and what follows it."""
    if text.startswith("'"):
        end = 1
        while True:
            end = text.find("'", end)
            if end < 0:
                raise TmdlError("a name's quote is not closed", line)
            if text.startswith("''", end):
                end += 2
                continue
            break
        name = text[1:end].replace("''", "'")
        rest = text[end + 1 :].strip()
    else:
        found = re.match(r"[^\s=]+", text)
        assert found is not None  # text starts with a non-space
        name, rest = found.group(0), text[found.end() :].strip()
    if not name:
        raise TmdlError("an object has an empty name", line)
    if len(name) > MAX_VALUE:
        raise TmdlError(f"a name is over {MAX_VALUE:,} characters", line, limit=True)
    return name, rest


def _expression(lines: list[str], i: int, after: str, level: int) -> tuple[Expression, int]:
    """The expression after ``=`` on line ``i``, which belongs to an object or a property at
    ``level``: it goes on while lines are blank or deeper than ``level``. Returns it and the index
    of the line after it."""
    start = i + 1
    first = after.strip()
    if first == _FENCE:
        return _fenced(lines, i)
    body: list[str] = []
    j = i + 1
    while j < len(lines) and (not lines[j].strip() or _level(lines[j]) > level):
        body.append(lines[j])
        j += 1
    while body and not body[-1].strip():
        body.pop()
    if first:
        text = "\n".join([first, *(b.strip() for b in body)]) if body else first
    else:
        start = i + 2
        indent = min((_indent(b) for b in body if b.strip()), default=0)
        text = "\n".join(b[indent:].rstrip() for b in body)
    if len(text) > MAX_VALUE:
        raise TmdlError(f"an expression is over {MAX_VALUE:,} characters", i + 1, limit=True)
    return Expression(text, start), j


def _fenced(lines: list[str], i: int) -> tuple[Expression, int]:
    j = i + 1
    while j < len(lines) and lines[j].strip() != _FENCE:
        j += 1
    if j == len(lines):
        raise TmdlError("an expression's ``` fence is not closed", i + 1)
    margin = lines[j][: _indent(lines[j])]
    body = [b[len(margin) :] if b.startswith(margin) else b.lstrip() for b in lines[i + 1 : j]]
    text = "\n".join(body)
    if len(text) > MAX_VALUE:
        raise TmdlError(f"an expression is over {MAX_VALUE:,} characters", i + 1, limit=True)
    return Expression(text, i + 2), j + 1


def _indent(line: str) -> int:
    return len(line) - len(line.lstrip(" \t"))


def _unquote(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value.startswith('"') and value.endswith('"'):
        return value[1:-1].replace('""', '"')
    return value


def _shown(text: str) -> str:
    return repr(text if len(text) <= 80 else text[:79] + "…")
