"""JSON from the workspace, which is untrusted (design section 10), as ``safe_yaml`` is for YAML.

``_json.loads`` decodes whatever it is given. Two things in a crafted file get through it (LP-0v2):

- A few kilobytes of nested brackets make the decoder recurse once per level. The standard
  library's raises ``RecursionError``, which readers did not expect, and a value nested a little
  less deeply decodes, then cannot be followed by a reader's own walk over it. Here a value nested
  more than ``MAX_DEPTH`` deep is refused, however it was decoded.
- A reader caps the files it reads, but not the JSON inside them: a Power BI visual's legacy
  fields are JSON held in strings, and JSON Lines is a document a line. Here a text over a budget
  is refused before it is decoded.

Both errors are ``ValueError``, as a text that is not JSON is, so a reader catches one thing. Each
carries ``lineno``, the line it is about, counting from 1, as ``json.JSONDecodeError`` does, and
``error_line`` reads it from either.

JSON keeps no lines, so a reader that says where a value is finds it in the text: ``ValueLines``
finds the line of each ``"name": "<value>"``, in order, and ``key_line`` the first ``"key"``.
"""

from __future__ import annotations

import bisect
import json
import re
from collections.abc import Iterable
from typing import Any

from lineagepilot_core.parsers import _json

# Bytes. Power BI's largest file, a model.bim, is read up to this
MAX_BYTES = 32 * 1024 * 1024
# Arrays and objects, one inside another. Real files nest a few dozen deep, and a Power BI filter's
# chain of ``Or`` terms two levels a term. orjson stops at 1,024, and the standard library, which
# decodes what orjson refuses, goes on to 5,000 levels and more on Python 3.13. This is below both,
# so the two refuse the same texts, and a walk that recurses once a level stays inside Python's
# default limit of 1,000
MAX_DEPTH = 512

# A string, whole, or a bracket: what counting the nesting of a text has to tell apart
_TOKENS = re.compile(r'"(?:[^"\\]|\\.)*"|[\[\]{}]')
_STRING = r'("(?:[^"\\]|\\.)*")'


class JSONError(ValueError):
    """A JSON text a budget refuses. ``lineno`` is its line, counting from 1."""

    def __init__(self, message: str, lineno: int = 1) -> None:
        super().__init__(message)
        self.lineno = lineno


class JSONTooLarge(JSONError):
    """The text is longer than the budget."""


class JSONTooDeep(JSONError):
    """The text nests arrays and objects deeper than the budget."""


def loads(data: bytes | str, max_bytes: int = MAX_BYTES, max_depth: int = MAX_DEPTH) -> Any:
    """Like ``_json.loads``, within the budgets: a text of up to ``max_bytes`` bytes, as UTF-8,
    nested up to ``max_depth`` deep. Raises ``ValueError``: ``JSONTooLarge``, ``JSONTooDeep``, or
    ``json.JSONDecodeError`` for a text that is not JSON."""
    if _size(data, max_bytes) > max_bytes:
        raise JSONTooLarge(f"the JSON is over {max_bytes} bytes")
    try:
        value = _json.loads(data)
    except (_json.TooDeep, RecursionError):
        raise JSONTooDeep(_too_deep(max_depth), _deep_line(data, max_depth)) from None
    if _deeper_than(value, max_depth):
        raise JSONTooDeep(_too_deep(max_depth), _deep_line(data, max_depth))
    return value


def error_line(error: Exception) -> int:
    """The line a decoding error is on, counting from 1; else 1."""
    line = getattr(error, "lineno", None)
    return line if isinstance(line, int) and not isinstance(line, bool) and line > 0 else 1


def _size(data: bytes | str, max_bytes: int) -> int:
    """The text's length in UTF-8. A character is 1 to 4 bytes, so only a ``str`` near the budget
    is encoded to measure it."""
    if isinstance(data, bytes) or len(data) > max_bytes or len(data) * 4 <= max_bytes:
        return len(data)
    return len(data.encode("utf-8", "surrogatepass"))


def _too_deep(max_depth: int) -> str:
    return f"the JSON is nested more than {max_depth} deep"


def _deeper_than(value: Any, max_depth: int) -> bool:
    """Whether arrays and objects in ``value`` nest more than ``max_depth`` deep, walked without
    recursion. ``[]`` is 1 deep."""
    stack = [(value, 1)] if isinstance(value, dict | list) else []
    while stack:
        item, depth = stack.pop()
        if depth > max_depth:
            return True
        children = item.values() if isinstance(item, dict) else item
        stack.extend((c, depth + 1) for c in children if isinstance(c, dict | list))
    return False


def _deep_line(data: bytes | str, max_depth: int) -> int:
    """The line of the first bracket more than ``max_depth`` deep; else 1. Read only once the text
    is refused, so a text that is fine is never scanned twice."""
    text = data.decode("utf-8", "replace") if isinstance(data, bytes) else data
    depth = 0
    for token in _TOKENS.finditer(text):
        mark = token.group()
        if mark in "[{":
            depth += 1
            if depth > max_depth:
                return text.count("\n", 0, token.start()) + 1
        elif mark in "]}":
            depth -= 1
    return 1


class ValueLines:
    """The line of each ``"<key>": "<value>"`` in a JSON text, for each of ``keys``, found in
    order. A value is matched decoded, so ``"a\\/b"`` is ``a/b``."""

    def __init__(self, text: str, keys: Iterable[str] = ("name",)) -> None:
        names = "|".join(re.escape(json.dumps(key)) for key in keys)
        pattern = re.compile(rf"(?:{names})\s*:\s*{_STRING}")
        self.found: dict[str, list[int]] = {}
        line, last = 1, 0
        for match in pattern.finditer(text):
            line += text.count("\n", last, match.start())
            last = match.start()
            try:
                value = json.loads(match.group(1))
            except ValueError:  # an escape JSON does not have; the text did not parse
                continue
            self.found.setdefault(value, []).append(line)

    def find(self, value: str, after: int = 0) -> int:
        """The first line at or after ``after`` that gives ``value``; else ``after``, or 1.

        A value's lines are found in order, so this is a binary search: a caller that finds each
        of many repeats of one value in turn would otherwise take time quadratic in them
        (LP-257.3.1)."""
        lines = self.found.get(value, ())
        at = bisect.bisect_left(lines, after)
        return lines[at] if at < len(lines) else max(after, 1)


def key_line(text: str, key: str) -> int:
    """The line of the first ``"<key>"`` in a JSON text; else 1."""
    at = text.find(json.dumps(key))
    return text.count("\n", 0, at) + 1 if at >= 0 else 1
