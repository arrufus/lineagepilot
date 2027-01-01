"""A Jupyter notebook's code, with the line each part of it is on in its file (LP-m3d).

- **What a notebook is:** JSON, in nbformat 4. Its ``cells`` each have a ``cell_type`` and a
  ``source``, a string or a list of strings. A cell that is not ``code`` holds no code.
- **Its language** is that of Databricks' own ``application/vnd.databricks.v1+notebook``
  metadata, else ``language_info``'s, else the kernel's, else Python, as a Jupyter kernel's is.
- **A cell's language** is the magic on its first line when it names one, such as ``%sql``, as in
  Databricks; else the notebook's. In a Python cell another line that is a magic, or a shell
  command after ``!``, is not Python: it is left out, and named.
- **Where each line is:** at the line its ``source`` string is on in the file, as Jupyter writes one
  string to a line, so the evidence opens at the cell. A line that shares a string with the one
  before it is on that string's line too. A notebook's Python is one module, as Databricks runs
  it, whose lines are mapped to the file's (LP-7q3b): several of them may be on one line of the
  file, so the module cannot keep the file's lines as its own.
"""

from __future__ import annotations

import json
import re
from bisect import bisect_left
from collections.abc import Iterator
from dataclasses import dataclass, field
from json.decoder import scanstring
from typing import Any

_DATABRICKS = "application/vnd.databricks.v1+notebook"
_DECODER = json.JSONDecoder()
_SPACE = re.compile(r"[ \t\n\r]*")
# A cell's magic, ``%sql`` or Jupyter's ``%%sql``, and a line's shell command
_MAGIC = re.compile(r"%%?(\w+)")
_SHELL = "sh"
# The magics that give a Databricks cell's language, and those of a cell that holds no code:
# Markdown, and a library to install
_CELLS = frozenset({"python", "sql", "scala", "r", "md", "sh", "fs", "run", "pip"})
_NO_CODE = frozenset({"md", "pip"})
# A line that an evaluator names in what it says, such as ``inside a for-loop (line 12)``
LINE_IN_REASON = re.compile(r"(\(line |\bat line )(\d+)")


class NotNotebook(ValueError):
    """A file that is no notebook this reads; ``reason`` says why."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass
class Cell:
    """A code cell: its language, the line it starts on, from 1, and each of its lines, with the
    line it is on in the file."""

    language: str
    line: int
    lines: list[tuple[str, int]]
    # The magics of its lines that are not its language's, such as ``run``
    magics: list[str] = field(default_factory=list)
    # What follows the magic on its first line, when one gives its language: ``./setup`` of
    # ``%run ./setup``, or ``SELECT 1`` of ``%sql SELECT 1`` (LP-ux23)
    first: str = ""


@dataclass
class Notebook:
    language: str
    cells: list[Cell]

    def other(self) -> list[tuple[str, int]]:
        """Each magic of a cell in another language than the notebook's, or of a line that is not
        the cell's language, with the line of the first cell that has it."""
        found: dict[str, int] = {}
        for cell in self.cells:
            if cell.language != self.language and cell.language not in _NO_CODE:
                found.setdefault(cell.language, cell.line)
            for magic in cell.magics:
                if magic not in _NO_CODE:
                    found.setdefault(magic, cell.line)
        return sorted(found.items())

    def code(self) -> list[Cell]:
        """The cells in the notebook's language."""
        return [cell for cell in self.cells if cell.language == self.language]

    def python(self) -> Numbered:
        """The Python of all its cells, as one module, with the line of the file each of its lines
        is on."""
        lines = [line for cell in self.code() for line in cell.lines]
        return Numbered("".join(f"{text}\n" for text, _ in lines), [at for _, at in lines])

    def sql(self) -> tuple[list[tuple[str, int]], Numbered]:
        """Each SQL cell's text and the line it starts on, counted as if the cells were one text;
        and the line of the file each line of that text is on."""
        texts: list[tuple[str, int]] = []
        lines: list[int] = []
        for cell in self.code():
            own = _sql_lines(cell)
            texts.append(("".join(f"{text}\n" for text, _ in own), len(lines) + 1))
            lines += [at for _, at in own]
        return texts, Numbered("", lines)


@dataclass
class Numbered:
    """A text whose lines are not the file's: ``lines`` has the file's line of each of them."""

    text: str
    lines: list[int]

    def line(self, number: int) -> int:
        """The file's line of the text's line ``number``."""
        if 1 <= number <= len(self.lines):
            return self.lines[number - 1]
        return self.lines[-1] if self.lines and number > len(self.lines) else number

    def reason(self, why: str) -> str:
        """What an evaluator says, with each line it names said as the file's."""
        return LINE_IN_REASON.sub(lambda found: f"{found[1]}{self.line(int(found[2]))}", why)


def sql_text(cell: Cell) -> str:
    """A SQL cell's text, from its first line, with each line where it is in the file, or on the
    line after the one before it."""
    return _placed(_sql_lines(cell), cell.line)


def _sql_lines(cell: Cell) -> list[tuple[str, int]]:
    """A SQL cell's lines, with what follows its magic on its first line, as ``%sql SELECT 1``'s."""
    return ([(cell.first, cell.line)] if cell.first else []) + cell.lines


def read_notebook(text: str) -> Notebook:
    """A notebook's code cells, or ``NotNotebook``."""
    scan = _Scan(text)
    try:
        notebook = scan.notebook()
    except (ValueError, RecursionError, IndexError) as error:
        if isinstance(error, NotNotebook):
            raise
        raise NotNotebook("is not JSON") from None
    return notebook


class _Scan:
    """Reads a notebook's JSON, keeping where each ``source`` string is. What it holds besides is
    read by ``json`` itself."""

    def __init__(self, text: str) -> None:
        self.text = text
        self.at = 0
        self.newlines = [found.start() for found in re.finditer("\n", text)]

    def notebook(self) -> Notebook:
        metadata: Any = None
        raw: list[tuple[Any, list[tuple[str, int]]]] | None = None
        if self._next() != "{":
            self._value()
            raise NotNotebook("is not a Jupyter notebook: its JSON is no object")
        for key in self._members():
            if key == "cells" and self._next() == "[":
                raw = [self._cell() for _ in self._items()]
            elif key == "metadata":
                metadata = self._value()
            else:
                self._value()
        if self._next() != "":
            raise NotNotebook("is not JSON")
        if raw is None:
            raise NotNotebook("is not a Jupyter notebook in nbformat 4: it has no list of cells")
        language = _language(metadata)
        cells = []
        for kind, parts in raw:
            if kind != "code":
                continue
            lines = self._lines(parts)
            if lines:
                cells.append(_cell(lines, language))
        return Notebook(language, cells)

    # The cells

    def _cell(self) -> tuple[Any, list[tuple[str, int]]]:
        """A cell's type and source strings, each with where it starts."""
        if self._next() != "{":
            self._value()
            return None, []
        kind: Any = None
        parts: list[tuple[str, int]] = []
        for key in self._members():
            if key == "source":
                parts = self._source()
            elif key == "cell_type":
                kind = self._value()
            else:
                self._value()
        return kind, parts

    def _source(self) -> list[tuple[str, int]]:
        if self._next() == '"':
            return [self._string()]
        if self._next() != "[":
            self._value()
            return []
        parts = []
        for _ in self._items():
            if self._next() == '"':
                parts.append(self._string())
            else:
                self._value()
        return parts

    def _lines(self, parts: list[tuple[str, int]]) -> list[tuple[str, int]]:
        """A source's lines, each with the line of the string it starts in."""
        lines: list[tuple[str, int]] = []
        # The line being built, as its pieces: added to one string at a time, a line of many
        # strings with no newline took time quadratic in them (12.3)
        current: list[str] = []
        start = 0
        for piece, offset in parts:
            line = bisect_left(self.newlines, offset) + 1
            chunks = piece.split("\n")
            for number, chunk in enumerate(chunks):
                last = number == len(chunks) - 1
                if last and not chunk:
                    break  # the string ends its line, and the next one starts another
                if not current:
                    start = line
                current.append(chunk)
                if not last:
                    lines.append(("".join(current).removesuffix("\r"), start))
                    current = []
        if current and "".join(current):
            lines.append(("".join(current), start))
        return lines

    # JSON

    def _next(self) -> str:
        """The next character that is not space, or "" at the end."""
        found = _SPACE.match(self.text, self.at)
        self.at = found.end() if found else self.at
        return self.text[self.at : self.at + 1]

    def _take(self, char: str) -> None:
        if self._next() != char:
            raise NotNotebook("is not JSON")
        self.at += 1

    def _value(self) -> Any:
        self._next()
        value, self.at = _DECODER.raw_decode(self.text, self.at)
        return value

    def _string(self) -> tuple[str, int]:
        self._next()
        start = self.at
        self._take('"')
        value, self.at = scanstring(self.text, self.at)
        return value, start

    def _members(self) -> Iterator[str]:
        """An object's keys; the caller reads each one's value."""
        self._take("{")
        if self._next() == "}":
            self.at += 1
            return
        while True:
            if self._next() != '"':
                raise NotNotebook("is not JSON")
            key, _ = self._string()
            self._take(":")
            yield key
            self._end("}")
            if self.text[self.at - 1] == "}":
                return

    def _items(self) -> Iterator[None]:
        """An array's items; the caller reads each one."""
        self._take("[")
        if self._next() == "]":
            self.at += 1
            return
        while True:
            yield
            self._end("]")
            if self.text[self.at - 1] == "]":
                return

    def _end(self, close: str) -> None:
        """Past the comma after a member or an item, or the bracket that ends them."""
        char = self._next()
        if char not in (",", close):
            raise NotNotebook("is not JSON")
        self.at += 1


def _language(metadata: Any) -> str:
    """The notebook's language, lower case."""
    found = None
    if isinstance(metadata, dict):
        candidates = (
            (metadata.get(_DATABRICKS), "language"),
            (metadata.get("language_info"), "name"),
            (metadata.get("kernelspec"), "language"),
        )
        for holder, key in candidates:
            if isinstance(holder, dict) and isinstance(holder.get(key), str) and holder[key]:
                found = holder[key]
                break
    return (found or "python").lower()


def _cell(lines: list[tuple[str, int]], language: str) -> Cell:
    """A code cell, its first line's magic, if any, giving its language."""
    first, line = lines[0]
    magic = _MAGIC.match(first.strip())
    rest = ""
    if magic is not None and magic.group(1).lower() in _CELLS:
        lines = lines[1:]
        language = magic.group(1).lower()
        rest = first.strip()[magic.end() :].strip()
    cell = Cell(language, line, [], first=rest)
    for text, at in lines:
        stripped = text.lstrip()
        if language == "python" and stripped.startswith(("%", "!")):
            # Not Python: a line magic, or a shell command
            other = _MAGIC.match(stripped)
            cell.magics.append(other.group(1).lower() if other else _SHELL)
            continue
        cell.lines.append((text, at))
    return cell


def _placed(lines: list[tuple[str, int]], first: int) -> str:
    """Lines as one text that starts on line ``first``, each on its own line in the file, or on the
    line after the one before it."""
    out: list[str] = []
    for text, line in lines:
        out.extend([""] * (line - first - len(out)))
        out.append(text)
    return "\n".join(out) + "\n"
