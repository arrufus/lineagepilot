"""What reading any of a bundle's resources needs, for its jobs (task 10.5) and its pipelines
(task 10.6): its values filled in, the files it names, read within one read's bounds, and a SQL
notebook's cells.

A path in a bundle is relative to the file that wrote it (the CLI 1.28.0's
``mutator/normalize_paths.go``). One that starts with ``/``, or has a scheme, is in the Databricks
workspace or its storage, so it is not read, unless it is where the bundle's own files are copied
to when it is deployed, such as ``${workspace.file_path}/dbt`` (``deployed``).
"""

from __future__ import annotations

import hashlib
import os
import posixpath
import re
from typing import Any
from urllib.parse import urlsplit

from lineagepilot_core.readers.common.bundle_references import (
    BundleReferences,
    Filled,
    Unfilled,
)
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.safe_io import (
    MISSING,
    NOT_REGULAR,
    OUTSIDE,
    TOO_LARGE,
    Budget,
    read_small,
    to_posix,
)
from lineagepilot_core.readers.databricks.bundle import FILE_SIZE_CAP, Bundle
from lineagepilot_core.readers.databricks.deployed import Deployed, DeployedFiles
from lineagepilot_core.readers.databricks.values import Value

# sqlglot's dialect for Databricks SQL
DIALECT = "databricks"
# A notebook in Databricks' source format, in SQL: its cells, and a cell in another language. One in
# Python has the same marks after Python's own comment sign
NOTEBOOK_HEADER = "-- Databricks notebook source"
PYTHON_NOTEBOOK_HEADER = "# Databricks notebook source"
_CELL = re.compile(r"^-- COMMAND -{10}[ \t\r]*$", re.M)
_MAGIC = re.compile(r"^-- MAGIC %(\w+)", re.M)
# The magics of a SQL notebook's cells that hold no code: Markdown, and SQL itself
_NOT_CODE_MAGICS = frozenset({"md", "sql"})
_PYTHON_MAGIC = re.compile(r"^# MAGIC %(\w+)", re.M)
_PYTHON_CELL = re.compile(r"^# COMMAND -{10}[ \t\r]*$", re.M)
# A cell's first line that gives its language, and the code after it, both after ``# MAGIC``
_FIRST_MAGIC = re.compile(r"\A# MAGIC ?%(\w+)[ \t]?(.*)\Z")
_MAGIC_PREFIX = re.compile(r"\A# MAGIC ?")
# A cell's title, which Databricks writes before its first line
_TITLE = re.compile(r"\A# DBTITLE \d+,")
# And of a Python one: what it installs is a library's
_NOT_OTHER_MAGICS = frozenset({"md", "python", "pip"})


class ResourceReader:
    """What reads one bundle's resources of a kind. ``hashes`` is given each file it reads, and
    ``files`` is what its messages call them."""

    files = "files"

    def __init__(self, space: str, bundle: Bundle, budget: Budget, hashes: dict[str, str]) -> None:
        self.space = space
        self.bundle = bundle
        self.budget = budget
        self.hashes = hashes
        self.references: BundleReferences = bundle.references()
        self.deployed = DeployedFiles(space, bundle, self.references)

    # Files

    def _relative(self, text: str, value: Value) -> str:
        """A path written in ``value``'s file, as the CLI reads it: relative to the file's folder,
        made relative to the workspace."""
        return posixpath.normpath(posixpath.join(posixpath.dirname(value.file), text))

    def _path(
        self, record: dict[str, Any], value: Value, what: str, notebook: bool = False
    ) -> str | None:
        """A path in ``value``, as ``_filled`` gives it; but one of the bundle's own files, named
        where it is copied to, is given relative to ``value``'s file, as it is here."""
        filled = self.references.fill(value.value)
        found = self.deployed.find(filled, notebook)
        if found is None:
            return self._filled(record, value, what, filled)
        if found.path is None:
            category, reason = self._not_found(found)
            self._unknown(record, category, f"{what} {filled.value[:120]}: {reason}", value)
            return None
        self._note_variables(record, filled)
        return self._beside(found.path, value)

    def _not_found(self, found: Deployed) -> tuple[UnknownCategory, str]:
        """Why a path where the bundle's files are copied to is not known to name one of them."""
        if isinstance(found.why, Unfilled):
            return found.why.category, f"{found.why.reference} {self._why(found.why)}"
        return UnknownCategory.NOT_LITERAL, found.why or ""

    def _own_file(self, value: Value, notebook: bool = False) -> str | None:
        """A path in ``value``, when it names one of the bundle's own files where it is copied to,
        relative to ``value``'s file; None when it does not."""
        found = self.deployed.find(self.references.fill(value.value), notebook)
        return self._beside(found.path, value) if found is not None and found.path else None

    def _beside(self, path: str, value: Value) -> str:
        """A path on this machine, relative to the folder of ``value``'s file."""
        folder = os.path.join(self.space, *posixpath.dirname(value.file).split("/"))
        return to_posix(os.path.relpath(path, folder))

    def _read(self, record: dict[str, Any], relative: str, at: Value) -> str | None:
        """A file a resource names, as text; None, with an unknown, when it cannot be read."""
        if not self.budget.allows():
            why_not = (
                f"{relative} was not read: the {self.files} read before it are over "
                f"{self.budget.megabytes} MB"
            )
            self._unknown(record, UnknownCategory.LIMIT, why_not, at)
            return None
        data, failed = read_small(
            os.path.join(self.space, *relative.split("/")), FILE_SIZE_CAP, self.space
        )
        if data is None:
            reasons = {
                MISSING: f"{relative} is not in the workspace",
                OUTSIDE: f"{relative} is outside the workspace, and is not read",
                NOT_REGULAR: f"{relative} is not a regular file",
                TOO_LARGE: f"{relative} is over {FILE_SIZE_CAP // 2**20} MB, and was not read",
            }
            category = UnknownCategory.LIMIT if failed == TOO_LARGE else UnknownCategory.NOT_LITERAL
            reason = reasons.get(failed or "", f"{relative} cannot be read")
            self._unknown(record, category, reason, at)
            return None
        self.budget.spend(len(data))
        self.hashes[relative] = hashlib.sha256(data).hexdigest()
        try:
            return data.decode("utf-8").removeprefix("﻿")
        except UnicodeDecodeError:
            self._unknown(record, UnknownCategory.SQL, f"{relative} is not UTF-8 text", at)
            return None

    # Values

    def _filled(
        self, record: dict[str, Any], value: Value, what: str, filled: Filled | None = None
    ) -> str | None:
        """A string value with its references filled in. None, with an unknown, when it is not a
        string, or when a reference in it is left: a path or a command needs every part. A
        command keeps its references, for the shell parser to name where they matter."""
        filled = filled or self.references.fill(value.value)
        if not isinstance(filled.value, str):
            self._unknown(record, UnknownCategory.NOT_LITERAL, f"{what} is not text", value)
            return None
        self._note_variables(record, filled)
        if filled.unfilled and what != "the command":
            first = filled.unfilled[0]
            self._unknown(
                record,
                first.category,
                f"{what} {filled.value[:120]}: {first.reference} {self._why(first)}",
                value,
            )
            return None
        return filled.value

    def _note_variables(self, record: dict[str, Any], filled: Filled) -> None:
        if filled.variables:
            note = "filled in with the variable" + ("s " if len(filled.variables) > 1 else " ")
            record["notes"].append(note + ", ".join(filled.variables))

    def _why(self, unfilled: Unfilled) -> str:
        """Why a reference was left, naming the targets when only they would fill it (D-o)."""
        found = re.fullmatch(r"\$\{var\.([^.}\[]+)\}", unfilled.reference)
        targets = self.bundle.only_in_targets.get(f"var.{found.group(1)}") if found else None
        if targets and self.bundle.no_target:
            return (
                f"is given only by the targets {', '.join(targets)}, and the Databricks CLI "
                f"picks none of them: {self.bundle.no_target}"
            )
        return unfilled.reason

    def _literal(self, value: Value | None) -> str | None:
        """A value as text, its references filled in; None unless it is all known."""
        if value is None:
            return None
        filled = self.references.fill(value.value)
        if filled.unfilled or isinstance(filled.value, bool | dict | list) or filled.value is None:
            return None
        return str(filled.value)

    def _unknown(
        self, record: dict[str, Any], category: UnknownCategory, reason: str, at: Value
    ) -> None:
        record["unknowns"].append(
            {"category": category.value, "reason": reason, "file": at.file, "line": at.line}
        )


def is_remote(text: str) -> bool:
    """Whether a path is in the Databricks workspace or its storage, not in the bundle's files. One
    that is not a URL, as ``http://[`` is not, is a file's, as it is for the CLI."""
    try:
        return text.startswith("/") or bool(urlsplit(text).scheme)
    except ValueError:
        return False


def notebook_cells(text: str) -> list[tuple[str, int]]:
    """A SQL notebook's cells, each with the line it starts on, from 1."""
    cells = []
    start = 0
    line = 1
    for mark in _CELL.finditer(text):
        cells.append((text[start : mark.start()], line))
        line += text.count("\n", start, mark.end())
        start = mark.end()
    cells.append((text[start:], line))
    return cells


def other_languages(cells: list[tuple[str, int]]) -> list[str]:
    """The magics of a SQL notebook's cells that hold code in another language: ``python``."""
    return sorted({m for cell, _ in cells for m in _MAGIC.findall(cell)} - _NOT_CODE_MAGICS)


def not_python(text: str) -> list[str]:
    """The magics of a Python notebook's cells that hold other code: ``sql``, or ``run``, which runs
    another notebook. None for a file that is no notebook."""
    if not text.startswith(PYTHON_NOTEBOOK_HEADER):
        return []
    return sorted(set(_PYTHON_MAGIC.findall(text)) - _NOT_OTHER_MAGICS)


def magic_cells(text: str) -> list[tuple[str, str, int]]:
    """A Python notebook's cells in another language (LP-e9bc): each cell whose first line is
    ``# MAGIC %sql`` or another magic, with that magic, its code without the ``# MAGIC`` marks
    (what follows the magic on its line included), and the line the magic is on, from 1. None
    for a file that is no notebook."""
    if not text.startswith(PYTHON_NOTEBOOK_HEADER):
        return []
    cells = []
    # The first cell starts on the header's line, after it
    start, line = len(PYTHON_NOTEBOOK_HEADER), 1
    marks = [*_PYTHON_CELL.finditer(text), None]
    for mark in marks:
        end = mark.start() if mark is not None else len(text)
        lines = text[start:end].split("\n")
        at = next(
            (n for n, w in enumerate(lines) if w.strip() and not _TITLE.match(w)),
            None,
        )
        if at is not None:
            found = _FIRST_MAGIC.match(lines[at].rstrip("\r"))
            if found is not None:
                body = [found[2]] + [_MAGIC_PREFIX.sub("", w.rstrip("\r")) for w in lines[at + 1 :]]
                code = "\n".join(body).rstrip("\n") + "\n"
                cells.append((found[1].lower(), code, line + at))
        if mark is not None:
            line += text.count("\n", start, mark.end())
            start = mark.end()
    return cells


def has_sql(text: str) -> bool:
    """Whether a cell holds anything but comments: a Markdown cell, or one in another language,
    is all ``-- MAGIC`` lines."""
    return any(line.strip() and not line.strip().startswith("--") for line in text.splitlines())
