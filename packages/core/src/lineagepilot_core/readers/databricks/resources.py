"""What reading any of a bundle's resources needs, for its jobs (task 10.5) and its pipelines
(task 10.6): its values filled in, the files it names, read within one read's bounds, and a SQL
notebook's cells.

A path in a bundle is relative to the file that wrote it (the CLI 1.28.0's
``mutator/normalize_paths.go``). One that starts with ``/``, or has a scheme, is in the Databricks
workspace or its storage, so it is not read.
"""

from __future__ import annotations

import hashlib
import os
import posixpath
import re
from typing import Any
from urllib.parse import urlsplit

from lineagepilot_core.readers.common.bundle_references import BundleReferences, Unfilled
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.safe_io import (
    MISSING,
    NOT_REGULAR,
    OUTSIDE,
    TOO_LARGE,
    Budget,
    read_small,
)
from lineagepilot_core.readers.databricks.bundle import FILE_SIZE_CAP, Bundle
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

    # Files

    def _relative(self, text: str, value: Value) -> str:
        """A path written in ``value``'s file, as the CLI reads it: relative to the file's folder,
        made relative to the workspace."""
        return posixpath.normpath(posixpath.join(posixpath.dirname(value.file), text))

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

    def _filled(self, record: dict[str, Any], value: Value, what: str) -> str | None:
        """A string value with its references filled in. None, with an unknown, when it is not a
        string, or when a reference in it is left: a path or a command needs every part. A
        command keeps its references, for the shell parser to name where they matter."""
        filled = self.references.fill(value.value)
        if not isinstance(filled.value, str):
            self._unknown(record, UnknownCategory.NOT_LITERAL, f"{what} is not text", value)
            return None
        if filled.variables:
            note = "filled in with the variable" + ("s " if len(filled.variables) > 1 else " ")
            record["notes"].append(note + ", ".join(filled.variables))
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


def has_sql(text: str) -> bool:
    """Whether a cell holds anything but comments: a Markdown cell, or one in another language,
    is all ``-- MAGIC`` lines."""
    return any(line.strip() and not line.strip().startswith("--") for line in text.splitlines())
