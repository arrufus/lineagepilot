"""The YAML files of one read, each read once: workflows, and the actions and reusable workflows
they call (task 10.8).

A file is read inside the workspace, with the core schema of YAML 1.2 (``safe_yaml``,
``core=True``), as GitHub reads it, so ``on`` is a key and not ``True``; and within this module's
bounds. One that says neither ``dbt`` nor ``./``, and runs no script or container, runs no dbt,
calls nothing here and has nothing to count, so it is not parsed.
"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass

import yaml

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.safe_io import MISSING, TOO_LARGE, Budget, read_small
from lineagepilot_core.readers.common.yaml_values import Value, from_yaml

# A file over this is not read, as with a Databricks bundle's
FILE_SIZE_CAP = 2 * 1024 * 1024
# Values in one file, each use of an alias counted: a 2 MB file with no aliases has fewer
MAX_VALUES = 200_000
# What one read may take from every file: a repository's workflows are a few hundred KB
MAX_TOTAL = 16 * 1024 * 1024
# A script or a container that a step runs, which is not read: a job with one, in which nothing
# names dbt, is counted. Bounded, as a file can be one long line
NOT_READ = r"\.(?:sh|bash|py)\b|\b(?:docker|podman)\b[^\n;&|]{0,200}\s(?:exec|run|start|up)\b"
_MATTERS = re.compile(rb"dbt|\./|" + NOT_READ.encode(), re.I)
_DBT = re.compile(rb"(?<![a-z])dbt(?![a-z])", re.I)


@dataclass
class Document:
    """A file, as read. ``value`` is its mapping; None when it could not be read or parsed, with
    ``problem`` saying why, or when nothing in it can matter. ``names_dbt`` is whether its text
    does, for a file that is not followed."""

    value: Value | None = None
    names_dbt: bool = False
    missing: bool = False
    problem: tuple[UnknownCategory, str, int] | None = None


class Documents:
    """The files read so far, with their hashes, from the workspace ``space``, a real path."""

    def __init__(self, space: str) -> None:
        self.space = space
        self.budget = Budget(MAX_TOTAL)
        self.hashes: dict[str, str] = {}
        self._read: dict[str, Document] = {}
        self._code: dict[str, bytes | None] = {}

    def read(self, file: str) -> Document:
        """``file``, relative to the workspace, read the first time it is asked for."""
        if file not in self._read:
            self._read[file] = self._document(file)
        return self._read[file]

    def code(self, file: str) -> bytes | None:
        """A file a step runs, ``file`` relative to the workspace, as it is, read the first time it
        is asked for: None when it is not a regular file in the workspace, or is over the cap or
        the budget (LP-xc0w). Its hash is kept, so a change to it is a change to the scan."""
        if file not in self._code:
            self._code[file] = self._bytes(file)
        return self._code[file]

    def _bytes(self, file: str) -> bytes | None:
        if not self.budget.allows():
            return None
        data, _ = read_small(os.path.join(self.space, *file.split("/")), FILE_SIZE_CAP, self.space)
        if data is not None:
            self.budget.spend(len(data))
            self.hashes[file] = hashlib.sha256(data).hexdigest()
        return data

    def _document(self, file: str) -> Document:
        if not self.budget.allows():
            why = (
                f"the workflows and what they call are over {self.budget.megabytes} MB, and this "
                "file was not read"
            )
            return Document(problem=(UnknownCategory.LIMIT, why, 1))
        full = os.path.join(self.space, *file.split("/"))
        data, why_not = read_small(full, FILE_SIZE_CAP, self.space)
        if data is None:
            if why_not == TOO_LARGE:
                why = f"the file is over {FILE_SIZE_CAP // 2**20} MB, and was not read"
                return Document(problem=(UnknownCategory.LIMIT, why, 1))
            return Document(
                missing=why_not == MISSING,
                problem=(UnknownCategory.NOT_FOLLOWED, f"the file was not read: {why_not}", 1),
            )
        self.budget.spend(len(data))
        self.hashes[file] = hashlib.sha256(data).hexdigest()
        if not _MATTERS.search(data):
            return Document()
        names_dbt = _DBT.search(data) is not None
        try:
            node = safe_yaml.compose(data, MAX_VALUES, core=True)
            value = from_yaml(node, file) if node is not None else Value({}, file, 1)
        except (safe_yaml.YAMLTooLarge, safe_yaml.YAMLTooDeep) as error:
            return Document(names_dbt=names_dbt, problem=(UnknownCategory.LIMIT, str(error), 1))
        except yaml.YAMLError as error:
            mark = getattr(error, "problem_mark", None) or getattr(error, "context_mark", None)
            text = " ".join(str(getattr(error, "problem", None) or error).split())[:200]
            line = mark.line + 1 if mark is not None else 1
            why = f"the YAML cannot be parsed: {text}"
            return Document(names_dbt=names_dbt, problem=(UnknownCategory.SYNTAX_ERROR, why, line))
        if not isinstance(value.value, dict):
            if value.value is None:  # nothing in it but comments
                return Document(names_dbt=names_dbt)
            why = "the file is not a mapping"
            return Document(
                names_dbt=names_dbt, problem=(UnknownCategory.SYNTAX_ERROR, why, value.line)
            )
        return Document(value=value, names_dbt=names_dbt)
