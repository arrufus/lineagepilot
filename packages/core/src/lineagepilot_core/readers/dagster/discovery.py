"""Where a workspace's Dagster definitions are (task 8.2).

The setting ``lineagePilot.dagster.paths`` names folders, relative to the workspace, as the DAG
scan's ``dagFolders`` does. Dagster has no folder name everyone uses, so by default it is the whole
workspace. In those folders the reader finds:

- ``defs.yaml`` files: a ``dg`` project's components, such as ``DbtProjectComponent`` (task 8.3);
- ``pyproject.toml`` files with ``[tool.dg]`` or ``[tool.dagster]``, which name code locations;
- ``workspace.yaml`` and ``dagster_cloud.yaml``, which name code locations too;
- Python files that import Dagster, checked as text before anything parses them (task 8.4).

Nothing outside the workspace is listed, links out of it are not followed, and the walk is bounded
by the shared folder rules and by a number of files.

A narrowed setting, such as a package folder ``src/shop``, leaves out the files that name its
code locations, which sit above it: the ``pyproject.toml`` with ``[tool.dg]`` and the
``workspace.yaml`` at the repository's root. So when the folders hold components or Python, the
``pyproject.toml``, ``workspace.yaml`` and ``dagster_cloud.yaml`` in each folder above them, up
to the workspace, are found too (LP-ms8).
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

import yaml

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.folders import (
    MAX_CHECKED,
    WORKSPACE,
    clean_paths,
    files_under,
    resolve_folders,
)
from lineagepilot_core.readers.common.safe_io import (
    Budget,
    is_regular_file,
    read_capped,
    resolve_inside,
    to_posix,
)

DEFAULT_PATHS = (WORKSPACE,)
COMPONENT_FILE = "defs.yaml"
PROJECT_FILE = "pyproject.toml"
WORKSPACE_FILES = ("workspace.yaml", "dagster_cloud.yaml")
# A file over this is not read, as with DAG files
FILE_SIZE_CAP = 2 * 1024 * 1024
# Files of any of the kinds above, in one workspace: enough for any real repository
MAX_FILES = 5_000
# The folders above a narrowed setting's that are looked in, but the workspace's own: a real
# setting is a few folders deep, and each folder above is watched too
MAX_ABOVE = 10
# A Python file is one of Dagster's when a line imports dagster, or a package such as dagster_dbt,
# by its whole name: dagsterlike is not one
_DAGSTER_MODULE = rb"dagster(?:_\w+)?\b"
_IMPORTS_DAGSTER = re.compile(
    rb"^[ \t]*(?:from[ \t]+"
    + _DAGSTER_MODULE
    + rb"|import[ \t][^\n#]*\b"
    + _DAGSTER_MODULE
    + rb")",
    re.M,
)
_NAMES_TOOL = re.compile(rb"^[ \t]*\[tool\.(?:dg|dagster)\b", re.M)


@dataclass
class Found:
    """What discovery found, each file relative to the workspace."""

    paths: list[str]  # the setting, cleaned: where it looked
    components: list[str] = field(default_factory=list)
    projects: list[str] = field(default_factory=list)
    workspaces: list[str] = field(default_factory=list)
    python: list[str] = field(default_factory=list)
    over_cap: list[str] = field(default_factory=list)  # too large to tell whether they are
    problems: list[str] = field(default_factory=list)

    def over_cap_unknowns(self) -> list[dict[str, Any]]:
        """Each file too large to check, as a limit unknown: it may define more of the project's
        assets (LP-26n)."""
        why = f"the file is over {FILE_SIZE_CAP // 2**20} MB, so it was not checked for Dagster"
        return [file_unknown(UnknownCategory.LIMIT, f"{why} definitions", f) for f in self.over_cap]

    def over_cap_problem(self) -> str:
        """How many files were too large to check, when no Dagster file was found for them to be
        unknowns in."""
        count = len(self.over_cap)
        return (
            f"{count} file{'s' if count > 1 else ''} over {FILE_SIZE_CAP // 2**20} MB were not "
            "checked for Dagster definitions"
        )

    @property
    def files(self) -> int:
        return len(self.components) + len(self.projects) + len(self.workspaces) + len(self.python)

    def to_json(self) -> dict[str, Any]:
        return {
            "components": self.components,
            "projects": self.projects,
            "workspaces": self.workspaces,
            "python": self.python,
        }


def discover(workspace: str, paths: Iterable[Any]) -> Found:
    """The Dagster files under ``paths`` in ``workspace``."""
    space = os.path.realpath(workspace)
    found = Found(paths=clean_paths(paths))
    seen: set[str] = set()
    # Each Python file and pyproject.toml is read to see whether it is Dagster's (LP-3h5)
    checking = Budget(MAX_CHECKED)
    folders = resolve_folders(space, found.paths)
    for folder in folders:
        for full in files_under(folder, space):
            if full in seen:
                continue
            seen.add(full)
            if found.files >= MAX_FILES:
                found.problems.append(
                    f"more than {MAX_FILES} Dagster files; the rest were not read"
                )
                return found
            kind = _kind_of(full, space, checking)
            if kind is not None:
                getattr(found, kind).append(to_posix(os.path.relpath(full, space)))
    if found.components or found.python:
        for full in _above(folders, space):
            if full in seen:
                continue
            seen.add(full)
            kind = _kind_of(full, space, checking)
            if kind in ("projects", "workspaces"):
                getattr(found, kind).append(to_posix(os.path.relpath(full, space)))
    if checking.left_out:
        found.problems.append(
            f"{checking.left_out} file{'s were' if checking.left_out > 1 else ' was'} not checked "
            f"for Dagster definitions: over {checking.megabytes} MB was read first"
        )
    return found


def _above(folders: list[str], space: str) -> list[str]:
    """The files that name code locations in the folders above these, nearest first (LP-ms8):
    the ``MAX_ABOVE`` nearest, and the workspace's own."""
    found: list[str] = []
    for folder in folders:
        here, above = folder, []
        while here != space:
            parent = os.path.dirname(here)
            if parent == here or not (parent == space or parent.startswith(space + os.sep)):
                break
            here = parent
            above.append(here)
        if len(above) > MAX_ABOVE:
            above = [*above[:MAX_ABOVE], space]
        found += [os.path.join(a, name) for a in above for name in (PROJECT_FILE, *WORKSPACE_FILES)]
    return [f for f in dict.fromkeys(found) if os.path.lexists(f)]


def _kind_of(full: str, space: str, checking: Budget) -> str | None:
    """Which list a file belongs in, ``over_cap`` when it is too large to check, or None. A file
    that is not a regular file inside the workspace, such as a link out of it, is none of them.
    One that must be read to tell is read from ``checking``: past it, none (it is counted)."""
    name = os.path.basename(full)
    wanted = name in (COMPONENT_FILE, PROJECT_FILE, *WORKSPACE_FILES) or name.endswith(".py")
    if not wanted:
        return None
    real = resolve_inside(full, space)
    if real is None or not is_regular_file(real):
        return None
    if name == COMPONENT_FILE:
        return "components"
    if name in WORKSPACE_FILES:
        return "workspaces"
    if os.path.getsize(real) > FILE_SIZE_CAP:
        return "over_cap"
    if not checking.allows():
        return None
    text = read_capped(real, FILE_SIZE_CAP, space)
    if text is None:  # replaced or grown since: not read
        return None
    checking.spend(len(text))
    if name == PROJECT_FILE:
        return "projects" if _NAMES_TOOL.search(text) else None
    return "python" if _IMPORTS_DAGSTER.search(text) else None


def file_unknown(
    category: UnknownCategory, reason: str, file: str, line: int = 1
) -> dict[str, Any]:
    """An unknown about a file the reader could not read, or not all of (LP-26n): a syntax error
    or a limit at the file, as the other readers' are. It is listed in every review, and
    ``lineage.yml`` answers it by its file."""
    return {"category": category.value, "reason": reason, "file": file, "line": max(line, 1)}


def yaml_unknown(error: yaml.YAMLError, file: str) -> dict[str, Any]:
    """A YAML file that cannot be read: a limit when it expands too far or nests too deep, as an
    alias bomb does, else a syntax error, at the line the error names."""
    mark = getattr(error, "problem_mark", None) or getattr(error, "context_mark", None)
    problem = getattr(error, "problem", None)  # a parser's own words, not what it was doing
    if not isinstance(problem, str) or not problem:
        problem = str(error).splitlines()[0] if str(error) else type(error).__name__
    limit = isinstance(error, (safe_yaml.YAMLTooLarge, safe_yaml.YAMLTooDeep))
    return file_unknown(
        UnknownCategory.LIMIT if limit else UnknownCategory.SYNTAX_ERROR,
        f"the YAML cannot be read: {problem[:200]}",
        file,
        mark.line + 1 if mark is not None else 1,
    )


def is_dagster_file(relative: str) -> bool:
    """Whether a file, by its name alone, could be one of these: the editor's file events give
    names, and a changed file is read again before its text is checked."""
    name = relative.rsplit("/", 1)[-1]
    return name in (COMPONENT_FILE, PROJECT_FILE, *WORKSPACE_FILES) or name.endswith(".py")
