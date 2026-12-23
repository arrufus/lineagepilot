"""Where a workspace's OpenLineage event files are, and which files the reader owns (task 11.6,
D-ah).

The setting ``lineagePilot.openlineage.paths`` names folders, relative to the workspace, as
``lineagePilot.dagster.paths`` does; by default the whole workspace. In them a file is a candidate
when it is a JSON or JSON Lines file whose name, or the name of a folder it is in, has
``openlineage`` in it, in any case: ``run.openlineage.jsonl``, ``openlineage_events.json``, or
``events.jsonl`` in ``openlineage_events/`` (LP-bbm1). A candidate is read only when its first
event has an OpenLineage ``schemaURL`` (``events``); only one whose name ends with
``.openlineage.json`` or ``.openlineage.jsonl`` is named as one, and says why when it is not.
Nothing outside the workspace is read: a candidate that links out of it is not followed, and the
summary says so. No hidden file or folder is read, and the walk is bounded by the shared folder
rules and by a number of files.
"""

from __future__ import annotations

import os
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import Any

from lineagepilot_core.readers.common.folders import (
    WORKSPACE,
    clean_paths,
    files_under,
    resolve_folders,
)
from lineagepilot_core.readers.common.safe_io import resolve_inside, to_posix

DEFAULT_PATHS = (WORKSPACE,)
# A file named as an OpenLineage file, and the word that makes a JSON file a candidate when its
# name or a folder's has it (D-ah)
NAMED = (".openlineage.json", ".openlineage.jsonl")
WORD = "openlineage"
EXTENSIONS = (".json", ".jsonl")
JSON_LINES = ".jsonl"
# Candidate files in one workspace: enough for any repository that commits its events
MAX_FILES = 2_000


@dataclass(frozen=True)
class Candidate:
    """A file that may hold OpenLineage events: its path relative to the workspace, and whether its
    name says it is one, rather than only its folder."""

    path: str
    named: bool


@dataclass
class Found:
    """What discovery found, in a stable order."""

    paths: list[str]  # the setting, cleaned: where it looked
    files: list[Candidate] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


def discover(workspace: str, paths: Iterable[Any]) -> Found:
    """The candidate files under ``paths`` in ``workspace``."""
    space = os.path.realpath(workspace)
    found = Found(paths=clean_paths(paths))
    seen: set[str] = set()
    for full, inside in _files(space, found.paths):
        relative = to_posix(os.path.relpath(full, space))
        if not is_openlineage_file(relative) or relative in seen:
            continue
        seen.add(relative)
        if not inside:  # a link out of the workspace is never read, and that is said
            found.problems.append(f"{relative}: not read: it leads out of the workspace")
            continue
        if len(found.files) >= MAX_FILES:
            found.problems.append(
                f"more than {MAX_FILES} OpenLineage files were found; the rest were not read"
            )
            break
        found.files.append(Candidate(relative, is_named(relative)))
    found.files.sort(key=lambda c: c.path)
    return found


def _files(space: str, paths: list[str]) -> Iterator[tuple[str, bool]]:
    """Each file in the folders, with whether it stays inside the workspace: a link out of it
    does not."""
    for folder in resolve_folders(space, paths):
        for full in files_under(folder, space):
            yield full, resolve_inside(full, space) is not None


def is_named(relative: str) -> bool:
    return PurePosixPath(relative).name.lower().endswith(NAMED)


def is_openlineage_file(relative: str) -> bool:
    """Whether a file, by its path alone, is a candidate: a JSON or JSON Lines file whose name, or
    a folder's it is in, has ``openlineage`` in it; never a hidden one."""
    parts = PurePosixPath(relative).parts
    if not parts or any(part.startswith(".") for part in parts):
        return False
    return parts[-1].lower().endswith(EXTENSIONS) and any(WORD in part.lower() for part in parts)


def is_json_lines(relative: str) -> bool:
    return relative.lower().endswith(JSON_LINES)
