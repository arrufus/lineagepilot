"""Where a workspace's Meltano projects are, and which files the reader reads (task 11.5).

The setting ``lineagePilot.meltano.paths`` names folders, relative to the workspace, as
``lineagePilot.dagster.paths`` does; by default the whole workspace. In them each ``meltano.yml`` is
a project, as Meltano finds it by that name alone. Nothing outside the workspace is listed, links
out of it are not followed, and the walk is bounded by the shared folder rules and by a number of
projects.

What a project reads is ``meltano.yml``, the YAML files its ``include_paths`` name, the lock files
in its ``plugins/`` folder, and a catalog file that an extractor's ``catalog`` extra names. So the
reader owns the YAML and JSON files in its folders, as the Databricks reader does a bundle's, and
the lock files below a ``plugins`` folder. Never ``.env``, and never anything in ``.meltano/``,
Meltano's own state: no hidden file or folder is read or owned.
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
from lineagepilot_core.readers.common.safe_io import is_regular_file, resolve_inside, to_posix

DEFAULT_PATHS = (WORKSPACE,)
PROJECT_FILE = "meltano.yml"
# The files a project may read: its own, the files its include_paths name, and a catalog
OWNED_EXTENSIONS = (".yml", ".yaml", ".json")
LOCK_EXTENSION = ".lock"
PLUGINS_FOLDER = "plugins"
# Projects in one workspace: enough for any real repository
MAX_PROJECTS = 200


@dataclass
class Found:
    """What discovery found: each project's folder, relative to the workspace (``.`` for the
    workspace itself), in a stable order."""

    paths: list[str]  # the setting, cleaned: where it looked
    projects: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


def discover(workspace: str, paths: Iterable[Any]) -> Found:
    """The folders under ``paths`` in ``workspace`` that hold a ``meltano.yml``."""
    space = os.path.realpath(workspace)
    found = Found(paths=clean_paths(paths))
    seen: set[str] = set()
    for full in _project_files(space, found.paths):
        real = resolve_inside(full, space)
        if real is None or real in seen or not is_regular_file(real):
            continue
        seen.add(real)
        if len(found.projects) >= MAX_PROJECTS:
            found.problems.append(
                f"more than {MAX_PROJECTS} Meltano projects were found; the rest were not read"
            )
            break
        folder = to_posix(os.path.relpath(os.path.dirname(full), space))
        found.projects.append(folder or WORKSPACE)
    found.projects = sorted(dict.fromkeys(found.projects))
    return found


def _project_files(space: str, paths: list[str]) -> Iterator[str]:
    for folder in resolve_folders(space, paths):
        for full in files_under(folder, space):
            if os.path.basename(full) == PROJECT_FILE:
                yield full


def is_meltano_file(relative: str) -> bool:
    """Whether a file, by its path alone, could be one the reader reads: a YAML or JSON file, or a
    lock file in a ``plugins`` folder; never a hidden one, such as ``.env`` or one in
    ``.meltano/``."""
    parts = PurePosixPath(relative).parts
    if not parts or any(part.startswith(".") for part in parts):
        return False
    if relative.endswith(OWNED_EXTENSIONS):
        return True
    return relative.endswith(LOCK_EXTENSION) and PLUGINS_FOLDER in parts[:-1]
