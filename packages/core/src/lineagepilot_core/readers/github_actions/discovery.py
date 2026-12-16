"""Where a workspace's GitHub Actions workflows are (task 10.8).

GitHub reads workflows from ``.github/workflows/`` at a repository's root, and only the files in
that folder itself, named ``*.yml`` or ``*.yaml``. The setting ``lineagePilot.githubActions.paths``
names the folders, relative to the workspace, that hold a ``.github/workflows``; by default the
workspace itself. A path that ends in ``.github/workflows`` names the folder that holds it.

The shared folder rules leave out every hidden folder, so ``.github/workflows`` is looked for by
name in each of the setting's folders, never by walking into hidden ones. Nothing outside the
workspace is listed, and links out of it are not followed.
"""

from __future__ import annotations

import os
import posixpath
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common import folders
from lineagepilot_core.readers.common.folders import WORKSPACE, glob_match, resolve_folders
from lineagepilot_core.readers.common.safe_io import is_regular_file, resolve_inside, to_posix

DEFAULT_PATHS = (WORKSPACE,)
WORKFLOWS = ".github/workflows"
EXTENSIONS = (".yml", ".yaml")
# What GitHub looks for in the folder of a local action
ACTION_FILES = ("action.yml", "action.yaml")
# Workflow files in one workspace: far more than any real repository holds
MAX_WORKFLOWS = 1_000


@dataclass
class Found:
    """What discovery found: each workflow file, relative to the workspace, with the folder that
    holds its ``.github``, which is where its steps start."""

    paths: list[str]  # the setting, cleaned: where it looked
    workflows: dict[str, str] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)


def clean_paths(paths: Iterable[Any]) -> list[str]:
    """The setting's folders that are safe to use, each as the folder that holds ``.github``."""
    return list(dict.fromkeys(_holder(path) for path in folders.clean_paths(paths)))


def _holder(path: str) -> str:
    if path == WORKFLOWS:
        return WORKSPACE
    return path.removesuffix(f"/{WORKFLOWS}")


def discover(workspace: str, paths: Iterable[Any]) -> Found:
    """The workflow files under ``paths`` in ``workspace``, in the order of their paths."""
    space = os.path.realpath(workspace)
    found = Found(paths=clean_paths(paths))
    for folder in resolve_folders(space, found.paths):
        top = os.path.join(folder, *WORKFLOWS.split("/"))
        real = resolve_inside(top, space)
        if real is None or not os.path.isdir(real):
            continue
        try:
            names = sorted(os.listdir(real))
        except OSError:
            found.problems.append(f"{_relative(top, space)} could not be listed")
            continue
        for name in names:
            full = os.path.join(top, name)
            file = resolve_inside(full, space) if name.endswith(EXTENSIONS) else None
            if file is None or not is_regular_file(file):
                continue
            if len(found.workflows) >= MAX_WORKFLOWS:
                found.problems.append(
                    f"more than {MAX_WORKFLOWS} workflow files; the rest were not read"
                )
                return found
            found.workflows.setdefault(_relative(full, space), _relative(folder, space))
    return found


def _relative(path: str, space: str) -> str:
    return to_posix(os.path.relpath(path, space))


def id_names(workflows: Iterable[str]) -> dict[str, str]:
    """What names each workflow in its nodes' IDs (D-n): its file's name, such as ``dbt.yml``, as
    one folder holds every workflow of a repository. Where the setting names several folders and
    two hold a file of one name, each such file is named by its path, as two Databricks bundles of
    one name are by their folders (D-t)."""
    files = list(workflows)
    named = Counter(posixpath.basename(file) for file in files)
    return {file: name if named[name := posixpath.basename(file)] == 1 else file for file in files}


def is_own(relative: str, paths: Sequence[str]) -> bool:
    """Whether a file is one the reader reads: a workflow in one of the setting's folders, or the
    file of an action below one, which a workflow may use."""
    if posixpath.basename(relative) in ACTION_FILES:
        return folders.in_folders(relative, paths)
    if not relative.endswith(EXTENSIONS):
        return False
    parent = posixpath.dirname(relative)
    if parent == WORKFLOWS:
        holder = WORKSPACE
    elif parent.endswith(f"/{WORKFLOWS}"):
        holder = _holder(parent)
    else:
        return False
    return any(_names(path, holder) for path in paths)


def _names(path: str, holder: str) -> bool:
    if "*" not in path:
        return path == holder
    return holder != WORKSPACE and glob_match(holder, path.removeprefix("**/"))


def globs(paths: Sequence[str]) -> list[str]:
    """The files the editor watches: those ``is_own`` takes."""
    found = []
    for path in paths:
        base = "" if path == WORKSPACE else f"{path}/"
        found += [f"{base}{WORKFLOWS}/*{extension}" for extension in EXTENSIONS]
        found += [f"{base}**/{name}" for name in ACTION_FILES]
    return found
