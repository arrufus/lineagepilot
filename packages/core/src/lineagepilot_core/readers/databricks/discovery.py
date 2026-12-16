"""Where a workspace's Databricks bundles are (task 10.4).

The setting ``lineagePilot.databricks.paths`` names folders, relative to the workspace, as
``lineagePilot.dagster.paths`` does; by default the whole workspace. A bundle is a folder with a
root file in it: ``databricks.yml``, ``databricks.yaml``, ``bundle.yml`` or ``bundle.yaml``, the
names the Databricks CLI 1.28.0 looks for (``bundle/config/filename.go``). The files a bundle
includes are found from its root file when it is read, not here.

Nothing outside the workspace is listed, links out of it are not followed, and the walk is bounded
by the shared folder rules and by a number of bundles. ``.databricks``, where the CLI keeps a
bundle's deployment state, is never read.
"""

from __future__ import annotations

import os
import posixpath
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.folders import (
    WORKSPACE,
    clean_paths,
    files_under,
    resolve_folders,
)
from lineagepilot_core.readers.common.safe_io import is_regular_file, resolve_inside, to_posix

DEFAULT_PATHS = (WORKSPACE,)
# The names of a bundle's root file, in the order the CLI tries them
ROOT_FILES = ("databricks.yml", "databricks.yaml", "bundle.yml", "bundle.yaml")
# Bundles in one workspace: far more than any real repository holds
MAX_BUNDLES = 1_000


@dataclass
class Found:
    """What discovery found: each bundle's folder, relative to the workspace, with the root files
    in it, in the CLI's order. A folder with more than one is a bundle the CLI refuses to load."""

    paths: list[str]  # the setting, cleaned: where it looked
    bundles: dict[str, list[str]] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)

    @property
    def files(self) -> list[str]:
        return [file for files in self.bundles.values() for file in files]


def discover(workspace: str, paths: Iterable[Any]) -> Found:
    """The bundles under ``paths`` in ``workspace``."""
    space = os.path.realpath(workspace)
    found = Found(paths=clean_paths(paths))
    seen: set[str] = set()
    for folder in resolve_folders(space, found.paths):
        for full in files_under(folder, space):
            if full in seen or not is_root_file(full):
                continue
            seen.add(full)
            real = resolve_inside(full, space)
            if real is None or not is_regular_file(real):
                continue
            relative = to_posix(os.path.relpath(full, space))
            where = posixpath.dirname(relative) or WORKSPACE
            if where not in found.bundles and len(found.bundles) >= MAX_BUNDLES:
                found.problems.append(f"more than {MAX_BUNDLES} bundles; the rest were not read")
                return _ordered(found)
            found.bundles.setdefault(where, []).append(relative)
    return _ordered(found)


def _ordered(found: Found) -> Found:
    rank = {name: n for n, name in enumerate(ROOT_FILES)}
    found.bundles = {
        where: sorted(files, key=lambda f: rank[posixpath.basename(f)])
        for where, files in sorted(found.bundles.items())
    }
    return found


def is_root_file(path: str) -> bool:
    """Whether a file, by its name, is a bundle's root file."""
    return os.path.basename(path) in ROOT_FILES
