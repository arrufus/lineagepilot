"""Where a workspace's LookML is (task 9.2).

The setting ``lineagePilot.looker.paths`` names folders, relative to the workspace, as Dagster's
does. LookML has no folder name everyone uses, so by default it is the whole workspace. In those
folders the reader finds:

- ``*.lkml`` files: views, models, explores, refinements and data tests, all LookML;
- ``*.dashboard.lookml`` files: LookML dashboards, which are YAML (task 9.4);
- ``manifest.lkml``, a project's manifest, whose folder is the project's root.

A file's project is that of the nearest ``manifest.lkml`` above it in the workspace, which may be
above the setting's folders, or else the workspace's own. Nothing outside the workspace is listed,
links out of it are not followed, and the walk is bounded by the shared folder rules and by a
number of files. ``manifest_lock.lkml`` is Looker's own state, and is not read.
"""

from __future__ import annotations

import os
import posixpath
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.folders import (
    SKIP_SCAN_DIRS,
    WORKSPACE,
    clean_folder,
    resolve_folders,
)
from lineagepilot_core.readers.common.safe_io import (
    regular_file_inside,
    to_posix,
    walk_inside,
)

DEFAULT_PATHS = (WORKSPACE,)
LOOKML_SUFFIX = ".lkml"
DASHBOARD_SUFFIX = ".dashboard.lookml"
MANIFEST = "manifest.lkml"
MANIFEST_LOCK = "manifest_lock.lkml"
# A file over this is not read: the parser's own cap on text (``lookml.MAX_TEXT``)
FILE_SIZE_CAP = 2 * 1024 * 1024
# LookML files in one workspace: enough for any real project
MAX_FILES = 5_000
# Folders in the setting, as the extension's manifest bounds it too
MAX_PATHS = 50


@dataclass
class Found:
    """What discovery found, each file relative to the workspace."""

    paths: list[str]  # the setting, cleaned: where it looked
    lookml: list[str] = field(default_factory=list)
    dashboards: list[str] = field(default_factory=list)
    manifests: list[str] = field(default_factory=list)
    over_cap: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)
    # Each file's project: the folder of its manifest, "" for the workspace's own
    roots: dict[str, str] = field(default_factory=dict)

    @property
    def files(self) -> int:
        return len(self.lookml) + len(self.dashboards) + len(self.manifests) + len(self.over_cap)

    def to_json(self) -> dict[str, Any]:
        return {
            "lookml": self.lookml,
            "dashboards": self.dashboards,
            "manifests": self.manifests,
            "over_cap": self.over_cap,
        }


def clean_paths(paths: Iterable[Any]) -> list[str]:
    """The setting's folders that are safe to use, each once, in order, and no more than
    ``MAX_PATHS``: a workspace's own settings choose them, and each is walked."""
    return list(dict.fromkeys(f for f in (clean_folder(p) for p in paths) if f))[:MAX_PATHS]


def is_looker_file(relative: str) -> bool:
    """Whether a file, by its name alone, is one of these: the editor's file events give names."""
    name = relative.rsplit("/", 1)[-1]
    return name != MANIFEST_LOCK and (
        name.endswith(LOOKML_SUFFIX) or name.endswith(DASHBOARD_SUFFIX)
    )


def discover(workspace: str, paths: Iterable[Any]) -> Found:
    """The LookML files under ``paths`` in ``workspace``, and the manifest of each one's project."""
    space = os.path.realpath(workspace)
    found = Found(paths=clean_paths(paths))
    seen: set[str] = set()
    for folder in resolve_folders(space, found.paths):
        for full in _files_under(folder, space):
            if full in seen or not is_looker_file(to_posix(full)):
                continue
            seen.add(full)
            if found.files >= MAX_FILES:
                found.problems.append(f"more than {MAX_FILES} LookML files; the rest were not read")
                return _with_projects(found, space)
            real = regular_file_inside(full, space)
            if real is None:  # a link out of the workspace, or not a regular file
                continue
            relative = to_posix(os.path.relpath(full, space))
            if os.path.getsize(real) > FILE_SIZE_CAP:
                found.over_cap.append(relative)
            elif relative.rsplit("/", 1)[-1] == MANIFEST:
                found.manifests.append(relative)
            elif relative.endswith(DASHBOARD_SUFFIX):
                found.dashboards.append(relative)
            else:
                found.lookml.append(relative)
    return _with_projects(found, space)


def _files_under(folder: str, space: str) -> Iterable[str]:
    """Every file below ``folder`` (or ``folder`` itself, if it is a file), in a stable order,
    leaving out tools' own state, environments and hidden folders."""
    if not os.path.isdir(folder):
        yield folder
        return
    for dirpath, dirnames, filenames in walk_inside(folder, space):
        dirnames[:] = sorted(
            d for d in dirnames if d not in SKIP_SCAN_DIRS and not d.startswith(".")
        )
        for name in sorted(filenames):
            yield os.path.join(dirpath, name)


def _with_projects(found: Found, space: str) -> Found:
    """Each file's project root: the nearest folder above it, inside the workspace, that holds a
    ``manifest.lkml``. A manifest found that way outside the setting's folders is read too."""
    manifests: dict[str, bool] = {}

    def has_manifest(folder: str) -> bool:
        if folder not in manifests:
            path = os.path.join(space, *folder.split("/"), MANIFEST)
            manifests[folder] = regular_file_inside(path, space) is not None
        return manifests[folder]

    listed = set(found.manifests)
    for relative in found.lookml + found.dashboards + found.manifests + found.over_cap:
        folder = posixpath.dirname(relative)
        while folder and not has_manifest(folder):
            folder = posixpath.dirname(folder)
        found.roots[relative] = folder if has_manifest(folder) else ""
        manifest = posixpath.join(folder, MANIFEST) if folder else MANIFEST
        if has_manifest(folder) and manifest not in listed:
            listed.add(manifest)
            found.manifests.append(manifest)
            found.roots[manifest] = folder
    for files in (found.lookml, found.dashboards, found.manifests, found.over_cap):
        files.sort()
    return found
