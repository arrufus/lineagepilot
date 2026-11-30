"""Where a workspace's Lightdash charts and dashboards are (task 9.5).

``lightdash download`` writes each chart and dashboard as YAML, by default in ``lightdash/charts/``
and ``lightdash/dashboards/``. The reader finds them as ``lightdash upload`` does (Lightdash
3.240.3, ``classifyContentAsCodeFilePath``): a ``.yml`` file whose folder is named ``charts`` or
``dashboards`` is a chart or a dashboard, but a ``*.space.yml`` or a ``*.language.map.yml`` file is
not. A ``.yaml`` file is recognised there but never uploaded, so it is not read either. A SQL
chart is in ``charts/`` too, as ``<slug>.sql.yml``.

**Virtual views** are explores defined in SQL in Lightdash, which ``lightdash download`` writes to
``virtual-views/``. The reader lists their files, so that a chart on one is known to be on SQL, not
on a dbt model.

The setting ``lineagePilot.lightdash.paths`` names folders, relative to the workspace, as
Dagster's and Looker's do, and by default it is the whole workspace. Nothing outside the workspace
is listed, links out of it are not followed, and the walk is bounded by the shared folder rules and
by a number of files. A project's tables, dimensions and metrics are not in these files: they are
its dbt models' ``meta``, in the manifest (``readers.lightdash.tables``).
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.folders import (
    SKIP_SCAN_DIRS,
    WORKSPACE,
    clean_folder,
    resolve_folders,
)
from lineagepilot_core.readers.common.safe_io import regular_file_inside, to_posix, walk_inside

DEFAULT_PATHS = (WORKSPACE,)
CHARTS, DASHBOARDS, VIRTUAL_VIEWS = "charts", "dashboards", "virtual-views"
_SUFFIX = ".yml"
_NOT_CONTENT = (".space.yml", ".language.map.yml")
# A file over this is not read, as for the other readers' files
FILE_SIZE_CAP = 2 * 1024 * 1024
# Chart and dashboard files in one workspace
MAX_FILES = 10_000
# Folders in the setting, as the extension's manifest bounds it too
MAX_PATHS = 50


@dataclass
class Found:
    """What discovery found, each file relative to the workspace."""

    paths: list[str]  # the setting, cleaned: where it looked
    charts: list[str] = field(default_factory=list)
    dashboards: list[str] = field(default_factory=list)
    virtual_views: list[str] = field(default_factory=list)
    over_cap: list[str] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)

    @property
    def files(self) -> int:
        return (
            len(self.charts) + len(self.dashboards) + len(self.virtual_views) + len(self.over_cap)
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "charts": self.charts,
            "dashboards": self.dashboards,
            "virtual_views": self.virtual_views,
            "over_cap": self.over_cap,
        }


def clean_paths(paths: Iterable[Any]) -> list[str]:
    """The setting's folders that are safe to use, each once, in order, and no more than
    ``MAX_PATHS``."""
    return list(dict.fromkeys(f for f in (clean_folder(p) for p in paths) if f))[:MAX_PATHS]


def content_kind(relative: str) -> str | None:
    """``charts``, ``dashboards`` or ``virtual-views`` for a file of one, by its path alone, as
    ``lightdash upload`` tells them; None for any other file."""
    if not relative.endswith(_SUFFIX) or relative.endswith(_NOT_CONTENT):
        return None
    parts = relative.split("/")
    folder = parts[-2] if len(parts) > 1 else ""
    return folder if folder in (CHARTS, DASHBOARDS, VIRTUAL_VIEWS) else None


def is_lightdash_file(relative: str) -> bool:
    return content_kind(relative) is not None


def discover(workspace: str, paths: Iterable[Any]) -> Found:
    """The chart and dashboard files under ``paths`` in ``workspace``."""
    space = os.path.realpath(workspace)
    found = Found(paths=clean_paths(paths))
    seen: set[str] = set()
    for folder in resolve_folders(space, found.paths):
        for full in _files_under(folder, space):
            relative = to_posix(os.path.relpath(full, space))
            kind = content_kind(relative)
            if full in seen or kind is None:
                continue
            seen.add(full)
            if found.files >= MAX_FILES:
                found.problems.append(
                    f"more than {MAX_FILES} Lightdash chart and dashboard files; the rest were "
                    "not read"
                )
                return _sorted(found)
            real = regular_file_inside(full, space)
            if real is None:  # a link out of the workspace, or not a regular file
                continue
            if os.path.getsize(real) > FILE_SIZE_CAP:
                found.over_cap.append(relative)
            elif kind == CHARTS:
                found.charts.append(relative)
            elif kind == DASHBOARDS:
                found.dashboards.append(relative)
            else:
                found.virtual_views.append(relative)
    return _sorted(found)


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


def _sorted(found: Found) -> Found:
    for files in (found.charts, found.dashboards, found.virtual_views, found.over_cap):
        files.sort()
    return found
