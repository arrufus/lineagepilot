"""One read of a workspace's Lightdash charts and dashboards, as JSON (task 9.5).

It runs in the reader's child process, with its time and memory limits (``readers.contract``).
Nothing in the files is run: they are parsed as YAML by ``safe_yaml``.

1. **Discovery** (``discovery``): the chart, dashboard and virtual-view files in the setting's
   folders.
2. **Content** (``content``): what each chart and dashboard names, at its line.

The project's tables, dimensions and metrics are its dbt models' ``meta``, which the linker reads
from the graph (``tables``). Paths in the result are relative to the workspace; the linker makes
them relative to the project.
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import LIGHTDASH
from lineagepilot_core.parsers.data_flow_annotations import DataFlowAnnotationLoader
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.safe_io import to_posix
from lineagepilot_core.readers.common.workspace import load_annotations, project_and_workspace
from lineagepilot_core.readers.lightdash.content import Content
from lineagepilot_core.readers.lightdash.discovery import DEFAULT_PATHS, FILE_SIZE_CAP, discover


def scan_lightdash(
    project_root: str | Path,
    workspace: str | Path | None = None,
    paths: Iterable[Any] = DEFAULT_PATHS,
    manifest: str | Path | None = None,
) -> dict[str, Any]:
    """The workspace's Lightdash charts and dashboards, for this dbt project, as JSON: read it
    with ``link_lightdash``. ``manifest`` is not read here: the linker reads the graph's."""
    root, space = project_and_workspace(project_root, workspace)
    found = discover(space, paths)
    unknowns: dict[tuple[Any, ...], dict[str, Any]] = {}

    def unknown(
        category: UnknownCategory, reason: str, file: str, line: int, subject: str | None
    ) -> None:
        record: dict[str, Any] = {
            "category": category.value,
            "reason": reason,
            "file": file,
            "line": line,
            "subject": subject,
        }
        if subject is None:
            record["whole_file"] = True  # a file not read may hold any chart
        unknowns.setdefault((category.value, subject, file, line, reason), record)

    for relative in found.over_cap:
        unknown(
            UnknownCategory.LIMIT,
            f"the file is over {FILE_SIZE_CAP // 2**20} MB, and was not read",
            relative,
            1,
            None,
        )
    content = Content(space, unknown)
    read = content.read(found.charts, found.dashboards, found.virtual_views)
    return {
        "tool": LIGHTDASH,
        "project": to_posix(os.path.relpath(root, space)),
        "paths": found.paths,
        "files": found.to_json(),
        "hashes": content.hashes,
        **read,
        "unknowns": sorted(
            unknowns.values(),
            key=lambda u: (u["file"], u["line"], u["category"], u["subject"] or "", u["reason"]),
        ),
        "annotations": _annotations(root, space),
        "problems": found.problems + content.problems,
    }


def _annotations(root: str, space: str) -> dict[str, Any]:
    """What the annotation file acknowledges, by file and line, and the consumers it declares with
    a Lightdash ID, which are this reader's to link."""
    loader = DataFlowAnnotationLoader()
    file = load_annotations(loader, root, space)
    consumers = [c.to_json() for c in loader.get_consumers().values() if c.tool == LIGHTDASH]
    return {"file": file, "acknowledged": loader.acknowledged, "consumers": consumers}
