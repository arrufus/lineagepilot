"""Dagster, the second reader (Phase 8), behind the reader contract (``readers.contract``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path, PurePosixPath
from typing import Any

from lineagepilot_core.graph.model import DAGSTER, PIPELINE_KINDS, MetadataGraph, ReaderSummary
from lineagepilot_core.readers.common.folders import WORKSPACE, clean_paths, in_folders
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.readers.common.summary import reader_summary_json
from lineagepilot_core.readers.dagster.discovery import (
    COMPONENT_FILE,
    DEFAULT_PATHS,
    MAX_ABOVE,
    PROJECT_FILE,
    WORKSPACE_FILES,
    is_dagster_file,
)
from lineagepilot_core.readers.dagster.link import (
    DAGSTER_ORIGINS,
    NOT_READ,
    link_dagster,
    link_dagster_in_steps,
    mark_not_analysed,
    unlink_dagster,
)
from lineagepilot_core.readers.dagster.scan import scan_dagster
from lineagepilot_core.steps import Steps

# The files the editor watches in each folder of the setting
_WATCHED = ("*.py", COMPONENT_FILE, PROJECT_FILE, *WORKSPACE_FILES)
# The files that name code locations, read above a narrowed folder too (LP-ms8)
_NAMING = (PROJECT_FILE, *WORKSPACE_FILES)


def _above(folder: str) -> list[str]:
    """The folders above a setting's folder, up to the workspace's own, ``.``; any folder, ``**``,
    for a pattern, whose folders can be anywhere."""
    if folder == WORKSPACE:
        return []
    if "*" in folder:
        return ["**"]
    parents = [str(p) for p in PurePosixPath(folder).parents]
    return parents if len(parents) <= MAX_ABOVE + 1 else [*parents[:MAX_ABOVE], WORKSPACE]


class DagsterReader:
    tool = DAGSTER
    option = "dagsterPaths"
    default_paths: tuple[str, ...] = DEFAULT_PATHS
    files = "the Dagster definitions"
    kinds = PIPELINE_KINDS
    origins = DAGSTER_ORIGINS

    def clean_paths(self, paths: Iterable[Any]) -> list[str]:
        return clean_paths(paths)

    def watch_globs(self, paths: Sequence[str]) -> list[str]:
        globs: list[str] = []
        folders = self.clean_paths(paths)
        for folder in folders:
            base = "**" if folder == WORKSPACE else f"{folder}/**"
            globs.extend(f"{base}/{name}" for name in _WATCHED)
        # The files above a narrowed folder that name its code locations (LP-ms8)
        for folder in folders:
            for above in _above(folder):
                globs.extend(name if above == WORKSPACE else f"{above}/{name}" for name in _NAMING)
        return list(dict.fromkeys(globs))

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        if not is_dagster_file(relative):
            return False
        folders = self.clean_paths(paths)
        if in_folders(relative, folders):
            return True
        parent = str(PurePosixPath(relative).parent)
        return PurePosixPath(relative).name in _NAMING and any(
            parent in above or above == ["**"] for above in map(_above, folders)
        )

    def files_read(self, scan: Mapping[str, Any]) -> list[str]:
        return keys(scan.get("hashes"))

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
    ) -> dict[str, Any]:
        return scan_dagster(project_root, workspace, paths, manifest)

    def link(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
        return link_dagster(graph, scan)

    def link_in_steps(
        self, graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
    ) -> Steps[ReaderSummary]:
        return link_dagster_in_steps(graph, scan, reading)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_dagster(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        summary = graph.readers.get(DAGSTER) if graph is not None else None
        return reader_summary_json(DAGSTER, summary, NOT_READ)
