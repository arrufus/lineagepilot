"""Dagster, the second reader (Phase 8), behind the reader contract (``readers.contract``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import DAGSTER, PIPELINE_KINDS, MetadataGraph, ReaderSummary
from lineagepilot_core.readers.common.folders import WORKSPACE, clean_paths, in_folders
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.readers.common.summary import reader_summary_json
from lineagepilot_core.readers.dagster.discovery import (
    COMPONENT_FILE,
    DEFAULT_PATHS,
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
        for folder in self.clean_paths(paths):
            base = "**" if folder == WORKSPACE else f"{folder}/**"
            globs.extend(f"{base}/{name}" for name in _WATCHED)
        return globs

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        return is_dagster_file(relative) and in_folders(relative, self.clean_paths(paths))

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
