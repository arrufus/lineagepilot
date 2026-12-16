"""Databricks Asset Bundles, Phase 10's first reader, behind the reader contract
(``readers.contract``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import DATABRICKS, PIPELINE_KINDS, MetadataGraph, ReaderSummary
from lineagepilot_core.readers.common.folders import WORKSPACE, clean_paths, in_folders
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.readers.common.summary import reader_summary_json
from lineagepilot_core.readers.databricks.bundle import INCLUDE_EXTENSIONS
from lineagepilot_core.readers.databricks.discovery import DEFAULT_PATHS
from lineagepilot_core.readers.databricks.link import (
    DATABRICKS_ORIGINS,
    NOT_READ,
    link_databricks,
    link_databricks_in_steps,
    mark_not_analysed,
    unlink_databricks,
)
from lineagepilot_core.readers.databricks.scan import scan_databricks
from lineagepilot_core.steps import Steps

# What a bundle reads: its root file and the files it includes, which may be YAML or JSON, the SQL
# files and SQL notebooks of its tasks and pipelines, and its pipelines' Python
OWNED_EXTENSIONS = (*INCLUDE_EXTENSIONS, ".sql", ".py")


class DatabricksReader:
    tool = DATABRICKS
    option = "databricksPaths"
    default_paths: tuple[str, ...] = DEFAULT_PATHS
    files = "the Databricks bundles"
    kinds = PIPELINE_KINDS
    origins = DATABRICKS_ORIGINS

    def clean_paths(self, paths: Iterable[Any]) -> list[str]:
        return clean_paths(paths)

    def watch_globs(self, paths: Sequence[str]) -> list[str]:
        globs: list[str] = []
        for folder in self.clean_paths(paths):
            base = "**" if folder == WORKSPACE else f"{folder}/**"
            globs.extend(f"{base}/*{extension}" for extension in OWNED_EXTENSIONS)
        return globs

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        return relative.endswith(OWNED_EXTENSIONS) and in_folders(relative, self.clean_paths(paths))

    def files_read(self, scan: Mapping[str, Any]) -> list[str]:
        return keys(scan.get("hashes"))

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
    ) -> dict[str, Any]:
        return scan_databricks(project_root, workspace, paths, manifest)

    def link(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
        return link_databricks(graph, scan)

    def link_in_steps(
        self, graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
    ) -> Steps[ReaderSummary]:
        return link_databricks_in_steps(graph, scan, reading)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_databricks(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        summary = graph.readers.get(DATABRICKS) if graph is not None else None
        return reader_summary_json(DATABRICKS, summary, NOT_READ)
