"""Looker, the first reader of consumers in BI (Phase 9), behind the reader contract
(``readers.contract``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import LOOKER, MetadataGraph, NodeKind, ReaderSummary
from lineagepilot_core.readers.common.folders import WORKSPACE, clean_paths, in_folders
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.readers.common.summary import reader_summary_json
from lineagepilot_core.readers.looker.discovery import (
    DASHBOARD_SUFFIX,
    DEFAULT_PATHS,
    LOOKML_SUFFIX,
    is_looker_file,
)
from lineagepilot_core.readers.looker.link import (
    LOOKER_ORIGINS,
    NOT_READ,
    link_looker,
    link_looker_in_steps,
    mark_not_analysed,
    unlink_looker,
)
from lineagepilot_core.readers.looker.scan import DIALECT_SETTING, scan_looker
from lineagepilot_core.steps import Steps

# The files the editor watches in each folder of the setting
_WATCHED = (f"*{LOOKML_SUFFIX}", f"*{DASHBOARD_SUFFIX}")


class LookerReader:
    tool = LOOKER
    option = "lookerPaths"
    default_paths: tuple[str, ...] = DEFAULT_PATHS
    files = "the LookML files"
    kinds = frozenset({NodeKind.CONSUMER})
    origins = LOOKER_ORIGINS
    # lineagePilot.looker.sqlDialect (task 9.3)
    settings = (DIALECT_SETTING,)

    def clean_paths(self, paths: Iterable[Any]) -> list[str]:
        return clean_paths(paths)

    def watch_globs(self, paths: Sequence[str]) -> list[str]:
        globs: list[str] = []
        for folder in self.clean_paths(paths):
            base = "**" if folder == WORKSPACE else f"{folder}/**"
            globs.extend(f"{base}/{name}" for name in _WATCHED)
        return globs

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        return is_looker_file(relative) and in_folders(relative, self.clean_paths(paths))

    def files_read(self, scan: Mapping[str, Any]) -> list[str]:
        return keys(scan.get("hashes"))

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
        settings: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        dialect = (settings or {}).get(DIALECT_SETTING)
        return scan_looker(project_root, workspace, paths, manifest, dialect)

    def link(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
        return link_looker(graph, scan)

    def link_in_steps(
        self, graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
    ) -> Steps[ReaderSummary]:
        return link_looker_in_steps(graph, scan, reading)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_looker(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        summary = graph.readers.get(LOOKER) if graph is not None else None
        return reader_summary_json(LOOKER, summary, NOT_READ)
