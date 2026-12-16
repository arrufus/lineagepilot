"""Power BI, the third reader of consumers in BI (Phase 9), behind the reader contract
(``readers.contract``): semantic models (task 9.6) and reports (task 9.7)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import POWERBI, MetadataGraph, NodeKind, ReaderSummary
from lineagepilot_core.readers.common.folders import WORKSPACE, clean_paths, in_folders
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.readers.common.summary import reader_summary_json
from lineagepilot_core.readers.powerbi.discovery import (
    DEFAULT_PATHS,
    is_powerbi_file,
)
from lineagepilot_core.readers.powerbi.link import (
    NOT_READ,
    POWERBI_ORIGINS,
    link_powerbi,
    link_powerbi_in_steps,
    mark_not_analysed,
    unlink_powerbi,
)
from lineagepilot_core.readers.powerbi.scan import scan_powerbi
from lineagepilot_core.steps import Steps


class PowerBIReader:
    tool = POWERBI
    option = "powerbiPaths"
    default_paths: tuple[str, ...] = DEFAULT_PATHS
    files = "the Power BI files"
    kinds = frozenset({NodeKind.CONSUMER})
    origins = POWERBI_ORIGINS

    def clean_paths(self, paths: Iterable[Any]) -> list[str]:
        return clean_paths(paths)

    def watch_globs(self, paths: Sequence[str]) -> list[str]:
        globs: list[str] = []
        for folder in self.clean_paths(paths):
            base = "**" if folder == WORKSPACE else f"{folder}/**"
            globs.extend(
                (
                    f"{base}/*.tmdl",
                    f"{base}/model.bim",
                    f"{base}/*.pbir",
                    f"{base}/*.Report/**/*.json",
                    f"{base}/*.pbix",
                )
            )
        return globs

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        return is_powerbi_file(relative) and in_folders(relative, self.clean_paths(paths))

    def files_read(self, scan: Mapping[str, Any]) -> list[str]:
        return keys(scan.get("hashes"))

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
    ) -> dict[str, Any]:
        return scan_powerbi(project_root, workspace, paths, manifest)

    def link(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
        return link_powerbi(graph, scan)

    def link_in_steps(
        self, graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
    ) -> Steps[ReaderSummary]:
        return link_powerbi_in_steps(graph, scan, reading)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_powerbi(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        summary = graph.readers.get(POWERBI) if graph is not None else None
        return reader_summary_json(POWERBI, summary, NOT_READ)
