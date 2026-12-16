"""Lightdash, the second reader of consumers in BI (Phase 9), behind the reader contract
(``readers.contract``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import LIGHTDASH, MetadataGraph, NodeKind, ReaderSummary
from lineagepilot_core.readers.common.folders import WORKSPACE, clean_paths, in_folders
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.readers.common.summary import reader_summary_json
from lineagepilot_core.readers.lightdash.discovery import (
    CHARTS,
    DASHBOARDS,
    DEFAULT_PATHS,
    VIRTUAL_VIEWS,
    is_lightdash_file,
)
from lineagepilot_core.readers.lightdash.link import (
    LIGHTDASH_ORIGINS,
    NOT_READ,
    link_lightdash,
    link_lightdash_in_steps,
    mark_not_analysed,
    unlink_lightdash,
)
from lineagepilot_core.readers.lightdash.scan import scan_lightdash
from lineagepilot_core.steps import Steps


class LightdashReader:
    tool = LIGHTDASH
    option = "lightdashPaths"
    default_paths: tuple[str, ...] = DEFAULT_PATHS
    files = "the Lightdash files"
    kinds = frozenset({NodeKind.CONSUMER})
    origins = LIGHTDASH_ORIGINS

    def clean_paths(self, paths: Iterable[Any]) -> list[str]:
        return clean_paths(paths)

    def watch_globs(self, paths: Sequence[str]) -> list[str]:
        globs: list[str] = []
        for folder in self.clean_paths(paths):
            base = "**" if folder == WORKSPACE else f"{folder}/**"
            globs.extend(f"{base}/{kind}/*.yml" for kind in (CHARTS, DASHBOARDS, VIRTUAL_VIEWS))
        return globs

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        return is_lightdash_file(relative) and in_folders(relative, self.clean_paths(paths))

    def files_read(self, scan: Mapping[str, Any]) -> list[str]:
        return keys(scan.get("hashes"))

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
    ) -> dict[str, Any]:
        return scan_lightdash(project_root, workspace, paths, manifest)

    def link(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
        return link_lightdash(graph, scan)

    def link_in_steps(
        self, graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
    ) -> Steps[ReaderSummary]:
        return link_lightdash_in_steps(graph, scan, reading)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_lightdash(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        summary = graph.readers.get(LIGHTDASH) if graph is not None else None
        return reader_summary_json(LIGHTDASH, summary, NOT_READ)
