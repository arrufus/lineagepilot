"""Lightdash, the second reader of consumers in BI (Phase 9), behind the reader contract
(``readers.contract``)."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import LIGHTDASH, MetadataGraph, NodeKind, ReaderSummary
from lineagepilot_core.readers.common.folders import WORKSPACE, in_folders
from lineagepilot_core.readers.lightdash.discovery import (
    CHARTS,
    DASHBOARDS,
    DEFAULT_PATHS,
    VIRTUAL_VIEWS,
    clean_paths,
    is_lightdash_file,
)
from lineagepilot_core.readers.lightdash.link import (
    LIGHTDASH_ORIGINS,
    link_lightdash,
    mark_not_analysed,
    reader_summary_json,
    unlink_lightdash,
)
from lineagepilot_core.readers.lightdash.scan import scan_lightdash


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

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
    ) -> dict[str, Any]:
        return scan_lightdash(project_root, workspace, paths, manifest)

    def link(self, graph: MetadataGraph, scan: dict[str, Any]) -> ReaderSummary:
        return link_lightdash(graph, scan)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_lightdash(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        return reader_summary_json(graph.readers.get(LIGHTDASH) if graph is not None else None)
