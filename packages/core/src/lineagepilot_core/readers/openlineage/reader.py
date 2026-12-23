"""OpenLineage, Phase 11's reader of event files, behind the reader contract
(``readers.contract``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path, PurePosixPath
from typing import Any

from lineagepilot_core.graph.model import (
    OPENLINEAGE,
    PIPELINE_KINDS,
    MetadataGraph,
    ReaderSummary,
)
from lineagepilot_core.readers.common.folders import WORKSPACE, clean_paths, in_folders
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.readers.common.summary import reader_summary_json
from lineagepilot_core.readers.openlineage.discovery import (
    DEFAULT_PATHS,
    EXTENSIONS,
    WORD,
    is_openlineage_file,
)
from lineagepilot_core.readers.openlineage.link import (
    NOT_READ,
    OPENLINEAGE_ORIGINS,
    link_openlineage,
    link_openlineage_in_steps,
    mark_not_analysed,
    unlink_openlineage,
)
from lineagepilot_core.steps import Steps


class OpenLineageReader:
    tool = OPENLINEAGE
    option = "openlineagePaths"
    default_paths: tuple[str, ...] = DEFAULT_PATHS
    files = "the OpenLineage files"
    kinds = PIPELINE_KINDS
    origins = OPENLINEAGE_ORIGINS

    def clean_paths(self, paths: Iterable[Any]) -> list[str]:
        return clean_paths(paths)

    def watch_globs(self, paths: Sequence[str]) -> list[str]:
        globs: list[str] = []
        for folder in self.clean_paths(paths):
            base = "**" if folder == WORKSPACE else f"{folder}/**"
            globs.extend(f"{base}/*{WORD}*{extension}" for extension in EXTENSIONS)
            globs.extend(f"{base}/*{WORD}*/**/*{extension}" for extension in EXTENSIONS)
            # A folder set whose own path has the word: every JSON file in it
            if any(WORD in part.lower() for part in PurePosixPath(folder).parts):
                globs.extend(f"{base}/*{extension}" for extension in EXTENSIONS)
        return list(dict.fromkeys(globs))

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        return is_openlineage_file(relative) and in_folders(relative, self.clean_paths(paths))

    def files_read(self, scan: Mapping[str, Any]) -> list[str]:
        return keys(scan.get("hashes"))

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
    ) -> dict[str, Any]:
        # Only a reader's child process reads, so the server never loads the reading (LP-1uhu)
        from lineagepilot_core.readers.openlineage.scan import scan_openlineage

        return scan_openlineage(project_root, workspace, paths, manifest)

    def link(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
        return link_openlineage(graph, scan)

    def link_in_steps(
        self, graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
    ) -> Steps[ReaderSummary]:
        return link_openlineage_in_steps(graph, scan, reading)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_openlineage(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        summary = graph.readers.get(OPENLINEAGE) if graph is not None else None
        return reader_summary_json(OPENLINEAGE, summary, NOT_READ)
