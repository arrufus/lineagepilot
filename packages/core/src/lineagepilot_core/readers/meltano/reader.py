"""Meltano, Phase 11's reader of the projects whose jobs load dbt's sources, behind the reader
contract (``readers.contract``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import MELTANO, PIPELINE_KINDS, MetadataGraph, ReaderSummary
from lineagepilot_core.readers.common.folders import WORKSPACE, clean_paths, in_folders
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.readers.common.summary import reader_summary_json
from lineagepilot_core.readers.meltano.discovery import (
    DEFAULT_PATHS,
    LOCK_EXTENSION,
    OWNED_EXTENSIONS,
    PLUGINS_FOLDER,
    is_meltano_file,
)
from lineagepilot_core.readers.meltano.link import (
    MELTANO_ORIGINS,
    NOT_READ,
    link_meltano,
    link_meltano_in_steps,
    mark_not_analysed,
    unlink_meltano,
)
from lineagepilot_core.steps import Steps


class MeltanoReader:
    tool = MELTANO
    option = "meltanoPaths"
    default_paths: tuple[str, ...] = DEFAULT_PATHS
    files = "the Meltano projects"
    kinds = PIPELINE_KINDS
    origins = MELTANO_ORIGINS

    def clean_paths(self, paths: Iterable[Any]) -> list[str]:
        return clean_paths(paths)

    def watch_globs(self, paths: Sequence[str]) -> list[str]:
        globs: list[str] = []
        for folder in self.clean_paths(paths):
            base = "**" if folder == WORKSPACE else f"{folder}/**"
            globs.extend(f"{base}/*{extension}" for extension in OWNED_EXTENSIONS)
            globs.append(f"{base}/{PLUGINS_FOLDER}/*/*{LOCK_EXTENSION}")
        return list(dict.fromkeys(globs))

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        return is_meltano_file(relative) and in_folders(relative, self.clean_paths(paths))

    def files_read(self, scan: Mapping[str, Any]) -> list[str]:
        return keys(scan.get("hashes"))

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
    ) -> dict[str, Any]:
        # Only a reader's child process reads, so the server never loads the reading, nor the
        # Hub's table, which would take memory it has little of (LP-1uhu)
        from lineagepilot_core.readers.meltano.scan import scan_meltano

        return scan_meltano(project_root, workspace, paths, manifest)

    def link(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
        return link_meltano(graph, scan)

    def link_in_steps(
        self, graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
    ) -> Steps[ReaderSummary]:
        return link_meltano_in_steps(graph, scan, reading)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_meltano(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        summary = graph.readers.get(MELTANO) if graph is not None else None
        return reader_summary_json(MELTANO, summary, NOT_READ)
