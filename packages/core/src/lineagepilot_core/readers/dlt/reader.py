"""dlt, Phase 11's reader of the pipelines that load dbt's sources, behind the reader contract
(``readers.contract``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path, PurePosixPath
from typing import Any

from lineagepilot_core.graph.model import DLT, PIPELINE_KINDS, MetadataGraph, ReaderSummary
from lineagepilot_core.readers.common.folders import WORKSPACE, clean_paths, in_folders
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.readers.common.summary import reader_summary_json
from lineagepilot_core.readers.dlt.config import FILE as CONFIG_FILE
from lineagepilot_core.readers.dlt.config import FOLDER as CONFIG_FOLDER
from lineagepilot_core.readers.dlt.discovery import DEFAULT_PATHS, is_config, is_dlt_file
from lineagepilot_core.readers.dlt.link import (
    DLT_ORIGINS,
    NOT_READ,
    link_dlt,
    link_dlt_in_steps,
    mark_not_analysed,
    unlink_dlt,
)
from lineagepilot_core.readers.dlt.scan import scan_dlt
from lineagepilot_core.steps import Steps

_CONFIG = f"{CONFIG_FOLDER}/{CONFIG_FILE}"


def _holds(project: str, folder: str) -> bool:
    """Whether a configuration in ``project``'s ``.dlt`` is one that a script in ``folder``
    reads: ``project`` is the folder itself, one above it, or one in it (D-ad)."""
    if folder == WORKSPACE or "*" in folder:
        return True
    return (
        project in (WORKSPACE, folder)
        or folder.startswith(f"{project}/")
        or project.startswith(f"{folder}/")
    )


class DltReader:
    tool = DLT
    option = "dltPaths"
    default_paths: tuple[str, ...] = DEFAULT_PATHS
    files = "the dlt pipelines"
    kinds = PIPELINE_KINDS
    origins = DLT_ORIGINS

    def clean_paths(self, paths: Iterable[Any]) -> list[str]:
        return clean_paths(paths)

    def watch_globs(self, paths: Sequence[str]) -> list[str]:
        globs: list[str] = []
        for folder in self.clean_paths(paths):
            base = "**" if folder == WORKSPACE else f"{folder}/**"
            globs.append(f"{base}/*.py")
        # A configuration is read in a script's folder or above it, up to the workspace (D-ad)
        globs.append(f"**/{_CONFIG}")
        return list(dict.fromkeys(globs))

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        if not is_dlt_file(relative):
            return False
        folders = self.clean_paths(paths)
        if not is_config(relative):
            return in_folders(relative, folders)
        project = str(PurePosixPath(relative).parent.parent)
        return any(_holds(project, folder) for folder in folders)

    def files_read(self, scan: Mapping[str, Any]) -> list[str]:
        return keys(scan.get("hashes"))

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
    ) -> dict[str, Any]:
        return scan_dlt(project_root, workspace, paths, manifest)

    def link(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
        return link_dlt(graph, scan)

    def link_in_steps(
        self, graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
    ) -> Steps[ReaderSummary]:
        return link_dlt_in_steps(graph, scan, reading)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_dlt(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        summary = graph.readers.get(DLT) if graph is not None else None
        return reader_summary_json(DLT, summary, NOT_READ)
