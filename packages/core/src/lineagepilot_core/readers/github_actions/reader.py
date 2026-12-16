"""GitHub Actions, Phase 10's second reader, behind the reader contract (``readers.contract``)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import (
    GITHUB_ACTIONS,
    PIPELINE_KINDS,
    MetadataGraph,
    ReaderSummary,
)
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.readers.common.summary import reader_summary_json
from lineagepilot_core.readers.github_actions.discovery import (
    DEFAULT_PATHS,
    clean_paths,
    globs,
    is_own,
)
from lineagepilot_core.readers.github_actions.link import (
    GITHUB_ORIGINS,
    NOT_READ,
    link_github_actions,
    link_github_actions_in_steps,
    mark_not_analysed,
    unlink_github_actions,
)
from lineagepilot_core.readers.github_actions.scan import scan_github_actions
from lineagepilot_core.steps import Steps


class GitHubActionsReader:
    tool = GITHUB_ACTIONS
    option = "githubActionsPaths"
    default_paths: tuple[str, ...] = DEFAULT_PATHS
    files = "the GitHub Actions workflows"
    kinds = PIPELINE_KINDS
    origins = GITHUB_ORIGINS

    def clean_paths(self, paths: Iterable[Any]) -> list[str]:
        return clean_paths(paths)

    def watch_globs(self, paths: Sequence[str]) -> list[str]:
        return globs(self.clean_paths(paths))

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        return is_own(relative, self.clean_paths(paths))

    def files_read(self, scan: Mapping[str, Any]) -> list[str]:
        return keys(scan.get("hashes"))

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
    ) -> dict[str, Any]:
        return scan_github_actions(project_root, workspace, paths, manifest)

    def link(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
        return link_github_actions(graph, scan)

    def link_in_steps(
        self, graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
    ) -> Steps[ReaderSummary]:
        return link_github_actions_in_steps(graph, scan, reading)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_github_actions(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        summary = graph.readers.get(GITHUB_ACTIONS) if graph is not None else None
        return reader_summary_json(GITHUB_ACTIONS, summary, NOT_READ)
