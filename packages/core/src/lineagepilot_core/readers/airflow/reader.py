"""Airflow, the first reader (task 7.3): the DAG scanner behind the reader contract."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import (
    AIRFLOW,
    PIPELINE_KINDS,
    AirflowSummary,
    MetadataGraph,
)
from lineagepilot_core.readers.airflow.dag_static import (
    DEFAULT_DAG_FOLDERS,
    in_dag_folder,
)
from lineagepilot_core.readers.airflow.link import (
    AIRFLOW_ORIGINS,
    link_airflow,
    link_airflow_in_steps,
    mark_not_analysed,
    unlink_airflow,
)
from lineagepilot_core.readers.airflow.scan import scan_airflow
from lineagepilot_core.readers.airflow.view import reader_summary_json
from lineagepilot_core.readers.common.folders import WORKSPACE, clean_paths
from lineagepilot_core.readers.common.scan_file import keys
from lineagepilot_core.steps import Steps


class AirflowReader:
    tool = AIRFLOW
    option = "dagFolders"
    default_paths: tuple[str, ...] = tuple(DEFAULT_DAG_FOLDERS)
    files = "the DAG files"
    kinds = PIPELINE_KINDS
    origins = AIRFLOW_ORIGINS

    def clean_paths(self, paths: Iterable[Any]) -> list[str]:
        return clean_paths(paths)

    def watch_globs(self, paths: Sequence[str]) -> list[str]:
        # The whole workspace is **, as for the other readers: ./**/*.py may match nothing
        return [
            ("**" if folder == WORKSPACE else f"{folder}/**") + "/*.py"
            for folder in self.clean_paths(paths)
        ]

    def owns(self, relative: str, paths: Sequence[str]) -> bool:
        return relative.endswith(".py") and in_dag_folder(relative, self.clean_paths(paths))

    def files_read(self, scan: Mapping[str, Any]) -> list[str]:
        return keys(scan.get("files"))

    def read(
        self,
        project_root: str | Path,
        workspace: str | Path,
        paths: Sequence[str],
        manifest: str | Path | None,
    ) -> dict[str, Any]:
        return scan_airflow(project_root, workspace, paths, manifest)

    def link(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> AirflowSummary:
        return link_airflow(graph, scan)

    def link_in_steps(
        self, graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
    ) -> Steps[AirflowSummary]:
        return link_airflow_in_steps(graph, scan, reading)

    def unlink(self, graph: MetadataGraph) -> None:
        unlink_airflow(graph)

    def mark_not_analysed(self, graph: MetadataGraph, reason: str) -> None:
        mark_not_analysed(graph, reason)

    def summary_json(self, graph: MetadataGraph | None) -> dict[str, Any]:
        return reader_summary_json(graph.airflow if graph is not None else None)
