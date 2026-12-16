"""One read of a workspace's Databricks bundles (task 10.4).

``read_bundles`` finds the bundles (``discovery``) and loads each as the Databricks CLI would
(``bundle``), within one read's bounds: the bytes of every file, and the work of matching includes.
It then names each bundle for its resources' IDs (D-t): by ``bundle.name``, or by its folder,
relative to the workspace, when the name is not written as it is, is missing, or is another
bundle's too. ``scan_databricks`` gives the read as JSON, with each bundle's jobs (``jobs``, task
10.5), its Spark Declarative Pipelines (``pipelines``, tasks 10.6 and 10.7) and the annotation
file's Databricks tasks.
"""

from __future__ import annotations

import os
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import DATABRICKS
from lineagepilot_core.readers.common.globs import Work
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import Budget, to_posix
from lineagepilot_core.readers.common.workspace import (
    annotated_tasks,
    project_and_workspace,
    scrubbed,
)
from lineagepilot_core.readers.databricks.bundle import MAX_TOTAL, Bundle, load_bundle
from lineagepilot_core.readers.databricks.discovery import DEFAULT_PATHS, discover
from lineagepilot_core.readers.databricks.jobs import JobsRead, read_jobs
from lineagepilot_core.readers.databricks.pipelines import PipelinesRead, read_pipelines


@dataclass
class Read:
    """The bundles under the reader's paths, and what stopped any of them being read."""

    paths: list[str]
    files: list[str]
    bundles: list[Bundle] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


def read_bundles(space: str, paths: Iterable[Any] = DEFAULT_PATHS) -> Read:
    """The bundles under ``paths`` in the workspace ``space``, a real path, each loaded."""
    found = discover(space, paths)
    budget = Budget(MAX_TOTAL)
    work = Work()
    read = Read(paths=found.paths, files=found.files, problems=list(found.problems))
    for folder, roots in found.bundles.items():
        bundle = load_bundle(space, folder, roots, budget, work.spend)
        read.bundles.append(bundle)
        read.problems += bundle.problems
    if budget.left_out:
        read.problems.append(
            f"{budget.left_out} bundle file{'s were' if budget.left_out > 1 else ' was'} not "
            f"read: over {budget.megabytes} MB was read first"
        )
    name_bundles(read.bundles)
    return read


def name_bundles(bundles: list[Bundle]) -> None:
    """What starts each bundle's resources' IDs (D-t): its name when that is its own, and else its
    folder, with why."""
    named = Counter(b.name for b in bundles if b.name)
    for bundle in bundles:
        if bundle.name and named[bundle.name] == 1:
            bundle.id_name, bundle.named_by_folder = bundle.name, None
            continue
        bundle.id_name = bundle.folder
        if bundle.name:
            why = f"another bundle in the workspace is named {bundle.name} too"
        elif bundle.config is not None and bundle.config.get("bundle", "name") is not None:
            why = "its name is not written as it is"
        else:
            why = "it has no name"
        bundle.named_by_folder = why


def scan_databricks(
    project_root: str | Path,
    workspace: str | Path | None = None,
    paths: Iterable[Any] = DEFAULT_PATHS,
    manifest: str | Path | None = None,
) -> dict[str, Any]:
    """The bundles for this project's workspace, with their jobs and pipelines, as JSON: read them
    with ``link_databricks``. Nothing in them is ever run."""
    root, space = project_and_workspace(project_root, workspace)
    read = read_bundles(space, paths)
    hashes: dict[str, str] = {}
    unknowns: list[dict[str, Any]] = []
    for bundle in read.bundles:
        hashes.update(bundle.hashes)
        unknowns += bundle.unknowns
    jobs = JobsRead()
    pipelines = PipelinesRead()
    problems = list(read.problems)
    if any(bundle.config is not None for bundle in read.bundles):
        index = ProjectIndex(
            space, manifests={root: str(manifest)} if manifest else None, focus=root
        )
        jobs = read_jobs(space, read.bundles, index)
        hashes.update(jobs.hashes)
        pipelines = read_pipelines(space, read.bundles, index)
        hashes.update(pipelines.hashes)
        problems += index.problems + jobs.problems + pipelines.problems
    result = {
        "tool": DATABRICKS,
        "project": to_posix(os.path.relpath(root, space)),
        "paths": read.paths,
        "files": {"bundles": read.files},
        "hashes": hashes,
        "bundles": [bundle.to_json() for bundle in read.bundles],
        "unknowns": unknowns,
        "jobs": jobs.jobs,
        "pipelines": pipelines.pipelines,
        "annotations": annotated_tasks(DATABRICKS, root, space),
        "problems": problems,
    }
    return scrubbed(result, to_posix(space))
