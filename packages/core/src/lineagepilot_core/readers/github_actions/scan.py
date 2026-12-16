"""One read of a workspace's GitHub Actions workflows, as JSON for the linker (task 10.8)."""

from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import GITHUB_ACTIONS
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import to_posix
from lineagepilot_core.readers.common.workspace import (
    annotated_tasks,
    project_and_workspace,
    scrubbed,
)
from lineagepilot_core.readers.github_actions.discovery import DEFAULT_PATHS, discover
from lineagepilot_core.readers.github_actions.documents import Documents
from lineagepilot_core.readers.github_actions.workflows import WorkflowsRead, read_workflows


def scan_github_actions(
    project_root: str | Path,
    workspace: str | Path | None = None,
    paths: Iterable[Any] = DEFAULT_PATHS,
    manifest: str | Path | None = None,
) -> dict[str, Any]:
    """The workflows for this project's workspace, with their jobs and what their steps run: read
    them with ``link_github_actions``. Nothing in them is ever run."""
    root, space = project_and_workspace(project_root, workspace)
    found = discover(space, paths)
    documents = Documents(space)
    read = WorkflowsRead()
    problems = list(found.problems)
    if found.workflows:
        index = ProjectIndex(
            space, manifests={root: str(manifest)} if manifest else None, focus=root
        )
        read = read_workflows(space, found.workflows, index, documents)
        problems += index.problems + read.problems
    result = {
        "tool": GITHUB_ACTIONS,
        "project": to_posix(os.path.relpath(root, space)),
        "paths": found.paths,
        "files": {"workflows": list(found.workflows)},
        "hashes": documents.hashes,
        "workflows": read.workflows,
        "unknowns": read.unknowns,
        "annotations": annotated_tasks(GITHUB_ACTIONS, root, space),
        "problems": problems,
    }
    return scrubbed(result, to_posix(space))
