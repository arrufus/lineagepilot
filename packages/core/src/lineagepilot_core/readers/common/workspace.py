"""The workspace a reader reads in, and the project's annotation file (tasks 5.1, 5.2 and 7.4).

The workspace is what a tool's files, and the modules they import, must be inside; the project is
what links are wanted for. In a repository with ``dags/`` beside ``dbt/`` they differ.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from lineagepilot_core.parsers.data_flow_annotations import (
    ANNOTATION_FILES,
    DataFlowAnnotationLoader,
    choose_file,
)
from lineagepilot_core.readers.common.safe_io import (
    is_inside,
    regular_file_inside,
    resolve_inside,
    to_posix,
)
from lineagepilot_core.readers.tools import tool_label


def default_workspace(project_root: str | Path) -> Path:
    """The repository a project is in: DAG files are usually beside it, not in it. It is only
    looked for, not asked of git, so nothing runs for this."""
    root = Path(os.path.realpath(project_root))
    for folder in (root, *root.parents):
        if (folder / ".git").exists():
            return folder
    return root


def project_and_workspace(
    project_root: str | Path, workspace: str | Path | None = None
) -> tuple[str, str]:
    """Both as real paths. A workspace that does not hold the project is replaced by the project."""
    root = os.path.realpath(project_root)
    space = os.path.realpath(workspace) if workspace else str(default_workspace(root))
    return root, space if is_inside(root, space) else root


def load_annotations(loader: DataFlowAnnotationLoader, root: str, space: str) -> str | None:
    """Read the project's annotation file into ``loader``, and return its path in the workspace.

    ``lineage.yml`` is read if it exists, even if it cannot be used, and ``airflow.yml`` only
    without it (D-14): falling back would make which file counts depend on whether it parses.
    """
    paths = {name: os.path.join(root, name) for name in ANNOTATION_FILES}
    name, ignored = choose_file(name for name, path in paths.items() if os.path.lexists(path))
    loader.problems.extend(ignored)
    if name is None:
        return None
    # A link to a file outside the workspace is not read: what it holds would reach the review
    real = regular_file_inside(paths[name], space)
    if real is None:
        loader.problems.append(f"{name} is not a regular file in the workspace")
        return None
    loader.load_annotations(real)
    return to_posix(os.path.relpath(paths[name], space))


def _other_tools(loader: DataFlowAnnotationLoader) -> list[str]:
    """Tasks declared for a tool with no reader yet are kept out of the graph, and said so. A
    tool whose reader reads pipelines, such as Dagster (task 8.8), links its own. One whose reader
    reads none, such as Looker, would drop them silently, so that is said too (LP-gi7)."""
    from lineagepilot_core.readers.registry import PIPELINE_READERS, READERS  # imports this

    counts: dict[str, int] = {}
    for annotation in loader.get_all_annotations().values():
        if annotation.tool not in PIPELINE_READERS:
            counts[annotation.tool] = counts.get(annotation.tool, 0) + 1
    found = []
    for tool, n in sorted(counts.items()):
        tasks = f"{n} task{'s' if n > 1 else ''} with tool {tool}"
        if tool in READERS:
            found.append(
                f"{tasks}: {tool_label(tool)} runs no pipelines; declare what it reads under "
                "consumers; ignored"
            )
        else:
            found.append(f"{tasks}: no reader for {tool} yet; ignored")
    return found


def annotation_problems(loader: DataFlowAnnotationLoader, root: str, space: str) -> list[str]:
    """What is wrong with the annotation file read into ``loader``: what it could not read, the
    folders of its ``paths`` outside the workspace, and the tasks of tools whose reader does not
    link them. The DAG scan and ``declared.annotate`` both say them, the same."""
    _, outside = resolve_path_map(loader.path_map, root, space)
    return loader.problems + outside + _other_tools(loader)


def resolve_path_map(
    entries: dict[str, str], root: str, space: str
) -> tuple[dict[str, str], list[str]]:
    """Each target is relative to the project, and must stay in the workspace. It is checked as a
    string first: on Windows a target of ``//host/share`` is a UNC path."""
    found: dict[str, str] = {}
    problems: list[str] = []
    for prefix, target in sorted(entries.items()):
        path = resolve_inside(os.path.join(root, target), space)
        if path is not None:
            found[prefix] = path
        else:
            problems.append(f"path_map: {prefix!r} leaves the workspace; ignored")
    return found, problems


def annotated_tasks(tool: str, root: str, space: str) -> dict[str, Any]:
    """The annotation file's tasks of ``tool``, and what it acknowledges, as a reader's scan has
    them. The file is read with the dbt project's, as the DAG scan reads it; its problems are the
    DAG scan's to report."""
    loader = DataFlowAnnotationLoader()
    file = load_annotations(loader, root, space)
    return {
        "file": file,
        "tasks": [a.to_json() for a in loader.for_tool(tool)],
        "acknowledged": loader.acknowledged,
    }


def scrubbed(value: Any, space: str) -> Any:
    """A scan without where the workspace is on this machine, which is no part of it. A task's dbt
    project is found through its path here, so the notes about it name the path in the
    workspace."""
    if isinstance(value, str):
        return value.replace(f"{space}/", "").replace(space, ".") if space in value else value
    if isinstance(value, list):
        return [scrubbed(v, space) for v in value]
    if isinstance(value, dict):
        return {k: scrubbed(v, space) for k, v in value.items()}
    return value
