"""One read of a workspace's dlt pipelines, as JSON for the linker (task 11.4)."""

from __future__ import annotations

import ast
import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import DLT
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.evaluator import FILE_SIZE_CAP, ModuleLoader
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import Budget, read_capped, to_posix
from lineagepilot_core.readers.common.workspace import (
    annotated_tasks,
    project_and_workspace,
    scrubbed,
)
from lineagepilot_core.readers.dlt.config import Configs
from lineagepilot_core.readers.dlt.discovery import (
    DEFAULT_PATHS,
    discover,
    file_unknown,
    names_of,
)
from lineagepilot_core.readers.dlt.python import DltScanner, Pipeline, pipeline_id_name

# The configurations one scan reads: a few lines each
_CONFIGS_READ = 16 * 1024 * 1024
# Unknowns of the evaluator's own that are at the file: it could not be read, or not all of it
_AT_THE_FILE = frozenset(
    {
        UnknownCategory.SYNTAX_ERROR.value,
        UnknownCategory.LIMIT.value,
        UnknownCategory.PYTHON_DBT.value,
    }
)


class DltLoader(ModuleLoader):
    """The modules a scan's files import, each read once, with the configurations they find."""

    def __init__(self, space: str, index: ProjectIndex, configs: Configs) -> None:
        super().__init__(space, index, DltScanner)
        self.configs = configs


def scan_dlt(
    project_root: str | Path,
    workspace: str | Path | None = None,
    paths: Iterable[Any] = DEFAULT_PATHS,
    manifest: str | Path | None = None,
) -> dict[str, Any]:
    """The dlt pipelines of this project's workspace, with what each run loads, as JSON: read
    them with ``link_dlt``. Nothing in them is ever imported or run."""
    root, space = project_and_workspace(project_root, workspace)
    found = discover(space, paths)
    problems = list(found.problems)
    unknowns = found.over_cap_unknowns()
    hashes: dict[str, str] = {}
    pipelines: dict[str, dict[str, Any]] = {}
    read = 0
    if found.python:
        index = ProjectIndex(
            space, manifests={root: str(manifest)} if manifest else None, focus=root
        )
        configs = Configs(space, Budget(_CONFIGS_READ))
        loader = DltLoader(space, index, configs)
        for relative in found.python:
            scanner = _scanner(space, relative, index, loader, unknowns)
            if scanner is None:
                continue
            try:
                scanner.run()
            except Exception as exc:  # a bug here must cost one file, and say so
                problems.append(f"{relative}: the reader failed on this file: {type(exc).__name__}")
                continue
            read += 1
            _collect(scanner, pipelines, hashes, unknowns, loader)
        problems += index.problems + configs.problems
        if loader.budget.left_out:
            problems.append(
                f"{loader.budget.left_out} Python file"
                f"{'s were' if loader.budget.left_out > 1 else ' was'} not read: over "
                f"{loader.budget.megabytes} MB was read first"
            )
    result = {
        "tool": DLT,
        "project": to_posix(os.path.relpath(root, space)),
        "paths": found.paths,
        "files": {"python": found.python, "read": read},
        "hashes": hashes,
        "pipelines": sorted(pipelines.values(), key=lambda p: (p["file"], p["line"], p["key"])),
        "unknowns": unknowns,
        "annotations": annotated_tasks(DLT, root, space),
        "problems": problems,
    }
    return scrubbed(result, to_posix(space))


def _scanner(
    space: str,
    relative: str,
    index: ProjectIndex,
    loader: DltLoader,
    unknowns: list[dict[str, Any]],
) -> DltScanner | None:
    """The scanner for a file that is dlthub's, or None: D-v decides by the names it uses on the
    module. One that uses both libraries' names is an unknown, and one that cannot be parsed is
    one too, since what it imports cannot be told."""
    path = os.path.join(space, *relative.split("/"))
    data = read_capped(path, FILE_SIZE_CAP, space)
    if data is None:
        return None
    try:
        tree = ast.parse(data, filename=relative)
    except (SyntaxError, ValueError, RecursionError, MemoryError) as error:
        line = getattr(error, "lineno", None) or 1
        message = getattr(error, "msg", None) or type(error).__name__
        why = f"the file imports dlt, and cannot be parsed: {message}"
        unknowns.append(file_unknown(UnknownCategory.SYNTAX_ERROR, why, relative, line))
        return None
    names = names_of(tree)
    whose = names.whose
    if whose == "both":
        unknowns.append(names.both_unknown(relative))
        return None
    if whose != "dlthub":
        return None
    return DltScanner(path, index, loader)


def _collect(
    scanner: DltScanner,
    pipelines: dict[str, dict[str, Any]],
    hashes: dict[str, str],
    unknowns: list[dict[str, Any]],
    loader: DltLoader,
) -> None:
    """A file's records, each in its pipeline, and the files its reading read."""
    if scanner.sha256:
        hashes[scanner.rel] = scanner.sha256
    modules = scanner.modules_reached()
    for module in modules:
        found = loader.cache.get(os.path.join(loader.workspace, *module.split("/")))
        if found is not None and found.sha256:
            hashes[found.rel] = found.sha256
    hashes.update(scanner.configs_read)
    drawn_on = [*modules, *scanner.configs_read]
    for record in scanner.unresolved:
        if record["category"] in _AT_THE_FILE:
            unknowns.append(
                file_unknown(
                    UnknownCategory(record["category"]),
                    record["reason"],
                    record["file"],
                    record["line"],
                )
            )
    unknowns += scanner.unknowns
    for pipe in sorted(scanner.pipelines.values(), key=lambda p: (p.file, p.line)):
        _pipeline(pipelines, pipe, drawn_on)
    for run in scanner.runs:
        _pipeline_of(pipelines, run["pipeline"], run)["runs"].append(run)
    for runner in scanner.runners:
        _pipeline_of(pipelines, runner["pipeline"], runner)["runners"].append(runner)


def _pipeline(pipelines: dict[str, dict[str, Any]], pipe: Pipeline, drawn_on: list[str]) -> None:
    """A pipeline's record, made by the first ``dlt.pipeline`` with its name. Two calls with one
    name, in one file or in several, are one pipeline, as dlt keeps one state for them."""
    record = _pipeline_of(pipelines, pipe.key, {"file": pipe.file, "line": pipe.line})
    if record.get("named") is None:
        record["named"] = pipe.named
        if pipe.named == "path":
            record["unknowns"].append(
                {
                    "category": UnknownCategory.NOT_LITERAL.value,
                    "reason": f"the pipeline's name is not known: {pipe.why}, so the file's "
                    "path names it",
                    "file": pipe.file,
                    "line": pipe.line,
                }
            )
    for note in pipe.notes:
        if note not in record["notes"]:
            record["notes"].append(note)
    for path in drawn_on:
        if path not in record["config_paths"]:
            record["config_paths"].append(path)


def _pipeline_of(
    pipelines: dict[str, dict[str, Any]], key: str, at: dict[str, Any]
) -> dict[str, Any]:
    if key not in pipelines:
        pipelines[key] = {
            "key": key,
            "id_name": pipeline_id_name(key),
            "file": at["file"],
            "line": at["line"],
            "named": None,
            "notes": [],
            "unknowns": [],
            "runs": [],
            "runners": [],
            "config_paths": [],
        }
    return pipelines[key]
