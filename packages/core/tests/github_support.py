"""Helpers for the GitHub Actions reader's tests (task 10.8): a workspace with impact-shop's dbt
project in ``dbt/`` and its workflows in ``.github/workflows``, the reader's read of it and its
link into the project's graph."""

from __future__ import annotations

import textwrap
from pathlib import Path
from typing import Any

from support import copy_impact_shop

from lineagepilot_core.graph.model import GITHUB_ACTIONS, EdgeKind, MetadataGraph
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.github_actions.reader import GitHubActionsReader

READER = GitHubActionsReader()
S = "model.impact_shop"
WORKFLOW = ".github/workflows/dbt.yml"
CALLED = ".github/workflows/build.yml"
ACTION = ".github/actions/dbt/action.yml"
PIPELINE = "github_actions:dbt.yml"
JOB = f"{PIPELINE}.build"
LINEAGE = "dbt/.lineagepilot/lineage.yml"
SCHEDULED = 'on:\n  schedule:\n    - cron: "0 5 * * *"\n'


def make_repo(root: Path) -> Path:
    copy_impact_shop(root / "dbt")
    return root


def write(root: Path, files: dict[str, str | bytes]) -> Path:
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(text, bytes):
            path.write_bytes(text)
        else:
            path.write_text(textwrap.dedent(text).lstrip("\n"), encoding="utf-8")
    return root


def workflow(jobs: str, on: str = SCHEDULED, top: str = "") -> str:
    """A workflow of these jobs, written as the jobs' mapping."""
    body = textwrap.indent(textwrap.dedent(jobs).lstrip("\n"), "  ")
    return textwrap.dedent(on).lstrip("\n") + textwrap.dedent(top).lstrip("\n") + "jobs:\n" + body


def build(steps: str, job: str = "", **more: str) -> str:
    """A workflow with the one job ``build``, whose steps start in the dbt project: its steps, and
    anything else the job says first. ``more`` is ``workflow``'s."""
    body = "runs-on: ubuntu-latest\n" + textwrap.dedent(job).lstrip("\n")
    if "defaults:" not in body:
        body += "defaults: {run: {working-directory: dbt}}\n"
    body += "steps:\n" + textwrap.indent(textwrap.dedent(steps).lstrip("\n"), "  ")
    return workflow("build:\n" + textwrap.indent(body, "  "), **more)


def composite(steps: str, top: str = "") -> str:
    """A composite action of these steps."""
    body = textwrap.indent(textwrap.dedent(steps).lstrip("\n"), "    ")
    head = f"name: dbt\ndescription: Runs dbt\n{textwrap.dedent(top).lstrip(chr(10))}"
    return f"{head}runs:\n  using: composite\n  steps:\n{body}"


def read(repo: Path, files: dict[str, str | bytes] | str | None = None) -> dict[str, Any]:
    """The reader's read of ``repo``, with ``files`` written first; text is the workflow's."""
    write(repo, {WORKFLOW: files} if isinstance(files, str) else files or {})
    return READER.read(repo / "dbt", repo, ["."], None)


def linked(
    repo: Path,
    files: dict[str, str | bytes] | str | None = None,
    annotations: str | None = None,
    graph: MetadataGraph | None = None,
) -> tuple[MetadataGraph, dict[str, Any]]:
    """The project's graph, with the read of the workspace linked into it."""
    if annotations is not None:
        write(repo, {LINEAGE: annotations})
    scan = read(repo, files)
    graph = graph if graph is not None else index_project(repo / "dbt").graph
    READER.link(graph, scan)
    return graph, scan


def job(scan: dict[str, Any], key: str = "build", of: str = WORKFLOW) -> dict[str, Any]:
    [found] = [w for w in scan["workflows"] if w["file"] == of]
    [record] = [j for j in found["jobs"] if j["key"] == key]
    return record


def runs(scan: dict[str, Any], key: str = "build") -> list[list[str]]:
    """The nodes each of a job's dbt commands runs, by name; a command's reason where it is
    unknown."""
    return [
        [uid.split(".", 2)[2] for uid in link["resolved_nodes"]]
        if link["status"] == "resolved"
        else [link["category"], link["reason"]]
        for link in job(scan, key)["runs"]
    ]


def reasons(record: dict[str, Any]) -> list[tuple[str, str, int]]:
    """Every unknown of a job: its own, and its dbt commands'."""
    found = [u for u in record["runs"] if u["status"] == "unknown"] + record["unknowns"]
    return [(u["category"], u["reason"], u["line"]) for u in found]


def line_of(text: str, needle: str) -> int:
    """The line ``needle`` is first on, from 1, in ``text`` as ``write`` writes it."""
    for n, line in enumerate(textwrap.dedent(text).lstrip("\n").splitlines(), 1):
        if needle in line:
            return n
    raise AssertionError(f"{needle!r} is not in the text")


def out(graph: MetadataGraph, node_id: str) -> dict[tuple[EdgeKind, str], Any]:
    """A node's edges out, by kind and what they lead to."""
    return {(e.kind, e.downstream): e for e in graph.out_edges(node_id, tuple(EdgeKind))}


def unknowns(graph: MetadataGraph) -> list:
    return [u for u in graph.unresolved if u.subject.startswith(f"{GITHUB_ACTIONS}:")]
