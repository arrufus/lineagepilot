"""Helpers for the Databricks reader's tests (tasks 10.5 and 10.6): a workspace with impact-shop's
dbt project in ``dbt/`` and a Databricks bundle at its root, the reader's read of it and its link
into the project's graph."""

from __future__ import annotations

import textwrap
from pathlib import Path
from typing import Any

from support import copy_impact_shop

from lineagepilot_core.graph.model import DATABRICKS, EdgeKind, MetadataGraph
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.databricks.reader import DatabricksReader

READER = DatabricksReader()
S = "model.impact_shop"
RAW_ORDERS = "source.impact_shop.shop.raw_orders"
JOB = "databricks:shop/job/nightly"
JOBS = "resources/nightly.yml"
INGEST = "databricks:shop/pipeline/ingest"
PIPELINES = "resources/ingest.yml"
SQL = "src/ingest.sql"
LINEAGE = "dbt/.lineagepilot/lineage.yml"
BUNDLE = """\
bundle:
  name: shop
include:
  - resources/*.yml
variables:
  catalog:
    default: impact_shop
targets:
  dev:
    default: true
"""


def make_repo(root: Path) -> Path:
    copy_impact_shop(root / "dbt")
    write(root, {"databricks.yml": BUNDLE})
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


def jobs(text: str) -> str:
    """A resources file of jobs, written as the jobs' mapping."""
    body = textwrap.indent(textwrap.dedent(text).lstrip("\n"), "    ")
    return "resources:\n  jobs:\n" + body


def nightly(tasks: str, job: str = "") -> str:
    """The resources file of the job ``nightly``: its tasks, and anything else it says first."""
    body = textwrap.dedent(job).lstrip("\n") + "tasks:\n"
    body += textwrap.indent(textwrap.dedent(tasks).lstrip("\n"), "  ")
    return jobs("nightly:\n" + textwrap.indent(body, "  "))


def ingest(
    *libraries: str, settings: str = "catalog: impact_shop\nschema: main_raw\n", key: str = "ingest"
) -> str:
    """The resources file of the pipeline ``ingest``: its settings and its libraries, each in YAML's
    flow style. With none, it has one, the file ``SQL``."""
    body = textwrap.dedent(settings).lstrip("\n") + "libraries:\n"
    body += "".join(f"  - {library}\n" for library in libraries or (f"file: {{path: ../{SQL}}}",))
    named = textwrap.indent(f"{key}:\n" + textwrap.indent(body, "  "), "    ")
    return "resources:\n  pipelines:\n" + named


def read(repo: Path, files: dict[str, str | bytes] | None = None) -> dict[str, Any]:
    write(repo, files or {})
    return READER.read(repo / "dbt", repo, ["."], None)


def linked(
    repo: Path,
    files: dict[str, str | bytes] | None = None,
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


def task(scan: dict[str, Any], key: str, job: str = "nightly") -> dict[str, Any]:
    [found] = [j for j in scan["jobs"] if j["key"] == job]
    [record] = [t for t in found["tasks"] if t["key"] == key]
    return record


def pipeline(scan: dict[str, Any], key: str = "ingest") -> dict[str, Any]:
    [record] = [p for p in scan["pipelines"] if p["key"] == key]
    return record


def dataset(scan: dict[str, Any], key: str, of: str = "ingest") -> dict[str, Any]:
    [record] = [d for d in pipeline(scan, of)["datasets"] if d["key"] == key]
    return record


def reasons(record: dict[str, Any]) -> list[tuple[str, str, int]]:
    return [(u["category"], u["reason"], u["line"]) for u in record["unknowns"]]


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
    return [u for u in graph.unresolved if u.subject.startswith(f"{DATABRICKS}:")]
