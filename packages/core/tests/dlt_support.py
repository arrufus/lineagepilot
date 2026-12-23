"""Helpers for the dlt reader's tests (task 11.4): impact-shop's dbt project at the workspace's
root, with dlt pipelines written beside it in ``load/``, the reader's read of them and its link
into the project's graph."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path
from typing import Any

from support import copy_impact_shop

from lineagepilot_core.graph.model import DLT, EdgeKind, MetadataGraph, Origin
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.dlt.reader import DltReader

READER = DltReader()
SCRIPT = "load/shop.py"
PIPELINE = "dlt:shop"
SOURCE = "source.impact_shop.shop"
RAW_ORDERS = f"{SOURCE}.raw_orders"
RAW_CUSTOMERS = f"{SOURCE}.raw_customers"
S = "model.impact_shop"
LINEAGE = ".lineagepilot/lineage.yml"

# A source and two resources that fill the shop's raw tables, and a pipeline into their schema
RESOURCES = """
import dlt


@dlt.resource(name="raw_orders")
def orders():
    yield [{"id": 1}]


@dlt.resource
def raw_customers():
    yield [{"id": 1}]
"""
SHOP = (
    RESOURCES
    + """

@dlt.source
def shop():
    return orders, raw_customers


pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
pipeline.run(shop())
"""
)


def make_shop(root: Path) -> Path:
    return copy_impact_shop(root)


def write(root: Path, files: dict[str, str | bytes]) -> Path:
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(text, bytes):
            path.write_bytes(text)
        else:
            path.write_text(textwrap.dedent(text).lstrip("\n"), encoding="utf-8")
    return root


def add_sources(root: Path, *identifiers: str, schema: str = "main_raw") -> list[str]:
    """dbt sources on these tables too, in the copy's manifest: ``shop``'s, beside raw_orders.
    The shop has no source on a child table or on one of dlt's own, so a test adds them."""
    path = root / "target" / "manifest.json"
    manifest = json.loads(path.read_bytes())
    model = manifest["sources"][RAW_ORDERS]
    added = []
    for identifier in identifiers:
        unique_id = f"{SOURCE}.{identifier}"
        manifest["sources"][unique_id] = {
            **model,
            "name": identifier,
            "identifier": identifier,
            "schema": schema,
            "unique_id": unique_id,
            "fqn": [*model["fqn"][:-1], identifier],
            "relation_name": f'"impact_shop"."{schema}"."{identifier}"',
        }
        manifest["child_map"][unique_id] = []
        added.append(unique_id)
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return added


def read(
    root: Path, files: dict[str, str | bytes] | str | None = None, paths: list[str] | None = None
) -> dict[str, Any]:
    """The reader's read of the workspace, with ``files`` written first; text is ``SCRIPT``'s."""
    write(root, {SCRIPT: files} if isinstance(files, str) else files or {})
    manifest = root / "target" / "manifest.json"
    return READER.read(root, root, paths or ["."], manifest if manifest.is_file() else None)


def linked(
    root: Path,
    files: dict[str, str | bytes] | str | None = None,
    annotations: str | None = None,
) -> tuple[MetadataGraph, dict[str, Any]]:
    """The project's graph, with the read of the workspace linked into it."""
    if annotations is not None:
        write(root, {LINEAGE: annotations})
    scan = read(root, files)
    graph = index_project(root).graph
    READER.link(graph, scan)
    return graph, scan


def pipelines(scan: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {p["key"]: p for p in scan["pipelines"]}


def runs(scan: dict[str, Any], key: str = "shop") -> list[dict[str, Any]]:
    return pipelines(scan)[key]["runs"]


def resources(scan: dict[str, Any], key: str = "shop") -> dict[str, dict[str, Any]]:
    """Each resource the pipeline's runs load, by its name: the last run's, if several do."""
    return {r["resource"]: r for run in runs(scan, key) for r in run["resources"]}


def reasons(scan: dict[str, Any]) -> list[tuple[str, str]]:
    """Every unknown in the read, with its category: the files', the pipelines', the runs', the
    resources' and the runners'."""
    found = list(scan["unknowns"])
    for pipeline in scan["pipelines"]:
        found += pipeline["unknowns"]
        for run in pipeline["runs"]:
            found += run["unknowns"]
            for resource in run["resources"]:
                found += resource["unknowns"]
        for runner in pipeline["runners"]:
            found += runner["unknowns"]
    return [(u["category"], u["reason"]) for u in found]


def out(graph: MetadataGraph, node: str) -> dict[tuple[EdgeKind, str], Any]:
    return {(e.kind, e.downstream): e for e in graph.out_edges(node)}


def ours(graph: MetadataGraph) -> dict[str, Any]:
    return {n.id: n for n in graph.nodes.values() if n.tool == DLT}


def unknowns(graph: MetadataGraph) -> list[tuple[str, str]]:
    return sorted(
        (u.subject, u.reason) for u in graph.unresolved if u.evidence.origin is Origin.DLT_STATIC
    )
