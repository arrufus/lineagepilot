"""Helpers for the Meltano reader's tests (task 11.5): impact-shop's dbt project at the workspace's
root, with a Meltano project written beside it in ``meltano/``, the reader's read of it and its
link into the project's graph.

Every ``meltano.yml`` a test writes is checked against Meltano's own schema first (``write``), so
that each project the reader is tested on is one Meltano would load, unless the test says that it
is not."""

from __future__ import annotations

import json
import textwrap
from functools import cache
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator
from support import copy_impact_shop

from lineagepilot_core.graph.model import MELTANO, EdgeKind, MetadataGraph, Origin
from lineagepilot_core.indexer import index_project
from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common.yaml_values import Value, from_yaml
from lineagepilot_core.readers.meltano.reader import MeltanoReader

READER = MeltanoReader()
FIXTURES = Path(__file__).parent / "fixtures" / "meltano"
SCHEMA = FIXTURES / "schema" / "meltano.schema.json"
# One project for each loader's naming rule (D-ag), each in a folder of its own
LOADERS = FIXTURES / "loaders"
PROJECT = "meltano/meltano.yml"
HOME = "meltano"
JOB = "meltano:meltano/job/daily"
PLUGINS = "meltano:meltano/plugins"
SOURCE = "source.impact_shop.shop"
RAW_ORDERS = f"{SOURCE}.raw_orders"
RAW_CUSTOMERS = f"{SOURCE}.raw_customers"
S = "model.impact_shop"
LINEAGE = ".lineagepilot/lineage.yml"

# The plugins most tests use: the shop's tap, its loader and its dbt utility
TAP = {
    "name": "tap-csv",
    "variant": "meltanolabs",
    "select": ["raw_orders.*", "raw_customers.*"],
}
DUCKDB = {
    "name": "target-duckdb",
    "variant": "meltanolabs",
    "config": {"default_target_schema": "main_raw"},
}
DBT = {
    "name": "dbt-duckdb",
    "variant": "jwills",
    "config": {"project_dir": "$MELTANO_PROJECT_ROOT/.."},
}
EL = "tap-csv-to-target-duckdb"


def make_shop(root: Path, meltano: bool = False) -> Path:
    return copy_impact_shop(root, meltano=meltano)


@cache
def validator() -> Draft202012Validator:
    schema = json.loads(SCHEMA.read_bytes())
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def plain(value: Value) -> Any:
    """As the reader reads it: YAML 1.2's core schema."""
    if isinstance(value.value, dict):
        return {key: plain(v) for key, v in value.mapping.items()}
    return [plain(v) for v in value.items] if isinstance(value.value, list) else value.value


def schema_errors(text: str | bytes, name: str = "meltano.yml") -> list[str]:
    """What Meltano's schema says is wrong with a project file."""
    data = text.encode("utf-8") if isinstance(text, str) else text
    node = safe_yaml.compose(data, 100_000, core=True)
    found = validator().iter_errors(plain(from_yaml(node, name)) if node is not None else {})
    return [f"{name}: {'/'.join(map(str, e.absolute_path))}: {e.message[:200]}" for e in found]


def project(
    *,
    extractors: Any = (TAP,),
    loaders: Any = (DUCKDB,),
    utilities: Any = (),
    mappers: Any = (),
    transformers: Any = (),
    jobs: Any = (),
    schedules: Any = (),
    **top: Any,
) -> str:
    """A ``meltano.yml``, with these plugins, jobs and schedules, and any other top-level keys."""
    plugins = {
        kind: [dict(p) for p in found]
        for kind, found in (
            ("extractors", extractors),
            ("loaders", loaders),
            ("utilities", utilities),
            ("mappers", mappers),
            ("transformers", transformers),
        )
        if found
    }
    value: dict[str, Any] = {"version": 1, **top, "plugins": plugins}
    if jobs:
        value["jobs"] = [dict(j) for j in jobs]
    if schedules:
        value["schedules"] = [dict(s) for s in schedules]
    return yaml.safe_dump(value, sort_keys=False)


def job(*tasks: Any, name: str = "daily") -> dict[str, Any]:
    return {"name": name, "tasks": list(tasks)}


def lock(kind: str, name: str, variant: str, **fields: Any) -> tuple[str, str]:
    """A lock file in the project's ``plugins/``: its path and its text."""
    value = {"plugin_type": kind, "name": name, "variant": variant, **fields}
    return f"{HOME}/plugins/{kind}/{name}--{variant}.lock", json.dumps(value, indent=2)


def write(root: Path, files: dict[str, str | bytes], valid: bool = True) -> Path:
    """Write the files; each ``meltano.yml`` must be one Meltano's schema takes, unless not
    ``valid``."""
    for relative, text in files.items():
        if valid and relative.endswith("meltano.yml"):
            assert schema_errors(text, relative) == []
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(text, bytes):
            path.write_bytes(text)
        else:
            path.write_text(textwrap.dedent(text).lstrip("\n"), encoding="utf-8")
    return root


def read(
    root: Path,
    files: dict[str, str | bytes] | str | None = None,
    paths: list[str] | None = None,
    valid: bool = True,
) -> dict[str, Any]:
    """The reader's read of the workspace, with ``files`` written first; text is ``PROJECT``'s."""
    write(root, {PROJECT: files} if isinstance(files, str) else files or {}, valid)
    manifest = root / "target" / "manifest.json"
    return READER.read(root, root, paths or ["."], manifest if manifest.is_file() else None)


def linked(
    root: Path,
    files: dict[str, str | bytes] | str | None = None,
    annotations: str | None = None,
    valid: bool = True,
) -> tuple[MetadataGraph, dict[str, Any]]:
    """The project's graph, with the read of the workspace linked into it."""
    if annotations is not None:
        write(root, {LINEAGE: annotations})
    scan = read(root, files, valid=valid)
    graph = index_project(root).graph
    READER.link(graph, scan)
    return graph, scan


def pipelines(scan: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Each pipeline by its names after the project's folder: ``job/daily``, ``plugins``."""
    return {"/".join(p["names"][1:]): p for p in scan["pipelines"]}


def tasks(scan: dict[str, Any], pipeline: str = "job/daily") -> dict[str, dict[str, Any]]:
    return {t["key"]: t for t in pipelines(scan)[pipeline]["tasks"]}


def streams(
    scan: dict[str, Any], pipeline: str = "job/daily", task: str = EL
) -> dict[str, tuple[list[str | None], str]]:
    """Each stream the block sends its loader, with its table's parts and its confidence."""
    return {
        s["stream"]: (s["parts"], s["confidence"]) for s in tasks(scan, pipeline)[task]["streams"]
    }


def reasons(scan: dict[str, Any]) -> list[tuple[str, str]]:
    """Every unknown in the read, with its category: the files', the pipelines' and the tasks'."""
    found = list(scan["unknowns"])
    for pipeline in scan["pipelines"]:
        found += pipeline["unknowns"]
        for task in pipeline["tasks"]:
            found += task["unknowns"]
    return [(u["category"], u["reason"]) for u in found]


def notes(scan: dict[str, Any], pipeline: str = "job/daily", task: str = EL) -> list[str]:
    """The block's notes and its streams', as its task in the graph has them."""
    found = tasks(scan, pipeline)[task]
    every = [*found["notes"], *(n for s in found["streams"] for n in s["notes"])]
    return list(dict.fromkeys(every))


def out(graph: MetadataGraph, node: str) -> dict[tuple[EdgeKind, str], Any]:
    return {(e.kind, e.downstream): e for e in graph.out_edges(node)}


def loads(graph: MetadataGraph, node: str) -> dict[str, str]:
    """What a task loads, with how sure each is."""
    return {
        e.downstream: e.confidence.value for e in graph.out_edges(node) if e.kind is EdgeKind.LOADS
    }


def ours(graph: MetadataGraph) -> dict[str, Any]:
    return {n.id: n for n in graph.nodes.values() if n.tool == MELTANO}


def unknowns(graph: MetadataGraph) -> list[tuple[str, str]]:
    return sorted(
        (u.subject, u.reason) for u in graph.unresolved if u.evidence.origin is Origin.MELTANO
    )
