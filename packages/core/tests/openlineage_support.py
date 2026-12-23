"""Helpers for the OpenLineage reader's tests (task 11.6): impact-shop's dbt project at the
workspace's root, OpenLineage files written beside it, the reader's read of them and its link into
the project's graph.

Every event a test writes is checked against OpenLineage's own schema first (``write``), and so is
every facet the reader reads, against its facet's: each file the reader is tested on is one that
OpenLineage's client could have written, unless the test says that it is not. The schemas are the
spec at the pin, vendored with their hashes (``fixtures/openlineage/schema``). Their ``$ref``s are
resolved to those files by a registry of them alone: one to anything else fails, and is never
fetched."""

from __future__ import annotations

import json
import uuid
from collections.abc import Iterable
from functools import cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator
from referencing import Registry, Resource
from referencing.exceptions import NoSuchResource
from support import copy_impact_shop

from lineagepilot_core.graph.model import OPENLINEAGE, EdgeKind, MetadataGraph, Origin
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.openlineage.reader import OpenLineageReader

READER = OpenLineageReader()
FIXTURES = Path(__file__).parent / "fixtures" / "openlineage"
SCHEMA = FIXTURES / "schema"
# The vendored files, by the name each has in the spec, as PROVENANCE.json pins them
SCHEMAS = (
    "OpenLineage.json",
    "ParentRunFacet.json",
    "SymlinksDatasetFacet.json",
    "JobTypeJobFacet.json",
)
PLATFORMS = FIXTURES / "platforms"
SPEC = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
RUN = f"{SPEC}#/$defs/RunEvent"
JOB = f"{SPEC}#/$defs/JobEvent"
DATASET = f"{SPEC}#/$defs/DatasetEvent"
FACETS = {
    "parent": "https://openlineage.io/spec/facets/1-2-0/ParentRunFacet.json",
    "symlinks": "https://openlineage.io/spec/facets/1-0-1/SymlinksDatasetFacet.json",
    "jobType": "https://openlineage.io/spec/facets/2-0-4/JobTypeJobFacet.json",
}
PRODUCER = "https://example.com/lineagepilot/tests"
TIME = "2026-12-20T10:00:00.000Z"
# The warehouse as Postgres names it: the impact shop's relations, in a platform with a rule
POSTGRES = "postgres://warehouse:5432"
SOURCE = "source.impact_shop.shop"
RAW_ORDERS = f"{SOURCE}.raw_orders"
RAW_CUSTOMERS = f"{SOURCE}.raw_customers"
S = "model.impact_shop"
ORDERS = f"{S}.orders"
LINEAGE = ".lineagepilot/lineage.yml"


def make_shop(root: Path, openlineage: bool = False) -> Path:
    return copy_impact_shop(root, openlineage=openlineage)


# The schemas


def _never(uri: str) -> Resource:
    """A ``$ref`` to anything but the vendored files: a failure, never a download."""
    raise NoSuchResource(ref=uri)


@cache
def registry() -> Registry:
    resources = []
    for name in SCHEMAS:
        contents = json.loads((SCHEMA / name).read_bytes())
        resources.append((contents["$id"], Resource.from_contents(contents)))
    return Registry(retrieve=_never).with_resources(resources)  # type: ignore[call-arg]


@cache
def validator(uri: str = SPEC) -> Draft202012Validator:
    schema = registry()[uri].contents
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(
        schema, registry=registry(), format_checker=Draft202012Validator.FORMAT_CHECKER
    )


def schema_errors(event: Any) -> list[str]:
    """What OpenLineage's schema says is wrong with an event, and with each facet the reader
    reads, by its facet's own schema."""
    found = [f"{'/'.join(map(str, e.absolute_path))}: {e.message[:200]}" for e in _errors(event)]
    for name, facet in _facets(event):
        found += [
            f"{name}: {'/'.join(map(str, e.absolute_path))}: {e.message[:200]}"
            for e in validator(FACETS[name]).iter_errors({name: facet})
        ]
    return found


def _errors(event: Any) -> Iterable[Any]:
    return validator().iter_errors(event)


def _facets(event: Any) -> Iterable[tuple[str, Any]]:
    if not isinstance(event, dict):
        return
    run = event.get("run") if isinstance(event.get("run"), dict) else {}
    job = event.get("job") if isinstance(event.get("job"), dict) else {}
    datasets = [*(event.get("inputs") or ()), *(event.get("outputs") or ())]
    if isinstance(event.get("dataset"), dict):
        datasets.append(event["dataset"])
    for holder, name in [(run, "parent"), (job, "jobType")] + [(d, "symlinks") for d in datasets]:
        facets = holder.get("facets") if isinstance(holder, dict) else None
        if isinstance(facets, dict) and name in facets:
            yield name, facets[name]


# Events, as OpenLineage's client writes them


def _id(*parts: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, "/".join(parts)))


def facet(name: str, **fields: Any) -> dict[str, Any]:
    return {"_producer": PRODUCER, "_schemaURL": f"{FACETS[name]}#/$defs/{_FACET[name]}", **fields}


_FACET = {
    "parent": "ParentRunFacet",
    "symlinks": "SymlinksDatasetFacet",
    "jobType": "JobTypeJobFacet",
}


def dataset(namespace: str, name: str, *symlinks: tuple[str, str]) -> dict[str, Any]:
    """A dataset, with a ``symlinks`` facet naming each ``(namespace, name)`` as a ``TABLE``."""
    value: dict[str, Any] = {"namespace": namespace, "name": name}
    if symlinks:
        identifiers = [{"namespace": ns, "name": n, "type": "TABLE"} for ns, n in symlinks]
        value["facets"] = {"symlinks": facet("symlinks", identifiers=identifiers)}
    return value


def table(name: str, namespace: str = POSTGRES) -> dict[str, Any]:
    return dataset(namespace, name)


def job_type(integration: str, kind: str = "TASK") -> dict[str, Any]:
    return facet("jobType", processingType="BATCH", integration=integration, jobType=kind)


def parent(namespace: str, name: str, root: tuple[str, str] | None = None) -> dict[str, Any]:
    """A ``parent`` facet: its job and run, and its root's, as 1-2-0 has them."""
    value = facet(
        "parent",
        run={"runId": _id("run", namespace, name)},
        job={"namespace": namespace, "name": name},
    )
    if root is not None:
        value["root"] = {
            "run": {"runId": _id("run", *root)},
            "job": {"namespace": root[0], "name": root[1]},
        }
    return value


def run_event(
    name: str,
    inputs: Iterable[dict[str, Any]] = (),
    outputs: Iterable[dict[str, Any]] = (),
    *,
    namespace: str = "default",
    time: str = TIME,
    event_type: str = "COMPLETE",
    run_facets: dict[str, Any] | None = None,
    job_facets: dict[str, Any] | None = None,
) -> dict[str, Any]:
    job: dict[str, Any] = {"namespace": namespace, "name": name}
    if job_facets:
        job["facets"] = job_facets
    run: dict[str, Any] = {"runId": _id("run", namespace, name, time)}
    if run_facets:
        run["facets"] = run_facets
    return {
        "eventType": event_type,
        "eventTime": time,
        "producer": PRODUCER,
        "schemaURL": RUN,
        "run": run,
        "job": job,
        "inputs": list(inputs),
        "outputs": list(outputs),
    }


def job_event(
    name: str,
    inputs: Iterable[dict[str, Any]] = (),
    outputs: Iterable[dict[str, Any]] = (),
    *,
    namespace: str = "default",
    time: str = TIME,
    job_facets: dict[str, Any] | None = None,
) -> dict[str, Any]:
    job: dict[str, Any] = {"namespace": namespace, "name": name}
    if job_facets:
        job["facets"] = job_facets
    return {
        "eventTime": time,
        "producer": PRODUCER,
        "schemaURL": JOB,
        "job": job,
        "inputs": list(inputs),
        "outputs": list(outputs),
    }


def dataset_event(value: dict[str, Any], time: str = TIME) -> dict[str, Any]:
    return {"eventTime": time, "producer": PRODUCER, "schemaURL": DATASET, "dataset": value}


def airflow_task(
    dag_id: str,
    task_id: str,
    inputs: Iterable[dict[str, Any]] = (),
    outputs: Iterable[dict[str, Any]] = (),
    **fields: Any,
) -> dict[str, Any]:
    """A task's run event, as Airflow's OpenLineage provider writes it: named
    ``<dag_id>.<task_id>``, of the integration ``AIRFLOW``, its DAG's run its parent and root."""
    return run_event(
        f"{dag_id}.{task_id}",
        inputs,
        outputs,
        run_facets={"parent": parent("default", dag_id, ("default", dag_id))},
        job_facets={"jobType": job_type("AIRFLOW")},
        **fields,
    )


# Files


def lines(*events: Any) -> str:
    """Events in JSON Lines, as the client's file transport appends them."""
    return "".join(json.dumps(e) + "\n" for e in events)


def write(root: Path, files: dict[str, Any], valid: bool = True) -> Path:
    """Write each file: text or bytes as they are, and any other value as JSON. Each event in it
    must be one OpenLineage's schema takes, unless not ``valid``."""
    for relative, value in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(value, bytes):
            path.write_bytes(value)
            continue
        text = value if isinstance(value, str) else json.dumps(value, indent=2)
        if valid:
            assert file_errors(text, relative) == []
        path.write_text(text, encoding="utf-8")
    return root


def file_errors(text: str, name: str) -> list[str]:
    """What the schema says is wrong with the events of a file's text."""
    if name.endswith(".jsonl") or "\n{" in text.strip() and not text.lstrip().startswith("["):
        values = [json.loads(line) for line in text.splitlines() if line.strip()]
    else:
        value = json.loads(text)
        values = value if isinstance(value, list) else [value]
    return [f"{name}: {e}" for v in values for e in schema_errors(v)]


def read(
    root: Path,
    files: dict[str, Any] | None = None,
    paths: list[str] | None = None,
    valid: bool = True,
) -> dict[str, Any]:
    """The reader's read of the workspace, with ``files`` written first."""
    write(root, files or {}, valid)
    return READER.read(root, root, paths or ["."], None)


def linked(
    root: Path,
    files: dict[str, Any] | None = None,
    annotations: str | None = None,
    valid: bool = True,
    paths: list[str] | None = None,
) -> tuple[MetadataGraph, dict[str, Any]]:
    """The project's graph, with the read of the workspace linked into it."""
    if annotations is not None:
        write(root, {LINEAGE: annotations}, valid=False)
    scan = read(root, files, paths, valid)
    graph = index_project(root).graph
    READER.link(graph, scan)
    return graph, scan


def jobs(scan: dict[str, Any]) -> dict[tuple[str, str], dict[str, Any]]:
    return {(j["namespace"], j["name"]): j for j in scan["jobs"]}


def ours(graph: MetadataGraph) -> dict[str, Any]:
    return {n.id: n for n in graph.nodes.values() if n.tool == OPENLINEAGE}


def out(graph: MetadataGraph, node_id: str) -> dict[tuple[EdgeKind, str], Any]:
    return {(e.kind, e.downstream): e for e in graph.out_edges(node_id)}


def unknowns(graph: MetadataGraph) -> list[tuple[str, str, str]]:
    """Every unknown of the reader's: its subject, its label and its reason."""
    return [
        (u.subject, u.reference, u.reason)
        for u in graph.unresolved
        if u.evidence.origin is Origin.OPENLINEAGE
    ]


def state(graph: MetadataGraph) -> tuple[Any, ...]:
    """Everything in a graph, in an order that does not depend on the order it was added in."""
    nodes = sorted(
        (
            n.id,
            n.kind.value,
            n.tool,
            n.subkind,
            n.name,
            n.file_path,
            tuple(n.config_paths),
            json.dumps(n.properties, sort_keys=True, default=str),
        )
        for n in graph.nodes.values()
    )
    edges = sorted(
        (e.kind.value, e.upstream, e.downstream, tuple(sorted(map(repr, e.evidence))))
        for e in graph.edges
    )
    transformations = sorted(
        (e.kind.value, e.upstream, e.downstream, e.transformation or "") for e in graph.edges
    )
    return (
        nodes,
        edges,
        transformations,
        sorted(map(repr, graph.unresolved)),
        sorted((tool, repr(summary)) for tool, summary in graph.readers.items()),
    )
