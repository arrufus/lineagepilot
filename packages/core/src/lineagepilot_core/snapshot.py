"""Graph snapshots: fast warm starts and stored baselines (design section 4.3, task 1.8).

A snapshot is one file holding the whole graph: nodes, columns, edges with their evidence,
unresolved records and column-lineage states. Spike S2 found JSON loads faster than SQLite.
Artifact versions and evidence records are stored once, in tables, and referenced by index,
because thousands of edges share them.

The file is JSON lines (since format 3; format 4 adds the semantic layer): a header object,
then each section's records in batches of up to ``BATCH``, one JSON array per line. Decoding
the whole document at once, as format 2 did, held a 315 MB tree at 5,000 models before the
graph existed, and Python kept that memory: the loaded graph cost 372 MB of the server's
memory instead of 248 MB (LP-dtt). Batches keep the load as fast.

Snapshots are keyed by the sha256 of the manifest and catalog, the snapshot format and
the core version, so a changed artifact or an upgraded LineagePilot never reads a stale
one. Writes are atomic. A snapshot that fails to load for any reason is treated as
missing: the caller rebuilds the graph from the artifacts, which stay the source of
truth.
"""

from __future__ import annotations

import gc
import hashlib
import logging
import os
import sys
import tempfile
from collections.abc import Callable, Iterable, Iterator
from dataclasses import MISSING, fields
from pathlib import Path
from typing import Any, BinaryIO

from lineagepilot_core import __version__
from lineagepilot_core.graph.model import (
    ArtifactVersion,
    Column,
    ColumnLineageStatus,
    Confidence,
    EdgeKind,
    Evidence,
    LineageState,
    Location,
    Macro,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    Unresolved,
)
from lineagepilot_core.parsers import _json

logger = logging.getLogger(__name__)

# 3: JSON lines, read a batch at a time (LP-dtt). 4: the semantic layer is part of the graph
# built from the same manifest, with how completely each consumer's reads are known (task 7.8).
# 5: the origin dagster_defs, and a summary for any reader (task 8.2). 6: the origin lookml
# (task 9.2). 7: a reader's summary counts the consumers it does not link (task 9.3). 8: the origin
# lightdash (task 9.5). 9: the origin powerbi_project (task 9.6). 10: the origin databricks_bundle
# (task 10.5). 11: the origin github_workflow (task 10.8). 12: a reader's summary names the
# Databricks bundles it read (task 10.9). 13: a node's config_paths, the files whose settings it
# takes (LP-255.10). 14: the confidence observed (LP-sn4). 15: the manifest's macros, and those
# each node calls (LP-a04). 16: a node's settings and compiled SQL fingerprints (LP-85e). 17: the
# record of what the annotation file declares, which is no part of one (LP-zng). 18: the origin
# dlt_static (task 11.4). 19: the origin meltano (task 11.5). 20: the origin openlineage (task
# 11.6)
SNAPSHOT_FORMAT = 20
# Records per line: enough that decoding stays as fast as one document, few enough that a
# batch decoded at a time costs little memory
BATCH = 1000
# The sections written as batches, in file order: the reader takes them in this order
SECTIONS = ("artifacts", "evidence", "nodes", "columns", "edges", "unresolved")

_REQUIRED = object()


def _defaults(record_type: type) -> list[tuple[str, Any]]:
    """(field name, default) for a dataclass, with _REQUIRED for fields without one."""
    out = []
    for f in fields(record_type):
        if f.default is not MISSING:
            out.append((f.name, f.default))
        elif f.default_factory is not MISSING:
            out.append((f.name, f.default_factory()))
        else:
            out.append((f.name, _REQUIRED))
    return out


_NODE_FIELDS = _defaults(Node)
_COLUMN_FIELDS = _defaults(Column)


class SnapshotError(ValueError):
    """A snapshot that cannot be used."""


def file_sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def snapshot_key(manifest_sha256: str, catalog_sha256: str | None, column_lineage: bool) -> str:
    """The cache key: what the graph was built from, and by which code."""
    parts = [
        f"format={SNAPSHOT_FORMAT}",
        f"core={__version__}",
        f"manifest={manifest_sha256}",
        f"catalog={catalog_sha256 or '-'}",
        f"column_lineage={column_lineage}",
    ]
    return hashlib.sha256("\n".join(parts).encode()).hexdigest()


# Encoding


def to_dict(graph: MetadataGraph) -> dict[str, Any]:
    artifacts: dict[ArtifactVersion, int] = {}
    evidence: dict[Evidence, int] = {}

    def artifact_index(artifact: ArtifactVersion | None) -> int | None:
        if artifact is None:
            return None
        return artifacts.setdefault(artifact, len(artifacts))

    def evidence_index(item: Evidence) -> int:
        if item not in evidence:
            evidence[item] = len(evidence)
        return evidence[item]

    nodes = [_encode(node, _NODE_FIELDS) for node in graph.nodes.values()]
    columns = [_encode(column, _COLUMN_FIELDS) for column in graph.columns.values()]
    edges = [
        [
            edge.kind.value,
            edge.upstream,
            edge.downstream,
            edge.transformation,
            [evidence_index(e) for e in edge.evidence],
        ]
        for edge in graph.edges
    ]
    unresolved = [
        [u.subject, u.reference, u.reason, evidence_index(u.evidence)] for u in graph.unresolved
    ]
    manifest = artifact_index(graph.manifest)
    evidence_table = [
        [e.origin.value, e.confidence.value, artifact_index(e.artifact), _location(e.location)]
        for e in evidence
    ]
    return {
        "format": SNAPSHOT_FORMAT,
        "core": __version__,
        "adapter_type": graph.adapter_type,
        "project_name": graph.project_name,
        "schema_version": graph.schema_version,
        "manifest": manifest,
        "artifacts": [[a.path, a.sha256, a.generated_at, a.dbt_version] for a in artifacts],
        "evidence": evidence_table,
        "nodes": nodes,
        "columns": columns,
        "edges": edges,
        "unresolved": unresolved,
        "column_lineage": {
            node_id: [status.state.value, status.reason]
            for node_id, status in graph.column_lineage.items()
        },
        "output_columns": graph.output_columns,
        "consumer_lineage": {
            node_id: [status.state.value, status.reason]
            for node_id, status in graph.consumer_lineage.items()
        },
        "macros": {
            macro_id: [m.name, m.package, m.path, list(m.calls)]
            for macro_id, m in graph.macros.items()
        },
        "node_macros": {node_id: list(calls) for node_id, calls in graph.node_macros.items()},
    }


def _encode(record: Node | Column, record_fields: list[tuple[str, Any]]) -> dict[str, Any]:
    """The fields that differ from their defaults; enums as their values."""
    out: dict[str, Any] = {}
    for name, default in record_fields:
        value = getattr(record, name)
        if default is not _REQUIRED and value == default:
            continue
        out[name] = value.value if isinstance(value, NodeKind) else value
    return out


def _location(location: Location | None) -> list[Any] | None:
    if location is None:
        return None
    return [
        location.path,
        location.start_line,
        location.start_character,
        location.end_line,
        location.end_character,
    ]


# Decoding


def from_dict(data: Any, consume: bool = False) -> MetadataGraph:
    """Rebuild a graph. Raises SnapshotError for anything malformed or from another
    format or core version.

    The garbage collector is paused while the graph is rebuilt: the loader creates no
    reference cycles, and collections over a growing heap of 240,000 objects took half
    the warm start at 5,000 models (task 1.8).

    With ``consume``, each record is released as soon as it is in the graph, which keeps
    the peak memory of a warm start down; ``data`` is emptied.
    """
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        return _rebuild(data, lambda key: _records(data, key, consume))
    finally:
        if was_enabled:
            gc.enable()


def _rebuild(head: Any, records: Callable[[str], Iterable[Any]]) -> MetadataGraph:
    """``_from_dict``, with what goes wrong in a malformed snapshot as a SnapshotError."""
    try:
        return _from_dict(head, records)
    except SnapshotError:
        raise
    except (KeyError, IndexError, TypeError, ValueError, AttributeError) as e:
        raise SnapshotError(f"malformed snapshot: {type(e).__name__}: {e}") from None


def _records(data: dict[str, Any], key: str, consume: bool) -> Iterator[Any]:
    """The records of one section, each released after use when consuming."""
    records = data.pop(key) if consume else data[key]
    if not isinstance(records, list):
        raise TypeError(f"'{key}' is not a list")
    for index in range(len(records)):
        yield records[index]
        if consume:
            records[index] = None


def _check(data: Any) -> None:
    if not isinstance(data, dict):
        raise SnapshotError("not a snapshot")
    if data.get("format") != SNAPSHOT_FORMAT or data.get("core") != __version__:
        raise SnapshotError(
            f"snapshot format {data.get('format')} from core {data.get('core')} "
            f"does not match format {SNAPSHOT_FORMAT}, core {__version__}"
        )


def _from_dict(data: Any, records: Callable[[str], Iterable[Any]]) -> MetadataGraph:
    """Rebuild from the scalars and tables in ``data`` and each section's records, taken in
    the order of SECTIONS."""
    _check(data)
    artifacts = [ArtifactVersion(*row) for row in records("artifacts")]
    evidence = [
        Evidence(
            Origin(origin),
            Confidence(confidence),
            artifacts[artifact] if artifact is not None else None,
            Location(*location) if location is not None else None,
        )
        for origin, confidence, artifact, location in records("evidence")
    ]

    graph = MetadataGraph(adapter_type=data["adapter_type"])
    graph.project_name = data["project_name"]
    graph.schema_version = data["schema_version"]
    if data["manifest"] is not None:
        graph.manifest = artifacts[data["manifest"]]
    node_kinds = {kind.value: kind for kind in NodeKind}
    for record in records("nodes"):
        graph.add_node(Node(**{**record, "kind": node_kinds[record["kind"]]}))
    for record in records("columns"):
        graph.add_column(Column(**record))
    edge_kinds = {kind.value: kind for kind in EdgeKind}
    for kind, upstream, downstream, transformation, refs in records("edges"):
        if not refs:
            raise SnapshotError(f"edge {upstream} -> {downstream} has no evidence")
        # Each piece of evidence is one object already, with its equals in the table
        edge_kind = edge_kinds[kind]
        first = evidence[refs[0]]
        graph.add_edge(edge_kind, upstream, downstream, first, transformation, shared=True)
        for ref in refs[1:]:
            graph.add_edge(edge_kind, upstream, downstream, evidence[ref], shared=True)
    for subject, reference, reason, ref in records("unresolved"):
        graph.add_unresolved(Unresolved(subject, reference, reason, evidence[ref]))
    for node_id, (state, reason) in data["column_lineage"].items():
        graph.node(node_id)  # must exist
        graph.column_lineage[node_id] = ColumnLineageStatus(LineageState(state), reason)
    for node_id, names in data["output_columns"].items():
        graph.node(node_id)  # must exist
        # Thousands of models share a few hundred column names (design section 11)
        graph.output_columns[node_id] = [sys.intern(name) for name in names]
    for node_id, (state, reason) in data["consumer_lineage"].items():
        graph.node(node_id)  # must exist
        graph.consumer_lineage[node_id] = ColumnLineageStatus(LineageState(state), reason)
    for macro_id, (name, package, path, calls) in data["macros"].items():
        graph.macros[macro_id] = Macro(name, package, path, tuple(calls))
    for node_id, calls in data["node_macros"].items():
        graph.node(node_id)  # must exist
        graph.node_macros[node_id] = tuple(calls)
    return graph


# Files


def save_snapshot(graph: MetadataGraph, path: str | Path) -> None:
    """Write atomically: a reader never sees half a snapshot. JSON lines: the header, with
    each section's count, then the sections' records in batches (see the module's notes)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    data = to_dict(graph)
    sections = {key: data.pop(key) for key in SECTIONS}
    data["counts"] = {key: len(records) for key, records in sections.items()}
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".snapshot-", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(_json.dumps(data) + b"\n")  # compact JSON has no line breaks
            for key in SECTIONS:
                records = sections[key]
                for start in range(0, len(records), BATCH):
                    f.write(_json.dumps(records[start : start + BATCH]) + b"\n")
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


class _Batches:
    """A snapshot file's sections, read a batch at a time and released as they are used."""

    def __init__(self, file: BinaryIO, counts: Any) -> None:
        if not isinstance(counts, dict) or set(counts) != set(SECTIONS):
            raise SnapshotError("malformed snapshot: the header's counts do not name every section")
        self.file = file
        self.counts = counts
        self.next = 0

    def records(self, key: str) -> Iterator[Any]:
        if SECTIONS[self.next] != key:
            raise SnapshotError(f"malformed snapshot: '{key}' read out of order")
        self.next += 1
        left = self.counts[key]
        if not isinstance(left, int) or left < 0:
            raise SnapshotError(f"malformed snapshot: the count of '{key}' is not a count")
        while left:
            line = self.file.readline()
            if not line:
                raise SnapshotError(f"malformed snapshot: it ends inside '{key}'")
            batch = _json.loads(line)
            if not isinstance(batch, list) or not batch or len(batch) > left:
                raise SnapshotError(f"malformed snapshot: a batch of '{key}' is not one")
            left -= len(batch)
            for index in range(len(batch)):
                yield batch[index]
                batch[index] = None


def load_snapshot(path: str | Path) -> MetadataGraph:
    """Raises SnapshotError if the file is missing, unreadable or malformed."""
    was_enabled = gc.isenabled()
    gc.disable()  # decoding allocates the same objects; see from_dict
    try:
        with open(path, "rb") as f:
            head = _json.loads(f.readline())
            _check(head)
            batches = _Batches(f, head.pop("counts", None))
            graph = _rebuild(head, batches.records)
            if batches.next != len(SECTIONS) or f.readline():
                raise SnapshotError("malformed snapshot: it does not end after its sections")
            return graph
    except (OSError, ValueError) as e:
        if isinstance(e, SnapshotError):
            raise
        raise SnapshotError(f"cannot read snapshot {path}: {e}") from None
    finally:
        if was_enabled:
            gc.enable()


class SnapshotCache:
    """Snapshots in a directory, by key. The newest ``keep`` are kept as baselines."""

    def __init__(self, directory: str | Path, keep: int = 3) -> None:
        self.directory = Path(directory)
        self.keep = keep

    def path(self, key: str) -> Path:
        if not key.isalnum():
            raise ValueError(f"not a snapshot key: {key!r}")
        return self.directory / f"{key}.json"

    def get(self, key: str) -> MetadataGraph | None:
        path = self.path(key)
        if not path.is_file():
            return None
        try:
            graph = load_snapshot(path)
        except SnapshotError as e:
            logger.warning("Ignoring snapshot %s: %s", path.name, e)
            path.unlink(missing_ok=True)
            return None
        os.utime(path)  # most recently used
        return graph

    def put(self, key: str, graph: MetadataGraph) -> Path:
        path = self.path(key)
        save_snapshot(graph, path)
        self._prune()
        return path

    def _prune(self) -> None:
        snapshots = sorted(
            self.directory.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True
        )
        for old in snapshots[self.keep :]:
            old.unlink(missing_ok=True)
