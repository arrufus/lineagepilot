"""What scoring the readers of BI consumers shares (task 9.9): Looker, Lightdash and Power BI.

Each of these readers links what its files name to the dbt graph, so each is scored on the graph
it leaves, as the review and the Consumers view read it, not on its child process's JSON:

1. **The graph.** Each dbt project in the repository is indexed from its manifest
   (``dbt_files``), as the extension indexes it: a committed one the tool's ``targets.json``
   names, or the one ``dbt parse`` would write.
2. **The read.** The reader's scan runs over the label's folders, or its default, with the
   workspace at the repository's root. Its JSON goes through ``json`` once, as it comes from
   the child process, and the reader's linker adds it to the graph.
3. **Records.** The tool's ``tool.py`` turns each of its consumers into a record, from the graph
   and, where the graph does not say what the labels describe, from the read: the label ID it
   answers to, its file, the dbt nodes it reads, named as the labels name them, the dbt columns
   each of its fields reads, and the unknowns at it. Records from several dbt projects with the
   same ID are one record, which reads what any of them reads.
4. **Outcomes,** here, the same for the three tools. A label that expects ``resolved`` is
   ``correct`` when its record reads exactly the label's nodes: models and sources. Seeds and
   snapshots are compared apart, as ``other_nodes``, and columns apart too (``columns``), so
   neither changes what the miss rate means. A label that expects ``none`` is ``correct`` when no
   record reads a dbt node for it. A record that reads a dbt node where the label expects none is
   a false positive, as is one no label expects.

Columns: for each field a label maps to dbt columns, the reader is right when the field's columns,
followed through the tool's own fields, are the same set. A field that reads its tables whole has
no columns. The reasons a field is not right are counted.
"""

from __future__ import annotations

import json
import posixpath
import tempfile
from collections import Counter
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

import dbt_files

# Whose unknowns are the reader's: by the tool's origin
UNSURE = "UNSURE:"


def norm(path: str | None) -> str:
    text = (path or ".").replace("\\", "/").strip("/")
    text = posixpath.normpath(text) if text else "."
    return text


def in_repo(project: str, path: str | None) -> str | None:
    """A path the graph keeps relative to the dbt project, relative to the repository."""
    if path is None:
        return None
    return norm(posixpath.join(project, path)) if project != "." else norm(path)


def run_reader(
    root: Path,
    label: dict[str, Any],
    targets: Path,
    read: Callable[[Path, Path, Any, Path], dict[str, Any]],
    link: Callable[[Any, dict[str, Any]], Any],
    paths: Any,
    records: Callable[[Any, str, dict[str, Any]], list[dict[str, Any]]],
    origins: frozenset,
) -> dict[str, Any]:
    """Each dbt project's graph with the reader's read linked into it, as records, pooled, and
    the reader's unknowns about whole files, by file."""
    found = dbt_files.targets(targets)
    pooled: dict[str, dict[str, Any]] = {}
    file_unknowns: dict[str, list[str]] = {}
    notes: list[str] = []
    problems: list[str] = []
    files: set[str] = set()
    with tempfile.TemporaryDirectory() as scratch:
        for project in label.get("dbt_projects") or ["."]:
            project = norm(project)
            entry = dbt_files.entry_for(found, label["repo"], project)
            graph, manifest, written = dbt_files.index(root, project, entry, Path(scratch))
            notes += [f"{project}: {n}" for n in written]
            scan = json.loads(json.dumps(read(root / project, root, paths, manifest)))
            problems += [p for p in scan.get("problems") or [] if p not in problems]
            for group in (scan.get("files") or {}).values():
                if isinstance(group, list):
                    files.update(f for f in group if isinstance(f, str))
            link(graph, scan)
            for unresolved in graph.unresolved:
                if unresolved.evidence.origin not in origins:
                    continue
                if unresolved.subject in graph.nodes or unresolved.subject in graph.columns:
                    continue
                location = unresolved.evidence.location
                file = in_repo(project, location.path if location else None)
                if file is not None:
                    reasons = file_unknowns.setdefault(file, [])
                    if unresolved.reason[:300] not in reasons:
                        reasons.append(unresolved.reason[:300])
            for record in records(graph, project, scan):
                record["projects"] = [project]
                key = record["id"]
                if key in pooled:
                    _pool(pooled[key], record)
                else:
                    pooled[key] = record
    return {
        "root": root,
        "records": list(pooled.values()),
        "files": sorted(files),
        "problems": problems,
        "notes": notes,
        "file_unknowns": file_unknowns,
    }


def _pool(kept: dict[str, Any], other: dict[str, Any]) -> None:
    kept["projects"] += other["projects"]
    for key in ("nodes", "other_nodes"):
        kept[key] = sorted(set(kept[key]) | set(other[key]))
    kept["unknowns"] += [u for u in other["unknowns"] if u not in kept["unknowns"]]
    kept["unit_unknown"] = kept["unit_unknown"] or other["unit_unknown"]
    for field, reads in other.get("fields", {}).items():
        mine = kept.setdefault("fields", {}).setdefault(field, _empty_reads())
        mine["columns"] = sorted(
            set(map(tuple, mine["columns"])) | set(map(tuple, reads["columns"]))
        )
        mine["whole"] = sorted(set(mine["whole"]) | set(reads["whole"]))
        mine["no_column"] = mine["no_column"] or reads["no_column"]
    kept["status"] = status(kept)
    if kept["confidence"] is None:
        kept["confidence"] = other["confidence"]


def _empty_reads() -> dict[str, Any]:
    return {"columns": [], "whole": [], "no_column": False}


def status(record: dict[str, Any]) -> str:
    """``resolved`` when it reads a dbt node; ``unknown`` when the reader says what the unit
    itself reads cannot be known; else ``none``. An unknown at one of its fields only is about
    that field's columns, so it does not make the unit unknown, though it answers a label that
    expects an unknown."""
    if record["nodes"] or record["other_nodes"]:
        return "resolved"
    return "unknown" if record["unit_unknown"] else "none"


# The graph, as the labels name it


def dbt_name(graph: Any, node_id: str) -> str | None:
    """A dbt node as the labels name it: a model by its name, and a version of one as
    ``<name>.v<version>``, as its unique ID ends; a source as ``source:<source>.<table>``; a seed
    or snapshot as ``seed.<name>``. Anything else is None."""
    node = graph.nodes.get(node_id)
    if node is None:
        return None
    kind = node.kind.value
    if kind == "model":
        return node.name if node.version is None else f"{node.name}.v{node.version}"
    if kind == "source":
        source = (node.properties or {}).get("source_name") or node_id.split(".")[-2]
        return f"source:{source}.{node.name}"
    if kind in ("seed", "snapshot"):
        return f"{kind}.{node.name}"
    return None


def split_nodes(names: Iterable[str]) -> tuple[list[str], list[str]]:
    """Models and sources, then seeds and snapshots."""
    names = set(names)
    others = sorted(n for n in names if n.startswith(("seed.", "snapshot.")))
    return sorted(names - set(others)), others


def weakest(confidences: Iterable[str]) -> str | None:
    order = ("declared", "inferred", "heuristic")
    found = [c for c in confidences if c in order]
    return max(found, key=order.index) if found else None


def column_reads(graph: Any, column: str, tool: str) -> dict[str, Any]:
    """The dbt columns a field reads, followed through the tool's own fields; the dbt nodes it
    reads whole; and whether a column it names is not in the manifest."""
    from lineagepilot_core.graph.model import DBT_KINDS, EdgeKind

    reads = _empty_reads()
    columns: set[tuple[str, str]] = set()
    whole: set[str] = set()
    seen: set[str] = set()
    waiting = [column]
    while waiting:
        current = waiting.pop()
        if current in seen:
            continue
        seen.add(current)
        for unresolved in graph.unresolved_for(current):
            if "in the catalog or the docs" in unresolved.reason:
                reads["no_column"] = True
        for edge in graph.out_edges(current, (EdgeKind.CONSUMES,)):
            target = edge.downstream
            if target in graph.columns:
                owner = graph.nodes.get(graph.columns[target].node_id)
                if owner is None:
                    continue
                if owner.kind in DBT_KINDS:
                    name = dbt_name(graph, owner.id)
                    if name is not None:
                        columns.add((name, graph.columns[target].name.lower()))
                elif owner.tool == tool:
                    waiting.append(target)
            elif target in graph.nodes:
                node = graph.nodes[target]
                if node.kind in DBT_KINDS:
                    name = dbt_name(graph, target)
                    if name is not None:
                        whole.add(name)
    reads["columns"] = sorted(columns)
    reads["whole"] = sorted(whole)
    return reads


def unknowns_at(graph: Any, subjects: Iterable[str], origins: frozenset) -> list[dict[str, Any]]:
    found = []
    for subject in subjects:
        for unresolved in graph.unresolved_for(subject):
            if unresolved.evidence.origin in origins:
                found.append(
                    {
                        "subject": subject,
                        "reference": unresolved.reference,
                        "reason": unresolved.reason[:300],
                    }
                )
    return found


# Outcomes


def _expected_columns(value: Any) -> set[tuple[str, str]] | None:
    """A label's columns for a field: ``[{node, column}]``, one ``{node, column}``, or ``[]``.
    None when the label has a column it cannot name (``{node: null}``)."""
    items = value if isinstance(value, list) else [value]
    found = set()
    for item in items:
        if isinstance(item, dict):
            if not item.get("node") or not item.get("column"):
                return None
            found.add((str(item["node"]), str(item["column"]).lower()))
    return found


def exact(field: str, fields: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    return fields.get(field)


def score_columns(
    expected: dict[str, Any],
    record: dict[str, Any] | None,
    lookup: Callable[[str, dict[str, dict[str, Any]]], dict[str, Any] | None],
) -> dict[str, Any] | None:
    """How many of a label's fields with dbt columns the record reads the same columns for."""
    labelled = correct = 0
    reasons: Counter[str] = Counter()
    fields = (record or {}).get("fields") or {}
    for field, value in expected.items():
        wanted = _expected_columns(value)
        if not wanted:
            continue
        labelled += 1
        if record is None:
            reasons["the unit has no record"] += 1
            continue
        found = lookup(field, fields)
        if found is None:
            reasons["field not found"] += 1
            continue
        got = set(map(tuple, found["columns"]))
        if got == wanted:
            correct += 1
        elif not got and found["no_column"]:
            reasons["dbt column not in the manifest's docs (no catalog)"] += 1
        elif not got and found["whole"]:
            reasons["reads its tables whole"] += 1
        elif got < wanted and found["no_column"]:
            reasons["some dbt columns not in the manifest's docs (no catalog)"] += 1
        elif not got:
            reasons["no dbt column"] += 1
        else:
            reasons["different dbt columns"] += 1
    if not labelled:
        return None
    return {"labelled": labelled, "correct": correct, "reasons": dict(reasons)}


def base_id(label_id: str) -> str:
    """A label's ID without the ``@<file>`` that tells two declarations of one name apart."""
    return label_id.split("@", 1)[0]


def score(
    label: dict[str, Any],
    scan: dict[str, Any],
    record_id: Callable[[dict[str, Any]], str] = lambda entry: base_id(entry["id"]),
    lookup: Callable[[str, dict[str, dict[str, Any]]], dict[str, Any] | None] = exact,
    expected_fields: Callable[[dict[str, Any]], dict[str, Any]] = lambda entry: (
        entry.get("fields") or {}
    ),
) -> dict[str, Any]:
    """Each labelled link's outcome, what was found that no label expects, and counts."""
    records = {r["id"]: r for r in scan["records"]}
    used: set[str] = set()
    rows: list[dict[str, Any]] = []
    false_positives: list[dict[str, Any]] = []
    for entry in label["links"]:
        expected, others = split_nodes(entry.get("nodes") or [])
        expected_others = sorted(set(others) | set(entry.get("other_nodes") or []))
        row: dict[str, Any] = {
            "id": entry["id"],
            "file": entry["file"],
            "line": entry["line"],
            "unit": entry.get("unit"),
            "expect": entry["expect"],
            "unsure": str(entry.get("reason", "")).startswith(UNSURE),
        }
        key = record_id(entry)
        record = records.get(key)
        if record is not None:
            used.add(key)
            row["confidence"] = record["confidence"]
        if entry["expect"] == "none":
            if record is None or record["status"] == "none":
                row["outcome"] = "correct"
            elif record["status"] == "unknown":
                row.update(outcome="miss", reason="unknown where the label expects no read")
                row["detail"] = record["unknowns"][0]["reason"]
            else:
                row.update(
                    outcome="miss",
                    reason="linked where the label expects no read",
                    got=record["nodes"] + record["other_nodes"],
                )
                false_positives.append(brief(record, "the label expects no read"))
            rows.append(row)
            continue
        if entry["expect"] == "unknown":
            about_file = _file_unknown(scan, entry["file"])
            if record is not None and record["unknowns"]:
                row.update(outcome="unknown_legit", detail=record["unknowns"][0]["reason"])
            elif record is None and about_file is not None:
                row.update(outcome="unknown_legit", detail=about_file)
            elif record is not None and record["status"] == "resolved":
                row.update(
                    outcome="miss",
                    reason="resolved to a guess where only unknown is correct",
                    got=record["nodes"],
                )
            else:
                row.update(outcome="miss", reason="silently dropped: no record and no unknown")
            rows.append(row)
            continue
        row["expected_nodes"] = len(expected)
        if record is None:
            row.update(outcome="miss", reason=_absent(scan, entry))
        elif record["status"] != "resolved":
            row.update(
                outcome="miss",
                reason=record["status"] if record["status"] == "unknown" else "reads no dbt node",
            )
            if record["unknowns"]:
                row["detail"] = record["unknowns"][0]["reason"]
        elif record["nodes"] != expected:
            row.update(
                outcome="miss",
                reason="wrong node set",
                missing=sorted(set(expected) - set(record["nodes"])),
                extra=sorted(set(record["nodes"]) - set(expected)),
            )
        else:
            row["outcome"] = "correct"
        if record is not None and record["status"] == "resolved":
            row["other_nodes_match"] = record["other_nodes"] == expected_others
            if not row["other_nodes_match"]:
                row["other_nodes_diff"] = {
                    "missing": sorted(set(expected_others) - set(record["other_nodes"])),
                    "extra": sorted(set(record["other_nodes"]) - set(expected_others)),
                }
        columns = score_columns(expected_fields(entry), record, lookup)
        if columns is not None:
            row["columns"] = columns
        rows.append(row)
    left = [r for key, r in records.items() if key not in used]
    false_positives += [brief(r, "no label expects it") for r in left if r["status"] == "resolved"]
    return {
        "rows": rows,
        "false_positives": false_positives,
        "unexpected_unknown_links": [brief(r, None) for r in left if r["status"] == "unknown"],
        "stats": {
            "files_read": len(scan["files"]),
            "records": len(scan["records"]),
            "records_reading_no_dbt_node_unlabelled": sum(r["status"] == "none" for r in left),
            "problems": len(scan["problems"]),
            "files_with_unknowns": len(scan["file_unknowns"]),
            "manifest_notes": scan["notes"],
        },
    }


def _file_unknown(scan: dict[str, Any], file: str) -> str | None:
    """An unknown about a whole file, that file or one in its folder: a report's
    ``definition.pbir`` beside its pages, say. It answers a label there that expects unknown, as
    an unknown at a place does for the pipeline readers."""
    folder = posixpath.dirname(file)
    for path, reasons in scan.get("file_unknowns", {}).items():
        parent = posixpath.dirname(path)
        if path == file or (parent not in ("", ".") and (folder + "/").startswith(parent + "/")):
            return reasons[0]
    return None


def _absent(scan: dict[str, Any], entry: dict[str, Any]) -> str:
    if entry["file"] in scan.get("file_unknowns", {}):
        return "only an unknown about its file"
    return "not found: no record and no unknown"


def brief(record: dict[str, Any], why: str | None) -> dict[str, Any]:
    found = {
        "id": record["id"],
        "file": record.get("file"),
        "status": record["status"],
        "nodes": record["nodes"],
        "other_nodes": record["other_nodes"],
        "confidence": record["confidence"],
        "projects": record["projects"],
        "unknowns": record["unknowns"][:3],
    }
    if why:
        found["why"] = why
    return found
