"""What is particular to scoring the dlt reader (task 11.4; task 11.7 scores it; ../score.py runs
it).

The reader is scored on the graph it leaves, as the review and the Pipelines view read it, against
each dbt project's manifest (``../dbt_files.py`` and ``targets.json``). One server runs per dbt
project, so the workspace is read once for each project a label names, with that project as the
root and the repository as the workspace, and linked into that project's graph. What a unit does
is what it does in all of them: a source's ID names its project, so a link in the wrong project's
graph is a node the label does not list. Each repository is read with the default paths, the whole
workspace: no label names any others.

The units are the labels' (README.md). A ``dlt_table`` is a table one pipeline loads. Its lists:

- ``writes``: the dbt sources its ``loads`` edges reach, from a resource task of its pipeline. An
  edge is the table's when the source's identifier is the table's name; when several labels of
  the pipeline have that name, those whose dataset is the source's schema. An edge that names no
  labelled table is the table's whose resource is where the edge's evidence is, if only one is.
  Edges to dlt's own ``_dlt_*`` tables are no unit's, as the labels say, and are only counted;
- ``reads``: the dbt nodes its resource's ``consumes`` edges reach. The reader frozen makes none.

A ``dlt_dbt_run`` is a use of dlt's dbt runner: its ``runs`` are the nodes the runner's task
``orchestrates``, the task whose evidence is at the label's ``dlt.dbt.package(`` or run call.
Nodes that only a ``test()`` reaches, and ephemeral models, are listed apart (``only_tested``,
``ephemeral``), as the labels list what is built. Seeds and snapshots are compared apart, as
``other_nodes``, unless the label names nothing else.

A label's pipeline is the reader's pipeline of that name at its ``pipeline_file`` and
``pipeline_line``; else of that name; else at that place, so that one the reader names by its path
is still found; else the one that runs at its runs. The scorer reads the reader's choices as they
are: a table loaded by another pipeline, or in another project, is not the label's.

What the reader says is not known about a table is what it says on its resource's task; on its
pipeline at the label's places, on the label's runs and on its own resource, as the read records
them; and about one of its files as a whole. A runner's is what it says at the runner's places.
An unknown of a pipeline that touches no dbt is left out of the graph, so the user does not see
it: it answers no label, and the status counts it or not, as the linker counts what such a
pipeline did not read.

A link is **correct** when its lists are the label's. A label that expects ``none`` is correct
when nothing is linked to it and the graph says nothing is unknown about its resource. One that
expects ``unknown`` is answered by an unknown about it in the graph. Each miss has a reason taken
from what the reader said, in this order: an unknown in the graph; its run, whose destination the
reader says loads no table dbt reads; its table, found in its dataset but matched to no source; an
unknown left out of the graph, counted or not; its table found in another dataset; its resource
found with another table; its pipeline found with no run that loads it; nothing at all. A link
that no label expects is a false positive, and an unknown in the graph about no label's unit an
unexpected one.

Frozen on 22 December 2026 at bfa5058 (0.7.0's reader, after task 11.7's fixtures):
reader_sha256 09529a1ab56ccd7f2c4f9bc36772c16999352757a44d8e5dd0cb9fccff51ca40
"""

from __future__ import annotations

import json
import sys
import tempfile
from collections.abc import Iterable
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
if str(HERE.parent) not in sys.path:
    sys.path.insert(0, str(HERE.parent))

import bi  # noqa: E402
import dbt_files  # noqa: E402

# What decides the answer, under lineagepilot_core: the reader, its linker included, as the labels
# describe what it links, not only what it reads; the Databricks reader, whose bundles and names
# decide which files are dlthub's (D-v); the shared reading and matching code; the parsers it
# reads with; the dbt parser, whose graph it links to; the graph's model and IDs, and how
# identifiers are folded. More than may be needed, so that the freeze is strict.
HASH_FILES = (
    "readers/dlt/*.py",
    # D-v: which dlt a file imports takes the Databricks bundles' pipeline sources and names
    "readers/databricks/*.py",
    "readers/common/*.py",
    "readers/tools.py",
    "parsers/_json.py",
    "parsers/safe_json.py",
    "parsers/safe_yaml.py",
    "parsers/base.py",
    "parsers/data_flow_annotations.py",
    "parsers/dbt_semantic.py",
    "parsers/sql_parser.py",
    "parsers/dbt_parser.py",
    "parsers/dbt_config.py",
    "graph/ids.py",
    "graph/model.py",
    "graph/semantic.py",
    "steps.py",
)
# What the results are broken down by: the kind of resource a table's label names, or that the
# unit is a use of dlt's dbt runner
GROUP = "kind"
# Each repository's dbt projects' targets (../dbt_files.py)
TARGETS = HERE / "targets.json"

TABLE, RUNNER = "dlt_table", "dlt_dbt_run"
LISTS = ("writes", "reads", "runs")
SUMMARY = ("pipelines", "tasks", "links", "unknowns", "opaque_tasks", "unlinked")

UNKNOWN = "unknown"
WRONG = "wrong node set"
NOT_LOADED = "its run loads no table dbt reads"
UNMATCHED = "found, and matched to no dbt source"
OTHER_DATASET = "found in another dataset"
OTHER_TABLE = "found with another table name"
NO_RUN = "not found: its pipeline is read, and no run of it loads this table"
NOT_FOUND = "not found: no record and no unknown"
RUNNER_IDLE = "found, and linked to nothing, and no unknown"
COUNTED = "an unknown left out of the graph, and counted: its pipeline touches no dbt"
LEFT_OUT = "an unknown left out of the graph, and not counted: its pipeline touches no dbt"
LINKED_NONE = "linked where the label expects no link"
UNKNOWN_NONE = "unknown where the label expects no link"
GUESS = "resolved to a guess where only unknown is correct"
DROPPED = "silently dropped: no link and no unknown"


# Scanning


def _scan(root: Path, label: dict[str, Any], paths: Any) -> dict[str, Any]:
    """What the reader links in each dbt project's graph, and what it read."""
    from lineagepilot_core.readers.dlt.link import link_dlt
    from lineagepilot_core.readers.dlt.scan import scan_dlt

    found = dbt_files.targets(TARGETS)
    out: dict[str, Any] = {
        "claims": [],
        "unknowns": [],
        "tasks": {},
        "in_graph": set(),
        "pipelines": [],
        "projects": {},
        "notes": [],
        "problems": [],
        "files": set(),
    }
    with tempfile.TemporaryDirectory() as scratch:
        for project in label.get("dbt_projects") or ["."]:
            project = bi.norm(project)
            entry = dbt_files.entry_for(found, label["repo"], project)
            graph, manifest, notes = dbt_files.index(root, project, entry, Path(scratch))
            out["notes"] += [f"{project}: {n}" for n in notes]
            # Through JSON, as it comes from the child process
            scan = json.loads(json.dumps(scan_dlt(root / project, root, paths, manifest=manifest)))
            summary = link_dlt(graph, scan)
            out["projects"][project] = {name: getattr(summary, name) for name in SUMMARY}
            out["problems"] += [p for p in scan["problems"] if p not in out["problems"]]
            out["files"] |= set(scan["files"]["python"])
            out["pipelines"] += scan["pipelines"]
            _read_graph(graph, project, out)
    return out


def _read_graph(graph: Any, project: str, out: dict[str, Any]) -> None:
    """The dlt part of one project's graph: each edge from a task, each task's place, and each
    unknown, with paths in the repository and lines from 1, as the labels write them."""
    from lineagepilot_core.graph.model import DLT, EdgeKind, NodeKind
    from lineagepilot_core.readers.dlt.link import DLT_ORIGINS, OWN

    lists = {EdgeKind.LOADS: "writes", EdgeKind.CONSUMES: "reads", EdgeKind.ORCHESTRATES: "runs"}
    seen = {(c["list"], c["task"], c["node"]) for c in out["claims"]}
    for node in list(graph.nodes.values()):
        if node.tool != DLT:
            continue
        if node.kind is NodeKind.PIPELINE:
            out["in_graph"].add(node.id)
            continue
        pipeline = f"{DLT}:{node.properties['pipeline']}"
        place = (bi.in_repo(project, node.file_path), node.properties["line"] + 1)
        out["tasks"][node.id] = {"pipeline": pipeline, "name": node.name, "place": place}
        for edge in graph.out_edges(node.id):
            into = lists.get(edge.kind)
            if into is None or (into, node.id, edge.downstream) in seen:
                continue
            seen.add((into, node.id, edge.downstream))
            target = graph.nodes.get(edge.downstream)
            parts = _relation(target)
            out["claims"].append(
                {
                    "list": into,
                    "project": project,
                    "pipeline": pipeline,
                    "task": node.id,
                    "name": node.name,
                    "place": place,
                    "places": sorted(
                        {_where(project, e.location) for e in edge.evidence if e.location}
                    ),
                    "node": edge.downstream,
                    "table": parts[-1] if parts else None,
                    "schema": parts[-2] if len(parts) > 1 else None,
                    "how": edge.transformation,
                    "confidence": edge.confidence.value,
                    "own": edge.transformation == OWN,
                    "ephemeral": target is not None and target.materialization == "ephemeral",
                }
            )
    for unknown in graph.unresolved:
        if unknown.evidence.origin not in DLT_ORIGINS:
            continue
        file, line = _where(project, unknown.evidence.location)
        record = {
            "subject": unknown.subject,
            "node": unknown.subject in graph.nodes,
            "file": file,
            "line": line,
            "reference": unknown.reference,
            "reason": unknown.reason[:300],
        }
        if record not in out["unknowns"]:
            out["unknowns"].append(record)


def _relation(node: Any) -> list[str]:
    """A dbt node's relation, its parts folded as the graph folds them; its name if it has none."""
    if node is None:
        return []
    if node.relation_id:
        return node.relation_id.removeprefix("relation:").split(".")
    return [node.name.lower()]


def _where(project: str, location: Any) -> tuple[str | None, int | None]:
    if location is None:
        return None, None
    return bi.in_repo(project, location.path), (location.start_line or 0) + 1


def _default_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    from lineagepilot_core.readers.dlt.discovery import DEFAULT_PATHS

    return _scan(root, label, DEFAULT_PATHS)


SCANS = {"default_paths": _default_paths}


# A label's places and the reader's records of it


def _fold(value: Any) -> str | None:
    return value.casefold() if isinstance(value, str) else None


def _place(file: Any, line: Any) -> tuple[str, int] | None:
    if not isinstance(file, str) or not file or not isinstance(line, int):
        return None
    return bi.norm(file), line


def _resource(entry: dict[str, Any]) -> tuple[str, int] | None:
    """Where a table's resource is, or a runner's ``dlt.dbt.package(`` call."""
    return _place(entry.get("file"), entry.get("line"))


def _runs_at(entry: dict[str, Any]) -> set[tuple[str, int]]:
    """Where a unit's runs are: its run and the others that load the same table."""
    found = {_place(entry.get("run_file"), entry.get("run_line"))}
    for other in entry.get("other_runs") or []:
        if isinstance(other, dict):
            found.add(_place(other.get("file"), other.get("line")))
    return {p for p in found if p is not None}


def _pipeline_at(entry: dict[str, Any]) -> tuple[str, int] | None:
    return _place(entry.get("pipeline_file"), entry.get("pipeline_line"))


def _all_places(entry: dict[str, Any]) -> set[tuple[str, int]]:
    found = {_resource(entry), _pipeline_at(entry), *_runs_at(entry)}
    return {p for p in found if p is not None}


def _files(entry: dict[str, Any]) -> set[str]:
    return {file for file, _ in _all_places(entry)}


def matched_pipelines(entry: dict[str, Any], pipelines: list[dict[str, Any]]) -> list[dict]:
    """The reader's pipelines that are a label's: its name at its place, else its name, else its
    place, else the one that runs at its runs. The reader keeps one pipeline for each name, at its
    first ``dlt.pipeline(`` call, as dlt keeps one state for them."""
    name, at, runs_at = entry.get("pipeline_name"), _pipeline_at(entry), _runs_at(entry)
    both = [p for p in pipelines if p["key"] == name and (p["file"], p["line"]) == at]
    named = [p for p in pipelines if p["key"] == name]
    placed = [p for p in pipelines if (p["file"], p["line"]) == at]
    ran = [
        p
        for p in pipelines
        for run in [*(p.get("runs") or []), *(p.get("runners") or [])]
        if (run.get("file"), run.get("line")) in runs_at
    ]
    return both or named or placed or ran


def _pipeline_ids(records: Iterable[dict[str, Any]]) -> set[str]:
    from lineagepilot_core.graph.ids import pipeline_node_id
    from lineagepilot_core.graph.model import DLT

    return {pipeline_node_id(DLT, p["key"]) for p in records}


def _tables_found(entry: dict[str, Any], records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The reader's tables in a label's pipeline that may be its own (``_mine``), each with the
    run that loads it and whether it has the label's name."""
    table = _fold(entry.get("table_name"))
    found: list[dict[str, Any]] = []
    for pipeline in records:
        for run in pipeline.get("runs") or []:
            for out in run.get("resources") or []:
                same_table = table is not None and _fold(out.get("table")) == table
                record = {"out": out, "run": run, "same_table": same_table}
                if _mine(entry, out) and record not in found:
                    found.append(record)
    return found


def _runs_found(
    entry: dict[str, Any], records: list[dict[str, Any]], tables: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """The reader's runs of a label's pipeline at its runs, and those that load its table."""
    at = _runs_at(entry)
    found = [
        run
        for pipeline in records
        for run in pipeline.get("runs") or []
        if (run.get("file"), run.get("line")) in at
    ]
    return found + [t["run"] for t in tables if t["run"] not in found]


def _runners_found(entry: dict[str, Any], pipelines: list[dict[str, Any]]) -> list[dict]:
    at = _all_places(entry)
    return [
        runner
        for pipeline in pipelines
        for runner in pipeline.get("runners") or []
        if (runner.get("file"), runner.get("line")) in at
    ]


def _mine(entry: dict[str, Any], out: dict[str, Any]) -> bool:
    """Whether a resource the reader read is a table label's: by its name, its place or its
    table."""
    resource, table = entry.get("resource"), _fold(entry.get("table_name"))
    return (
        (isinstance(resource, str) and out.get("resource") == resource)
        or (out.get("file"), out.get("line")) == _resource(entry)
        or (table is not None and _fold(out.get("table")) == table)
    )


def _said(
    entry: dict[str, Any], records: list[dict[str, Any]]
) -> Iterable[tuple[str, dict[str, Any], dict[str, Any], bool]]:
    """The unknowns the reader gave about a table: its pipeline's at the label's places, those of
    its runs at the label's runs, and its own resource's. Each with whether the status counts it
    when the pipeline is left out of the graph, as the linker counts what such a pipeline did not
    read: a pipeline's own are not counted, a run's when the run says what it did not read, and a
    resource's always."""
    at, runs_at = _all_places(entry), _runs_at(entry)
    for pipeline in records:
        for unknown in pipeline.get("unknowns") or []:
            if (unknown.get("file"), unknown.get("line")) in at:
                yield "pipeline", pipeline, unknown, False
        for run in pipeline.get("runs") or []:
            if (run.get("file"), run.get("line")) in runs_at:
                opaque = run.get("opaque")
                for unknown in run.get("unknowns") or []:
                    yield "run", pipeline, unknown, isinstance(opaque, int) and opaque > 0
            for out in run.get("resources") or []:
                if _mine(entry, out):
                    for unknown in out.get("unknowns") or []:
                        yield "resource", pipeline, unknown, True


def unknowns_about(
    entry: dict[str, Any], records: list[dict[str, Any]], tasks: set[str], scan: dict[str, Any]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """What the reader said is not known about a unit: in the graph on its own task (``own``), in
    the graph on its pipeline, run or file (``around``), and in pipelines it left out of every
    graph (``left``), with whether the status counts each. A runner's are those at its places."""
    from lineagepilot_core.graph.ids import pipeline_node_id
    from lineagepilot_core.graph.model import DLT

    graph = scan["unknowns"]
    if entry.get("unit") == RUNNER:
        at = _all_places(entry)
        return [u for u in graph if u["node"] and (u["file"], u["line"]) in at], [], []
    subjects = _pipeline_ids(records) | tasks
    own = [u for u in graph if u["node"] and u["subject"] in tasks]
    around = [u for u in graph if not u["node"] and u["file"] in _files(entry)]
    left: list[dict[str, Any]] = []
    for level, pipeline, unknown, counted in _said(entry, records):
        place = (unknown.get("file"), unknown.get("line"))
        if pipeline_node_id(DLT, pipeline["key"]) in scan["in_graph"]:
            into = own if level == "resource" else around
            for shown in graph:
                there = (shown["file"], shown["line"]) == place
                if shown["node"] and shown["subject"] in subjects and there:
                    if shown not in own and shown not in around:
                        into.append(shown)
            continue
        record = {"reason": str(unknown.get("reason", ""))[:300], "counted": counted}
        if record not in left:
            left.append(record)
    return own, around, left


# Matching what the reader links to the labels


def attribute(
    entries: list[dict[str, Any]], ids: list[set[str]], claims: list[dict[str, Any]]
) -> tuple[list[list[dict[str, Any]]], list[dict[str, Any]]]:
    """Each label's edges, and those that are no label's. dlt's own tables are neither."""
    given: list[list[dict[str, Any]]] = [[] for _ in entries]
    left: list[dict[str, Any]] = []
    tables = [i for i, e in enumerate(entries) if e.get("unit") == TABLE]
    runners = [i for i, e in enumerate(entries) if e.get("unit") == RUNNER]
    for claim in claims:
        if claim["own"]:
            continue
        evidence = set(claim["places"])
        mine = [i for i in tables if claim["pipeline"] in ids[i]]
        if claim["list"] == "runs":
            found = [i for i in runners if evidence & _all_places(entries[i])]
            if not found:
                found = [i for i in runners if claim["pipeline"] in ids[i]]
                found = found if len(found) == 1 else []
        elif claim["list"] == "writes":
            table, schema = _fold(claim["table"]), _fold(claim["schema"])
            found = [i for i in mine if _fold(entries[i].get("table_name")) == table]
            if len(found) > 1:
                same = [i for i in found if _fold(entries[i].get("dataset_name")) == schema]
                found = same or found
            if not found:
                found = [i for i in mine if _resource(entries[i]) in evidence]
                found = found if len(found) == 1 else []
        else:
            found = [
                i
                for i in mine
                if claim["name"] == entries[i].get("resource")
                or _resource(entries[i]) in evidence | {claim["place"]}
            ]
        for i in found:
            given[i].append(claim)
        if not found:
            left.append(claim)
    return given, left


def _tested(pipelines: list[dict[str, Any]]) -> dict[str, set[str]]:
    """The nodes that only a runner's ``test()`` reaches, by the runner's task."""
    from lineagepilot_core.graph.ids import pipeline_node_id, task_node_id
    from lineagepilot_core.graph.model import DLT

    built: dict[str, set[str]] = {}
    tested: dict[str, set[str]] = {}
    for pipeline in pipelines:
        for runner in pipeline.get("runners") or []:
            folder = runner.get("folder") or "package"
            task = task_node_id(pipeline_node_id(DLT, pipeline["key"]), f"dbt:{folder}")
            for link in runner.get("runs") or []:
                into = tested if link.get("dbt_command") == "test" else built
                into.setdefault(task, set()).update(link.get("resolved_nodes") or [])
    return {task: nodes - built.get(task, set()) for task, nodes in tested.items()}


def _lists(claims: list[dict[str, Any]], tested: dict[str, set[str]]) -> dict[str, Any]:
    """What a unit's edges reach, by list, with what is only tested and the ephemeral models
    taken out of ``runs``."""
    got: dict[str, Any] = {name: set() for name in LISTS}
    only_tested, ephemeral = set(), set()
    for claim in claims:
        node = claim["node"]
        if claim["list"] == "runs" and node in tested.get(claim["task"], set()):
            only_tested.add(node)
        elif claim["list"] == "runs" and claim["ephemeral"]:
            ephemeral.add(node)
        else:
            got[claim["list"]].add(node)
    return {
        **{name: sorted(nodes) for name, nodes in got.items()},
        "only_tested": sorted(only_tested - got["runs"]),
        "ephemeral": sorted(ephemeral - got["runs"]),
    }


def _others(names: Iterable[str]) -> set[str]:
    return {n for n in names if n.startswith(("seed.", "snapshot."))}


def differences(
    wanted: dict[str, list[str]], got: dict[str, Any]
) -> tuple[dict[str, dict[str, list[str]]], dict[str, dict[str, list[str]]]]:
    """Where a unit's lists are not the label's: in what decides the outcome, and in the seeds and
    snapshots, unless the label names nothing else in that list."""
    wrong: dict[str, dict[str, list[str]]] = {}
    others: dict[str, dict[str, list[str]]] = {}
    for name in LISTS:
        want, have = set(wanted[name]), set(got[name])
        if want and want == _others(want):
            if want != have:
                wrong[name] = _diff(want, have)
            continue
        if want - _others(want) != have - _others(have):
            wrong[name] = _diff(want - _others(want), have - _others(have))
        if _others(want) != _others(have):
            others[name] = _diff(_others(want), _others(have))
    return wrong, others


def _diff(want: set[str], have: set[str]) -> dict[str, list[str]]:
    return {"missing": sorted(want - have), "extra": sorted(have - want)}


def _shown(got: dict[str, Any]) -> dict[str, list[str]]:
    return {k: got[k] for k in (*LISTS, "only_tested", "ephemeral") if got[k]}


# Scoring


def score(label: dict[str, Any], scan: dict[str, Any]) -> dict[str, Any]:
    """Each labelled link's outcome, what was found that no label expects, and counts."""
    entries = label["links"]
    pipelines = scan["pipelines"]
    records = [matched_pipelines(entry, pipelines) for entry in entries]
    ids = [_pipeline_ids(found) for found in records]
    given, left = attribute(entries, ids, scan["claims"])
    tested = _tested(pipelines)
    out_of_scope = {
        bi.norm(o.get("file")) for o in label.get("out_of_scope") or [] if o.get("file")
    }
    rows: list[dict[str, Any]] = []
    false_positives: list[dict[str, Any]] = []
    answered: list[dict[str, Any]] = []
    for entry, found, pipeline_ids, claims in zip(entries, records, ids, given, strict=True):
        tasks = {
            task
            for task, about in scan["tasks"].items()
            if about["pipeline"] in pipeline_ids
            and (about["name"] == entry.get("resource") or about["place"] == _resource(entry))
        }
        own, around, left_out = unknowns_about(entry, found, tasks, scan)
        answered += own + around
        row = _row(entry, found, claims, tested, (own, around, left_out), scan)
        rows.append(row)
        if row.get("reason") == LINKED_NONE:
            brief = _brief(entry["unit"], entry["id"], claims, out_of_scope)
            why = "the label expects no link"
            false_positives.append({**brief, "links": row["got"], "why": why})
    return {
        "rows": rows,
        "false_positives": false_positives + _unlabelled(left, tested, out_of_scope),
        "unexpected_unknown_links": _unexpected(scan["unknowns"], answered),
        "stats": {
            "pipelines_read": len({(p["key"], p["file"], p["line"]) for p in pipelines}),
            "pipelines_in_graph": len(scan["in_graph"]),
            "python_files": len(scan["files"]),
            "dlt_own_tables_linked": len(
                {(c["task"], c["node"]) for c in scan["claims"] if c["own"]}
            ),
            "reader_summary": scan["projects"],
            "problems": len(scan["problems"]),
            "manifest_notes": scan["notes"],
        },
    }


def _row(
    entry: dict[str, Any],
    found: list[dict[str, Any]],
    claims: list[dict[str, Any]],
    tested: dict[str, set[str]],
    unknowns: tuple[list[dict[str, Any]], ...],
    scan: dict[str, Any],
) -> dict[str, Any]:
    """One label's outcome, with the reason for a miss."""
    own, around, left = unknowns
    unit = entry.get("unit")
    row: dict[str, Any] = {
        "id": entry["id"],
        "unit": unit,
        "file": entry.get("file"),
        "line": entry.get("line"),
        "kind": RUNNER if unit == RUNNER else entry.get("resource_kind") or TABLE,
        "expect": entry["expect"],
        "unsure": str(entry.get("notes") or "").startswith(bi.UNSURE),
    }
    got = _lists(claims, tested)
    linked = bool(claims)
    about = own or around
    if entry["expect"] == "none":
        if linked:
            row.update(outcome="miss", reason=LINKED_NONE, got=_shown(got))
        elif own:
            row.update(outcome="miss", reason=UNKNOWN_NONE, detail=own[0]["reason"])
        else:
            row["outcome"] = "correct"
            if around:
                row["also_unknown"] = around[0]["reason"]
        return row
    if entry["expect"] == "unknown":
        if about:
            row.update(outcome="unknown_legit", detail=about[0]["reason"])
        elif linked:
            row.update(outcome="miss", reason=GUESS, got=_shown(got))
        elif left:
            row.update(outcome="miss", reason=_not_shown(left), detail=left[0]["reason"])
        else:
            row.update(outcome="miss", reason=DROPPED)
        return row
    wanted = {name: sorted(entry.get(name) or []) for name in LISTS}
    row["expected_nodes"] = sum(len(names) for names in wanted.values())
    for apart in ("only_tested", "ephemeral"):
        if got[apart]:
            row[apart] = got[apart]
    if linked:
        wrong, others = differences(wanted, got)
        row["other_nodes_match"] = not others
        if others:
            row["other_nodes_diff"] = others
        if about:
            row["also_unknown"] = about[0]["reason"]
        if wrong:
            row.update(outcome="miss", reason=WRONG, wrong=wrong)
        else:
            row.update(outcome="correct", confidence=bi.weakest(c["confidence"] for c in claims))
        return row
    if unit == RUNNER:
        runners = _runners_found(entry, scan["pipelines"])
        if own:
            row.update(outcome="miss", reason=UNKNOWN, detail=own[0]["reason"])
        elif runners and not any(wanted.values()):
            row["outcome"] = "correct"
        else:
            row.update(outcome="miss", reason=RUNNER_IDLE if runners else NOT_FOUND)
        return row
    row.update(outcome="miss", **_why_unlinked(entry, found, about, left))
    return row


def _why_unlinked(
    entry: dict[str, Any],
    found: list[dict[str, Any]],
    about: list[dict[str, Any]],
    left: list[dict[str, Any]],
) -> dict[str, Any]:
    """Why a table the label expects to be linked is not, from what the reader said of it."""
    tables = _tables_found(entry, found)
    runs = _runs_found(entry, found, tables)
    dataset = _fold(entry.get("dataset_name"))
    unloaded = [r for r in runs if isinstance(r.get("unlinked"), str)]
    # Found as the label has it, in a run whose destination dbt may read
    exact = [
        t
        for t in tables
        if t["same_table"]
        and _fold(t["out"].get("dataset")) == dataset
        and t["run"] not in unloaded
    ]
    elsewhere = [t for t in tables if t["same_table"] and t not in exact]
    renamed = [t for t in tables if not t["same_table"]]
    shown = [_table(t) for t in tables[:3]]
    if about:
        return {"reason": UNKNOWN, "detail": about[0]["reason"]}
    if unloaded and not exact:
        return {"reason": NOT_LOADED, "detail": unloaded[0]["unlinked"], "found": shown}
    if exact:
        return {"reason": UNMATCHED, "found": [_table(t) for t in exact[:3]]}
    if left:
        return {"reason": _not_shown(left), "detail": left[0]["reason"], "found": shown}
    if elsewhere:
        return {"reason": OTHER_DATASET, "found": [_table(t) for t in elsewhere[:3]]}
    if renamed:
        return {"reason": OTHER_TABLE, "found": [_table(t) for t in renamed[:3]]}
    return {"reason": NO_RUN if found else NOT_FOUND}


def _table(found: dict[str, Any]) -> dict[str, Any]:
    out, run = found["out"], found["run"]
    return {
        "resource": out.get("resource"),
        "dataset": out.get("dataset"),
        "table": out.get("table"),
        "run": f"{run.get('file')}:{run.get('line')}",
    }


def _not_shown(left: list[dict[str, Any]]) -> str:
    return COUNTED if any(u["counted"] for u in left) else LEFT_OUT


def _brief(
    unit: str, unit_id: str, claims: list[dict[str, Any]], out_of_scope: set[str]
) -> dict[str, Any]:
    first = claims[0]
    found: dict[str, Any] = {
        "unit": unit,
        "id": unit_id,
        "task": first["task"],
        "file": first["place"][0],
        "line": first["place"][1],
        "projects": sorted({c["project"] for c in claims}),
        "confidence": bi.weakest(c["confidence"] for c in claims),
        "how": sorted({c["how"] for c in claims if c["how"]}),
    }
    files = {first["place"][0]} | {file for c in claims for file, _ in c["places"]}
    if files & out_of_scope:
        found["in_out_of_scope_file"] = True
    return found


def _unlabelled(
    left: list[dict[str, Any]], tested: dict[str, set[str]], out_of_scope: set[str]
) -> list[dict[str, Any]]:
    """The links no label is about: a table's by its pipeline and table, a runner's and a
    resource's reads by its task."""
    groups: dict[tuple[str, ...], list[dict[str, Any]]] = {}
    for claim in left:
        table = (claim["table"] or "") if claim["list"] == "writes" else ""
        key = (claim["list"], claim["task"], table)
        groups.setdefault(key, []).append(claim)
    found = []
    for (name, _, table), claims in groups.items():
        first = claims[0]
        if name == "runs":
            unit, unit_id = RUNNER, f"dlt_dbt:{first['place'][0]}:{first['place'][1]}"
        elif name == "writes":
            pipeline = first["pipeline"].partition(":")[2]
            unit, unit_id = TABLE, f"dlt_table:{pipeline}.{first['schema']}.{table}"
        else:
            unit, unit_id = TABLE, f"dlt_table:{first['task'].partition(':')[2]}"
        found.append(
            {
                **_brief(unit, unit_id, claims, out_of_scope),
                "links": _shown(_lists(claims, tested)),
                "why": "no label expects it",
            }
        )
    return found


def _unexpected(
    unknowns: list[dict[str, Any]], answered: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """The graph's unknowns that are about no label's unit."""
    found = []
    for unknown in unknowns:
        brief = {k: unknown[k] for k in ("subject", "file", "line", "reference", "reason")}
        if unknown not in answered and brief not in found:
            found.append(brief)
    return found
