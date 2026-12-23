"""What is particular to scoring the Databricks reader (task 10.9; ../score.py runs it).

The reader is scored on the graph it leaves, as the review and the Pipelines view read it, against
each dbt project's manifest (``../dbt_files.py`` and ``targets.json``). The units are the labels'
(README.md): ``job_task`` is a task of a bundle's job, and ``pipeline_table`` a dataset of one of
its pipelines. A unit is the same one when its ``databricks.yml``, its job or pipeline and its own
key agree; a dataset also when its name alone does, as the reader keeps the schema it is written
with.

What a unit does is three lists, each compared with the label's:

- ``runs``: the dbt nodes its dbt commands build, its ``orchestrates`` edges. The labels list only
  what is built (``repos.json``, ``conventions``), so two kinds of node that the reader links to as
  well are left out of the comparison, and listed beside it: those that only a ``dbt test`` is
  linked to (``only_tested``), and ephemeral models, which dbt selects and never builds
  (``ephemeral``);
- ``reads``: the dbt nodes and sources whose tables its code reads, its ``consumes`` edges;
- ``writes``: the sources whose tables it writes, its ``loads`` edges. A table dbt itself builds
  is there too when the reader says the unit writes it: no label has one.

A ``pipeline_task`` reads and writes what the datasets of the pipeline it refreshes do, as its label
does: the reader links the task to the pipeline, and the pipeline's datasets to the tables. A
``run_job_task`` runs, reads and writes what the tasks of the job it runs do, as the convention the
fresh corpus added labels it: the reader makes each of them ``part_of`` it. That rule was added on
22 December 2026, after the fresh corpus was first scored, with the reader's change (LP-yn14).
Before it, the scorer counted only a unit's own edges, and a ``run_job_task`` has none.

A link is **correct** when the models and sources of all three are the label's. Seeds, snapshots
and functions are compared apart, as ``other_nodes``, so a wrong one is reported without changing
what the miss rate means; a list in which the label names nothing else is compared by them. A
label that expects ``resolved`` with every list empty is a task that runs dbt and builds nothing:
it is correct when the reader says the task runs dbt, and nothing is unknown.

A label that expects ``none`` is correct when the reader links the unit to nothing and says nothing
is unknown. A task whose code is not read claims nothing: it is right where a label expects
``none``, and a miss where one expects a link. Its reason says whether the status counts the task,
or says nothing of it, as the reader that was frozen did when its job was left out. An unknown on
a whole job or pipeline answers a label there that expects ``unknown``; it is no unit's, so it is
otherwise counted.

A label is about one dbt project, and the server reads one at a time, so a link is compared in the
graph of the label's project; what the unit links to in another project's is ``also_linked_in``.
A label that expects ``none`` is about every project.

Each repository is read once, with the default paths, the whole workspace: no label names any
others.

Frozen on 16 December 2026 at f6e40a4 (0.6.0's reader, after task 10.9's fixtures):
reader_sha256 ca356130e9605aa5de9b96f238efe6b70971ae9bdc2ea180484c2acb62744ae4
"""

from __future__ import annotations

import json
import posixpath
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
# describe what it links, not only what it reads; the shared reading and matching code; the
# parsers it reads YAML, JSON, SQL and Jinja with; the dbt parser, whose graph it links to; and how
# identifiers are folded. More than may be needed, so that the freeze is strict.
# Since LP-5hw it also holds every parser and rule these import, and what those import
# (test_corpus_score.py checks it), so results scored before then have other hashes.
HASH_FILES = (
    "readers/databricks/*.py",
    "readers/common/*.py",
    "parsers/safe_yaml.py",
    "parsers/_json.py",
    "parsers/data_flow_annotations.py",
    "parsers/sql_lineage.py",
    "parsers/sql_parser.py",
    "parsers/dbt_parser.py",
    "parsers/dbt_config.py",
    "graph/ids.py",
    "parsers/base.py",
    "parsers/dbt_semantic.py",
)
# What the results are broken down by: a job task's type, or that it is a pipeline's dataset
GROUP = "type"
# Each repository's dbt projects' targets (../dbt_files.py)
TARGETS = HERE / "targets.json"

JOB_TASK, PIPELINE_TABLE = "job_task", "pipeline_table"
LISTS = ("runs", "reads", "writes")
COUNTED = "its code is not read: counted only"
LEFT_OUT = "its code is not read, and nothing says so: its job is left out, as it touches no dbt"


def _unread(task: dict[str, Any], in_graph: bool) -> bool:
    """Whether a task's code was not read and no unknown says so. The unknowns of a job that is
    left out are not said."""
    return task.get("opaque") is True or (not in_graph and bool(task.get("unknowns")))


def _scan(root: Path, label: dict[str, Any], paths: Any) -> dict[str, Any]:
    """Each unit the reader found, with what it links to in each dbt project's graph."""
    from lineagepilot_core.readers.databricks.link import link_databricks
    from lineagepilot_core.readers.databricks.scan import scan_databricks

    found = dbt_files.targets(TARGETS)
    units: dict[tuple[str, ...], dict[str, Any]] = {}
    out: dict[str, Any] = {"files": [], "problems": [], "notes": [], "file_unknowns": {}}
    with tempfile.TemporaryDirectory() as scratch:
        for project in label.get("dbt_projects") or ["."]:
            project = bi.norm(project)
            entry = dbt_files.entry_for(found, label["repo"], project)
            graph, manifest, notes = dbt_files.index(root, project, entry, Path(scratch))
            out["notes"] += [f"{project}: {n}" for n in notes]
            # Through JSON, as it comes from the child process
            scan = json.loads(
                json.dumps(scan_databricks(root / project, root, paths, manifest=manifest))
            )
            link_databricks(graph, scan)
            out["problems"] += [p for p in scan["problems"] if p not in out["problems"]]
            out["files"] = sorted({*out["files"], *scan["files"]["bundles"]})
            for unknown in scan["unknowns"]:
                reasons = out["file_unknowns"].setdefault(unknown["file"], [])
                if unknown["reason"][:300] not in reasons:
                    reasons.append(unknown["reason"][:300])
            for unit in _units(graph, scan):
                key = tuple(unit[k] for k in ("bundle", "unit", "parent", "name"))
                kept = units.setdefault(key, {**unit, "projects": {}})
                kept["projects"][project] = unit["state"]
    for unit in units.values():
        unit.pop("state")
    return {"root": root, "records": list(units.values()), **out}


def _units(graph: Any, scan: dict[str, Any]) -> Iterable[dict[str, Any]]:
    from lineagepilot_core.graph.ids import pipeline_node_id, task_node_id

    bundles = {b["id_name"]: b["file"] for b in scan["bundles"]}
    unread = sum(
        _unread(
            task, pipeline_node_id("databricks", job["bundle"], "job", job["key"]) in graph.nodes
        )
        for job in scan["jobs"]
        for task in job["tasks"]
    )
    counts_all = graph.readers["databricks"].opaque_tasks >= unread
    records = _records(scan)
    for unit, resources, children, part in (
        (JOB_TASK, scan["jobs"], "tasks", "job"),
        (PIPELINE_TABLE, scan["pipelines"], "datasets", "pipeline"),
    ):
        for resource in resources:
            parent = pipeline_node_id("databricks", resource["bundle"], part, resource["key"])
            for child in resource[children]:
                if not child["key"]:
                    continue
                yield {
                    "unit": unit,
                    "bundle": bundles[resource["bundle"]],
                    "parent": resource["key"],
                    "name": child["key"],
                    "type": child["type"] if unit == JOB_TASK else PIPELINE_TABLE,
                    "file": child["file"],
                    "line": child["line"],
                    "state": {
                        **_state(
                            graph, parent, task_node_id(parent, child["key"]), child, scan, records
                        ),
                        "unread": unit == JOB_TASK and _unread(child, parent in graph.nodes),
                        "counted": parent in graph.nodes or counts_all,
                    },
                }


def _state(
    graph: Any,
    parent: str,
    node_id: str,
    child: dict[str, Any],
    scan: dict[str, Any],
    records: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """What a unit does in one dbt project's graph. One that is not in the graph does nothing."""
    from lineagepilot_core.readers.databricks.link import DATABRICKS_ORIGINS

    lists, confidences, links = _done(graph, node_id, child, scan, records, set())
    unknowns = bi.unknowns_at(graph, [node_id], DATABRICKS_ORIGINS)
    linked = any(lists.values())
    built, tested = (
        {n for link in links if (link["dbt_command"] == "test") is test for n in _nodes(link)}
        for test in (False, True)
    )
    only_tested = {bi.dbt_name(graph, n) for n in tested - built} & lists["runs"]
    ephemeral = {
        graph.nodes[n].name
        for n in built
        if n in graph.nodes and graph.nodes[n].materialization == "ephemeral"
    } & lists["runs"]
    lists["runs"] -= only_tested | ephemeral
    return {
        **{name: sorted(found) for name, found in lists.items()},
        "only_tested": sorted(only_tested),
        "ephemeral": sorted(ephemeral),
        "status": "resolved" if linked else "unknown" if unknowns else "none",
        "confidence": bi.weakest(confidences),
        "unknowns": unknowns,
        "parent_unknowns": bi.unknowns_at(graph, [parent], DATABRICKS_ORIGINS),
        "runs_dbt": child.get("dbt") is True,
    }


def _done(
    graph: Any,
    node_id: str,
    child: dict[str, Any] | None,
    scan: dict[str, Any],
    records: dict[str, dict[str, Any]],
    seen: set[str],
) -> tuple[dict[str, set[str]], list[str], list[dict[str, Any]]]:
    """What a unit does, by list, how sure each edge is, and the dbt commands it runs: its own
    edges, what the datasets of the pipeline it refreshes read and write, and what its parts do,
    the tasks of the job a ``run_job_task`` runs, each as its own unit's (LP-yn14). How sure a
    part is is how sure it is that it is one, as well. Each unit once, so a loop of jobs ends."""
    from lineagepilot_core.graph.model import EdgeKind

    seen.add(node_id)
    lists, confidences = _edges(graph, node_id)
    links = list(child.get("runs") or []) if child is not None else []
    for dataset in _refreshed(graph, node_id, scan):
        more, how = _edges(graph, dataset)
        lists["reads"] |= more["reads"]
        lists["writes"] |= more["writes"]
        confidences += how
    parts = graph.in_edges(node_id, (EdgeKind.PART_OF,)) if node_id in graph.nodes else []
    for edge in parts:
        if edge.upstream in seen:
            continue
        more, how, runs = _done(
            graph, edge.upstream, records.get(edge.upstream), scan, records, seen
        )
        for name in LISTS:
            lists[name] |= more[name]
        if any(more.values()):
            confidences += [*how, edge.confidence.value]
        links += runs
    return lists, confidences, links


def _records(scan: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Each job task's record, by its node's ID."""
    from lineagepilot_core.graph.ids import pipeline_node_id, task_node_id

    return {
        task_node_id(
            pipeline_node_id("databricks", job["bundle"], "job", job["key"]), task["key"]
        ): task
        for job in scan["jobs"]
        for task in job["tasks"]
        if task["key"]
    }


def _nodes(link: dict[str, Any]) -> list[str]:
    return link.get("resolved_nodes") or []


def _edges(graph: Any, node_id: str) -> tuple[dict[str, set[str]], list[str]]:
    """The dbt nodes a unit's edges reach, by list, and how sure each edge is."""
    from lineagepilot_core.graph.model import EdgeKind
    from lineagepilot_core.readers.databricks.link import PYTHON_WRITES, WRITES

    lists: dict[str, set[str]] = {name: set() for name in LISTS}
    confidences = []
    for edge in graph.out_edges(node_id) if node_id in graph.nodes else ():
        name = bi.dbt_name(graph, edge.downstream)
        if name is None:
            continue
        if edge.kind is EdgeKind.CONSUMES:
            into = "reads"
        elif edge.kind is EdgeKind.LOADS or edge.transformation in (WRITES, PYTHON_WRITES):
            into = "writes"
        elif edge.kind is EdgeKind.ORCHESTRATES:
            into = "runs"
        else:
            continue
        lists[into].add(name)
        confidences.append(edge.confidence.value)
    return lists, confidences


def _refreshed(graph: Any, node_id: str, scan: dict[str, Any]) -> list[str]:
    """The datasets of the pipeline a ``pipeline_task`` is linked to."""
    from lineagepilot_core.graph.ids import pipeline_node_id, task_node_id

    if node_id not in graph.nodes:
        return []
    after = {edge.downstream for edge in graph.out_edges(node_id)}
    return [
        task_node_id(pipeline, dataset["key"])
        for record in scan["pipelines"]
        if (pipeline := pipeline_node_id("databricks", record["bundle"], "pipeline", record["key"]))
        in after
        for dataset in record["datasets"]
        if dataset["key"]
    ]


def _default_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    from lineagepilot_core.readers.databricks.discovery import DEFAULT_PATHS

    return _scan(root, label, DEFAULT_PATHS)


SCANS = {"default_paths": _default_paths}


def expected(entry: dict[str, Any]) -> dict[str, list[str]]:
    """A label's lists, named as the graph's are: a source is ``source:<source>.<table>``."""
    found = {}
    for name in LISTS:
        # A dataset's writes are its ``loads``: the source whose table it is
        said = (entry.get(name) or (entry.get("loads") if name == "writes" else None)) or {}
        found[name] = sorted(
            [
                *(said.get("models") or []),
                *(said.get("other_nodes") or []),
                *(f"source:{source}" for source in said.get("sources") or []),
            ]
        )
    return found


def _others(names: Iterable[str]) -> set[str]:
    return {n for n in names if n.startswith(("seed.", "snapshot.", "function."))}


def differences(
    wanted: dict[str, list[str]], got: dict[str, Any]
) -> tuple[dict[str, dict[str, list[str]]], dict[str, dict[str, list[str]]]]:
    """Where a unit's lists are not the label's: in what decides the outcome, and in the seeds,
    snapshots and functions."""
    wrong: dict[str, dict[str, list[str]]] = {}
    others: dict[str, dict[str, list[str]]] = {}
    for name in LISTS:
        want, have = set(wanted[name]), set(got[name])
        if want != _others(want) or not want:
            for into, part in ((wrong, lambda s: s - _others(s)), (others, _others)):
                if part(want) != part(have):
                    into[name] = _diff(part(want), part(have))
        elif want != have:  # the label names only these, so they are what is compared
            wrong[name] = _diff(want, have)
    return wrong, others


def _diff(want: set[str], have: set[str]) -> dict[str, list[str]]:
    return {"missing": sorted(want - have), "extra": sorted(have - want)}


def _parent(entry: dict[str, Any]) -> str:
    return entry["job"] if entry["unit"] == JOB_TASK else entry["pipeline"]


def _name(entry: dict[str, Any]) -> str:
    return entry["task_key"] if entry["unit"] == JOB_TASK else entry["dataset"]


def find(entry: dict[str, Any], records: list[dict[str, Any]], used: set[int]) -> int | None:
    """The record of a label's unit."""
    there = [
        i
        for i, r in enumerate(records)
        if i not in used
        and r["unit"] == entry["unit"]
        and r["bundle"] == bi.norm(entry["bundle"])
        and r["parent"] == _parent(entry)
    ]
    name = _name(entry)
    exact = [i for i in there if records[i]["name"] == name]
    if exact or entry["unit"] == JOB_TASK:
        return exact[0] if exact else None
    short = [i for i in there if _short(records[i]["name"]) == _short(name)]
    return short[0] if len(short) == 1 else None


def _short(name: str) -> str:
    return name.rpartition(".")[2].strip("`").lower()


def score(label: dict[str, Any], scan: dict[str, Any]) -> dict[str, Any]:
    """Each labelled link's outcome, what was found that no label expects, and counts."""
    records = scan["records"]
    used: set[int] = set()
    rows: list[dict[str, Any]] = []
    false_positives: list[dict[str, Any]] = []
    out_of_scope = {o.get("file") for o in label.get("out_of_scope") or []}
    for entry in label["links"]:
        row: dict[str, Any] = {
            "id": entry["id"],
            "bundle": entry["bundle"],
            "file": entry["file"],
            "line": entry["line"],
            "unit": entry["unit"],
            "type": entry.get("task_type") if entry["unit"] == JOB_TASK else PIPELINE_TABLE,
            "expect": entry["expect"],
            "unsure": str(entry.get("reason", "")).startswith(bi.UNSURE),
        }
        rows.append(row)
        index = find(entry, records, used)
        record = records[index] if index is not None else None
        if index is not None:
            used.add(index)
        states = record["projects"] if record is not None else {}
        linked = sorted(p for p, s in states.items() if s["status"] == "resolved")
        unknowns = [u for s in states.values() for u in s["unknowns"]]
        if entry["expect"] == "none":
            if linked:
                state = states[linked[0]]
                row.update(
                    outcome="miss",
                    reason="linked where the label expects no link",
                    got=_links(state),
                )
                false_positives.append(_brief(record, out_of_scope, "the label expects no link"))
            elif unknowns:
                row.update(outcome="miss", reason="unknown where the label expects no link")
                row["detail"] = unknowns[0]["reason"]
            else:
                row["outcome"] = "correct"
            continue
        if entry["expect"] == "unknown":
            about = unknowns or [u for s in states.values() for u in s["parent_unknowns"]]
            if about:
                row.update(outcome="unknown_legit", detail=about[0]["reason"])
            elif record is None and entry["bundle"] in scan["file_unknowns"]:
                detail = scan["file_unknowns"][entry["bundle"]][0]
                row.update(outcome="unknown_legit", detail=detail)
            elif linked:
                state = states[linked[0]]
                row.update(
                    outcome="miss",
                    reason="resolved to a guess where only unknown is correct",
                    got=_links(state),
                )
            elif unread := [s for s in states.values() if s["unread"]]:
                row.update(outcome="miss", reason=_not_read(unread))
            else:
                row.update(outcome="miss", reason="silently dropped: no link and no unknown")
            continue
        wanted = expected(entry)
        row["expected_nodes"] = sum(len(names) for names in wanted.values())
        if record is None:
            about_file = scan["file_unknowns"].get(entry["bundle"])
            row.update(
                outcome="miss",
                reason="only an unknown about its bundle" if about_file else "not found: no record",
            )
            if about_file:
                row["detail"] = about_file[0]
            continue
        project = bi.norm(entry.get("project_path"))
        state = states.get(project) or next(iter(states.values()))
        row["confidence"] = state["confidence"]
        if also := [p for p in linked if p != project]:
            row["also_linked_in"] = also
        for left_out in ("only_tested", "ephemeral"):
            if state[left_out]:
                row[left_out] = state[left_out]
        wrong, others = differences(wanted, state)
        if state["status"] == "resolved" or not wrong:
            row["other_nodes_match"] = not others
            if others:
                row["other_nodes_diff"] = others
        if state["status"] == "resolved" and state["unknowns"]:
            row["also_unknown"] = state["unknowns"][0]["reason"]
        if state["status"] == "unknown":
            row.update(outcome="miss", reason="unknown", detail=state["unknowns"][0]["reason"])
        elif wrong and state["status"] == "resolved":
            row.update(outcome="miss", reason="wrong node set", wrong=wrong)
        elif not wrong and (state["status"] == "resolved" or state["runs_dbt"]):
            row["outcome"] = "correct"
        elif linked:
            row.update(outcome="miss", reason="wrong project", got=linked, expected=project)
        elif state["unread"]:
            row.update(outcome="miss", reason=_not_read([state]))
        else:
            row.update(outcome="miss", reason="linked to nothing, and no unknown")
    left = [r for i, r in enumerate(records) if i not in used]
    statuses = [{s["status"] for s in r["projects"].values()} for r in left]
    unread = [[s for s in r["projects"].values() if s["unread"]] for r in records]
    unread = [states for states in unread if states]
    return {
        "rows": rows,
        "false_positives": false_positives
        + [
            _brief(r, out_of_scope, "no label expects it")
            for r, status in zip(left, statuses, strict=True)
            if "resolved" in status
        ],
        "unexpected_unknown_links": [
            _brief(r, out_of_scope, None)
            for r, status in zip(left, statuses, strict=True)
            if "resolved" not in status and "unknown" in status
        ],
        "stats": {
            "bundles": len(scan["files"]),
            "units_read": len(records),
            "units_linked_to_nothing_unlabelled": sum(s == {"none"} for s in statuses),
            "units_only_counted": len([u for u in unread if _not_read(u) == COUNTED]),
            "units_not_read_and_left_out": len([u for u in unread if _not_read(u) == LEFT_OUT]),
            "files_with_unknowns": len(scan["file_unknowns"]),
            "problems": len(scan["problems"]),
            "manifest_notes": scan["notes"],
        },
    }


def _not_read(states: list[dict[str, Any]]) -> str:
    """Why a task whose code is not read is a miss: whether the status counts it."""
    return COUNTED if any(state["counted"] for state in states) else LEFT_OUT


def _links(state: dict[str, Any]) -> dict[str, list[str]]:
    return {k: state[k] for k in (*LISTS, "only_tested", "ephemeral") if state[k]}


def _brief(record: dict[str, Any], out_of_scope: set[str], why: str | None) -> dict[str, Any]:
    state = next(
        (s for s in record["projects"].values() if s["status"] == "resolved"),
        next(iter(record["projects"].values())),
    )
    found: dict[str, Any] = {
        "unit": record["unit"],
        "bundle": record["bundle"],
        "id": f"{record['unit']}:{record['parent']}.{record['name']}",
        "type": record["type"],
        "file": record["file"],
        "line": record["line"],
        "projects": sorted(record["projects"]),
        "links": _links(state),
        "confidence": state["confidence"],
        "unknowns": [u for s in record["projects"].values() for u in s["unknowns"]][:3],
    }
    if why:
        found["why"] = why
    folder = posixpath.dirname(record["bundle"])
    if {record["file"], record["bundle"], folder} & (out_of_scope - {None, ""}):
        found["in_out_of_scope_file"] = True
    return found
