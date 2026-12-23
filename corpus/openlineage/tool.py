"""What is particular to scoring the OpenLineage reader (task 11.6; task 11.7 scores it;
../score.py runs it).

The reader is scored on the graph it leaves, as the review and the Pipelines view read it, against
each dbt project's manifest (``../dbt_files.py`` and ``targets.json``). The unit is the labels'
(README.md): ``ol_job``, one OpenLineage job, by its namespace and name as its events write them.
It is the reader's job of the same namespace and name. What it does is three things, each compared
with the label's:

- ``reads``: the dbt nodes and sources whose relations its inputs name, its ``consumes`` edges;
- ``writes``: the dbt nodes whose relations its outputs name. The reader draws a ``loads`` edge to a
  source, and says that an output into a table dbt builds is unknown (D-u), so a model, seed or
  snapshot that a label lists here is never linked;
- ``same_as``: the dbt node the job is. The graph has no link for it, so a label with one is never
  correct.

A job's links are its task's edges, or, for a job of Airflow's integration whose task the Airflow
reader has, the edges with OpenLineage's evidence on that task (D-ai). So the Airflow reader's scan
is linked as well, with its default DAG folders, as the extension runs both readers by default.
Without it such a job is a task of its own with the same edges: the lists would be the same, but
the graph would not be the one a user has.

A link is **correct** when all three are the label's. A label that expects ``none`` is correct when
the reader links the unit to nothing, in any project, and says nothing is unknown about it: a job
it does not read, or reads and leaves out of the graph, claims nothing. A miss's reason is what the
reader did with the job, in its own words where it has them:

- not read: a job of OpenLineage's dbt integration, which the reader counts and does not read
  (D-ai); no file of its events is one the reader reads, by its name or its folder (D-ah); or its
  files were not read, as the read's problems or its unknowns about a file say;
- read and left out of the graph: ``unlinked``, with what the reader's notes say of its datasets
  (a namespace that names no table, such as DuckDB's; a file's path; a name no relation matches),
  or ``opaque``, its unknowns counted and not shown, as no task of its pipeline touches a dbt node;
- in the graph: ``unknown`` and the unknown's category, ``linked to nothing`` with the notes,
  ``wrong node set``, or ``same_as`` alone.

Nothing is made up for: a dataset in a namespace that names no table, and a job of dbt's
integration, are misses with the reader's reason, as it leaves them.

A label is about the dbt projects its ``project_path`` names, and the server reads one project at
a time, so a unit's lists are the union of what it links to in those projects' graphs. Each
project's graph is its own, kept by its folder: sverify's two projects named ``shop`` have the same
unique IDs. What a unit links to in a project its label does not name is ``also_linked_in``. A
label that expects ``none`` is about every project.

A **false positive** is a link no label expects: a job no label names that links to a dbt node in
any project; a job whose label expects ``none`` that does, which is also its miss; and a labelled
job's links in a project its label does not name. A job no label names that has only an unknown is
an unexpected unknown.

Each repository is read once for each dbt project, with the default paths, the whole workspace, as
the server reads it for the project it serves.

Frozen on 22 December 2026 at bfa5058 (0.7.0's reader, after task 11.7's fixtures):
reader_sha256 c3fdbbe921ac71fb5330a3078b5ad3e2d4a6f1794fc8816d382f3da275270992
"""

from __future__ import annotations

import json
import re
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
# describe what it links, not only what it reads; the Airflow reader, on whose tasks an Airflow
# job's datasets go (D-ai); the shared reading and matching code; the parsers it reads with; the
# dbt parser, whose graph it links to; the graph's model and IDs, and how identifiers are folded.
# More than may be needed, so that the freeze is strict.
HASH_FILES = (
    "readers/openlineage/*.py",
    # D-ai: an Airflow job's datasets go on the Airflow reader's task, whose part is the host
    "readers/airflow/*.py",
    "rules/safe_regex.py",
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
# What the results are broken down by: the kind of file a job's first event is in
GROUP = "kind"
# Each repository's dbt projects' targets (../dbt_files.py)
TARGETS = HERE / "targets.json"

UNIT = "ol_job"
LISTS = ("reads", "writes")
# Why a labelled job is a miss: what the reader did with it
DBT_JOB = "a job of OpenLineage's dbt integration: counted, not read (D-ai)"
NOT_CANDIDATE = "not read: no file of its events is named or placed as one the reader reads (D-ah)"
NOT_READ = "not read: its files are not read, as the read's problems say"
PASSED_OVER = "not read: its files are not read, and the read says nothing of them"
FILE_UNKNOWN = "only an unknown about its file"
ABSENT = "not found: its files are read, and the job is not in the read"
NO_TASK = "no task: its events name no inputs or outputs"
OPAQUE = "opaque: its unknowns are counted, not shown, as its pipeline touches no dbt node"
UNLINKED = "unlinked"
NOTHING = "linked to nothing"
WRONG = "wrong node set"
SAME_AS = "same_as: the graph has no link for the dbt node a job is"
ELSEWHERE = "linked only in a dbt project the label does not name"
NOT_A_PROJECT = "its project_path names no dbt project of its label's"
LINKED_NONE = "linked where the label expects no link"
UNKNOWN_NONE = "unknown where the label expects no link"
# What a note of the reader's says of a task's datasets that are not linked, by a phrase in it
_NOTE_KINDS = (
    ("in a namespace that names no table", "a namespace that names no table dbt reads"),
    ("path", "a file's path, with no symlink to a table"),
    ("no dbt relation", "a name that matches no dbt relation"),
)
_DATED = "its OpenLineage events are read from"
_IN_PARENTHESES = re.compile(r"\(([^)]*)\)")
# The read's problems about files left out past a limit, which name no file
_BUDGET = re.compile(
    r"\d+ OpenLineage files? (?:was|were) not read: over|more than \d+ OpenLineage files were found"
)
# The unknown the reader says when an output is a table dbt builds (D-u), by its category's label
_DBT_TABLE = "table dbt builds"


def _default_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    from lineagepilot_core.graph.model import AIRFLOW, OPENLINEAGE
    from lineagepilot_core.readers.registry import READERS

    return _scan(
        root,
        label,
        list(READERS[OPENLINEAGE].default_paths),
        list(READERS[AIRFLOW].default_paths),
    )


# Each repository's scans, the first in full in the results
SCANS = {"default_paths": _default_paths}


def _scan(
    root: Path, label: dict[str, Any], paths: list[str], dag_folders: list[str]
) -> dict[str, Any]:
    """Each job the reader read, with what it does in each dbt project's graph, and what the read
    says about files and jobs it did not read."""
    from lineagepilot_core.graph.model import AIRFLOW, OPENLINEAGE
    from lineagepilot_core.readers.common.workspace import project_and_workspace
    from lineagepilot_core.readers.openlineage.discovery import discover
    from lineagepilot_core.readers.registry import READERS

    found = dbt_files.targets(TARGETS)
    _, space = project_and_workspace(root, root)
    candidates = [c.path for c in discover(space, paths).files]
    records: dict[tuple[str, str], dict[str, Any]] = {}
    out: dict[str, Any] = {"problems": [], "notes": [], "file_unknowns": {}, "summaries": {}}
    read: set[str] = set()
    with tempfile.TemporaryDirectory() as scratch:
        for project in _projects(label.get("dbt_projects")):
            entry = dbt_files.entry_for(found, label["repo"], project)
            graph, manifest, notes = dbt_files.index(root, project, entry, Path(scratch))
            out["notes"] += [f"{project}: {n}" for n in notes]
            # Both readers, as the extension runs them, through JSON as each comes from its child
            # process; the graph is the same in either order (D-ai)
            scans = {
                tool: json.loads(
                    json.dumps(READERS[tool].read(root / project, root, folders, manifest))
                )
                for tool, folders in ((AIRFLOW, dag_folders), (OPENLINEAGE, paths))
            }
            READERS[AIRFLOW].link(graph, scans[AIRFLOW])
            summary = READERS[OPENLINEAGE].link(graph, scans[OPENLINEAGE])
            scan = scans[OPENLINEAGE]
            out["summaries"][project] = _summary(summary)
            out["problems"] += [p for p in scan["problems"] if p not in out["problems"]]
            read |= set(scan["dates"])
            for unknown in scan["unknowns"]:
                reasons = out["file_unknowns"].setdefault(unknown["file"], [])
                if unknown["reason"][:300] not in reasons:
                    reasons.append(unknown["reason"][:300])
            for key, (record, state) in _jobs(graph, scan).items():
                kept = records.setdefault(key, {**record, "projects": {}})
                kept["projects"][project] = state
    return {
        "records": records,
        "dbt_jobs": _dbt_jobs(space, paths),
        "candidates": candidates,
        "read": sorted(read),
        **out,
    }


def _projects(value: Any) -> list[str]:
    """A label's project folders, normalised, in order: one, a list, or none for every one."""
    if value is None:
        return ["."]
    items = value if isinstance(value, list) else [value]
    return list(dict.fromkeys(bi.norm(p) for p in items)) or ["."]


def _summary(summary: Any) -> dict[str, Any]:
    keys = ("files", "pipelines", "tasks", "links", "unknowns", "opaque_tasks", "unlinked")
    return {key: getattr(summary, key) for key in keys}


def _dbt_jobs(space: str, paths: list[str]) -> list[tuple[str, str]]:
    """The jobs of OpenLineage's dbt integration, which the read counts and leaves out (D-ai): the
    reader's own reading of the files, less the jobs it passes on."""
    from lineagepilot_core.readers.openlineage import scan as reading
    from lineagepilot_core.readers.openlineage.discovery import discover

    read = reading._Reading(space)
    for candidate in discover(space, paths).files:
        try:
            read.file(candidate)
        except Exception:  # as the scan does: one file lost, never the read
            continue
    passed = {(job["namespace"], job["name"]) for job in read.jobs_json()[0]}
    return sorted(set(read.jobs) - passed)


def task_id(record: dict[str, Any]) -> str:
    """The ID of the task a job is in the graph, as the linker makes it: in its root's pipeline,
    its name less the root's, or ``<namespace>/<name>`` in another namespace than its root's."""
    from lineagepilot_core.graph.ids import id_name, pipeline_node_id, task_node_id
    from lineagepilot_core.graph.model import OPENLINEAGE

    namespace, name = record["namespace"], record["name"]
    root = record.get("root")
    key = (root[0], root[1]) if isinstance(root, list) and len(root) == 2 else (namespace, name)
    pipeline = pipeline_node_id(OPENLINEAGE, *key)
    if namespace != key[0]:
        return f"{pipeline}.{id_name(namespace)}/{id_name(name)}"
    prefix = key[1] + "."
    rest = name[len(prefix) :] if name.startswith(prefix) and name != prefix else name
    return task_node_id(pipeline, rest)


def _jobs(
    graph: Any, scan: dict[str, Any]
) -> dict[tuple[str, str], tuple[dict[str, Any], dict[str, Any]]]:
    """Each job of the read, with what it does in this graph. The linker's part, the graph's guest,
    holds each task it planned, those it left out of the graph too, with their notes."""
    from lineagepilot_core.graph.model import OPENLINEAGE

    part = graph.guests.get(OPENLINEAGE)
    tasks = {t.node_id: t for root in getattr(part, "roots", []) for t in root.tasks.values()}
    found = {}
    for record in scan["jobs"]:
        key = (record["namespace"], record["name"])
        brief = {"namespace": key[0], "name": key[1], "file": record["file"]}
        found[key] = (brief, _state(graph, tasks.get(task_id(record))))
    return found


def _state(graph: Any, task: Any) -> dict[str, Any]:
    """What a job does in one dbt project's graph: its edges, its unknowns, its notes, and where
    it is. A job that is no task is in no graph."""
    from lineagepilot_core.graph.model import (
        AIRFLOW,
        OPENLINEAGE,
        EdgeKind,
        NodeKind,
        Origin,
        weakest,
    )
    from lineagepilot_core.readers.openlineage.link import OPENLINEAGE_ORIGINS

    state: dict[str, Any] = {
        "task": task is not None,
        "in_graph": False,
        "on_airflow_task": None,
        "reads": [],
        "writes": [],
        "confidence": None,
        "unknowns": [],
        "notes": [],
        "opaque": False,
    }
    if task is None:
        return state
    state["notes"] = [n for n in task.notes if not n.startswith(_DATED)]
    host = graph.nodes.get(task.host) if task.host is not None else None
    hosted = host is not None and host.tool == AIRFLOW and host.kind is NodeKind.TASK
    if task.host is not None:
        state["on_airflow_task"] = hosted
    node_id = task.host if hosted else task.node_id
    node = graph.nodes.get(node_id)
    if node is None or (not hosted and node.tool != OPENLINEAGE):
        # Not in the graph: its pipeline touches no dbt node, or another node has its ID
        state["opaque"] = (bool(task.unknowns) and not task.edges) or node is not None
        return state
    state["in_graph"] = True
    lists: dict[str, set[str]] = {name: set() for name in LISTS}
    confidences = []
    for edge in graph.out_edges(node_id, (EdgeKind.CONSUMES, EdgeKind.LOADS)):
        mine = [e for e in edge.evidence if e.origin is Origin.OPENLINEAGE]
        if not mine:
            continue  # the Airflow reader's own, on its task
        lists["reads" if edge.kind is EdgeKind.CONSUMES else "writes"].add(edge.downstream)
        confidences += [e.confidence for e in mine]
    state.update({name: sorted(found) for name, found in lists.items()})
    state["confidence"] = weakest(*confidences).value if confidences else None
    state["unknowns"] = bi.unknowns_at(graph, [node_id], OPENLINEAGE_ORIGINS)
    return state


# Scoring


def expected(entry: dict[str, Any]) -> dict[str, Any]:
    """A label's lists, and the node it says the job is."""
    return {
        **{name: sorted(set(entry.get(name) or [])) for name in LISTS},
        "same_as": entry.get("same_as") or None,
    }


def _kind(entry: dict[str, Any]) -> str | None:
    files = entry.get("event_files") or []
    first = files[0] if files and isinstance(files[0], dict) else {}
    return first.get("kind")


def _files(entry: dict[str, Any]) -> list[str]:
    files = [f.get("file") for f in entry.get("event_files") or [] if isinstance(f, dict)]
    return [f for f in files if f] or [entry["file"]]


def _unlinked(prefix: str, notes: Iterable[str]) -> str:
    """``unlinked`` or ``linked to nothing``, with what the reader's notes say of its datasets."""
    kinds = []
    for note in notes:
        for phrase, kind in _NOTE_KINDS:
            if phrase in note:
                shown = _IN_PARENTHESES.search(note) if phrase == _NOTE_KINDS[0][0] else None
                kind = f"{kind} ({shown.group(1)})" if shown else kind
                if kind not in kinds:
                    kinds.append(kind)
                break
    return f"{prefix}: {'; '.join(kinds)}" if kinds else prefix


def _not_found(entry: dict[str, Any], scan: dict[str, Any]) -> tuple[str, str | None]:
    """Why a labelled job is not in the read: the reader counts it, or did not read its files."""
    key = (entry["namespace"], entry["name"])
    if key in set(map(tuple, scan["dbt_jobs"])):
        return DBT_JOB, None
    files = _files(entry)
    candidates = [f for f in files if f in set(scan["candidates"])]
    if not candidates:
        return NOT_CANDIDATE, None
    read = [f for f in candidates if f in set(scan["read"])]
    if read:
        about = [r for f in read for r in scan["file_unknowns"].get(f, [])]
        return (FILE_UNKNOWN, about[0]) if about else (ABSENT, None)
    said = [p for p in scan["problems"] for f in candidates if p.startswith(f"{f}: ")]
    budget = [p for p in scan["problems"] if _BUDGET.match(p)]
    if said or budget:
        return NOT_READ, (said or budget)[0]
    return PASSED_OVER, None


def _diff(want: Iterable[str], have: Iterable[str]) -> dict[str, list[str]]:
    want, have = set(want), set(have)
    return {"missing": sorted(want - have), "extra": sorted(have - want)}


def _why_wrong(
    wanted: dict[str, Any], got: dict[str, Any], unknowns: list[dict[str, Any]]
) -> tuple[str | None, dict[str, Any]]:
    """Where a linked unit's lists are not the label's, and the reason; none when they are."""
    wrong: dict[str, Any] = {}
    for name in LISTS:
        diff = _diff(wanted[name], got[name])
        if diff["missing"] or diff["extra"]:
            wrong[name] = diff
    if wanted["same_as"]:
        wrong["same_as"] = {"missing": [wanted["same_as"]], "extra": []}
    if not wrong:
        return None, wrong
    if set(wrong) == {"same_as"}:
        return SAME_AS, wrong
    # What D-u's unknown alone leaves out: tables dbt builds that the job writes
    writes = wrong.get("writes")
    built = (
        set(wrong) - {"same_as"} == {"writes"}
        and not writes["extra"]
        and not any(n.startswith("source.") for n in writes["missing"])
    )
    if built and any(u["reference"] == _DBT_TABLE for u in unknowns):
        return f"unknown: {_DBT_TABLE}", wrong
    return WRONG, wrong


def score(label: dict[str, Any], scan: dict[str, Any]) -> dict[str, Any]:
    """Each labelled job's outcome, what was linked that no label expects, and counts."""
    records = scan["records"]
    every = _projects(label.get("dbt_projects"))
    rows: list[dict[str, Any]] = []
    false_positives: list[dict[str, Any]] = []
    labelled: set[tuple[str, str]] = set()
    for entry in label["links"]:
        key = (entry["namespace"], entry["name"])
        labelled.add(key)
        row: dict[str, Any] = {
            "id": entry["id"],
            "file": entry["file"],
            "line": entry.get("line"),
            "kind": _kind(entry),
            "namespace": key[0],
            "name": key[1],
            "project_path": entry.get("project_path"),
            "expect": entry["expect"],
            "unsure": str(entry.get("notes") or "").startswith(bi.UNSURE),
        }
        rows.append(row)
        record = records.get(key)
        states = record["projects"] if record is not None else {}
        # A label that expects none is about every project, as is one that names none
        named = entry.get("project_path")
        projects = every if entry["expect"] == "none" or not named else _projects(named)
        mine = [states[p] for p in projects if p in states]
        linked = sorted(p for p, s in states.items() if any(s[k] for k in LISTS))
        elsewhere = [p for p in linked if p not in projects]
        unknowns = [u for s in mine for u in s["unknowns"]]
        if any(s["on_airflow_task"] for s in mine):
            row["on_airflow_task"] = True
        if elsewhere:
            row["also_linked_in"] = elsewhere
            false_positives.append(
                _brief(record, elsewhere, "linked in a dbt project the label does not name")
            )
        if entry["expect"] == "none":
            if linked:
                row.update(outcome="miss", reason=LINKED_NONE, got=_lists(_union(mine)))
                false_positives.append(_brief(record, linked, "the label expects no link"))
            elif unknowns:
                row.update(outcome="miss", reason=UNKNOWN_NONE, detail=unknowns[0]["reason"])
            else:
                row["outcome"] = "correct"
            continue
        if entry["expect"] == "unknown":
            about = [r for f in _files(entry) for r in scan["file_unknowns"].get(f, [])]
            if unknowns or about:
                detail = unknowns[0]["reason"] if unknowns else about[0]
                row.update(outcome="unknown_legit", detail=detail)
            elif any(s[k] for s in mine for k in LISTS):
                row.update(
                    outcome="miss",
                    reason="resolved to a guess where only unknown is correct",
                    got=_lists(_union(mine)),
                )
            else:
                row.update(outcome="miss", reason="silently dropped: no link and no unknown")
            continue
        wanted = expected(entry)
        row["expected_nodes"] = sum(len(wanted[k]) for k in LISTS) + bool(wanted["same_as"])
        if record is None:
            reason, detail = _not_found(entry, scan)
            row.update(outcome="miss", reason=reason)
            if detail:
                row["detail"] = detail
            continue
        if not mine:
            row.update(outcome="miss", reason=NOT_A_PROJECT)
            continue
        got = _union(mine)
        if got["confidence"] is not None:
            row["confidence"] = got["confidence"]
        if not any(s["task"] for s in mine):
            row.update(outcome="miss", reason=NO_TASK)
        elif not any(got[k] for k in LISTS):
            row.update(outcome="miss", **_nothing(mine, got, unknowns, elsewhere))
        else:
            reason, wrong = _why_wrong(wanted, got, unknowns)
            if reason is None:
                row["outcome"] = "correct"
            else:
                row.update(outcome="miss", reason=reason, wrong=wrong)
            if unknowns:
                row["also_unknown"] = unknowns[0]["reason"]
    unexpected = []
    for key, record in sorted(records.items()):
        if key in labelled:
            continue
        states = record["projects"]
        linked = sorted(p for p, s in states.items() if any(s[k] for k in LISTS))
        if linked:
            false_positives.append(_brief(record, linked, "no label expects it"))
        elif unsure := sorted(p for p, s in states.items() if s["unknowns"]):
            unexpected.append(_brief(record, unsure, None))
    return {
        "rows": rows,
        "false_positives": false_positives,
        "unexpected_unknown_links": unexpected,
        "stats": _stats(scan),
    }


def _nothing(
    mine: list[dict[str, Any]],
    got: dict[str, Any],
    unknowns: list[dict[str, Any]],
    elsewhere: list[str],
) -> dict[str, Any]:
    """Why a unit the reader read links to nothing in its label's projects: its unknown, its
    unknowns counted and not shown, its links in another project, or what its notes say."""
    if unknowns:
        return {"reason": f"unknown: {unknowns[0]['reference']}", "detail": unknowns[0]["reason"]}
    if any(s["opaque"] for s in mine):
        return {"reason": OPAQUE}
    if elsewhere:
        return {"reason": ELSEWHERE}
    prefix = NOTHING if any(s["in_graph"] for s in mine) else UNLINKED
    found: dict[str, Any] = {"reason": _unlinked(prefix, got["notes"])}
    if got["notes"]:
        found["detail"] = "; ".join(got["notes"])[:300]
    return found


def _union(states: list[dict[str, Any]]) -> dict[str, Any]:
    """What a unit does in these projects' graphs, together."""
    from lineagepilot_core.graph.model import Confidence, weakest

    found: dict[str, Any] = {name: sorted({n for s in states for n in s[name]}) for name in LISTS}
    levels = [Confidence(s["confidence"]) for s in states if s["confidence"]]
    found["confidence"] = weakest(*levels).value if levels else None
    found["notes"] = list(dict.fromkeys(n for s in states for n in s["notes"]))
    return found


def _lists(state: dict[str, Any]) -> dict[str, list[str]]:
    return {name: state[name] for name in LISTS if state[name]}


def _brief(record: dict[str, Any], projects: list[str], why: str | None) -> dict[str, Any]:
    """A job as a false positive or an unexpected unknown, with what it does in these projects."""
    states = [record["projects"][p] for p in projects]
    found: dict[str, Any] = {
        "unit": f"{UNIT}:{record['namespace']}/{record['name']}",
        "file": record["file"],
        "projects": projects,
        **_lists(_union(states)),
        "confidence": _union(states)["confidence"],
        "unknowns": [u for s in states for u in s["unknowns"]][:3],
    }
    if any(s["on_airflow_task"] for s in states):
        found["on_airflow_task"] = True
    if why:
        found["why"] = why
    return found


def _stats(scan: dict[str, Any]) -> dict[str, Any]:
    records = list(scan["records"].values())
    states = [s for r in records for s in r["projects"].values()]
    return {
        "candidate_files": len(scan["candidates"]),
        "files_read": len(scan["read"]),
        "jobs_read": len(records),
        "dbt_jobs_counted": len(scan["dbt_jobs"]),
        "jobs_in_a_graph": sum(any(s["in_graph"] for s in r["projects"].values()) for r in records),
        "jobs_on_airflow_tasks": sum(
            any(s["on_airflow_task"] for s in r["projects"].values()) for r in records
        ),
        "job_states_opaque": sum(s["opaque"] for s in states),
        "reader_summaries": scan["summaries"],
        "files_with_unknowns": len(scan["file_unknowns"]),
        "problems": scan["problems"][:20],
        "manifest_notes": scan["notes"],
    }
