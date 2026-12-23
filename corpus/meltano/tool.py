"""What is particular to scoring the Meltano reader (task 11.5; task 11.7 scores it; ../score.py
runs it).

The reader is scored on the graph it leaves, as the review and the Pipelines view read it, against
each dbt project's manifest (``../dbt_files.py`` and ``targets.json``). Each repository is read
once for each dbt project its label names, with the default paths, the whole workspace, as the
server reads it for that project: the scan runs with that project as its own, through JSON as it
comes from the child process, and ``link_meltano`` adds it to that project's graph. A dbt command
in another project is that project's, and in this graph it is only the unknown that says so.

The units are the labels' (README.md), found by what the reader records, in the Meltano project
of the label's ``meltano.yml``:

- ``meltano_stream``: the reader's block ``<extractor>-to-<loader>``, in any of the project's
  pipelines (a job, a schedule in Meltano's older form, or the project's own for an extractor that
  nothing runs), and in it the stream of the label's name. Where no stream of the block has that
  name, the stream is the one whose table is the label's ``table``. The stream ``*`` is the block's
  every stream that no other labelled stream of the block is.
- ``meltano_dbt_run``: the task ``<plugin>:<command>`` of the label's job. A legacy schedule's
  (``job`` is null) is the block of its schedule, whose transform the reader says it does not read.

What a unit does is two lists, each compared with the label's:

- ``writes``: for a stream, the dbt sources its ``loads`` edges reach, the edges of its own table,
  and, of the block's edges from the tap's catalog (D-ab, a wildcard selection), the one to the
  label's table. For a dbt run, the sources that read a table a seed it runs builds: the graph's
  own link across a physical table, as its traversal follows it, not an edge of the reader's;
- ``runs``: for a dbt run, the models, seeds and snapshots its ``orchestrates`` edges reach. The
  labels list only what is built, so two kinds of node that the reader links to as well are left
  out of the comparison, and listed beside it: those only a ``dbt test`` is linked to
  (``only_tested``), and ephemeral models, which dbt selects and never builds (``ephemeral``).

A link is **correct** when the models and sources of both lists are the label's. Seeds and
snapshots are compared apart, as ``other_nodes``, so a wrong one is reported without changing what
the miss rate means; a list in which the label names nothing else is compared by them. A label
that expects ``resolved`` with both lists empty is a command that runs dbt and builds nothing: it
is correct when the reader says the command runs dbt, and nothing is unknown.

An unknown at a block is each of its streams', but for one that names another stream or table,
and for the legacy transform's, which is only its dbt run's. An unknown at a pipeline that names a
stream's extractor answers a stream whose block the reader did not make, as with several loaders.

The reader adds a pipeline to the graph only when it touches a dbt node; what one that does not
did not read is counted, not shown. A unit there is a miss whose reason says so, with the reader's
own reason as its detail. A command the reader does not read is counted too, in the graph or not.

A dbt run is compared in the graph of its ``project_path``; a stream in those of the dbt projects
of the sources it writes, which ``dbt_sources`` names when there are several, or every one. What a
unit links to in another project's graph is ``also_linked_in``. A label that expects ``none`` is
about every project.

What no label expects is the reader's own: each stream, each table from the catalog and each
command whose edges no labelled unit was compared with is a false positive, and so is a unit that
links where its label expects no link. A block or command that no label names, linked to nothing,
with an unknown at it, is an unexpected unknown.

Frozen on 22 December 2026 at bfa5058 (0.7.0's reader, after task 11.7's fixtures):
reader_sha256 48a41a0caf305b8314a12f867dceadbb04b83aa02346c41f46bc81f8bca3bdcf
"""

from __future__ import annotations

import json
import posixpath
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

# What decides the answer, under lineagepilot_core: the reader, its linker and its table of the Hub
# included, as the labels describe what it links, not only what it reads; the shared reading and
# matching code; the parsers it reads with; the dbt parser, whose graph it links to; the graph's
# model and IDs, and how identifiers are folded. More than may be needed, so that the freeze is
# strict.
HASH_FILES = (
    "readers/meltano/*.py",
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
# What the results are broken down by: a stream, or a dbt run
GROUP = "unit"
# Each repository's dbt projects' targets (../dbt_files.py)
TARGETS = HERE / "targets.json"

STREAM, DBT_RUN = "meltano_stream", "meltano_dbt_run"
EVERY_STREAM = "*"
LISTS = ("writes", "runs")

# Why a link is a miss
NOT_FOUND = "not found: no such task"
ONLY_PIPELINE = "only an unknown about its pipeline"
ONLY_FILE = "only an unknown about its file"
UNKNOWN = "unknown"
UNLINKED = "unlinked: its pipeline touches no dbt node, so what it did not read is only counted"
NOT_READ = "its command is not read: counted only"
WRONG = "wrong node set"
WRONG_PROJECT = "wrong project"
NOTHING = "linked to nothing, and no unknown"
LINKED_FOR_NONE = "linked where the label expects no link"
UNKNOWN_FOR_NONE = "unknown where the label expects no link"
GUESS = "resolved to a guess where only unknown is correct"
DROPPED = "silently dropped: no link and no unknown"

# The reader's unknowns that are one stream's or one table's, not their block's
_OF_STREAM = re.compile(r"the stream (.+?): ")
_OF_TABLE = re.compile(
    r"the table name (['\"])(?P<a>.+?)\1 is the end of"
    r"|its table, (?P<b>[^,]+), (?:is|ends the name of) the table dbt builds"
)
# The legacy schedule's transform: its dbt run's, not its streams'
_TRANSFORM = re.compile(r"its transform is \S+, which runs Meltano's legacy dbt transformer")
# What a dbt command builds, as the labels list it: never a test
_BUILT = ("model.", "seed.", "snapshot.")
_OTHERS = ("seed.", "snapshot.")


# The read


def _scan(root: Path, label: dict[str, Any], paths: Any) -> dict[str, Any]:
    """Each pipeline and task the reader found, with what each does in each dbt project's graph."""
    from lineagepilot_core.readers.meltano.link import link_meltano
    from lineagepilot_core.readers.meltano.scan import scan_meltano

    found = dbt_files.targets(TARGETS)
    tasks: dict[str, dict[str, Any]] = {}
    pipelines: dict[str, dict[str, Any]] = {}
    out: dict[str, Any] = {
        "projects": [],
        "adapters": {},
        "summaries": {},
        "meltano_projects": [],
        "files_read": 0,
        "problems": [],
        "notes": [],
        "file_unknowns": {},
    }
    with tempfile.TemporaryDirectory() as scratch:
        for project in label.get("dbt_projects") or ["."]:
            project = bi.norm(project)
            entry = dbt_files.entry_for(found, label["repo"], project)
            graph, manifest, notes = dbt_files.index(root, project, entry, Path(scratch))
            out["notes"] += [f"{project}: {n}" for n in notes]
            # Through JSON, as it comes from the child process
            scan = json.loads(
                json.dumps(scan_meltano(root / project, root, paths, manifest=manifest))
            )
            summary = link_meltano(graph, scan)
            out["projects"].append(project)
            out["adapters"][project] = graph.adapter_type
            out["summaries"][project] = {
                key: getattr(summary, key)
                for key in ("pipelines", "tasks", "links", "unknowns", "opaque_tasks", "unlinked")
            }
            files = scan.get("files") or {}
            out["meltano_projects"] = sorted({*out["meltano_projects"], *files.get("projects", [])})
            out["files_read"] = max(out["files_read"], files.get("read") or 0)
            out["problems"] += [p for p in scan["problems"] if p not in out["problems"]]
            for unknown in scan["unknowns"]:
                reasons = out["file_unknowns"].setdefault(bi.norm(unknown["file"]), [])
                if unknown["reason"][:300] not in reasons:
                    reasons.append(unknown["reason"][:300])
            _read(graph, scan, project, pipelines, tasks)
    return {"pipelines": list(pipelines.values()), "tasks": list(tasks.values()), **out}


def _read(
    graph: Any,
    scan: dict[str, Any],
    project: str,
    pipelines: dict[str, dict[str, Any]],
    tasks: dict[str, dict[str, Any]],
) -> None:
    """Each pipeline and task of one project's scan, with what it does in that project's graph."""
    from lineagepilot_core.graph.ids import pipeline_node_id, task_node_id
    from lineagepilot_core.graph.model import MELTANO
    from lineagepilot_core.readers.meltano.link import MELTANO_ORIGINS

    for record in scan["pipelines"]:
        names = record.get("names") or []
        if not names or not all(isinstance(n, str) and n for n in names):
            continue
        pipeline_id = pipeline_node_id(MELTANO, *names)
        pipeline = pipelines.setdefault(
            pipeline_id,
            {
                "id": pipeline_id,
                "folder": bi.norm(names[0]),
                "names": names[1:],
                "file": record["file"],
                "line": record["line"],
                "reasons": [u["reason"][:300] for u in record.get("unknowns") or []],
                "projects": {},
            },
        )
        pipeline["projects"][project] = {
            "in_graph": pipeline_id in graph.nodes,
            "unknowns": bi.unknowns_at(graph, [pipeline_id], MELTANO_ORIGINS),
        }
        for task in record.get("tasks") or []:
            if not isinstance(task.get("key"), str) or not task["key"]:
                continue
            task_id = task_node_id(pipeline_id, task["key"])
            kept = tasks.setdefault(
                task_id,
                {
                    "id": task_id,
                    "pipeline": pipeline_id,
                    "folder": pipeline["folder"],
                    "names": pipeline["names"],
                    "key": task["key"],
                    "kind": task.get("subkind"),
                    "file": task["file"],
                    "line": task["line"],
                    "opaque": task.get("opaque") is True,
                    "reasons": [u["reason"][:300] for u in task.get("unknowns") or []],
                    "notes": [n[:300] for n in task.get("notes") or []][:5],
                    "projects": {},
                },
            )
            kept["projects"][project] = _state(graph, task_id, task)


def _state(graph: Any, task_id: str, task: dict[str, Any]) -> dict[str, Any]:
    """What one task does in one dbt project's graph. One that is not in the graph does nothing."""
    from lineagepilot_core.graph.model import EdgeKind
    from lineagepilot_core.readers.meltano.link import FROM_THE_CATALOG, MELTANO_ORIGINS

    adapter = graph.adapter_type
    # Each stream the reader names, with its table's end, folded as the graph folds it
    tables = {s["stream"]: _tail(s.get("parts") or [], adapter) for s in task.get("streams") or []}
    in_graph = task_id in graph.nodes
    edges: list[dict[str, Any]] = []
    runs: dict[str, str] = {}
    for edge in graph.out_edges(task_id) if in_graph else ():
        if edge.kind is EdgeKind.LOADS:
            relation = _relation(graph, edge.downstream)
            catalog = edge.transformation == FROM_THE_CATALOG
            edges.append(
                {
                    "node": edge.downstream,
                    "relation": relation,
                    "catalog": catalog,
                    # The streams whose table it is
                    "streams": []
                    if catalog
                    else [s for s, t in tables.items() if _ends(relation, t)],
                    "confidence": edge.confidence.value,
                }
            )
        elif edge.kind is EdgeKind.ORCHESTRATES and edge.downstream.startswith(_BUILT):
            runs[edge.downstream] = edge.confidence.value
    links = [link for link in task.get("runs") or [] if isinstance(link, dict)]
    built, tested = (
        {
            node
            for link in links
            if link.get("status") == "resolved" and (link.get("dbt_command") == "test") is test
            for node in link.get("resolved_nodes") or []
        }
        for test in (False, True)
    )
    only_tested = sorted((tested - built) & set(runs))
    ephemeral = sorted(
        n
        for n in built & set(runs)
        if n in graph.nodes and graph.nodes[n].materialization == "ephemeral"
    )
    return {
        "in_graph": in_graph,
        "tables": tables,
        "edges": edges,
        "runs": runs,
        "only_tested": only_tested,
        "ephemeral": ephemeral,
        "seeded": {
            seed: _seeded(graph, seed)
            for seed in runs
            if seed.startswith("seed.") and seed not in only_tested
        },
        "unknowns": bi.unknowns_at(graph, [task_id], MELTANO_ORIGINS) if in_graph else [],
        "runs_dbt": any(link.get("status") == "resolved" for link in links),
        "run_projects": sorted(
            {bi.norm(link["project_path"]) for link in links if link.get("project_path")}
        ),
    }


def _relation(graph: Any, node_id: str) -> list[str]:
    node = graph.nodes.get(node_id)
    relation = getattr(node, "relation_id", None) or ""
    return relation.removeprefix("relation:").split(".") if relation else []


def _seeded(graph: Any, seed: str) -> list[str]:
    """The sources that read the table a seed builds."""
    from lineagepilot_core.graph.model import NodeKind

    relation = getattr(graph.nodes.get(seed), "relation_id", None)
    if not relation:
        return []
    return sorted(
        n.id
        for n in graph.logical_nodes_for(relation)
        if n.kind is NodeKind.SOURCE and n.id != seed
    )


def _tail(parts: Iterable[Any], adapter: str | None) -> list[str]:
    """A table's schema and name, or its name alone, folded as the adapter folds them."""
    from lineagepilot_core.graph.ids import normalise_identifier

    named = [normalise_identifier(p, adapter) for p in parts if isinstance(p, str) and p]
    return named[-2:]


def _ends(relation: list[str], tail: list[str]) -> bool:
    return bool(tail) and relation[-len(tail) :] == tail


def _default_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    from lineagepilot_core.readers.meltano.discovery import DEFAULT_PATHS

    return _scan(root, label, DEFAULT_PATHS)


SCANS = {"default_paths": _default_paths}


# Matching


def _folder(entry: dict[str, Any]) -> str:
    """The Meltano project a label is in: the folder of its ``meltano.yml``."""
    return bi.norm(posixpath.dirname(bi.norm(entry.get("meltano_project"))))


def _named(name: str, text: str) -> bool:
    """Whether an unknown names a plugin."""
    return re.search(rf"(?<![\w-]){re.escape(name)}(?![\w-])", text) is not None


def _keys(entry: dict[str, Any]) -> set[str]:
    """The task keys a dbt run's label answers to: ``<plugin>:<command>``, as the reader names it,
    or the task as written."""
    plugin, command = entry.get("plugin"), entry.get("command")
    keys = {f"{plugin}:{command}" if command else str(plugin)}
    written = entry.get("task_as_written")
    if isinstance(written, str) and written and " " not in written.strip():
        keys.add(written.strip())
    return keys


def _tasks(entry: dict[str, Any], scan: dict[str, Any]) -> list[dict[str, Any]]:
    """The reader's tasks of a label's unit."""
    folder = _folder(entry)
    here = [t for t in scan["tasks"] if t["folder"] == folder]
    if entry["unit"] == STREAM:
        key = f"{entry.get('extractor')}-to-{entry.get('loader')}"
        return [t for t in here if t["kind"] == "extract_load" and t["key"] == key]
    if entry.get("job") is None:  # a legacy schedule's transform: its block
        schedules = [["schedule", s] for s in entry.get("schedules") or []]
        return [t for t in here if t["kind"] == "extract_load" and t["names"] in schedules]
    keys = _keys(entry)
    return [
        t
        for t in here
        if t["kind"] == "command" and t["names"] == ["job", entry["job"]] and t["key"] in keys
    ]


def _about(entry: dict[str, Any], scan: dict[str, Any]) -> tuple[list[dict[str, Any]], list[str]]:
    """The unknowns of the pipelines that are about a unit: those in the graph, and what the
    reader said of those it left out. For a stream, the unknowns that name its extractor; for a
    dbt run, its job's or its schedule's."""
    folder = _folder(entry)
    here = [p for p in scan["pipelines"] if p["folder"] == folder]
    if entry["unit"] == STREAM:
        extractor = str(entry.get("extractor"))

        def about(text: str) -> bool:
            return _named(extractor, text)

    else:
        job = entry.get("job")
        names = [["schedule", s] for s in entry.get("schedules") or []] if job is None else []
        here = [p for p in here if p["names"] in (names or [["job", job]])]

        def about(text: str) -> bool:
            return True

    shown = [
        u
        for p in here
        for s in p["projects"].values()
        if s["in_graph"]
        for u in s["unknowns"]
        if about(_said(u))
    ]
    counted = [
        r
        for p in here
        if not any(s["in_graph"] for s in p["projects"].values())
        for r in p["reasons"]
        if about(r)
    ]
    return shown, counted


def _projects(entry: dict[str, Any], label: dict[str, Any], scan: dict[str, Any]) -> list[str]:
    """The dbt projects whose graphs a resolved link is compared in."""
    every = scan["projects"]
    if entry["unit"] == DBT_RUN and entry.get("project_path") is not None:
        return [bi.norm(entry["project_path"])]
    if entry["unit"] == STREAM:
        writes = set(entry.get("writes") or [])
        found = {
            bi.norm(s["project_path"])
            for s in label.get("dbt_sources") or []
            if s.get("id") in writes and s.get("project_path") is not None
        }
        if found & set(every):
            return sorted(found & set(every))
    return list(every)


def _said(unknown: dict[str, Any]) -> str:
    """What the reader said of an unknown in the graph, without where it is."""
    return unknown["reason"].partition(": ")[2] or unknown["reason"]


def _is_transform(text: str) -> bool:
    return _TRANSFORM.match(text) is not None


def _stream_unknown(text: str, stream: str, table: list[str], adapter: str | None) -> bool:
    """Whether what the reader said of an unknown at a block is this stream's: not another
    stream's or table's, and not the legacy transform's."""
    if _is_transform(text):
        return False
    if stream == EVERY_STREAM:
        return True
    named = _OF_STREAM.match(text)
    if named is not None:
        return named.group(1) == stream
    found = _OF_TABLE.match(text)
    if found is not None:
        name = _tail((found.group("a") or found.group("b") or "").split("."), adapter)
        return _ends(name, table) or _ends(table, name)
    return True


def _takes(edge: dict[str, Any], stream: str, table: list[str], state: dict[str, Any]) -> bool:
    """Whether a block's edge is a named stream's: its own table's, or, where the block names no
    stream so, the label's table's."""
    if edge["catalog"]:
        return _ends(edge["relation"], table)
    if stream in state["tables"]:
        return stream in edge["streams"]
    return _ends(edge["relation"], table)


def _done(
    entry: dict[str, Any],
    tasks: list[dict[str, Any]],
    project: str,
    others: list[tuple[str, list[str]]],
    adapter: str | None,
) -> dict[str, Any] | None:
    """What a unit's tasks do in one project's graph, and what the reader said of it there. None
    when none of them is in the scan of that project."""
    states = [(t, t["projects"][project]) for t in tasks if project in t["projects"]]
    if not states:
        return None
    lists: dict[str, dict[str, str]] = {name: {} for name in LISTS}
    found: dict[str, Any] = {
        "in_graph": any(s["in_graph"] for _, s in states),
        "unknowns": [],
        "counted": [],
        "only_tested": sorted({n for _, s in states for n in s["only_tested"]}),
        "ephemeral": sorted({n for _, s in states for n in s["ephemeral"]}),
        "runs_dbt": False,
        "run_projects": sorted({p for _, s in states for p in s["run_projects"]}),
        "streams_read": sorted({n for _, s in states for n in s["tables"]}),
        "opaque": any(t["opaque"] for t, _ in states),
        "claims": [],
        "confidence": [],
    }
    stream = str(entry.get("stream"))
    table = _tail(str(entry.get("table") or "").split("."), adapter)
    legacy = entry["unit"] == DBT_RUN and entry.get("job") is None
    for task, state in states:
        if entry["unit"] == STREAM:
            for edge in state["edges"]:
                if stream == EVERY_STREAM:
                    taken = not any(_takes(edge, s, t, state) for s, t in others)
                else:
                    taken = _takes(edge, stream, table, state)
                if taken:
                    lists["writes"][edge["node"]] = edge["confidence"]
                    found["claims"].append((project, task["id"], edge["node"]))
            mine = [
                u for u in state["unknowns"] if _stream_unknown(_said(u), stream, table, adapter)
            ]
            counted = [r for r in task["reasons"] if _stream_unknown(r, stream, table, adapter)]
        elif legacy:
            mine = [u for u in state["unknowns"] if _is_transform(_said(u))]
            counted = [r for r in task["reasons"] if _is_transform(r)]
        else:
            for node, confidence in state["runs"].items():
                found["claims"].append((project, task["id"], node))
                if node not in found["only_tested"] and node not in found["ephemeral"]:
                    lists["runs"][node] = confidence
            for seed, sources in state["seeded"].items():
                for source in sources:
                    lists["writes"].setdefault(source, state["runs"][seed])
            found["runs_dbt"] = found["runs_dbt"] or state["runs_dbt"]
            mine, counted = state["unknowns"], task["reasons"]
        found["unknowns"] += [u for u in mine if not _remote(u)]
        if not state["in_graph"]:
            found["counted"] += counted
    found["linked"] = any(lists.values()) or bool(found["only_tested"] or found["ephemeral"])
    found["confidence"] = bi.weakest(c for named in lists.values() for c in named.values())
    for name in LISTS:
        found[name] = sorted(lists[name])
    return found


def _remote(unknown: dict[str, Any]) -> bool:
    """The unknown that says a dbt command is another project's, which its own server reads."""
    from lineagepilot_core.readers.common.categories import UnknownCategory, label

    return unknown.get("reference") == label(UnknownCategory.REMOTE_MANIFEST.value)


def _others(names: Iterable[str]) -> set[str]:
    return {n for n in names if n.startswith(_OTHERS)}


def differences(
    wanted: dict[str, list[str]], got: dict[str, Any]
) -> tuple[dict[str, dict[str, list[str]]], dict[str, dict[str, list[str]]]]:
    """Where a unit's lists are not the label's: in what decides the outcome, and in the seeds
    and snapshots."""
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


def _merged(states: list[dict[str, Any]]) -> dict[str, Any]:
    """A unit's states in several projects' graphs, as one."""
    found: dict[str, Any] = {name: sorted({n for s in states for n in s[name]}) for name in LISTS}
    for key in ("unknowns", "counted"):
        found[key] = [u for s in states for u in s[key]]
    for key in ("only_tested", "ephemeral", "run_projects", "streams_read"):
        found[key] = sorted({n for s in states for n in s[key]})
    for key in ("in_graph", "runs_dbt", "opaque", "linked"):
        found[key] = any(s[key] for s in states)
    found["confidence"] = bi.weakest(s["confidence"] for s in states if s["confidence"])
    return found


# Outcomes


def score(label: dict[str, Any], scan: dict[str, Any]) -> dict[str, Any]:
    """Each labelled link's outcome, what was found that no label expects, and counts."""
    rows: list[dict[str, Any]] = []
    false_positives: list[dict[str, Any]] = []
    claimed: set[tuple[str, str, str]] = set()
    used: set[str] = set()
    named = _named_streams(label)
    for entry in label["links"]:
        row = _row(entry)
        rows.append(row)
        tasks = _tasks(entry, scan)
        used.update(t["id"] for t in tasks)
        others = [
            (s, t)
            for s, t in named.get((_folder(entry), entry.get("extractor"), entry.get("loader")), [])
            if s != entry.get("stream")
        ]
        states: dict[str, dict[str, Any]] = {}
        for project in scan["projects"]:
            adapter = scan["adapters"][project]
            folded = [(s, _tail(str(t or "").split("."), adapter)) for s, t in others]
            state = _done(entry, tasks, project, folded, adapter) if tasks else None
            if state is not None:
                states[project] = state
                claimed.update(state["claims"])
        about, counted = _about(entry, scan)
        about_file = scan["file_unknowns"].get(bi.norm(entry.get("meltano_project")))
        if entry["expect"] == "none":
            _none(row, entry, states, false_positives)
        elif entry["expect"] == "unknown":
            _unknown(row, states, about, about_file if not tasks else None, counted)
        else:
            _resolved(row, entry, label, scan, tasks, states, about, about_file, counted)
    false, unknown = _unexpected(scan, claimed, used)
    return {
        "rows": rows,
        "false_positives": false_positives + false,
        "unexpected_unknown_links": unknown,
        "stats": _stats(scan, used),
    }


def _named_streams(label: dict[str, Any]) -> dict[tuple[str, Any, Any], list[tuple[str, Any]]]:
    """Each block's labelled streams but ``*``, with their tables, by Meltano project, extractor
    and loader: what a ``*`` stream is not."""
    found: dict[tuple[str, Any, Any], list[tuple[str, Any]]] = {}
    for entry in label["links"]:
        if entry.get("unit") == STREAM and entry.get("stream") != EVERY_STREAM:
            key = (_folder(entry), entry.get("extractor"), entry.get("loader"))
            found.setdefault(key, []).append((str(entry.get("stream")), entry.get("table")))
    return found


def _row(entry: dict[str, Any]) -> dict[str, Any]:
    row: dict[str, Any] = {
        "id": entry["id"],
        "unit": entry["unit"],
        "meltano_project": entry.get("meltano_project"),
        "file": entry.get("file"),
        "line": entry.get("line"),
        "expect": entry["expect"],
        "unsure": str(entry.get("notes") or "").lstrip().startswith(bi.UNSURE),
    }
    keys = ("extractor", "stream", "loader") if entry["unit"] == STREAM else ("job", "plugin")
    for key in keys:
        row[key] = entry.get(key)
    if entry["unit"] == DBT_RUN:
        row["command"] = entry.get("command")
    return row


def _got(state: dict[str, Any]) -> dict[str, list[str]]:
    return {k: state[k] for k in (*LISTS, "only_tested", "ephemeral") if state.get(k)}


def _none(
    row: dict[str, Any],
    entry: dict[str, Any],
    states: dict[str, dict[str, Any]],
    false_positives: list[dict[str, Any]],
) -> None:
    """A label that expects no link: about every project."""
    linked = sorted(p for p, s in states.items() if s["linked"])
    unknowns = [u for s in states.values() for u in s["unknowns"]]
    if linked:
        state = _merged([states[p] for p in linked])
        row.update(outcome="miss", reason=LINKED_FOR_NONE, got=_got(state))
        false_positives.append(
            {
                "id": entry["id"],
                "unit": entry["unit"],
                "file": entry.get("file"),
                "line": entry.get("line"),
                "projects": linked,
                "links": _got(state),
                "confidence": state["confidence"],
                "why": "the label expects no link",
            }
        )
    elif unknowns:
        row.update(outcome="miss", reason=UNKNOWN_FOR_NONE, detail=unknowns[0]["reason"])
    else:
        row["outcome"] = "correct"


def _unknown(
    row: dict[str, Any],
    states: dict[str, dict[str, Any]],
    about: list[dict[str, Any]],
    about_file: list[str] | None,
    counted: list[str],
) -> None:
    """A label that expects an unknown: answered by one at the unit, at its pipeline, or, where
    the reader made no task, at its file."""
    unknowns = [u for s in states.values() for u in s["unknowns"]] or about
    if unknowns:
        row.update(outcome="unknown_legit", detail=unknowns[0]["reason"])
    elif about_file:
        row.update(outcome="unknown_legit", detail=about_file[0])
    elif linked := [s for s in states.values() if s["linked"]]:
        row.update(outcome="miss", reason=GUESS, got=_got(_merged(linked)))
    elif any(s["opaque"] for s in states.values()):
        row.update(outcome="miss", reason=NOT_READ)
    elif reasons := [r for s in states.values() for r in s["counted"]] or counted:
        row.update(outcome="miss", reason=UNLINKED, detail=reasons[0])
    else:
        row.update(outcome="miss", reason=DROPPED)


def _resolved(
    row: dict[str, Any],
    entry: dict[str, Any],
    label: dict[str, Any],
    scan: dict[str, Any],
    tasks: list[dict[str, Any]],
    states: dict[str, dict[str, Any]],
    about: list[dict[str, Any]],
    about_file: list[str] | None,
    counted: list[str],
) -> None:
    """A label that expects a link: compared in its projects' graphs."""
    wanted = {name: sorted(entry.get(name) or []) for name in LISTS}
    row["expected_nodes"] = sum(len(names) for names in wanted.values())
    if not tasks or not states:
        if about:
            row.update(outcome="miss", reason=ONLY_PIPELINE, detail=about[0]["reason"])
        elif counted:
            row.update(outcome="miss", reason=UNLINKED, detail=counted[0])
        elif about_file:
            row.update(outcome="miss", reason=ONLY_FILE, detail=about_file[0])
        else:
            row.update(outcome="miss", reason=NOT_FOUND)
        return
    projects = _projects(entry, label, scan)
    own = [states[p] for p in projects if p in states]
    state = _merged(own) if own else _merged(list(states.values()))
    linked = sorted(p for p, s in states.items() if s["linked"])
    row["confidence"] = state["confidence"]
    if also := [p for p in linked if p not in projects]:
        row["also_linked_in"] = also
    for left_out in ("only_tested", "ephemeral"):
        if state[left_out]:
            row[left_out] = state[left_out]
    wrong, others = differences(wanted, state)
    if state["linked"] or not wrong:
        row["other_nodes_match"] = not others
        if others:
            row["other_nodes_diff"] = others
    if state["linked"] and state["unknowns"]:
        row["also_unknown"] = state["unknowns"][0]["reason"]
    # The dbt project the reader runs a command in, where it is another one
    ran_in = [p for p in state["run_projects"] if p not in projects]
    if state["opaque"] and not state["linked"]:
        row.update(outcome="miss", reason=NOT_READ)
    elif not state["in_graph"] and state["counted"]:
        row.update(outcome="miss", reason=UNLINKED, detail=state["counted"][0])
    elif ran_in and not state["linked"]:
        row.update(outcome="miss", reason=WRONG_PROJECT, got=ran_in, expected=projects)
    elif state["unknowns"] and not state["linked"]:
        row.update(outcome="miss", reason=UNKNOWN, detail=state["unknowns"][0]["reason"])
    elif wrong and state["linked"]:
        row.update(outcome="miss", reason=WRONG, wrong=wrong)
    elif not wrong and (state["linked"] or state["runs_dbt"]):
        row["outcome"] = "correct"
    elif also:
        row.update(outcome="miss", reason=WRONG_PROJECT, got=also, expected=projects)
    else:
        row.update(outcome="miss", reason=NOTHING)
        if entry["unit"] == STREAM:
            row["streams_read"] = state["streams_read"][:20]


def _unexpected(
    scan: dict[str, Any], claimed: set[tuple[str, str, str]], used: set[str]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """What the reader links that no labelled unit was compared with: one false positive for each
    stream, each table from the catalog, and each command. And each task no label names, linked to
    nothing, with an unknown at it."""
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    unknown: list[dict[str, Any]] = []
    for task in scan["tasks"]:
        for project, state in task["projects"].items():
            edges = [(e["node"], e["confidence"], _group(e)) for e in state["edges"]]
            edges += [(n, c, "runs") for n, c in state["runs"].items()]
            for node, confidence, group in edges:
                if (project, task["id"], node) in claimed:
                    continue
                found = groups.setdefault(
                    (task["id"], group),
                    {
                        "id": task["id"],
                        "unit": DBT_RUN if group == "runs" else STREAM,
                        "stream": None if group == "runs" else group,
                        "file": task["file"],
                        "line": task["line"],
                        "projects": [],
                        "links": {},
                        "confidence": [],
                        "why": "no label expects it",
                    },
                )
                if project not in found["projects"]:
                    found["projects"].append(project)
                into = "runs" if group == "runs" else "writes"
                found["links"].setdefault(into, [])
                if node not in found["links"][into]:
                    found["links"][into].append(node)
                found["confidence"].append(confidence)
        if task["id"] in used:
            continue
        states = task["projects"].values()
        shown = [u for s in states for u in s["unknowns"] if not _remote(u)]
        if shown and not any(s["edges"] or s["runs"] for s in states):
            unknown.append(
                {
                    "id": task["id"],
                    "file": task["file"],
                    "line": task["line"],
                    "projects": sorted(p for p, s in task["projects"].items() if s["unknowns"]),
                    "unknowns": [u["reason"] for u in shown][:3],
                }
            )
    false = []
    for found in groups.values():
        found["confidence"] = bi.weakest(found["confidence"])
        found["links"] = {k: sorted(v) for k, v in found["links"].items()}
        false.append(found)
    return false, unknown


def _group(edge: dict[str, Any]) -> str:
    """Which of a block's streams an edge is: its stream's name, or, from the catalog, its table."""
    if edge["catalog"]:
        return f"{EVERY_STREAM} {'.'.join(edge['relation'][-2:])}"
    return edge["streams"][0] if edge["streams"] else "?"


def _stats(scan: dict[str, Any], used: set[str]) -> dict[str, Any]:
    in_graph = [t for t in scan["tasks"] if any(s["in_graph"] for s in t["projects"].values())]
    return {
        "meltano_projects": len(scan["meltano_projects"]),
        "meltano_files_read": scan["files_read"],
        "pipelines_read": len(scan["pipelines"]),
        "tasks_read": len(scan["tasks"]),
        "tasks_in_graph": len(in_graph),
        "tasks_unlabelled": len([t for t in scan["tasks"] if t["id"] not in used]),
        "opaque_commands": sum(t["opaque"] for t in scan["tasks"]),
        "pipeline_unknowns": sum(
            len(s["unknowns"]) for p in scan["pipelines"] for s in p["projects"].values()
        ),
        "reader_summaries": scan["summaries"],
        "files_with_unknowns": len(scan["file_unknowns"]),
        "problems": len(scan["problems"]),
        "manifest_notes": scan["notes"],
    }
