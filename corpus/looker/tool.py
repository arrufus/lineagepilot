"""What is particular to scoring the Looker reader (task 9.9; ../score.py runs it).

The reader is scored on the graph it leaves (``../bi.py``), against each dbt project's manifest
(``../dbt_files.py`` and ``targets.json``). Each Looker consumer is a record, under the label ID it
answers to:

- **A view**, ``view:<name>``, reads the dbt nodes its table names, and those of the views its
  table reads through ``${view.SQL_TABLE_NAME}``, as the labels' view nodes are. The linker also
  makes a view read the views its fields name, and a native derived table the views of its
  explore, so that impact reaches it; the read says which of a view's reads are its table's
  (``how``), and only those count here. Its fields are its columns, each with the dbt columns it
  reads, followed through ``${field}`` and ``${view.field}``. A view declared in two files is one
  node, so two labels (``view:<name>@<file>``) answer to it.
- **An explore**, ``explore:<model>.<explore>``, reads what the views ``part_of`` it read.
- **A LookML dashboard**, ``dashboard:<name>``, reads what the views of the fields it uses read,
  and of any view those fields' SQL reaches. Its fields are ``<view>.<field>``.

A view that reads nothing from dbt is not a node, so it has no record: that is right for a label
that expects ``none``.

Each repository is scanned for each of its dbt projects, as the server reads one project at a
time. It is scanned twice: in the folders its label names, which measures the reader, and with
the default, the whole workspace, which is what a user gets without touching a setting.

Frozen on 30 November 2026 at e9f575a (0.5.0's reader, after task 9.9's fixtures):
reader_sha256 a9fe1f0aba9747bf6f802184a37d94122c6262a7bc24778ac778ed17087fe5a6
"""

from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
if str(HERE.parent) not in sys.path:
    sys.path.insert(0, str(HERE.parent))

import bi  # noqa: E402

# What decides the answer, under lineagepilot_core: the reader, its linker included, as the labels
# may describe what it links, not only what it reads; the shared reading and matching code; the
# parsers it reads with and the SQL dialects; and how identifiers are folded. More than may
# be needed, so that the freeze is strict.
# Since LP-5hw it also holds every parser and rule these import, and what those import
# (test_corpus_score.py checks it), so results scored before then have other hashes.
HASH_FILES = (
    "readers/looker/*.py",
    "readers/common/*.py",
    "parsers/safe_yaml.py",
    "parsers/_json.py",
    "parsers/data_flow_annotations.py",
    "parsers/sql_lineage.py",
    "graph/ids.py",
    "parsers/base.py",
    "parsers/dbt_semantic.py",
    "parsers/sql_parser.py",
)
# What the results are broken down by: a label's unit
GROUP = "unit"
# Each repository's dbt projects' targets (../dbt_files.py)
TARGETS = HERE / "targets.json"


def _read(project: Path, workspace: Path, paths: Any, manifest: Path) -> dict[str, Any]:
    from lineagepilot_core.readers.looker.scan import scan_looker

    return scan_looker(project, workspace, paths, manifest=manifest)


def _scan(root: Path, label: dict[str, Any], paths: Any) -> dict[str, Any]:
    from lineagepilot_core.readers.looker.link import LOOKER_ORIGINS, link_looker

    return bi.run_reader(root, label, TARGETS, _read, link_looker, paths, records, LOOKER_ORIGINS)


def _labelled_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    return _scan(root, label, label["scan"]["paths"])


def _default_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    from lineagepilot_core.readers.looker.discovery import DEFAULT_PATHS

    return _scan(root, label, DEFAULT_PATHS)


# Each repository's scans, the first in full in the results, the others by their metrics
SCANS = {"labelled_paths": _labelled_paths, "default_paths": _default_paths}


# How a view's table reads another view: ${view.SQL_TABLE_NAME}. A native derived table's reads
# of its explore's views are "explore_source", and are not its table's relations.
_TABLE_READS = frozenset({"sql_table_name", "derived_table"})


def _table_views(scan: dict[str, Any]) -> dict[str, set[str]]:
    """The views each view's table reads through ``${view.SQL_TABLE_NAME}``, in any model."""
    found: dict[str, set[str]] = {}
    for record in scan.get("views") or []:
        table = record.get("table") if isinstance(record, dict) else None
        if not isinstance(table, dict) or not isinstance(record.get("name"), str):
            continue
        for read in table.get("views") or []:
            if isinstance(read, dict) and read.get("how") in _TABLE_READS:
                found.setdefault(record["name"], set()).add(read.get("name"))
    return found


class _Views:
    """What each view's table reads at node level, through the views it reads, with how sure."""

    def __init__(self, graph: Any, table_views: dict[str, set[str]]) -> None:
        self.graph = graph
        self.table_views = table_views
        self.found: dict[str, tuple[set[str], list[str]]] = {}

    def reads(self, view: str, seen: frozenset[str] = frozenset()) -> tuple[set[str], list[str]]:
        from lineagepilot_core.graph.model import DBT_KINDS, LOOKER, EdgeKind

        if view in self.found:
            return self.found[view]
        names: set[str] = set()
        confidences: list[str] = []
        for edge in self.graph.out_edges(view, (EdgeKind.CONSUMES,)):
            node = self.graph.nodes.get(edge.downstream)
            if node is None:
                continue
            if node.kind in DBT_KINDS:
                name = bi.dbt_name(self.graph, node.id)
                if name is not None:
                    names.add(name)
                    confidences.append(edge.confidence.value)
            elif (
                node.tool == LOOKER
                and node.subkind == "view"
                and node.id not in seen
                and node.name in self.table_views.get(self.graph.nodes[view].name, ())
            ):
                more, how = self.reads(node.id, seen | {view})
                names |= more
                confidences += how
        if not seen:
            self.found[view] = (names, confidences)
        return names, confidences


def _owner_views(graph: Any, column: str) -> set[str]:
    """The Looker views whose fields a field reads, itself included, through ``${view.field}``."""
    from lineagepilot_core.graph.model import LOOKER, EdgeKind

    owners: set[str] = set()
    seen: set[str] = set()
    waiting = [column]
    while waiting:
        current = waiting.pop()
        if current in seen or current not in graph.columns:
            continue
        seen.add(current)
        owner = graph.nodes.get(graph.columns[current].node_id)
        if owner is None or owner.tool != LOOKER:
            continue
        owners.add(owner.id)
        for edge in graph.out_edges(current, (EdgeKind.CONSUMES,)):
            waiting.append(edge.downstream)
    return owners


def records(graph: Any, project: str, scan: dict[str, Any]) -> list[dict[str, Any]]:
    """Each Looker consumer in the graph, as the labels describe it."""
    from lineagepilot_core.graph.model import LOOKER, EdgeKind, LineageState, NodeKind
    from lineagepilot_core.readers.looker.link import LOOKER_ORIGINS

    views = _Views(graph, _table_views(scan))
    out = []
    for node in graph.nodes.values():
        if node.tool != LOOKER or node.kind is not NodeKind.CONSUMER:
            continue
        kind = node.subkind
        names: set[str] = set()
        confidences: list[str] = []
        fields: dict[str, dict[str, Any]] = {}
        subjects = [node.id]
        if kind == "view":
            names, confidences = views.reads(node.id)
            for column in graph.columns_of(node.id):
                fields[column.name.lower()] = bi.column_reads(graph, column.id, LOOKER)
                subjects.append(column.id)
        elif kind == "explore":
            for edge in graph.in_edges(node.id, (EdgeKind.PART_OF,)):
                more, how = views.reads(edge.upstream)
                names |= more
                confidences += how
        elif kind == "dashboard":
            for edge in graph.out_edges(node.id, (EdgeKind.CONSUMES,)):
                target = edge.downstream
                if target in graph.columns:
                    owner = graph.nodes.get(graph.columns[target].node_id)
                    for view in _owner_views(graph, target):
                        more, how = views.reads(view)
                        names |= more
                        confidences += how
                    reads = bi.column_reads(graph, target, LOOKER)
                    names |= {n for n, _ in reads["columns"]} | set(reads["whole"])
                    if owner is not None:
                        key = f"{owner.name}.{graph.columns[target].name}".lower()
                        fields[key] = reads
                elif target in graph.nodes:
                    if graph.nodes[target].tool == LOOKER:
                        more, how = views.reads(target)
                        names |= more
                        confidences += how
                    else:
                        name = bi.dbt_name(graph, target)
                        if name is not None:
                            names.add(name)
                            confidences.append(edge.confidence.value)
        else:
            continue
        unknowns = bi.unknowns_at(graph, subjects, LOOKER_ORIGINS)
        lineage = graph.consumer_lineage.get(node.id)
        unit_unknown = any(u["subject"] == node.id for u in unknowns)
        if lineage is not None and lineage.state is LineageState.UNKNOWN:
            unit_unknown = True
            if not unknowns:
                unknowns.append(
                    {"subject": node.id, "reference": "", "reason": str(lineage.reason)}
                )
        models, others = bi.split_nodes(names)
        record = {
            "id": f"{kind}:{node.id.removeprefix(f'{LOOKER}:{kind}.')}",
            "unit": kind,
            "file": bi.in_repo(project, node.file_path),
            "line": int((node.properties or {}).get("line", 0)) + 1,
            "nodes": models,
            "other_nodes": others,
            "fields": fields,
            "unknowns": unknowns,
            "unit_unknown": unit_unknown,
            "confidence": bi.weakest(confidences),
        }
        record["status"] = bi.status(record)
        out.append(record)
    return out


# A dimension group is one field; a query names one of its timeframes, <group>_<timeframe>, or
# for a duration, <interval>s_<group> (Looker's dimension_group reference)
_TIMEFRAME = re.compile(
    r"raw|time|time_of_day|hour\d*|hour_of_day|minute\d*|second|millisecond\d*|microsecond|date|"
    r"week|day_of_week|day_of_week_index|day_of_month|day_of_year|week_of_year|month|month_num|"
    r"month_name|quarter|quarter_of_year|year|fiscal_\w+|yesno"
)
_INTERVAL = re.compile(r"(?:day|hour|minute|month|quarter|second|week|year|millisecond)s_(.+)")


def field(name: str, fields: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    """A labelled field among a record's: by its name, any case, or a timeframe or interval of
    a dimension group by the group's, as the reader keeps a group as one field."""
    name = name.lower()
    if name in fields:
        return fields[name]
    view, dot, own = name.rpartition(".")
    prefix = view + dot
    groups = [
        key
        for key in fields
        if key.startswith(prefix)
        and own.startswith(key[len(prefix) :] + "_")
        and _TIMEFRAME.fullmatch(own[len(key) - len(prefix) + 1 :])
    ]
    if groups:
        return fields[max(groups, key=len)]
    interval = _INTERVAL.fullmatch(own)
    if interval and prefix + interval.group(1) in fields:
        return fields[prefix + interval.group(1)]
    return None


def score(label: dict[str, Any], scan: dict[str, Any]) -> dict[str, Any]:
    """Each labelled link's outcome, what was found that no label expects, and the counts."""
    return bi.score(label, scan, lookup=field)
