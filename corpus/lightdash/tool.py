"""What is particular to scoring the Lightdash reader (task 9.9; ../score.py runs it).

The reader is scored on the graph it leaves (``../bi.py``), against each dbt project's manifest
(``../dbt_files.py`` and ``targets.json``). Each unit the labels name is a record, under the label
ID it answers to:

- **A table**, ``table:<model>``, is the reader's ``lightdash:table.<model>``, which reads its
  model, as the labels' tables do.
- **A metric** or **a dimension**, ``metric:<model>.<name>`` or ``dimension:<model>.<name>``, is
  a column of its table, with the role the reader gives it. It reads its table's model, as the
  labels have it, and the models of the columns its SQL reads, followed through other fields.
- **A join**, ``join:<model>.<name>``, is an entry of the model's ``meta.joins`` in the manifest,
  named by its alias or its model, as the labeller named it. It reads its table's model, and the
  joined model when the reader's table reads it. The table reads its joins' ``sql_on`` columns
  together, so a join's columns are not scored apart.
- **A chart**, ``chart:<slug>``, reads its explore's model, as the read names it, and the models
  of the fields it uses. Its fields are scored one by one: the read gives each field ID's lines,
  and the reader's edges from the chart carry them.
- **A dashboard**, ``dashboard:<slug>``, reads what the charts ``part_of`` it read, and what its
  filters read.

A chart or dashboard on a model the project does not have is not a node, so it has no record.

Each repository is scanned for each of its dbt projects. It is scanned twice: in the folders its
label names, which measures the reader, and with the default, the whole workspace.

Frozen on 30 November 2026 at e9f575a (0.5.0's reader, after task 9.9's fixtures):
reader_sha256 1541db92c8614dcfa1b433dcef72f8e493b0ee90c2668b56b0d6d601dce5b678
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any
from urllib.parse import unquote

HERE = Path(__file__).resolve().parent
if str(HERE.parent) not in sys.path:
    sys.path.insert(0, str(HERE.parent))

import bi  # noqa: E402

# What decides the answer, under lineagepilot_core: the reader, its linker included, as the labels
# may describe what it links, not only what it reads; the shared reading and matching code; the
# parsers it reads with and the SQL dialects; the dbt parser, whose meta Lightdash reads; and how
# identifiers are folded. More than may be needed, so that the freeze is strict.
# Since LP-5hw it also holds every parser and rule these import, and what those import
# (test_corpus_score.py checks it), so results scored before then have other hashes.
HASH_FILES = (
    "readers/lightdash/*.py",
    "readers/common/*.py",
    "parsers/safe_yaml.py",
    "parsers/_json.py",
    "parsers/data_flow_annotations.py",
    "parsers/sql_lineage.py",
    "parsers/dbt_parser.py",
    "graph/ids.py",
    "parsers/base.py",
    "parsers/dbt_semantic.py",
    "parsers/sql_parser.py",
)
# What the results are broken down by: a label's unit
GROUP = "unit"
# Each repository's dbt projects' manifests or targets (../dbt_files.py)
TARGETS = HERE / "targets.json"
# The label field each unit's columns are in: a chart's per field, a metric's or dimension's
# for the unit as a whole
_ROLES = ("metric", "dimension")


def _read(project: Path, workspace: Path, paths: Any, manifest: Path) -> dict[str, Any]:
    from lineagepilot_core.readers.lightdash.scan import scan_lightdash

    return scan_lightdash(project, workspace, paths, manifest=manifest)


def _scan(root: Path, label: dict[str, Any], paths: Any) -> dict[str, Any]:
    from lineagepilot_core.readers.lightdash.link import LIGHTDASH_ORIGINS, link_lightdash

    return bi.run_reader(
        root, label, TARGETS, _read, link_lightdash, paths, records, LIGHTDASH_ORIGINS
    )


def _labelled_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    return _scan(root, label, label["scan"]["paths"])


def _default_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    from lineagepilot_core.readers.lightdash.discovery import DEFAULT_PATHS

    return _scan(root, label, DEFAULT_PATHS)


# Each repository's scans, the first in full in the results, the others by their metrics
SCANS = {"labelled_paths": _labelled_paths, "default_paths": _default_paths}


class _Graph:
    """The reader's Lightdash nodes, read as the labels describe them."""

    def __init__(self, graph: Any) -> None:
        from lineagepilot_core.graph.model import LIGHTDASH, NodeKind

        self.graph = graph
        self.tables = {
            n.id: n
            for n in graph.nodes.values()
            if n.tool == LIGHTDASH and n.kind is NodeKind.CONSUMER and n.subkind == "table"
        }
        self.models = {n.name: n.id for n in graph.nodes.values() if n.kind is NodeKind.MODEL}

    def model_of(self, table: str) -> str | None:
        """A table's own model, as the labels name it."""
        node = self.tables.get(table)
        model = (node.properties or {}).get("model") if node is not None else None
        return bi.dbt_name(self.graph, model) if isinstance(model, str) else None

    def reads(self, target: str) -> tuple[set[str], list[tuple[str, str]]]:
        """The dbt nodes and columns one target of an edge reads."""
        from lineagepilot_core.graph.model import DBT_KINDS, LIGHTDASH

        graph = self.graph
        if target in graph.columns:
            owner = graph.nodes.get(graph.columns[target].node_id)
            if owner is None:
                return set(), []
            if owner.kind in DBT_KINDS:
                name = bi.dbt_name(graph, owner.id)
                column = (name, graph.columns[target].name.lower())
                return ({name} if name else set()), ([column] if name else [])
            if owner.tool == LIGHTDASH:
                found = bi.column_reads(graph, target, LIGHTDASH)
                names = {n for n, _ in found["columns"]} | set(found["whole"])
                own = self.model_of(owner.id)
                return names | ({own} if own else set()), found["columns"]
            return set(), []
        node = graph.nodes.get(target)
        if node is None:
            return set(), []
        if node.kind in DBT_KINDS:
            name = bi.dbt_name(graph, target)
            return ({name} if name else set()), []
        own = self.model_of(target)
        return ({own} if own else set()), []

    def explore_model(self, explore: Any) -> str | None:
        """The model an explore is on: its table's, or the table whose ``meta.explores`` has it."""
        from lineagepilot_core.readers.lightdash.ids import table_id

        if not isinstance(explore, str):
            return None
        own = self.model_of(table_id(explore))
        if own is not None:
            return own
        for table in self.tables:
            model = self.graph.nodes.get((self.tables[table].properties or {}).get("model"))
            explores = (model.meta or {}).get("explores") if model is not None else None
            if isinstance(explores, dict) and explore in explores:
                return self.model_of(table)
        return None


def _record(
    id: str,
    unit: str,
    node: Any,
    project: str,
    names: set[str],
    fields: dict[str, dict[str, Any]],
    unknowns: list[dict[str, Any]],
    unit_unknown: bool,
    confidences: list[str],
) -> dict[str, Any]:
    models, others = bi.split_nodes(n for n in names if n)
    record = {
        "id": id,
        "unit": unit,
        "file": bi.in_repo(project, node.file_path) if node is not None else None,
        "line": int((node.properties or {}).get("line", 0)) + 1 if node is not None else 0,
        "nodes": models,
        "other_nodes": others,
        "fields": fields,
        "unknowns": unknowns,
        "unit_unknown": unit_unknown,
        "confidence": bi.weakest(confidences),
    }
    record["status"] = bi.status(record)
    return record


def _slug(node_id: str, kind: str) -> str:
    from lineagepilot_core.graph.model import LIGHTDASH

    return unquote(node_id.removeprefix(f"{LIGHTDASH}:{kind}."))


def records(graph: Any, project: str, scan: dict[str, Any]) -> list[dict[str, Any]]:
    """Each unit of the reader's Lightdash part of the graph, as the labels describe it."""
    from lineagepilot_core.graph.model import LIGHTDASH, EdgeKind, LineageState, NodeKind
    from lineagepilot_core.readers.lightdash.link import LIGHTDASH_ORIGINS

    found = _Graph(graph)
    out: list[dict[str, Any]] = []

    def unknowns_of(node_id: str, subjects: list[str]) -> tuple[list[dict[str, Any]], bool]:
        unknowns = bi.unknowns_at(graph, subjects, LIGHTDASH_ORIGINS)
        unit = any(u["subject"] == node_id for u in unknowns)
        lineage = graph.consumer_lineage.get(node_id)
        if lineage is not None and lineage.state is LineageState.UNKNOWN:
            unit = True
            if not unknowns:
                unknowns.append(
                    {"subject": node_id, "reference": "", "reason": str(lineage.reason)}
                )
        return unknowns, unit

    # Tables, their metrics and custom dimensions, and their joins
    for table_id, table in found.tables.items():
        own = found.model_of(table_id)
        own_edge = graph.edge(EdgeKind.CONSUMES, table_id, (table.properties or {}).get("model"))
        how = [own_edge.confidence.value] if own_edge is not None else []
        unknowns, unit = unknowns_of(table_id, [table_id])
        out.append(
            _record(f"table:{table.name}", "table", table, project, {own}, {}, unknowns, unit, how)
        )
        for column in graph.columns_of(table_id):
            role = column.semantic_type
            if role not in _ROLES:
                continue
            reads = bi.column_reads(graph, column.id, LIGHTDASH)
            names = {own} | {n for n, _ in reads["columns"]} | set(reads["whole"])
            column_unknowns = bi.unknowns_at(graph, [column.id], LIGHTDASH_ORIGINS)
            out.append(
                _record(
                    f"{role}:{table.name}.{column.name}",
                    role,
                    table,
                    project,
                    names,
                    {column.name.lower(): reads},
                    column_unknowns,
                    bool(column_unknowns),
                    how,
                )
            )
        model = graph.nodes.get((table.properties or {}).get("model"))
        joins = (model.meta or {}).get("joins") if model is not None else None
        for join in joins if isinstance(joins, list) else []:
            if not isinstance(join, dict) or not isinstance(join.get("join"), str):
                continue
            name = join.get("alias") if isinstance(join.get("alias"), str) else join["join"]
            joined = found.models.get(join["join"])
            edge = graph.edge(EdgeKind.CONSUMES, table_id, joined) if joined else None
            names = {own} | ({bi.dbt_name(graph, joined)} if edge is not None else set())
            join_unknowns = [u for u in unknowns if u["reference"] == join["join"]]
            out.append(
                _record(
                    f"join:{table.name}.{name}",
                    "join",
                    table,
                    project,
                    names,
                    {},
                    join_unknowns,
                    bool(join_unknowns),
                    [edge.confidence.value] if edge is not None else [],
                )
            )

    # Charts, with each field's reads by its lines
    charts = {c.get("slug"): c for c in scan.get("charts") or [] if isinstance(c, dict)}
    chart_nodes: dict[str, set[str]] = {}
    for node in graph.nodes.values():
        if node.tool != LIGHTDASH or node.kind is not NodeKind.CONSUMER or node.subkind != "chart":
            continue
        slug = _slug(node.id, "chart")
        read = charts.get(slug) or {}
        names: set[str] = {found.explore_model(read.get("explore"))} - {None}
        confidences: list[str] = []
        by_line: dict[int, list[str]] = {}
        for edge in graph.out_edges(node.id, (EdgeKind.CONSUMES,)):
            more, _ = found.reads(edge.downstream)
            names |= more
            confidences.append(edge.confidence.value)
            for evidence in edge.evidence:
                if evidence.location is not None and evidence.location.start_line is not None:
                    by_line.setdefault(evidence.location.start_line + 1, []).append(edge.downstream)
        fields: dict[str, dict[str, Any]] = {}
        uses = (
            list(read.get("fields") or [])
            + list(read.get("custom_metrics") or [])
            + list(read.get("custom_dimensions") or [])
        )
        for use in uses:
            if not isinstance(use, dict):
                continue
            field = use.get("id") or use.get("name")
            if not isinstance(field, str) or not isinstance(use.get("line"), int):
                continue
            reads = fields.setdefault(field, {"columns": [], "whole": [], "no_column": False})
            for target in by_line.get(use["line"], []):
                if target not in graph.columns:
                    continue
                owner = graph.nodes.get(graph.columns[target].node_id)
                if owner is not None and owner.tool == LIGHTDASH:
                    more = bi.column_reads(graph, target, LIGHTDASH)
                    columns, whole = more["columns"], more["whole"]
                    reads["no_column"] = reads["no_column"] or more["no_column"]
                else:
                    _, columns = found.reads(target)
                    whole = []
                reads["columns"] = sorted(set(map(tuple, reads["columns"])) | set(columns))
                reads["whole"] = sorted(set(reads["whole"]) | set(whole))
        subjects = [node.id] + [c.id for c in graph.columns_of(node.id)]
        unknowns, unit = unknowns_of(node.id, subjects)
        for unknown in unknowns:
            if "in the catalog or the docs" in unknown["reason"]:
                for field, reads in fields.items():
                    if field in unknown["reference"] or field in unknown["reason"]:
                        reads["no_column"] = True
        chart_nodes[node.id] = names
        out.append(
            _record(
                f"chart:{slug}", "chart", node, project, names, fields, unknowns, unit, confidences
            )
        )

    # Dashboards: their charts' reads, and their filters'
    for node in graph.nodes.values():
        if node.tool != LIGHTDASH or node.kind is not NodeKind.CONSUMER:
            continue
        if node.subkind != "dashboard":
            continue
        names = set()
        confidences = []
        for edge in graph.in_edges(node.id, (EdgeKind.PART_OF,)):
            names |= chart_nodes.get(edge.upstream, set())
            confidences.append(edge.confidence.value)
        for edge in graph.out_edges(node.id, (EdgeKind.CONSUMES,)):
            more, _ = found.reads(edge.downstream)
            names |= more
            confidences.append(edge.confidence.value)
        unknowns, unit = unknowns_of(node.id, [node.id])
        out.append(
            _record(
                f"dashboard:{_slug(node.id, 'dashboard')}",
                "dashboard",
                node,
                project,
                names,
                {},
                unknowns,
                unit,
                confidences,
            )
        )
    return out


def expected_fields(entry: dict[str, Any]) -> dict[str, Any]:
    """A label's columns by field: a chart's by field ID; a metric's or dimension's as one field,
    its name. A join's ``sql_on`` columns are not scored (see above), nor a table's YAML columns,
    which are the manifest's, not the reader's."""
    if entry.get("unit") == "chart":
        return entry.get("fields") or {}
    if entry.get("unit") in _ROLES:
        return {str(entry.get("name")).lower(): entry.get("columns") or []}
    return {}


def score(label: dict[str, Any], scan: dict[str, Any]) -> dict[str, Any]:
    """Each labelled link's outcome, what was found that no label expects, and the counts."""
    return bi.score(label, scan, expected_fields=expected_fields)
