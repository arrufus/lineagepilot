"""What is particular to scoring the Power BI reader (task 9.9; ../score.py runs it).

The reader is scored on the graph it leaves (``../bi.py``), against each dbt project's manifest
(``../dbt_files.py`` and ``targets.json``). Each unit the labels name is a record, under the label
ID it answers to:

- **A table**, ``table:<model>/<table>``, is the reader's ``powerbi:table.<model>/<table>``. It
  reads what its partitions read, as the labels' tables do: the dbt nodes it consumes, and, for a
  calculated table, what the tables its DAX names read. The linker also makes a table read the
  tables its measures and calculated columns name, so that impact reaches it; the read says
  which columns are the calculated table's own (``calculated_table``), and only theirs count
  here. Its columns are its fields, each with the dbt columns it reads, followed through the
  model's other columns.
- **A measure**, ``measure:<model>/<name>``, is a column of its table, with the role
  ``measure``. It reads the dbt columns its DAX reaches, through other measures and columns, and
  all of a table its DAX names alone, as the labels' convention has it. A column whose dbt column
  the manifest does not document still reads its node, which the reader names in its unknown, as
  the labels' measures reach their tables' nodes through each column.
- **A page**, ``page:<report>/<page>``, by its display name, reads what the fields its visuals
  and filters use reach, in the same way.

A table, model or page that reads nothing from dbt is not a node, so it has no record.

Each repository is scanned for each of its dbt projects. It is scanned twice: in the folders its
label names, which measures the reader, and with the default, the whole workspace.

Frozen on 30 November 2026 at e9f575a (0.5.0's reader, after task 9.9's fixtures):
reader_sha256 096deeee2be46dfdb774b103e1b02963075b8ccb6cda68c1adbc6e5146efd977
"""

from __future__ import annotations

import re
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
# parsers it reads with and the SQL dialects; and how identifiers are folded. More than may
# be needed, so that the freeze is strict.
# Since LP-5hw it also holds every parser and rule these import, and what those import
# (test_corpus_score.py checks it), so results scored before then have other hashes.
HASH_FILES = (
    "readers/powerbi/*.py",
    "readers/common/*.py",
    "parsers/_json.py",
    "parsers/safe_json.py",
    "parsers/data_flow_annotations.py",
    "parsers/sql_lineage.py",
    "graph/ids.py",
    "parsers/base.py",
    "parsers/dbt_semantic.py",
    "parsers/safe_yaml.py",
    "parsers/sql_parser.py",
)
# What the results are broken down by: a label's unit
GROUP = "unit"
# Each repository's dbt projects' manifests or targets (../dbt_files.py)
TARGETS = HERE / "targets.json"
# A page's columns are scored for the page as a whole, under this name
PAGE = "(page)"
# The reader's unknown about a column the manifest does not document names the column's node
_NO_COLUMN = re.compile(r"((?:model|source|seed|snapshot)\.\S+) has no column ")


def _read(project: Path, workspace: Path, paths: Any, manifest: Path) -> dict[str, Any]:
    from lineagepilot_core.readers.powerbi.scan import scan_powerbi

    return scan_powerbi(project, workspace, paths, manifest=manifest)


def _scan(root: Path, label: dict[str, Any], paths: Any) -> dict[str, Any]:
    from lineagepilot_core.readers.powerbi.link import POWERBI_ORIGINS, link_powerbi

    return bi.run_reader(root, label, TARGETS, _read, link_powerbi, paths, records, POWERBI_ORIGINS)


def _labelled_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    return _scan(root, label, label["scan"]["paths"])


def _default_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    from lineagepilot_core.readers.powerbi.discovery import DEFAULT_PATHS

    return _scan(root, label, DEFAULT_PATHS)


# Each repository's scans, the first in full in the results, the others by their metrics
SCANS = {"labelled_paths": _labelled_paths, "default_paths": _default_paths}


def _partition_tables(scan: dict[str, Any]) -> dict[tuple[str, str], set[str]]:
    """The tables each calculated table's DAX names, by model and table: its own columns'."""
    found: dict[tuple[str, str], set[str]] = {}
    for model in scan.get("models") or []:
        if not isinstance(model, dict) or not isinstance(model.get("name"), str):
            continue
        for table in model.get("tables") or []:
            if not isinstance(table, dict) or not isinstance(table.get("name"), str):
                continue
            names = found.setdefault((model["name"], table["name"]), set())
            for column in table.get("columns") or []:
                if not isinstance(column, dict) or column.get("kind") != "calculated_table":
                    continue
                for ref in column.get("refs") or []:
                    if isinstance(ref, list) and ref and isinstance(ref[0], str):
                        names.add(ref[0])
                names.update(t for t in column.get("tables") or [] if isinstance(t, str))
            names.discard(table["name"])
    return found


class _Graph:
    """The reader's Power BI nodes, read as the labels describe them."""

    def __init__(self, graph: Any, scan: dict[str, Any]) -> None:
        from lineagepilot_core.graph.model import POWERBI, NodeKind

        self.graph = graph
        self.partitions = _partition_tables(scan)
        self.tables = {
            n.id: n
            for n in graph.nodes.values()
            if n.tool == POWERBI and n.kind is NodeKind.CONSUMER and n.subkind == "table"
        }
        self.by_name = {
            ((n.properties or {}).get("model"), n.name): n.id for n in self.tables.values()
        }
        self.found: dict[str, tuple[set[str], list[str]]] = {}

    def table_reads(
        self, table: str, seen: frozenset[str] = frozenset()
    ) -> tuple[set[str], list[str]]:
        """What a table's partitions read, as the labels name it, with how sure."""
        from lineagepilot_core.graph.model import DBT_KINDS, EdgeKind

        if table in self.found:
            return self.found[table]
        names: set[str] = set()
        confidences: list[str] = []
        for edge in self.graph.out_edges(table, (EdgeKind.CONSUMES,)):
            node = self.graph.nodes.get(edge.downstream)
            if node is not None and node.kind in DBT_KINDS:
                name = bi.dbt_name(self.graph, node.id)
                if name is not None:
                    names.add(name)
                    confidences.append(edge.confidence.value)
        own = self.tables[table]
        model = (own.properties or {}).get("model")
        for other in sorted(self.partitions.get((model, own.name), ())):
            other_id = self.by_name.get((model, other))
            if other_id is not None and other_id not in seen and other_id != table:
                more, how = self.table_reads(other_id, seen | {table})
                names |= more
                confidences += how
        if not seen:
            self.found[table] = (names, confidences)
        return names, confidences

    def field_reads(self, column: str) -> dict[str, Any]:
        """The dbt columns a field reads, through the model's other fields; the dbt nodes it reads
        whole, a table its DAX names alone included; whether a column it names is not in the
        manifest; and the dbt nodes of such columns, which the reader names in its unknown."""
        from lineagepilot_core.graph.model import DBT_KINDS, POWERBI, EdgeKind

        graph = self.graph
        columns: set[tuple[str, str]] = set()
        whole: set[str] = set()
        named: set[str] = set()
        no_column = False
        seen: set[str] = set()
        waiting = [column]
        while waiting:
            current = waiting.pop()
            if current in seen:
                continue
            seen.add(current)
            for unresolved in graph.unresolved_for(current):
                if "in the catalog or the docs" in unresolved.reason:
                    no_column = True
                    found = _NO_COLUMN.search(unresolved.reason)
                    name = bi.dbt_name(graph, found.group(1)) if found else None
                    if name is not None:
                        named.add(name)
            for edge in graph.out_edges(current, (EdgeKind.CONSUMES,)):
                target = edge.downstream
                if target in graph.columns:
                    owner = graph.nodes.get(graph.columns[target].node_id)
                    if owner is None:
                        continue
                    if owner.kind in DBT_KINDS:
                        name = bi.dbt_name(graph, owner.id)
                        if name is not None:
                            columns.add((name, graph.columns[target].name.lower()))
                    elif owner.tool == POWERBI:
                        waiting.append(target)
                elif target in graph.nodes:
                    node = graph.nodes[target]
                    if node.kind in DBT_KINDS:
                        name = bi.dbt_name(graph, target)
                        if name is not None:
                            whole.add(name)
                    elif target in self.tables:
                        whole |= self.table_reads(target)[0]
        return {
            "columns": sorted(columns),
            "whole": sorted(whole),
            "no_column": no_column,
            "named": sorted(named),
        }


def _nodes(reads: dict[str, Any]) -> set[str]:
    """What a field reads at node level: its dbt columns' nodes, what it reads whole, and the
    nodes of the columns it names that the manifest does not document. The reader knows which
    node such a column is of, and says so in its unknown; the labels' measures and pages read
    their tables' nodes through each column, whether or not the column is documented."""
    return {n for n, _ in reads["columns"]} | set(reads["whole"]) | set(reads.get("named", ()))


def _unknowns(graph: Any, node_id: str, subjects: list[str]) -> tuple[list[dict[str, Any]], bool]:
    from lineagepilot_core.graph.model import LineageState
    from lineagepilot_core.readers.powerbi.link import POWERBI_ORIGINS

    unknowns = bi.unknowns_at(graph, subjects, POWERBI_ORIGINS)
    unit = any(u["subject"] == node_id for u in unknowns)
    lineage = graph.consumer_lineage.get(node_id)
    if lineage is not None and lineage.state is LineageState.UNKNOWN:
        unit = True
        if not unknowns:
            unknowns.append({"subject": node_id, "reference": "", "reason": str(lineage.reason)})
    return unknowns, unit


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
    models, others = bi.split_nodes(names)
    record = {
        "id": id,
        "unit": unit,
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
    return record


def records(graph: Any, project: str, scan: dict[str, Any]) -> list[dict[str, Any]]:
    """Each unit of the reader's Power BI part of the graph, as the labels describe it."""
    from lineagepilot_core.graph.model import POWERBI, EdgeKind, NodeKind

    found = _Graph(graph, scan)
    out: list[dict[str, Any]] = []
    for table_id, table in found.tables.items():
        model = (table.properties or {}).get("model")
        names, confidences = found.table_reads(table_id)
        fields: dict[str, dict[str, Any]] = {}
        for column in graph.columns_of(table_id):
            reads = found.field_reads(column.id)
            if column.semantic_type == "measure":
                unknowns, unit = _unknowns(graph, column.id, [column.id])
                out.append(
                    _record(
                        f"measure:{model}/{column.name}",
                        "measure",
                        table,
                        project,
                        _nodes(reads),
                        {column.name.lower(): reads},
                        unknowns,
                        unit,
                        confidences,
                    )
                )
            else:
                fields[column.name.lower()] = reads
        subjects = [table_id] + [
            c.id for c in graph.columns_of(table_id) if c.semantic_type != "measure"
        ]
        unknowns, unit = _unknowns(graph, table_id, subjects)
        out.append(
            _record(
                f"table:{model}/{table.name}",
                "table",
                table,
                project,
                names,
                fields,
                unknowns,
                unit,
                confidences,
            )
        )
    for node in graph.nodes.values():
        if node.tool != POWERBI or node.kind is not NodeKind.CONSUMER or node.subkind != "page":
            continue
        report = unquote(node.id.removeprefix(f"{POWERBI}:page.").split("/", 1)[0])
        columns: set[tuple[str, str]] = set()
        names: set[str] = set()
        whole: set[str] = set()
        no_column = False
        confidences = []
        for edge in graph.out_edges(node.id, (EdgeKind.CONSUMES,)):
            if edge.downstream not in graph.columns:
                continue
            reads = found.field_reads(edge.downstream)
            columns |= set(map(tuple, reads["columns"]))
            whole |= set(reads["whole"])
            names |= _nodes(reads)
            no_column = no_column or reads["no_column"]
            confidences.append(edge.confidence.value)
        unknowns, unit = _unknowns(graph, node.id, [node.id])
        page_reads = {"columns": sorted(columns), "whole": sorted(whole), "no_column": no_column}
        out.append(
            _record(
                f"page:{report}/{node.name}",
                "page",
                node,
                project,
                names,
                {PAGE.lower(): page_reads},
                unknowns,
                unit,
                confidences,
            )
        )
    return out


def expected_fields(entry: dict[str, Any]) -> dict[str, Any]:
    """A label's columns by field: a table's by its column; a measure's as one field, its name;
    a page's as one field for the page."""
    if entry.get("unit") == "table":
        return entry.get("fields") or {}
    if entry.get("unit") == "measure":
        return {str(entry.get("name")).lower(): entry.get("columns") or []}
    if entry.get("unit") == "page":
        return {PAGE: entry.get("columns") or []}
    return {}


def field(name: str, fields: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
    return fields.get(name.lower())


def score(label: dict[str, Any], scan: dict[str, Any]) -> dict[str, Any]:
    """Each labelled link's outcome, what was found that no label expects, and the counts."""
    return bi.score(label, scan, lookup=field, expected_fields=expected_fields)
