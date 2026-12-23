"""Fields, explores and LookML dashboards in the graph (task 9.4), once the views are in.

**Fields are columns** of their view, ``looker:view.<view>#<field>``. A field ``consumes``:

- each dbt column its SQL reads of its view's table: through the table's dbt node, a derived
  table's traced column, or the explore field a native derived table's column reads (D-g). With
  no SQL, the column named like it, ``declared``; through SQL, ``inferred``; and ``heuristic``
  when the table's name was partial. A derived table's column from another view's table,
  ``${view.SQL_TABLE_NAME}``, is read through that view's own table, as a field of it would read
  it: a native derived table's column reads its explore field (LP-vyq);
- each field it names, ``${field}`` or ``${view.field}``, in its own view or another; a dimension
  group is one field, which its timeframes name. A join's alias names the view it joins;
- **its view's tables whole, when what it reads cannot be known** (the owner's decision, 29
  November 2026): Liquid, a subquery, a derived-table column that cannot be traced. So a change
  to one of those tables reaches that field, and what uses it, and not the view's other fields.

``graph.consumer_lineage`` holds each view's status, so impact follows its fields column by
column: ``partial`` when a column or a field it names is not found, which is an unknown at the
field; ``unknown`` when the view's table cannot be known.

**An explore** is a consumer, ``looker:explore.<model>.<explore>``, with its base view and each
view it joins ``part_of`` it (D-f), when any of them is a view in the graph. So a change that
reaches a view reaches each explore of it.

**A LookML dashboard** is a consumer, ``looker:dashboard.<dashboard>``, that ``consumes`` the
fields its elements and filters name, and each of their views at node level. It is ``unknown``
when what it reads cannot all be known, and its unknowns are then listed in every review, as a
view's are whose table cannot be known (task 9.3).

**Declared consumers.** An entry of ``lineage.yml``'s ``consumers`` with a Looker ID takes that
node's place: what it says the node reads is added, from origin ``annotation``, and the reader's
unknowns about the node are answered. One the reader did not find is made (task 8.8's rule).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from lineagepilot_core.graph.ids import column_id
from lineagepilot_core.graph.model import (
    LOOKER,
    Column,
    ColumnLineageStatus,
    Confidence,
    EdgeKind,
    LineageState,
    Node,
    NodeKind,
    Origin,
    Unresolved,
    weakest,
)
from lineagepilot_core.readers.common.declared import link_owned_in_steps
from lineagepilot_core.readers.common.scan_file import objects, strings
from lineagepilot_core.readers.looker.fields import group_of
from lineagepilot_core.readers.looker.ids import dashboard_id, explore_id, field_id, view_id
from lineagepilot_core.steps import Steps

if TYPE_CHECKING:
    from lineagepilot_core.readers.looker.link import _Linker, _View

EXPLORE, DASHBOARD = "explore", "dashboard"
_SUBKINDS = {"view": "view", "explore": EXPLORE, "dashboard": DASHBOARD}
_RESOLVED = ColumnLineageStatus(LineageState.RESOLVED)


@dataclass
class _Field:
    """A field, as every model's version of its view has it."""

    name: str
    kind: str
    type: str | None
    file: str
    line: int
    columns: list[str] = field(default_factory=list)
    refs: list[tuple[str | None, str]] = field(default_factory=list)
    unknown: bool = False
    default: bool = False
    timeframes: list[str] | None = None
    intervals: list[str] | None = None


@dataclass
class _Source:
    """One of a view's tables, as its fields' ``${TABLE}.<column>`` reads it."""

    kind: str  # dbt, derived, ndt or whole
    file: str
    line: int
    # The dbt nodes of a table, or what the fields read whole when a column cannot be traced
    targets: list[tuple[str, Confidence]] = field(default_factory=list)
    columns: dict[str, Any] | None = None  # a derived table's, by name folded
    # The one table a SELECT * passes on: its parts, or a view whose table it is
    star: list[str | None] | str | None = None
    ndt: dict[str, Any] | None = None


class Content:
    def __init__(self, linker: _Linker) -> None:
        self.linker = linker
        self.graph = linker.graph
        self.adapter = linker.graph.adapter_type
        self.fields: dict[str, dict[str, _Field]] = {}
        self.sources: dict[str, list[_Source]] = {}
        self.unresolved: defaultdict[str, int] = defaultdict(int)
        # A join's alias, to the views it names, in every explore
        self.aliases: defaultdict[str, set[str]] = defaultdict(set)
        self.boards: dict[str, dict[str, Any]] = {}
        self.unknown_boards: set[str] = set()
        self.unlinked = 0

    # Fields

    def views(self, explores: Iterable[dict[str, Any]]) -> Steps[None]:
        """Each view's fields as columns, and what each reads."""
        for explore in explores:
            yield
            for join in objects(explore.get("joins")):
                target = _text(join.get("from")) or join.get("name")
                if isinstance(join.get("name"), str) and isinstance(target, str):
                    self.aliases[join["name"]].add(target)
        for name in sorted(self.linker.nodes):
            yield
            view = self.linker.found[name]
            self.fields[name] = view.fields
            self.sources[name] = self._sources(view)
            for item in self.fields[name].values():
                self.graph.add_column(
                    Column(
                        id=field_id(name, item.name),
                        node_id=view_id(name),
                        name=item.name,
                        semantic_type=item.kind,
                        data_type=item.type,
                    )
                )
        for name in sorted(self.linker.nodes):
            yield
            for item in self.fields[name].values():
                self._reads(name, item)
        yield
        for name in sorted(self.linker.nodes):
            view = self.linker.found[name]
            if not self.sources[name] and view.unknown:
                status = ColumnLineageStatus(LineageState.UNKNOWN, "its table is not known")
            else:
                status = self._status(view_id(name))
            self.graph.consumer_lineage[view_id(name)] = status

    def _sources(self, view: _View) -> list[_Source]:
        """How ``${TABLE}`` reads, for each of the view's tables."""
        out: list[_Source] = []
        nodes = self.linker.nodes
        for record in view.records:
            table = record.get("table")
            if not isinstance(table, dict):
                continue
            file, line = record["file"], record["line"]
            dbt = [m for m in self.linker.matches(table) if m[2] != "derived_table"]
            derived = [m for m in self.linker.matches(table) if m[2] == "derived_table"]
            views = [
                (view_id(v["name"]), Confidence.INFERRED)
                for v in objects(table.get("views"))
                if isinstance(v.get("name"), str) and v["name"] in nodes and v["name"] != view.name
            ]
            if dbt:
                out.append(_Source("dbt", file, line, [(n, c) for n, c, _ in dbt]))
            if derived or "columns" in table:
                columns = table.get("columns")
                source = _Source("derived", file, line, [(n, c) for n, c, _ in derived] + views)
                if isinstance(columns, dict):
                    source.columns = {
                        k.lower(): v for k, v in columns.items() if isinstance(k, str) and k != "*"
                    }
                    star = columns.get("*")
                    source.star = star if _parts(star) or _named(star) else None
                out.append(source)
            elif isinstance(table.get("ndt"), dict):
                out.append(_Source("ndt", file, line, views, ndt=table["ndt"]))
            elif views:
                out.append(_Source("whole", file, line, views))
        return out

    def _reads(self, view: str, item: _Field) -> None:
        column = field_id(view, item.name)
        how = Confidence.DECLARED if item.default else Confidence.INFERRED
        whole = [t for s in self.sources[view] for t in s.targets]
        for name in item.columns:
            for source in self.sources[view]:
                self._column(view, item, column, name, source, how)
        if item.unknown:
            self._whole(view, item, column, whole)
        for ref in item.refs:
            self._field(view, item, column, ref)

    def _column(
        self,
        view: str,
        item: _Field,
        column: str,
        name: str,
        source: _Source,
        how: Confidence,
        seen: frozenset[str] = frozenset(),
        top: _Source | None = None,
    ) -> None:
        """``${TABLE}.<name>`` read through one of the view's tables, ``top``, or, past ``seen``,
        through one of the tables of a view whose table that is."""
        top = top or source
        if source.kind == "dbt":
            for node, confidence in source.targets:
                self._dbt_column(view, item, column, node, name, weakest(confidence, how))
        elif source.kind == "derived":
            traced = source.columns.get(name.lower()) if source.columns is not None else None
            if source.columns is not None and name.lower() not in source.columns:
                traced = [[source.star, name]] if source.star else None
            if traced is None:
                self._untraced(view, item, column, name, source)
                return
            for pair in traced:
                if not (isinstance(pair, list) and len(pair) == 2 and isinstance(pair[1], str)):
                    continue
                if _named(pair[0]):
                    self._view_column(view, item, column, pair[0], pair[1], top, seen)
                    continue
                if not _parts(pair[0]):
                    continue
                found = self.linker.references.match(pair[0])
                confidence = Confidence.HEURISTIC if found.partial else Confidence.INFERRED
                for node in found.nodes:
                    self._dbt_column(view, item, column, node, pair[1], confidence)
                if found.several:
                    self._whole(view, item, column, source.targets)
        elif source.kind == "ndt":
            reads = _folded(source.ndt, name) if source.ndt is not None else None
            if not isinstance(reads, list):
                self._untraced(view, item, column, name, source)
                return
            for pair in reads:
                if (
                    isinstance(pair, list)
                    and len(pair) == 2
                    and all(isinstance(p, str) for p in pair)
                ):
                    self._field(view, item, column, (pair[0], pair[1]))
        else:
            self._whole(view, item, column, source.targets)

    def _view_column(
        self,
        view: str,
        item: _Field,
        column: str,
        other: str,
        name: str,
        top: _Source,
        seen: frozenset[str],
    ) -> None:
        """The column ``name`` of another view's table, through that view's own tables, as SQL
        reads it: ``inferred`` at best (LP-vyq). In a loop of views, or past a table that is not
        known, the field reads its own view's tables whole, ``top``'s, as it did before."""
        if other not in self.linker.nodes:
            return  # a view of other tables: nothing of dbt to read
        inner = self.sources.get(other, [])
        if other == view or other in seen or not inner:
            self._untraced(view, item, column, name, top)
            return
        for each in inner:
            self._column(view, item, column, name, each, Confidence.INFERRED, seen | {other}, top)

    def _dbt_column(
        self, view: str, item: _Field, column: str, node: str, name: str, confidence: Confidence
    ) -> None:
        target = column_id(node, name, self.adapter)
        if target in self.graph.columns:
            self._edge(column, target, confidence, item)
            return
        model = self.graph.nodes[node].name
        self._unknown(
            view,
            column,
            f"{model}.{name}",
            f"{node} has no column {name!r} in the catalog or the docs; run dbt docs generate",
            item,
        )

    def _untraced(self, view: str, item: _Field, column: str, name: str, source: _Source) -> None:
        self._whole(view, item, column, source.targets)
        self._unknown(
            view,
            column,
            f"${{TABLE}}.{name}",
            f"the derived table's column {name!r} cannot be traced to dbt's columns, so "
            f"{item.name} reads its tables whole",
            item,
            partial=False,
        )

    def _whole(
        self, view: str, item: _Field, column: str, targets: list[tuple[str, Confidence]]
    ) -> None:
        """The field reads these nodes whole: a change to any column of one reaches it."""
        for node, confidence in targets:
            self._edge(column, node, weakest(confidence, Confidence.INFERRED), item)

    def _field(self, view: str, item: _Field, column: str, ref: tuple[str | None, str]) -> None:
        """A field this one names: ``${field}``, ``${view.field}``, or a native derived table's
        column's."""
        owner, name = ref
        views = [view] if owner is None else self._views_named(owner)
        if not views:
            self._unknown(
                view,
                column,
                f"${{{owner}.{name}}}",
                "it names a view the reader did not find",
                item,
            )
            return
        for target_view in views:
            if target_view not in self.linker.nodes:
                continue  # a view of other tables: nothing of dbt to read
            target = self._field_column(target_view, name)
            if target is None:
                self._unknown(
                    view,
                    column,
                    f"{target_view}.{name}",
                    f"the view {target_view} has no field {name!r}",
                    item,
                )
                continue
            if target != column:
                self._edge(column, target, Confidence.INFERRED, item)
            if target_view != view:
                self._node_edge(view_id(view), view_id(target_view), item)

    def _views_named(self, name: str) -> list[str]:
        """The views a name in a reference is: a view's own, or a join's alias."""
        if name in self.linker.found:
            return [name]
        return sorted(v for v in self.aliases.get(name, ()) if v in self.linker.found)

    def _field_column(self, view: str, name: str) -> str | None:
        fields = self.fields.get(view, {})
        if name in fields:
            return field_id(view, name)
        groups = {
            n: {"type": f.type, "timeframes": f.timeframes, "intervals": f.intervals}
            for n, f in fields.items()
            if f.kind == "dimension_group"
        }
        group = group_of(name, groups)
        return field_id(view, group) if group is not None else None

    # Explores

    def explores(self, explores: Iterable[dict[str, Any]]) -> Steps[None]:
        """Each explore with a view of the graph, its views ``part_of`` it."""
        for explore in explores:
            yield
            model, name = explore.get("model"), explore.get("name")
            if not (isinstance(model, str) and isinstance(name, str) and _located(explore)):
                continue
            parts = [
                v
                for v in objects(explore.get("views"))
                if _located(v) and v.get("name") in self.linker.nodes
            ]
            if explore.get("extension_required") or not objects(explore.get("views")):
                continue
            if not parts:
                self.unlinked += 1
                continue
            node_id = explore_id(model, name)
            if node_id not in self.graph.nodes:
                self._node(node_id, name, EXPLORE, explore, {"model": model})
            for part in parts:
                self.graph.add_edge(
                    EdgeKind.PART_OF,
                    view_id(part["name"]),
                    node_id,
                    self.linker.evidence(part["file"], part["line"], Confidence.DECLARED),
                )

    # Dashboards

    def dashboards(self, records: Iterable[dict[str, Any]]) -> Steps[None]:
        for record in records:
            yield
            name = record.get("name")
            if not (isinstance(name, str) and name and _located(record)):
                continue
            if record.get("extension_required"):
                continue
            reads = [
                r
                for r in objects(record.get("reads"))
                if _located(r)
                and isinstance(r.get("view"), str)
                and isinstance(r.get("field"), str)
            ]
            unknown = record.get("unknown") is True
            ours = [
                r
                for r in reads
                if r["view"] in self.linker.nodes or r["view"] not in self.linker.found
            ]
            if not ours and not unknown:
                self.unlinked += 1
                continue
            node_id = dashboard_id(name)
            if node_id in self.graph.nodes:
                continue  # Looker rejects a name used twice; the first is read
            self._node(node_id, name, DASHBOARD, record, {})
            self.boards[node_id] = record
            if unknown:
                self.unknown_boards.add(node_id)
            for read in ours:
                self._dashboard_read(node_id, read)
            status = (
                ColumnLineageStatus(LineageState.UNKNOWN, "some of what it reads is not known")
                if unknown
                else self._status(node_id)
            )
            self.graph.consumer_lineage[node_id] = status

    def _dashboard_read(self, node_id: str, read: dict[str, Any]) -> None:
        view, name = read["view"], read["field"]
        evidence = self.linker.evidence(read["file"], read["line"], Confidence.INFERRED)
        target = self._field_column(view, name) if view in self.linker.nodes else None
        if target is None:
            reason = (
                f"the view {view} has no field {name!r}"
                if view in self.linker.found
                else f"the view {view!r} is not one the reader found"
            )
            self.unresolved[node_id] += 1
            located = self.linker.evidence(read["file"], read["line"], Confidence.HEURISTIC)
            path = located.location.path if located.location else read["file"]
            self.graph.add_unresolved(
                Unresolved(node_id, f"{view}.{name}", f"{path}:{read['line']}: {reason}", located)
            )
            return
        self.graph.add_edge(EdgeKind.CONSUMES, node_id, target, evidence)
        if self.graph.edge(EdgeKind.CONSUMES, node_id, view_id(view)) is None:
            self.graph.add_edge(EdgeKind.CONSUMES, node_id, view_id(view), evidence)

    # Declared consumers

    def declared(self, consumers: list[dict[str, Any]], file: str | None) -> Steps[int]:
        """The annotation file's consumers with a Looker ID, each in its node's place."""
        path = self.linker.path(file) if file else None
        return (
            yield from link_owned_in_steps(
                self.graph,
                consumers,
                LOOKER,
                Origin.LOOKML,
                path,
                self.linker.references,
                _SUBKINDS,
            )
        )

    # Graph

    def _node(
        self, node_id: str, name: str, subkind: str, record: dict[str, Any], extra: dict[str, Any]
    ) -> None:
        self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.CONSUMER,
                name=name,
                tool=LOOKER,
                subkind=subkind,
                file_path=self.linker.path(record["file"]),
                properties={**extra, "line": max(record["line"] - 1, 0), "col": 0},
            )
        )

    def _edge(self, column: str, target: str, confidence: Confidence, item: _Field) -> None:
        self.graph.add_edge(
            EdgeKind.CONSUMES,
            column,
            target,
            self.linker.evidence(item.file, item.line, confidence),
        )

    def _node_edge(self, node: str, target: str, item: _Field) -> None:
        if self.graph.edge(EdgeKind.CONSUMES, node, target) is None:
            evidence = self.linker.evidence(item.file, item.line, Confidence.INFERRED)
            self.graph.add_edge(EdgeKind.CONSUMES, node, target, evidence)

    def _unknown(
        self,
        view: str,
        column: str,
        reference: str,
        reason: str,
        item: _Field,
        partial: bool = True,
    ) -> None:
        """A reference of a field that did not resolve: an unknown at the field."""
        if partial:
            self.unresolved[view_id(view)] += 1
        evidence = self.linker.evidence(item.file, item.line, Confidence.HEURISTIC)
        path = evidence.location.path if evidence.location else item.file
        self.graph.add_unresolved(
            Unresolved(column, reference, f"{path}:{item.line}: {reason}", evidence)
        )

    def _status(self, node_id: str) -> ColumnLineageStatus:
        count = self.unresolved.get(node_id, 0)
        if count:
            words = f"{count} reference" + ("" if count == 1 else "s")
            return ColumnLineageStatus(LineageState.PARTIAL, f"{words} did not resolve")
        return _RESOLVED


def add_fields(found: dict[str, _Field], record: dict[str, Any]) -> None:
    """One model's version of a view: its fields, into ``found``, the view's fields so far. A field
    two versions have is one field, which reads what either reads. Taken as each version is read,
    so that the version itself need not be kept (LP-ey9)."""
    for raw in objects(record.get("fields")):
        name, kind = raw.get("name"), raw.get("kind")
        if not (isinstance(name, str) and name and isinstance(kind, str)):
            continue
        if not _located(raw):
            continue
        item = found.get(name)
        if item is None:
            kind_type = raw.get("type") if isinstance(raw.get("type"), str) else None
            item = found[name] = _Field(name, kind, kind_type, raw["file"], raw["line"])
            item.timeframes = strings(raw.get("timeframes")) or None
            item.intervals = strings(raw.get("intervals")) or None
        reads = raw.get("reads") if isinstance(raw.get("reads"), dict) else {}
        item.columns += [c for c in strings(reads.get("columns")) if c not in item.columns]
        for ref in _records_or_lists(reads.get("fields")):
            if ref not in item.refs:
                item.refs.append(ref)
        item.unknown = item.unknown or reads.get("unknown") is True
        item.default = item.default or reads.get("default") is True


def _records_or_lists(value: Any) -> list[tuple[str | None, str]]:
    """A field's references, each ``[view or None, field]``."""
    out = []
    for item in value if isinstance(value, list) else ():
        if (
            isinstance(item, list)
            and len(item) == 2
            and (item[0] is None or isinstance(item[0], str))
            and isinstance(item[1], str)
            and item[1]
        ):
            out.append((item[0], item[1]))
    return out


def _named(value: Any) -> bool:
    """Whether a traced table is a view's, by its name (LP-vyq)."""
    return isinstance(value, str) and bool(value)


def _folded(columns: dict[str, Any], name: str) -> Any:
    """A native derived table's column by its name, or by its name with case folded, as SQL
    names it."""
    if name in columns:
        return columns[name]
    folded = [v for k, v in columns.items() if isinstance(k, str) and k.lower() == name.lower()]
    return folded[0] if len(folded) == 1 else None


def _parts(value: Any) -> bool:
    return (
        isinstance(value, list)
        and len(value) == 3
        and all(p is None or isinstance(p, str) for p in value)
        and isinstance(value[2], str)
    )


def _located(record: dict[str, Any]) -> bool:
    return (
        isinstance(record.get("file"), str)
        and bool(record["file"])
        and isinstance(record.get("line"), int)
        and not isinstance(record.get("line"), bool)
    )


def _text(value: Any) -> str | None:
    if not isinstance(value, dict) or value.get("liquid") or value.get("unread"):
        return None
    text = value.get("text")
    return text.strip() or None if isinstance(text, str) else None
