"""What a read of the LookML adds to a graph, and its summary (tasks 9.2 and 9.3).

A read is JSON from the reader's child process (``scan_looker``), so its shape is checked here
before anything from it is used. What the reader adds is composed on top of the indexed graph and
taken out again whole: nodes with the tool ``looker``, and unknowns from ``lookml``.

**Views** (task 9.3). Each view is a ``consumer`` node, subkind ``view``, ``looker:view.<view>``,
in a model or not, with the models it is in (the owner's decision, 28 November 2026). A view a
model refines is one node however many models see it, and reads what any of them does. It
``consumes`` the dbt nodes its table names, matched as ``References`` matches every table name:

- a full name is ``inferred``;
- a partial name is ``heuristic``, and counts only when exactly one relation ends with it. A view
  with no table of its own reads the table named like it, which is always a partial name;
- a partial name several relations end with is an unknown (D-m);
- a name no relation has reads nothing from dbt.

A view also ``consumes`` the views it reads: through ``${view.SQL_TABLE_NAME}``, and, for a
native derived table, the views of its explore. A view that must be extended is not a node: the
views that extend it carry its table. Neither is a view that reads nothing from dbt, through
other views or of its own, and nothing that cannot be known: the summary counts those
(``unlinked``). An explore's own ``sql_table_name`` is one more table of its base view.

Fields, explores, LookML dashboards and the consumers ``lineage.yml`` declares with a Looker ID
are task 9.4's, in ``link_content``.

**Where impact lists an unknown** (the owner's decision, 28 November 2026). An unknown is listed
when impact reaches its subject. One about a view whose table cannot be fully known, or about a
whole file, may hide a read of anything, so it is listed in every impact, as the pipeline readers'
are. One about a partial name several relations end with is listed when impact reaches any of
those relations (``graph.unknown_scope``).

An unknown that ``.lineagepilot/lineage.yml`` acknowledges, by its file, or its file and line, is
answered, and is not added.
"""

from __future__ import annotations

import posixpath
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.graph.model import (
    LOOKER,
    ArtifactVersion,
    Confidence,
    EdgeKind,
    Evidence,
    Location,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    ReaderSummary,
    Unresolved,
)
from lineagepilot_core.readers.common.categories import UnknownCategory, explanation, label
from lineagepilot_core.readers.common.folders import WORKSPACE
from lineagepilot_core.readers.common.records import (
    MAX_NAME,
    answered,
    located,
    subject_of,
    well_formed_unknown,
)
from lineagepilot_core.readers.common.references import References
from lineagepilot_core.readers.common.scan_file import each, objects, strings
from lineagepilot_core.readers.common.summary import clip
from lineagepilot_core.readers.common.unlink import remove_nodes_in_steps
from lineagepilot_core.readers.looker.ids import view_id
from lineagepilot_core.readers.looker.link_content import Content, _Field, add_fields
from lineagepilot_core.steps import Steps, finish

LOOKER_ORIGINS = frozenset({Origin.LOOKML})
FILE_KINDS = ("lookml", "dashboards", "manifests", "over_cap")
NOT_READ = "the LookML files were not read"
VIEW = "view"
# A read cannot make the summary list more problems than this
_MAX_PROBLEMS = 100
# How many of the relations a partial name could be an unknown names
_SEVERAL_SHOWN = 5


def unlink_looker(graph: MetadataGraph) -> None:
    """Remove everything an earlier read added, leaving the dbt graph as it was indexed."""
    finish(_unlink_in_steps(graph))
    graph.readers.pop(LOOKER, None)


def _unlink_in_steps(graph: MetadataGraph) -> Steps[None]:
    """What ``unlink_looker`` takes out, but its summary, a few nodes at a step."""
    yield from remove_nodes_in_steps(
        graph, [n.id for n in graph.nodes.values() if n.tool == LOOKER]
    )
    yield
    graph.unresolved = [u for u in graph.unresolved if not _ours(u)]
    graph.unknown_scope = {u: s for u, s in graph.unknown_scope.items() if not _ours(u)}


def _ours(unknown: Unresolved) -> bool:
    """One of this reader's unknowns: from the LookML, or from what the annotation file declares
    of a Looker node (task 9.4)."""
    if unknown.evidence.origin is Origin.ANNOTATION:
        return unknown.subject.startswith(f"{LOOKER}:")
    return unknown.evidence.origin in LOOKER_ORIGINS


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has nothing from Looker, so nobody reads that as "nothing reads it"."""
    unlink_looker(graph)
    graph.readers[LOOKER] = ReaderSummary(tool=LOOKER, analysed=False, reason=reason)


def link_looker(graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
    """Replace the graph's Looker part with this read's. See ``scan_looker`` for the input."""
    return finish(link_looker_in_steps(graph, scan))


def link_looker_in_steps(
    graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
) -> Steps[ReaderSummary]:
    """``link_looker``, a step at a time (``Reader.link_in_steps``)."""
    graph.readers.pop(LOOKER, None)
    if reading is not None:
        graph.readers[LOOKER] = ReaderSummary(tool=LOOKER, analysed=False, reason=reading)
    yield from _unlink_in_steps(graph)
    project = scan.get("project")
    project = project if isinstance(project, str) and project else "."
    hashes = scan.get("hashes") if isinstance(scan.get("hashes"), dict) else {}
    annotations = scan.get("annotations") if isinstance(scan.get("annotations"), dict) else {}
    acknowledged = objects(annotations.get("acknowledged"))
    linker = _Linker(graph, project, hashes, acknowledged)
    # Each list is taken a record at a time, and the explores again for each pass: from a scan
    # file, a list is decoded a batch at a time as it is taken. A view's version is not kept
    # once read, but its fields and its table (LP-ey9).
    yield from linker.views(each(scan.get("views")), each(scan.get("explores")))
    content = Content(linker)
    yield from content.views(each(scan.get("explores")))
    yield from content.explores(each(scan.get("explores")))
    yield from content.dashboards(each(scan.get("dashboards")))
    linker.boards = content.unknown_boards
    for record in each(scan.get("unknowns")):
        yield
        if _well_formed(record) and not answered(record, acknowledged):
            linker.unknown(record)
    file = annotations.get("file") if isinstance(annotations.get("file"), str) else None
    declared = yield from content.declared(objects(annotations.get("consumers")), file)
    files = scan.get("files") if isinstance(scan.get("files"), dict) else {}
    count = sum(len(strings(files.get(kind))) for kind in FILE_KINDS)
    paths = tuple(strings(scan.get("paths")))
    analysed, reason = True, None
    if declared:
        pass  # the annotation file declares Looker consumers: they are linked, whatever was found
    elif not count and paths == (WORKSPACE,):
        # By default the whole workspace is read: finding nothing there means there is no LookML
        reason = "no LookML files found in the workspace"
    elif not count:
        # Folders someone chose that hold nothing: as the DAG scan says, they may be elsewhere
        analysed = False
        reason = (
            f"no LookML files were found in {', '.join(paths) or 'the folders set'}; "
            "set lineagePilot.looker.paths if they are elsewhere"
        )
    yield
    ours = [n for n in graph.nodes.values() if n.tool == LOOKER]
    summary = ReaderSummary(
        tool=LOOKER,
        analysed=analysed,
        reason=reason,
        paths=paths,
        files=count,
        consumers=sum(n.kind is NodeKind.CONSUMER for n in ours),
        links=sum(len(graph.out_edges(n.id, (EdgeKind.CONSUMES,))) for n in ours),
        unknowns=sum(1 for u in graph.unresolved if u.evidence.origin in LOOKER_ORIGINS),
        problems=tuple(strings(scan.get("problems"))[:_MAX_PROBLEMS]),
        unlinked=linker.unlinked + content.unlinked,
    )
    graph.readers[LOOKER] = summary
    return summary


@dataclass
class _Read:
    """One edge a view's table gives: to a dbt node, or to another view, by name."""

    target: str
    confidence: Confidence
    file: str
    line: int


@dataclass
class _View:
    """A view, as every model that has it sees it."""

    name: str
    file: str
    line: int
    models: set[str] = field(default_factory=set)
    dbt: list[_Read] = field(default_factory=list)
    views: list[_Read] = field(default_factory=list)
    # Some of what it reads cannot be known
    unknown: bool = False
    # The dbt nodes and relations a partial name several relations end with may be
    several: set[str] = field(default_factory=set)
    # Each model's version of its table, with where it is (task 9.4). The rest of a version is
    # not kept: its fields are merged into ``fields`` as it is read (LP-ey9).
    records: list[dict[str, Any]] = field(default_factory=list)
    fields: dict[str, _Field] = field(default_factory=dict)


class _Linker:
    def __init__(
        self,
        graph: MetadataGraph,
        project: str,
        hashes: dict[str, Any],
        acknowledged: list[dict[str, Any]],
    ) -> None:
        self.graph = graph
        self.project = project
        self.hashes = hashes
        self.acknowledged = acknowledged
        self.references = References(graph)
        self.found: dict[str, _View] = {}
        self.nodes: set[str] = set()
        self.by_id: dict[str, _View] = {}
        self.several: set[tuple[str, str, int, str]] = set()
        self.unlinked = 0
        # The dashboards that may read what the reader cannot see (task 9.4)
        self.boards: set[str] = set()

    # Views

    def views(
        self, records: Iterable[dict[str, Any]], explores: Iterable[dict[str, Any]]
    ) -> Steps[None]:
        for record in records:
            yield
            if _well_formed_view(record) and not record.get("extension_required"):
                self._view(record)
        # An explore's own sql_table_name is its base view's table in that explore (task 9.4)
        for explore in explores:
            yield
            base, table = explore.get("base"), explore.get("table")
            if isinstance(base, str) and base in self.found and isinstance(table, dict):
                if located(explore):
                    self._view(
                        {
                            "name": base,
                            "file": explore["file"],
                            "line": explore["line"],
                            "models": [explore["model"]],
                            "table": table,
                            "fields": [],
                        }
                    )
        yield
        self.nodes = self._linked()
        self.by_id = {view_id(name): self.found[name] for name in self.nodes}
        self.unlinked = len(self.found) - len(self.nodes)
        for name in sorted(self.nodes):
            yield
            self._add(self.found[name])
        # Then the edges, as a view can read one added after it
        for name in sorted(self.nodes):
            yield
            self._edges(self.found[name])

    def _view(self, record: dict[str, Any]) -> None:
        name = record["name"]
        view = self.found.get(name)
        if view is None:
            view = self.found[name] = _View(name, record["file"], record["line"])
        view.models.update(strings(record.get("models")))
        add_fields(view.fields, record)
        table = record.get("table")
        view.records.append({"file": record["file"], "line": record["line"], "table": table})
        if not isinstance(table, dict):
            return
        view.unknown = view.unknown or table.get("unknown") is True
        for read in objects(table.get("reads")):
            if _well_formed_read(read):
                self._table(view, read)
        for read in objects(table.get("views")):
            if located(read) and isinstance(read.get("name"), str) and read["name"] != name:
                view.views.append(
                    _Read(read["name"], Confidence.INFERRED, read["file"], read["line"])
                )

    def matches(self, table: dict[str, Any]) -> list[tuple[str, Confidence, str]]:
        """The dbt nodes a table's names are, each with how sure that is and how it was read."""
        out = []
        for read in objects(table.get("reads")):
            if _well_formed_read(read):
                found = self.references.match(read["parts"])
                confidence = Confidence.HEURISTIC if found.partial else Confidence.INFERRED
                out += [(node, confidence, read.get("how") or "") for node in found.nodes]
        return out

    def _table(self, view: _View, read: dict[str, Any]) -> None:
        """What one table name reads in dbt."""
        parts = read["parts"]
        found = self.references.match(parts)
        confidence = Confidence.HEURISTIC if found.partial else Confidence.INFERRED
        for node in found.nodes:
            view.dbt.append(_Read(node, confidence, read["file"], read["line"]))
        if not found.several:
            return
        scope = set(found.several)
        for relation in found.several:
            scope.update(self.references.builders(relation))
        view.several.update(scope)
        name = ".".join(p for p in parts if p)
        shown = ", ".join(r.removeprefix("relation:") for r in found.several[:_SEVERAL_SHOWN])
        more = len(found.several) - _SEVERAL_SHOWN
        reason = (
            f"the table name {name!r} is the end of {len(found.several)} relations' names, "
            f"{shown}" + (f", and {more} more" if more > 0 else "")
        )
        record = {
            "category": UnknownCategory.NOT_LITERAL.value,
            "reason": reason,
            "file": read["file"],
            "line": read["line"],
            "subject": view_id(view.name),
        }
        key = (view.name, read["file"], read["line"], name)
        if key in self.several or answered(record, self.acknowledged):
            return
        self.several.add(key)
        unresolved = self._unresolved(record)
        self.graph.add_unresolved(unresolved)
        self.graph.unknown_scope[unresolved] = frozenset(scope)

    def _linked(self) -> set[str]:
        """The views that are nodes: those that read dbt, or may, of their own or through other
        views."""
        nodes = {
            name for name, view in self.found.items() if view.dbt or view.several or view.unknown
        }
        readers: defaultdict[str, list[str]] = defaultdict(list)
        for name, view in self.found.items():
            for read in view.views:
                readers[read.target].append(name)
        waiting = list(nodes)
        while waiting:
            for reader in readers.get(waiting.pop(), ()):
                if reader not in nodes:
                    nodes.add(reader)
                    waiting.append(reader)
        return nodes

    def _add(self, view: _View) -> None:
        node_id = view_id(view.name)
        self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.CONSUMER,
                name=view.name,
                tool=LOOKER,
                subkind=VIEW,
                file_path=self.path(view.file),
                properties={
                    "models": sorted(view.models),
                    "line": max(view.line - 1, 0),
                    "col": 0,
                },
            )
        )

    def _edges(self, view: _View) -> None:
        node_id = view_id(view.name)
        for read in view.dbt:
            self.graph.add_edge(EdgeKind.CONSUMES, node_id, read.target, self._evidence(read))
        for read in view.views:
            if read.target in self.nodes:
                target = view_id(read.target)
                self.graph.add_edge(EdgeKind.CONSUMES, node_id, target, self._evidence(read))

    # Unknowns

    def unknown(self, record: dict[str, Any]) -> None:
        unresolved = self._unresolved(record)
        self.graph.add_unresolved(unresolved)
        subject = record["subject"]
        if subject is None:
            if record.get("whole_file"):
                # A file that is not read, or an include that is not followed, may hold any view
                self.graph.unknown_scope[unresolved] = None
            return
        if subject in self.boards:
            # A dashboard that may read what the reader cannot see may read anything
            self.graph.unknown_scope[unresolved] = None
            return
        view = self.by_id.get(subject)
        if view is None:  # not a view, a field, or a view that reads nothing from dbt
            return
        if view.unknown:
            self.graph.unknown_scope[unresolved] = None
        elif view.several:
            self.graph.unknown_scope[unresolved] = frozenset(view.several)

    # Records

    def path(self, file: str) -> str:
        """A path in the workspace, relative to the project, as every other path in the graph."""
        return file if self.project == "." else posixpath.relpath(file, self.project)

    def evidence(self, file: str, line: int, confidence: Confidence) -> Evidence:
        return self._evidence(_Read("", confidence, file, line))

    def _artifact(self, file: str) -> ArtifactVersion:
        sha256 = self.hashes.get(file)
        return ArtifactVersion(self.path(file), sha256 if isinstance(sha256, str) else None)

    def _evidence(self, read: _Read) -> Evidence:
        line = max(read.line - 1, 0)
        path = self.path(read.file)
        return Evidence(
            Origin.LOOKML,
            read.confidence,
            self._artifact(read.file),
            Location(path, line, 0, line, 0),
        )

    def _unresolved(self, record: dict[str, Any]) -> Unresolved:
        path = self.path(record["file"])
        line = max(record["line"] - 1, 0)
        category = record["category"]
        return Unresolved(
            # A whole file's: named with the tool, so the review lists it with Looker's
            subject=record["subject"] or f"{LOOKER}:{path}",
            reference=label(category),
            reason=f"{path}:{record['line']}: {clip(record['reason'])}. {explanation(category)}",
            evidence=Evidence(
                Origin.LOOKML,
                Confidence.HEURISTIC,
                self._artifact(record["file"]),
                Location(path, line, 0, line, 0),
            ),
        )


def _well_formed_view(record: dict[str, Any]) -> bool:
    name = record.get("name")
    return isinstance(name, str) and 0 < len(name) <= MAX_NAME and located(record)


def _well_formed_read(record: dict[str, Any]) -> bool:
    parts = record.get("parts")
    return (
        located(record)
        and isinstance(parts, list)
        and len(parts) == 3
        and all(p is None or (isinstance(p, str) and len(p) <= MAX_NAME) for p in parts)
        and isinstance(parts[2], str)
        and bool(parts[2])
    )


def _well_formed(record: dict[str, Any]) -> bool:
    """An unknown from the child process, about one of the reader's IDs or none."""
    return well_formed_unknown(record) and subject_of(record, LOOKER)
