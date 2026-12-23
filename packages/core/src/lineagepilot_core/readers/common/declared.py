"""Consumers declared in the annotation file (task 7.4, decision D-14).

``.lineagepilot/lineage.yml``'s ``consumers`` say what reads dbt's models when no file in the
repository says so: a Tableau workbook, a notebook, a spreadsheet. Each becomes a consumer node with
its tool, from origin ``annotation`` with confidence ``declared``:

- it ``consumes`` each node it names: a dbt ID, a table's name, or a model's name if only one model
  has it (``References``);
- for a column (``model.p.orders#amount``) it consumes that column too, so a renamed column reaches
  it and a change to another column of the same model does not, as for the semantic layer.

A name that matches no node, or a column its node does not list, is an unknown, at the file. A
consumer whose every name is a column it found reads by column (``graph.consumer_lineage``); any
other is impacted whenever a node it names is.

They are linked by ``annotate``, which the language server and the CLI run on each graph and
again when the file changes: the file is read once there, in their own process, for these and for
what it acknowledges of the semantic layer's. So they no longer wait for the DAG scan, and are
linked when it cannot run or fails (LP-zng); the Airflow reader's summary still counts them and
says the file's problems. Like everything a reader adds, they are never part of a snapshot.

A consumer declared with the tool of a reader of consumers (``owned``: Looker from task 9.4,
Lightdash from 9.5, Power BI from 9.6) is that reader's: it takes the place of the reader's node
of that ID, or is made if the reader found none, as a declared Dagster task is the Dagster
reader's (task 8.8). So the Airflow linker leaves it alone, and the reader links it with
``link_owned``.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.ids import column_id
from lineagepilot_core.graph.model import (
    ArtifactVersion,
    ColumnLineageStatus,
    Confidence,
    DeclaredRead,
    EdgeKind,
    Evidence,
    LineageState,
    Location,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    Unresolved,
)
from lineagepilot_core.graph.semantic import answer_semantic_unknowns
from lineagepilot_core.parsers.data_flow_annotations import DataFlowAnnotationLoader
from lineagepilot_core.readers.common.references import References
from lineagepilot_core.readers.common.safe_io import to_posix
from lineagepilot_core.readers.common.workspace import (
    annotation_problems,
    load_annotations,
    project_and_workspace,
)
from lineagepilot_core.steps import Steps, finish

# Marks a node as one the annotation file declares, so it can be taken out again
DECLARED = "declared"


def read_declared(project_root: str | Path, workspace: str | Path | None = None) -> dict[str, Any]:
    """The project's declared consumers, and the annotation file's path, relative to the
    project, and problems."""
    root, space = project_and_workspace(project_root, workspace)
    return _read(DataFlowAnnotationLoader(), root, space)


def _read(loader: DataFlowAnnotationLoader, root: str, space: str) -> dict[str, Any]:
    file = load_annotations(loader, root, space)
    relative = to_posix(os.path.relpath(os.path.join(space, file), root)) if file else None
    return {
        "file": relative,
        "consumers": [c.to_json() for c in loader.get_consumers().values()],
        "problems": annotation_problems(loader, root, space),
    }


def annotate(
    graph: MetadataGraph, project_root: str | Path, workspace: str | Path | None = None
) -> bool:
    """Apply the project's annotation file to ``graph``, read once: answer the semantic layer's
    unknowns it acknowledges (LP-xv6), and link the consumers it declares that no reader links,
    in place of those linked before (LP-zng). Whether the graph changed."""
    root, space = project_and_workspace(project_root, workspace)
    loader = DataFlowAnnotationLoader()
    found = _read(loader, root, space)
    acknowledged = answer_semantic_unknowns(
        graph, loader.acknowledged, to_posix(os.path.relpath(root, space))
    )
    before = graph.declared
    had = any(is_declared(n) and n.tool not in owned() for n in graph.nodes.values())
    added = link_declared(graph, found["consumers"], found["file"])
    graph.declared = DeclaredRead(found["file"], added, tuple(found["problems"]))
    return acknowledged or had or added > 0 or graph.declared != before


def owned() -> frozenset[str]:
    """The tools whose reader links the consumers declared for it: every reader of consumers."""
    from lineagepilot_core.readers.registry import CONSUMER_READERS  # the registry imports this

    return CONSUMER_READERS


def is_declared(node: Node) -> bool:
    return node.kind is NodeKind.CONSUMER and bool(node.properties.get(DECLARED))


def unlink_declared(graph: MetadataGraph) -> None:
    """Take out every declared consumer, with its edges and its unknowns, but those a reader of
    their tool links (``owned``)."""
    theirs = owned()
    gone = {n.id for n in graph.nodes.values() if is_declared(n) and n.tool not in theirs}
    for node_id in gone:
        graph.remove_node(node_id)
        graph.consumer_lineage.pop(node_id, None)
    graph.remove_unresolved(gone, Origin.ANNOTATION)


def link_declared(
    graph: MetadataGraph,
    consumers: list[dict[str, Any]],
    file: str | None,
    references: References | None = None,
) -> int:
    """Add the declared consumers, in place of any added before; ``file`` is the annotation
    file's path, relative to the project. Returns how many were added."""
    unlink_declared(graph)
    references = references or References(graph)
    theirs = owned()
    added = 0
    for entry in consumers:
        if entry["tool"] in theirs:
            continue  # its reader links it
        if entry["id"] in graph.nodes:
            continue  # the loader keeps one of each ID; nothing else has a tool's prefix
        graph.add_node(
            Node(
                id=entry["id"],
                kind=NodeKind.CONSUMER,
                name=entry["name"],
                owner=entry.get("owner"),
                tool=entry["tool"],
                file_path=file,
                properties={DECLARED: True},
            )
        )
        added += 1
        if link_entry(graph, entry, file, references):
            graph.consumer_lineage[entry["id"]] = ColumnLineageStatus(LineageState.RESOLVED)
    return added


def link_owned(
    graph: MetadataGraph,
    consumers: list[dict[str, Any]],
    tool: str,
    origin: Origin,
    path: str | None,
    references: References,
    subkinds: dict[str, str],
) -> int:
    """The annotation file's consumers with ``tool``'s IDs, each in the place of the reader's node
    of that ID, or made if the reader found none (``subkinds`` names a made node's kind by its
    ID's). What one says it reads is added, and the reader's unknowns about the node, from
    ``origin``, are answered. ``path`` is the annotation file's, relative to the project. Returns
    how many were made."""
    return finish(link_owned_in_steps(graph, consumers, tool, origin, path, references, subkinds))


def link_owned_in_steps(
    graph: MetadataGraph,
    consumers: list[dict[str, Any]],
    tool: str,
    origin: Origin,
    path: str | None,
    references: References,
    subkinds: dict[str, str],
) -> Steps[int]:
    """``link_owned``, a consumer at a step."""
    added = 0
    prefix = f"{tool}:"
    for entry in consumers:
        yield
        identity = entry.get("id")
        if not (isinstance(identity, str) and identity.startswith(prefix)):
            continue
        if not isinstance(entry.get("consumes"), list):
            continue
        node = graph.nodes.get(identity)
        if node is None:
            kind = identity.removeprefix(prefix).partition(".")[0]
            node = graph.add_node(
                Node(
                    id=identity,
                    kind=NodeKind.CONSUMER,
                    name=entry.get("name") if isinstance(entry.get("name"), str) else identity,
                    tool=tool,
                    subkind=subkinds.get(kind),
                    file_path=path,
                    properties={DECLARED: True},
                )
            )
            added += 1
        _answer(graph, identity, origin)
        owner = entry.get("owner")
        if isinstance(owner, str) and owner:
            node.owner = owner
        if not link_entry(graph, entry, path, references):
            graph.consumer_lineage.pop(identity, None)  # it reads a whole node
        elif identity not in graph.consumer_lineage:
            graph.consumer_lineage[identity] = ColumnLineageStatus(LineageState.RESOLVED)
    return added


def _answer(graph: MetadataGraph, identity: str, origin: Origin) -> None:
    """Take out the reader's unknowns about a node, or its columns, the annotation file declares."""
    columns = f"{identity}#"

    def about(u: Unresolved) -> bool:
        return u.evidence.origin is origin and (
            u.subject == identity or u.subject.startswith(columns)
        )

    gone = [u for u in graph.unresolved if about(u)]
    if not gone:
        return
    graph.unresolved = [u for u in graph.unresolved if not about(u)]
    for u in gone:
        graph.unknown_scope.pop(u, None)
    status = graph.consumer_lineage.get(identity)
    if status is not None and status.state is not LineageState.RESOLVED:
        graph.consumer_lineage[identity] = ColumnLineageStatus(LineageState.RESOLVED)


def link_entry(
    graph: MetadataGraph, entry: dict[str, Any], file: str | None, references: References
) -> bool:
    """One consumer's edges and unknowns, from the node ``entry["id"]``; whether it reads only
    columns, every one found."""
    consumer = entry["id"]
    by_column = True

    def evidence(confidence: Confidence) -> Evidence:
        return Evidence(
            Origin.ANNOTATION,
            confidence,
            ArtifactVersion(file) if file else None,
            Location(file) if file else None,
        )

    def unknown(reference: str, reason: str) -> None:
        graph.add_unresolved(Unresolved(consumer, reference, reason, evidence(Confidence.DECLARED)))

    for consumed in entry["consumes"]:
        name, column = consumed["node"], consumed.get("column")
        found, partial = references.resolve(name)
        shown = f"{name}#{column}" if column else name
        if not found:
            unknown(
                shown,
                f"{file or 'the annotation file'} says it reads this, and no dbt node matches",
            )
            by_column = False
            continue
        # A table's name that only part of a relation's name matches is a guess
        confidence = Confidence.HEURISTIC if partial else Confidence.DECLARED
        for target in found:
            graph.add_edge(EdgeKind.CONSUMES, consumer, target, evidence(confidence))
            if column is None:
                by_column = False
                continue
            read = column_id(target, column, graph.adapter_type)
            if read in graph.columns:
                graph.add_edge(EdgeKind.CONSUMES, consumer, read, evidence(confidence))
            else:
                by_column = False
                unknown(
                    shown,
                    f"{target} has no column {column!r} in the catalog or the docs; it is read "
                    "as a whole",
                )
    return by_column
