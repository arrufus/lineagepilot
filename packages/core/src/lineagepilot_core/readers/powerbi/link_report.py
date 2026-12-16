"""Power BI report pages in the graph (task 9.7), once the semantic models are in.

**A report page** is a consumer, subkind ``page``, ``powerbi:page.<report>/<page>``, the page's
``name`` as its file gives it; the node's name is the page's display name. It ``consumes`` each
field of the model its visuals use, in their queries, sorts and filters, and each field the page's
and the report's own filters use: a table's column or measure,
``powerbi:table.<model>/<table>#<name>``, and that table at node level. It reads those fields by
name, so it is not ``part_of`` the model (D-f). A read of a field the report names is ``declared``,
as a Lightdash chart's is (task 9.5).

The child process has already found which model each report reads, through ``definition.pbir``,
and which of its fields each name is (``scan``). A page that reads no table of the graph reads
nothing of this project: it is not a node, and the summary counts it (``unlinked``). An unknown
about a field a page names that the model does not have is listed when impact reaches the page;
the page's lineage is then ``partial``.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

from lineagepilot_core.graph.ids import id_name
from lineagepilot_core.graph.model import (
    ColumnLineageStatus,
    Confidence,
    EdgeKind,
    LineageState,
)
from lineagepilot_core.readers.common.categories import label
from lineagepilot_core.readers.common.records import MAX_NAME, located, well_formed_unknown
from lineagepilot_core.readers.common.scan_file import objects
from lineagepilot_core.readers.powerbi.ids import page_id, table_id
from lineagepilot_core.steps import Steps

if TYPE_CHECKING:
    from lineagepilot_core.readers.powerbi.link import _Linker

PAGE = "page"


def link_reports(linker: _Linker, reports: Iterable[dict[str, Any]]) -> Steps[None]:
    """Each report's pages that read a table of the graph, a page at a step."""
    graph = linker.graph
    for report in reports:
        yield
        name, model = report.get("name"), report.get("model")
        if not (_name(name) and _name(model) and located(report)):
            continue
        for page in objects(report.get("pages")):
            yield
            if not (_name(page.get("name")) and located(page)):
                continue
            reads = [
                r
                for r in objects(page.get("reads"))
                if _name(r.get("table")) and _name(r.get("field")) and located(r)
            ]
            ours = [r for r in reads if table_id(model, r["table"]) in graph.nodes]
            if not ours:
                linker.unlinked += 1
                continue
            node_id = page_id(name, page["name"])
            if node_id in graph.nodes:
                continue  # a page name is unique in its report
            display = page.get("display")
            linker._consumer(
                node_id,
                display if _name(display) else page["name"],
                PAGE,
                page["file"],
                page["line"],
                {"report": name, "model": model, "page": page["name"]},
            )
            for read in ours:
                table = table_id(model, read["table"])
                evidence = linker.evidence(read["file"], read["line"], Confidence.DECLARED)
                field = f"{table}#{id_name(read['field'])}"
                if field in graph.columns and graph.edge(EdgeKind.CONSUMES, node_id, field) is None:
                    graph.add_edge(EdgeKind.CONSUMES, node_id, field, evidence)
                if graph.edge(EdgeKind.CONSUMES, node_id, table) is None:
                    graph.add_edge(EdgeKind.CONSUMES, node_id, table, evidence)
            partial = 0
            for unknown in objects(page.get("unknowns")):
                if not well_formed_unknown(unknown):
                    continue
                partial += 1
                reference = unknown.get("reference")
                linker._unknown(
                    node_id,
                    reference if _name(reference) else label(unknown["category"]),
                    unknown,
                    None,
                    scoped=False,
                )
            graph.consumer_lineage[node_id] = (
                ColumnLineageStatus(
                    LineageState.PARTIAL,
                    f"{partial} reference" + ("" if partial == 1 else "s") + " did not resolve",
                )
                if partial
                else ColumnLineageStatus(LineageState.RESOLVED)
            )


def _name(value: Any) -> bool:
    return isinstance(value, str) and 0 < len(value) <= MAX_NAME
