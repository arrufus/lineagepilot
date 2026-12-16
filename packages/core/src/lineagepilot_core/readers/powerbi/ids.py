"""The IDs of what the Power BI reader finds (the mapping note, design_next_phase section 7.1).

The kind comes first: a semantic model is ``powerbi:model.<model>``, one of its tables
``powerbi:table.<model>/<table>``, a table's column or measure
``powerbi:table.<model>/<table>#<name>``, and a report's page ``powerbi:page.<report>/<page>``,
the page's ``name`` (task 9.7). Names are written as Power BI writes them, with ``%``,
``#`` and ``/`` percent-encoded (``id_name``), so a table named ``a/b`` or ``a#b`` cannot split an
ID.
"""

from __future__ import annotations

from lineagepilot_core.graph.ids import id_name
from lineagepilot_core.graph.model import POWERBI


def model_id(model: str) -> str:
    return f"{POWERBI}:model.{id_name(model)}"


def table_id(model: str, table: str) -> str:
    return f"{POWERBI}:table.{id_name(model)}/{id_name(table)}"


def field_id(model: str, table: str, name: str) -> str:
    return f"{table_id(model, table)}#{id_name(name)}"


def page_id(report: str, page: str) -> str:
    return f"{POWERBI}:page.{id_name(report)}/{id_name(page)}"
