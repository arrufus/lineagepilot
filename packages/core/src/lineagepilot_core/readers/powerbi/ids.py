"""The IDs of what the Power BI reader finds (the mapping note, design_next_phase section 7.1).

The kind comes first: a semantic model is ``powerbi:model.<model>``, one of its tables
``powerbi:table.<model>/<table>``, a table's column or measure
``powerbi:table.<model>/<table>#<name>``, and a report's page ``powerbi:page.<report>/<page>``,
the page's ``name`` (task 9.7). Names are written as Power BI writes them, with ``%``,
``#`` and ``/`` percent-encoded (``bi_name``), so a table named ``a/b`` or ``a#b`` cannot split an
ID.
"""

from __future__ import annotations

from lineagepilot_core.graph.ids import bi_name
from lineagepilot_core.graph.model import POWERBI


def model_id(model: str) -> str:
    return f"{POWERBI}:model.{bi_name(model)}"


def table_id(model: str, table: str) -> str:
    return f"{POWERBI}:table.{bi_name(model)}/{bi_name(table)}"


def field_id(model: str, table: str, name: str) -> str:
    return f"{table_id(model, table)}#{bi_name(name)}"


def page_id(report: str, page: str) -> str:
    return f"{POWERBI}:page.{bi_name(report)}/{bi_name(page)}"
