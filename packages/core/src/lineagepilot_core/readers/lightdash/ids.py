"""The IDs of what the Lightdash reader finds (the mapping note, design_next_phase section 7.1).

The kind comes first: a table is ``lightdash:table.<model>``, one of its fields
``lightdash:table.<model>#<field>``, a chart ``lightdash:chart.<slug>`` and a dashboard
``lightdash:dashboard.<slug>``. Names are written as Lightdash writes them, with ``%``, ``#`` and
``/`` percent-encoded (``id_name``).
"""

from __future__ import annotations

from lineagepilot_core.graph.ids import id_name
from lineagepilot_core.graph.model import LIGHTDASH


def table_id(model: str) -> str:
    return f"{LIGHTDASH}:table.{id_name(model)}"


def field_id(model: str, field: str) -> str:
    return f"{table_id(model)}#{id_name(field)}"


def chart_id(slug: str) -> str:
    return f"{LIGHTDASH}:chart.{id_name(slug)}"


def dashboard_id(slug: str) -> str:
    return f"{LIGHTDASH}:dashboard.{id_name(slug)}"
