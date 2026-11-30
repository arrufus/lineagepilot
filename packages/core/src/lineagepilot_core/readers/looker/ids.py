"""The IDs of what the Looker reader finds (the mapping note, design_next_phase section 7.1).

The kind comes first, so no name can make two IDs the same: a view is ``looker:view.<view>``, its
field ``looker:view.<view>#<field>``, an explore ``looker:explore.<model>.<explore>``, the model
being the name of its model file, and a LookML dashboard ``looker:dashboard.<dashboard>``. Names
are written as LookML writes them, with ``%``, ``#`` and ``/`` percent-encoded (``bi_name``).
"""

from __future__ import annotations

from lineagepilot_core.graph.ids import bi_name
from lineagepilot_core.graph.model import LOOKER

MODEL_SUFFIX = ".model.lkml"


def view_id(view: str) -> str:
    return f"{LOOKER}:view.{bi_name(view)}"


def field_id(view: str, field: str) -> str:
    return f"{view_id(view)}#{bi_name(field)}"


def explore_id(model: str, explore: str) -> str:
    return f"{LOOKER}:explore.{bi_name(model)}.{bi_name(explore)}"


def dashboard_id(dashboard: str) -> str:
    return f"{LOOKER}:dashboard.{bi_name(dashboard)}"


def model_name(path: str) -> str | None:
    """A model file's model: its name, without ``.model.lkml``. None for any other file."""
    name = path.rsplit("/", 1)[-1]
    if not name.endswith(MODEL_SUFFIX):
        return None
    return name[: -len(MODEL_SUFFIX)] or None
