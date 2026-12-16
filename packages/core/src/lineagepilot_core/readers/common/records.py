"""What a reader's linker checks in the records its child process wrote, for every reader (LP-m5a).

A child process reads files a workspace chose, so its scan is checked before anything in it is
linked: a record that is not as expected is left out, never trusted. These checks were each
reader's own until LP-m5a, the same in four or five linkers.
"""

from __future__ import annotations

from typing import Any

from lineagepilot_core.readers.common.categories import UnknownCategory

# An ID or a path longer than this cannot be shown
MAX_NAME = 1000
CATEGORIES = frozenset(c.value for c in UnknownCategory)


def located(record: dict[str, Any]) -> bool:
    """A file in the workspace and a line in it, as the child process gives them."""
    return (
        isinstance(record.get("file"), str)
        and 0 < len(record["file"]) <= MAX_NAME
        and isinstance(record.get("line"), int)
        and not isinstance(record.get("line"), bool)
    )


def well_formed_unknown(record: dict[str, Any]) -> bool:
    """An unknown from the child process: a known category, a reason, and a file and a line."""
    return (
        record.get("category") in CATEGORIES
        and isinstance(record.get("reason"), str)
        and located(record)
    )


def subject_of(record: dict[str, Any], tool: str) -> bool:
    """Whether an unknown is about nothing in particular, or about one of ``tool``'s IDs."""
    subject = record.get("subject")
    return subject is None or (
        isinstance(subject, str) and subject.startswith(f"{tool}:") and len(subject) <= MAX_NAME
    )


def answered(record: dict[str, Any], acknowledged: list[dict[str, Any]]) -> bool:
    """Whether the annotation file acknowledges this unknown from a reader of consumers: by its
    file, and its line if the entry gives one. An entry that names a DAG or a task is about a
    reader of pipelines."""
    for entry in acknowledged:
        if not entry.get("file") or entry["file"] != record["file"]:
            continue
        if entry.get("line") and entry["line"] != record["line"]:
            continue
        if entry.get("dag_id") or entry.get("task_id"):
            continue
        return True
    return False
