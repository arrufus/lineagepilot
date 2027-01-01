"""LookML dashboards (task 9.4), in the reader's child process.

A ``.dashboard.lookml`` file is YAML, not LookML: a list of dashboards, each with its
``elements`` and its ``filters``. It is read with ``safe_yaml``, within its budgets, and nothing in
it is run. What a dashboard reads is the fields its elements and filters name, as Looker's
reference has them (26 November 2026):

- an element's ``fields``, ``dimensions``, ``measures``, ``pivots`` and ``sorts``, the keys of its
  ``filters``, and the fields its ``listen`` points dashboard filters at; and the same in each
  query of its ``merged_queries``;
- a dashboard filter's ``field``.

Each names a field as ``<view>.<field>``, where the view is as the element's ``explore`` names it
in its ``model``: the explore's own name for its base view, or a join's. The reader resolves that
to the view the explore reads, so a dashboard reads fields of views, by name. A dashboard that
``extends`` another reads what that one reads too, and one with ``extension: required`` is not
used on its own: the dashboards that extend it read its fields.

**Unknowns**, about the dashboard, at their lines: a file that is not YAML, or not a list of
dashboards, is ``syntax_error``; an explore that no model has, a view the explore does not have,
an element that names fields but no explore, and an ``extends`` of a dashboard the reader did not
find, or that comes back to itself, are ``not_literal``. Each means the dashboard may read
something the reader cannot see (``unknown``).
"""

from __future__ import annotations

import hashlib
import os
from collections import defaultdict
from collections.abc import Callable, Iterable
from typing import Any

import yaml

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.safe_io import read_capped
from lineagepilot_core.readers.looker.discovery import FILE_SIZE_CAP
from lineagepilot_core.readers.looker.ids import dashboard_id
from lineagepilot_core.readers.looker.tables import view_of

# An element's and a query's keys that list fields, and those that map them
_LISTS = ("fields", "dimensions", "measures", "pivots", "sorts")
MAX_EXTENDS = 50
# Dashboard YAML read in all, in one workspace, beside the LookML's own cap
MAX_TOTAL = 32 * 1024 * 1024

Unknown = Callable[[UnknownCategory, str, str, int, str | None], None]


class Dashboards:
    """Reads every LookML dashboard file found."""

    def __init__(self, space: str, explores: Iterable[dict[str, Any]], unknown: Unknown) -> None:
        self.space = space
        self.unknown = unknown
        self.explores: defaultdict[str, list[dict[str, Any]]] = defaultdict(list)
        for explore in explores:
            if explore["model"] is not None:
                self.explores[explore["name"]].append(explore)
        self.dashboards: dict[str, dict[str, Any]] = {}
        self.problems: list[str] = []
        self.hashes: dict[str, str] = {}
        self.total = 0

    def read(self, files: Iterable[str]) -> list[dict[str, Any]]:
        """Each dashboard: its ``name``, ``file`` and ``line``, the fields it ``reads`` as
        ``{view, field, file, line}``, and ``unknown`` if it may read more."""
        for relative in files:
            self._file(relative)
        for name in self.dashboards:
            self._extends(name, ())
        found = [d for d in self.dashboards.values() if not d["extension_required"]]
        for dashboard in found:
            for key in ("own", "done"):
                dashboard.pop(key, None)
            dashboard["extends"] = [n for n, _ in dashboard["extends"]]
            first: dict[tuple[str, str], dict[str, Any]] = {}
            for read in dashboard["reads"]:
                first.setdefault(_key(read), read)  # where it is first named
            dashboard["reads"] = list(first.values())
        return sorted(found, key=lambda d: (d["name"], d["file"], d["line"]))

    # A file

    def _file(self, relative: str) -> None:
        if self.total > MAX_TOTAL:
            self.unknown(
                UnknownCategory.LIMIT,
                f"the workspace has over {MAX_TOTAL // 2**20} MB of LookML dashboards, and this "
                "file was not read",
                relative,
                1,
                None,
            )
            return
        data = read_capped(os.path.join(self.space, relative), FILE_SIZE_CAP, self.space)
        if data is None:  # replaced or grown since discovery
            self.problems.append(f"{relative} could not be read")
            return
        self.total += len(data)
        self.hashes[relative] = hashlib.sha256(data).hexdigest()
        try:
            root = safe_yaml.compose(data)
        except yaml.YAMLError as error:
            mark = getattr(error, "problem_mark", None) or getattr(error, "context_mark", None)
            line = mark.line + 1 if mark is not None else 1
            reason = " ".join(str(getattr(error, "problem", None) or error).split())[:200]
            self._file_unknown(f"the YAML cannot be parsed: {reason}", relative, line)
            return
        if root is None:
            return
        if not isinstance(root, yaml.SequenceNode):
            self._file_unknown("the file is not a list of dashboards", relative, _line(root))
            return
        for item in root.value:
            entries = _mapping(item)
            name = _scalar(entries.get("dashboard"))
            if not name:
                self._file_unknown("an entry here is not a dashboard", relative, _line(item))
                continue
            self._dashboard(name, entries, relative, _line(item))

    def _file_unknown(self, reason: str, file: str, line: int) -> None:
        self.unknown(UnknownCategory.SYNTAX_ERROR, reason, file, line, None)

    def _dashboard(self, name: str, entries: dict[str, yaml.Node], file: str, line: int) -> None:
        if name in self.dashboards:
            return  # Looker rejects a name used twice; the first is read
        extends = entries.get("extends")
        dashboard: dict[str, Any] = {
            "name": name,
            "file": file,
            "line": line,
            "extension_required": _scalar(entries.get("extension")) == "required",
            "extends": [(n, _line(extends)) for n in _texts(extends)],
            "reads": [],
            "unknown": False,
            "own": [],
        }
        self.dashboards[name] = dashboard
        self.subject = dashboard_id(name)
        self.current = dashboard
        for element in _items(entries.get("elements")):
            parts = _mapping(element)
            self._query(parts, file)
            for query in _items(parts.get("merged_queries")):
                self._query(_mapping(query), file)
        for item in _items(entries.get("filters")):
            parts = _mapping(item)
            field = parts.get("field")
            if field is not None and _scalar(field):
                self._fields(parts, [field], file)
        dashboard["own"] = list(dashboard["reads"])

    def _query(self, parts: dict[str, yaml.Node], file: str) -> None:
        """What an element, or one query of its merged results, reads."""
        named: list[yaml.Node] = []
        for key in _LISTS:
            named += _items(parts.get(key)) or ([parts[key]] if _scalar(parts.get(key)) else [])
        named += _keys(parts.get("filters"))
        named += _values(parts.get("listen"))
        if named:
            self._fields(parts, named, file)

    def _fields(self, parts: dict[str, yaml.Node], named: list[yaml.Node], file: str) -> None:
        explore = _scalar(parts.get("explore"))
        model = _scalar(parts.get("model"))
        at = _line(parts.get("explore") or named[0])
        if not explore:
            self._not_known("it names fields but no explore", file, at)
            return
        explores = [e for e in self.explores.get(explore, []) if not model or e["model"] == model]
        if not explores:
            where = f"the model {model!r}" if model else "any model"
            self._not_known(f"the explore {explore!r} is not in {where}", file, at)
            return
        for node in named:
            text = (_scalar(node) or "").split()
            if not text or "." not in text[0]:
                continue  # a table calculation or a custom field, by its own name
            alias, _, field = text[0].partition(".")
            views = {v for e in explores if (v := view_of(e, alias)) is not None}
            if not views:
                self._not_known(
                    f"{text[0]!r}: the explore {explore!r} has no view {alias!r}", file, _line(node)
                )
                continue
            for view in sorted(views):
                self.current["reads"].append(
                    {"view": view, "field": field, "file": file, "line": _line(node)}
                )

    def _not_known(self, reason: str, file: str, line: int) -> None:
        self.current["unknown"] = True
        self.unknown(UnknownCategory.NOT_LITERAL, reason, file, line, self.subject)

    # Extends

    def _extends(self, name: str, using: tuple[str, ...]) -> list[dict[str, Any]]:
        """What a dashboard reads with what it extends; each followed once."""
        dashboard = self.dashboards[name]
        if dashboard.get("done"):
            return dashboard["reads"]
        # Each read once, where it is first named, as it comes: a dashboard that extends one
        # many times, each extending another as often, multiplied them (LP-257.3.2)
        first: dict[tuple[str, str], dict[str, Any]] = {}
        for read in dashboard["own"]:
            first.setdefault(_key(read), read)
        followed: set[str] = set()
        for other, line in dashboard["extends"]:
            if other in followed:
                continue
            followed.add(other)
            if other in using or other == name:
                reason = f"extends {other!r}, which comes back to {name!r}"
            elif other not in self.dashboards:
                reason = f"extends {other!r}, which the reader did not find"
            elif len(using) >= MAX_EXTENDS:
                reason = f"its extends are over {MAX_EXTENDS} deep, and were not followed"
            else:
                for read in self._extends(other, (*using, name)):
                    first.setdefault(_key(read), read)
                dashboard["unknown"] = dashboard["unknown"] or self.dashboards[other]["unknown"]
                continue
            dashboard["unknown"] = True
            self.unknown(
                UnknownCategory.NOT_LITERAL, reason, dashboard["file"], line, dashboard_id(name)
            )
        dashboard["reads"] = list(first.values())
        dashboard["done"] = True
        return dashboard["reads"]


def _key(read: dict[str, Any]) -> tuple[str, str]:
    return (read["view"], read["field"])


# YAML nodes


def _line(node: yaml.Node | None) -> int:
    return node.start_mark.line + 1 if node is not None else 1


def _mapping(node: yaml.Node | None) -> dict[str, yaml.Node]:
    if not isinstance(node, yaml.MappingNode):
        return {}
    out: dict[str, yaml.Node] = {}
    for key, value in node.value:
        name = _scalar(key)
        if name is not None:
            out.setdefault(name, value)
    return out


def _items(node: yaml.Node | None) -> list[yaml.Node]:
    return list(node.value) if isinstance(node, yaml.SequenceNode) else []


def _keys(node: yaml.Node | None) -> list[yaml.Node]:
    return [key for key, _ in node.value] if isinstance(node, yaml.MappingNode) else []


def _values(node: yaml.Node | None) -> list[yaml.Node]:
    return [value for _, value in node.value] if isinstance(node, yaml.MappingNode) else []


def _scalar(node: yaml.Node | None) -> str | None:
    if isinstance(node, yaml.ScalarNode) and isinstance(node.value, str):
        return node.value.strip() or None
    return None


def _texts(node: yaml.Node | None) -> list[str]:
    if isinstance(node, yaml.SequenceNode):
        return [t for item in node.value if (t := _scalar(item))]
    text = _scalar(node)
    return [text] if text else []
