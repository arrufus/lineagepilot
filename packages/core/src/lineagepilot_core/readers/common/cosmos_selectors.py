"""The YAML selectors of a manifest, as Cosmos reads them when it is given one (LP-ao9g).

From a manifest, Cosmos does not run dbt's selection. Its own parser, ``YamlSelectors.parse`` in
``cosmos/dbt/selector.py`` (Cosmos 1.13 to 1.16), turns each selector into a list of statements to
select and a list to exclude. It renders what the first select, less what the second does, or
every node when the first is empty. This module follows that parser, read from its source:

- A part of a union or an intersection that says ``exclude`` gives its exclusions to the whole
  list, and what it would select is dropped, as in dbt Core.
- Any other part gives only what it selects: an ``exclude`` inside it, or in the selector it
  names, is dropped. dbt keeps it.
- The parts of a union inside an intersection are joined with commas, as the intersection's
  are, so they are intersected. dbt takes their union.
- What an exclusion excludes is dropped from it.
- A selector named by another is taken whole, ``children`` and all written beside its name
  ignored, and only if it comes before the other in the manifest.
- ``fqn: *`` selects nothing in a list, and everything alone.
- A part's ``indirect_selection`` is not read, so the tests are of the kind Cosmos is given, as
  for ``RenderConfig(select=...)``. dbt Core takes the part's own.

Cosmos fails on what its parser does not take: a method it does not know, a graph depth that is
not a whole number, ``@`` with a depth, two ``exclude`` parts in one list, a definition that is not
a mapping, or a selector named before it is defined. A selector it fails on gives its errors here,
and the DAG does not load.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.manifest import UNRENDERED

# What each selector gave, for those that name it: what it selects and excludes, or why it is not
# known, for one in Jinja that a stand-in manifest has without its definition
_Cache = dict[str, "tuple[list[str], list[str]] | str"]

# What Cosmos takes as ``config.<key>``: these keys, and ``meta.`` paths
_CONFIG_KEYS = ("materialized", "schema", "tags", "group", "meta")
_METHODS = ("tag", "path", "source", "exposure", "group", "resource_type", "exclude_resource_type")


@dataclass
class CosmosSelector:
    """One selector as Cosmos renders it: ``select`` less ``exclude``, or every node less
    ``exclude`` when ``select`` is empty. ``errors`` are why Cosmos fails on it."""

    select: list[str] = field(default_factory=list)
    exclude: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def parse(selectors: dict[str, Any]) -> dict[str, CosmosSelector] | str:
    """Every selector of a manifest, by name, as Cosmos parses them, in the manifest's order.
    A string when Cosmos fails on them all: it raises on an entry that is not a mapping with a
    name and a definition."""
    parsed: dict[str, CosmosSelector] = {}
    cache: _Cache = {}
    for name, entry in selectors.items():
        if not isinstance(entry, dict):
            return f"Cosmos takes no selector {name!r} that is not a mapping"
        if isinstance(entry.get(UNRENDERED), str):
            parsed[name] = CosmosSelector(errors=[entry[UNRENDERED]])
            cache[name] = entry[UNRENDERED]
            continue
        if not entry.get("name") or not entry.get("definition"):
            return f"Cosmos takes no selector {name!r} without a name and a definition"
        errors: list[str] = []
        select, exclude = _definition(entry["definition"], cache, errors, root=True)
        own = entry["name"]
        parsed[own] = CosmosSelector(select, exclude, errors)
        # Kept for the selectors that name it, whatever its errors
        cache[own] = (select, exclude)
    return parsed


def _definition(
    definition: Any, cache: _Cache, errors: list[str], root=False
) -> tuple[list[str], list[str]]:
    if not isinstance(definition, dict):
        errors.append(f"a definition that is not a mapping: {str(definition)[:80]!r}")
        return [], []
    if root and ("union" in definition or "intersection" in definition) and len(definition) > 1:
        errors.append("a union or an intersection beside other keys")
        return [], []
    if "union" in definition:
        return _parts(definition, "union", cache, errors)
    if "intersection" in definition:
        include, exclude = _parts(definition, "intersection", cache, errors)
        return ([",".join(include)] if include else []), exclude
    if "method" in definition:
        return _method(definition, cache, errors)
    errors.append(f"no union, intersection or method in {sorted(map(str, definition))}")
    return [], []


def _mappings(definition: dict[str, Any], key: str, errors: list[str]) -> list[dict[str, Any]]:
    values = definition[key]
    if not isinstance(values, list):
        errors.append(f"{key} is not a list")
        return []
    out = []
    for value in values:
        if not isinstance(value, dict):
            errors.append(f"{key} has a part that is not a mapping: {str(value)[:80]!r}")
        elif all(isinstance(k, str) for k in value):
            out.append(value)
        else:
            errors.append(f"{key} has a part with a key that is not a string")
    return out


def _parts(
    definition: dict[str, Any],
    key: str,
    cache: _Cache,
    errors: list[str],
) -> tuple[list[str], list[str]]:
    include: list[str] = []
    exclude: list[str] = []
    for part in _mappings(definition, key, errors):
        if "exclude" in part:
            if exclude:
                errors.append(f"two exclude parts in one {key}")
            else:
                exclude.extend(_exclusions(part, cache, errors))
        else:
            include.extend(_definition(part, cache, errors)[0])  # its own exclude is dropped
    return include, exclude


def _exclusions(definition: dict[str, Any], cache: _Cache, errors: list[str]) -> list[str]:
    out: list[str] = []
    for part in _mappings(definition, "exclude", errors):
        out.extend(_definition(part, cache, errors)[0])  # what it excludes is dropped
    return out


def _method(
    definition: dict[str, Any], cache: _Cache, errors: list[str]
) -> tuple[list[str], list[str]]:
    if definition.get("method") == "selector":
        named = definition.get("value")
        if not isinstance(named, str) or named not in cache:
            errors.append(f"selector {named!r} is named before it is defined, or not at all")
            return [], []
        found = cache[named]
        if isinstance(found, str):
            errors.append(found)
            return [], []
        return list(found[0]), list(found[1])
    if "value" not in definition:
        errors.append(f"method and value are needed, and found {sorted(map(str, definition))}")
        return [], []
    exclude = _exclusions(definition, cache, errors) if "exclude" in definition else []
    statement = _statement(definition, errors)
    return ([statement] if statement else []), exclude


def _statement(d: dict[str, Any], errors: list[str]) -> str | None:
    """A method's part as one of Cosmos's statements, such as ``2+tag:nightly+``."""
    parents_depth = d.get("parents_depth", 0)
    children_depth = d.get("children_depth", 0)
    # dbt writes the depth of a string such as "2+orders" as a string, which Cosmos refuses
    bad = [
        f"{key} is not a whole number: {str(depth)[:20]!r}"
        for key, depth in (("parents_depth", parents_depth), ("children_depth", children_depth))
        if not isinstance(depth, int)
    ]
    if bad:
        errors.extend(bad)
        return None
    method, value = str(d["method"]), d["value"]
    if method == "fqn":
        statement = "" if value == "*" else f"fqn:{value}"
    elif method in _METHODS:
        statement = f"{method}:{value}"
    elif method.startswith("config.") and _config_key(method[len("config.") :]):
        statement = f"{method}:{value}"
    else:
        errors.append(f"Cosmos takes no selector method {method!r}")
        return None
    if not statement:
        return statement
    if d.get("childrens_parents", False):
        if parents_depth or children_depth:
            errors.append("childrens_parents with a depth")
        return f"@{statement}"
    if d.get("parents", False):
        statement = f"{parents_depth}+{statement}" if parents_depth > 0 else f"+{statement}"
    if d.get("children", False):
        statement = f"{statement}+{children_depth}" if children_depth > 0 else f"{statement}+"
    return statement


def _config_key(key: str) -> bool:
    key = key.split(":")[0]
    return key in _CONFIG_KEYS or key.startswith("meta.")
