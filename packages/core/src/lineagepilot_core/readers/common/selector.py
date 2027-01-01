"""A subset of dbt node selection, evaluated over a :class:`Manifest`.

Modelled on dbt-core's ``graph/selector_methods.py``, ``selector_spec.py`` and ``cli.py``
(read as the reference). Supported:

- methods: ``fqn`` (default), ``path``, ``file``, ``tag``, ``config.<key>``, ``resource_type``,
  ``source``, ``package``, ``selector`` (YAML selectors stored in the manifest), and ``group``,
  ``access`` and ``version`` (task 10.3, S2), which a stand-in manifest does not read but for
  versions;
- ``test_type``: ``generic`` (or ``schema``), ``singular``, ``data`` and ``unit``, as the manifest's
  dbt reads them (LP-9329);
- ``state:modified``, the usual selection in CI: what differs from the manifest ``--state`` names.
  It is the nodes that changed, when the caller knows them, as a review does. Otherwise the
  selection is unknown, and says that it is what changed (``Selection.state``);
- graph operators ``+``, ``n+``, ``+n``, ``@``;
- union (space), intersection (comma), ``--exclude``;
- the tests of what is selected, when the caller asks for tests: dbt adds them to each part of a
  selection before it combines the parts, so ``orders,test_type:unit`` is the unit tests of
  ``orders``. Which of them it adds is ``--indirect-selection``, or ``indirect_selection`` in a
  YAML selector: ``eager``, the default, ``cautious``, ``buildable`` or ``empty`` (LP-ishc);
- YAML selector definitions with ``union``/``intersection``/``exclude`` and graph keys;
- YAML selectors that name others, as the manifest's dbt runs them: since 1.12 ``selector`` is a
  method like any other, and before it only put the other's definition in its place (LP-9xqb);
- the selector marked ``default: true``, which a dbt command with no selection runs (LP-66uw).

Anything else raises :class:`UnsupportedSelector`, which callers report as ``unknown``.
It never quietly returns an empty set for something it does not understand.
"""

from __future__ import annotations

import posixpath
import re
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from fnmatch import fnmatchcase
from typing import Any

from lineagepilot_core.parsers.safe_yaml import shown
from lineagepilot_core.readers.common import cosmos_selectors
from lineagepilot_core.readers.common.manifest import UNRENDERED, Manifest, Node

RAW_SELECTOR_PATTERN = re.compile(
    r"\A"
    r"(?P<childrens_parents>(\@))?"
    r"(?P<parents>((?P<parents_depth>(\d*))\+))?"
    r"((?P<method>([\w.]+)):)?(?P<value>(.*?))"
    r"(?P<children>(\+(?P<children_depth>(\d*))))?"
    r"\Z"
)
SUPPORTED_METHODS = {
    "fqn",
    "path",
    "file",
    "tag",
    "config",
    "resource_type",
    "source",
    "package",
    "selector",
    "group",
    "access",
    "version",
    "test_type",
    "state",
}
KNOWN_DBT_METHODS = SUPPORTED_METHODS | {
    "group",
    "access",
    "test_name",
    "test_type",
    "state",
    "exposure",
    "metric",
    "result",
    "source_status",
    "version",
    "semantic_model",
    "saved_query",
    "unit_test",
}
NODE_TYPES = {
    "model",
    "analysis",
    "test",
    "snapshot",
    "operation",
    "seed",
    "rpc",
    "sql_operation",
    "doc",
    "source",
    "macro",
    "exposure",
    "metric",
    "group",
    "saved_query",
    "semantic_model",
    "unit_test",
    "fixture",
    "function",
}
NON_SOURCE_TYPES_EXCLUDED = {"source"}
# dbt-core 1.12's groupable_nodes: the manifest's nodes and its metrics, not sources, exposures,
# semantic models, saved queries or unit tests
UNGROUPABLE = {"source", "exposure", "semantic_model", "saved_query", "unit_test"}
VERSION_SELECTORS = ("latest", "prerelease", "old", "none")
TESTS = ("test", "unit_test")
# dbt's --indirect-selection: which of a selected node's tests are selected with it. Every one;
# those with no parent left out; those whose other parents are sources, or above what is selected;
# or none
EAGER, CAUTIOUS, BUILDABLE, EMPTY = "eager", "cautious", "buildable", "empty"
INDIRECT = (EAGER, CAUTIOUS, BUILDABLE, EMPTY)
# What each test_type: selects. ``schema`` and ``data`` are dbt's older names
TEST_TYPES = {
    "generic": frozenset({"generic"}),
    "schema": frozenset({"generic"}),
    "singular": frozenset({"singular"}),
    "data": frozenset({"generic", "singular"}),
    "unit": frozenset({"unit"}),
}
# Before dbt 1.8 there were no unit tests, and ``data`` was the older name of ``singular`` alone
TEST_TYPES_BEFORE_UNIT = {
    **{k: v for k, v in TEST_TYPES.items() if k != "unit"},
    "data": frozenset({"singular"}),
}
# A stand-in manifest is read from the project's files without dbt, and has no groups or access
NOT_IN_STANDIN = {"group": "groups", "access": "access levels"}
WILDCARDS = ("*", "?", "[", "]")
# A selector comes from a workspace file and becomes a regular expression
MAX_SELECTOR = 1000
_VERSION = re.compile(r"^(\d+)\.(\d+)")
CURRENT = (1, 12)
_SCHEMA_VERSION = re.compile(r"/manifest/v(\d+)\.json$")


class UnsupportedSelector(Exception):
    """The selector uses syntax or a method this engine does not implement."""


class NeedsChanges(UnsupportedSelector):
    """``state:modified`` was asked for with no changes to answer it."""


# Who works a selection out. dbt reads selectors.yml. The others read the manifest: Cosmos with a
# parser of its own, when it is given one, and dagster-dbt with dbt's
DBT, COSMOS, DAGSTER = "dbt", "Cosmos", "dagster-dbt"


@dataclass
class Changes:
    """What ``state:modified`` selects: the IDs of the nodes that changed, or None when they are
    not known. ``asked`` collects the specs that needed them.

    The rest is what the YAML selectors that name others need of one selection (LP-9xqb): who
    reads them; the resource types the command ``runs``, or None for all; what was worked out for
    each name so far, or None while it is; and each that lost some of its parents or children to
    ``runs``, with how many.

    A named selector keeps what it picks and the command does not run, as ``dbt test`` links to
    the nodes it tests. ``strict`` drops that, as dbt does, for which tests run."""

    ids: frozenset[str] | None = None
    asked: list[str] = field(default_factory=list)
    by: str = DBT
    runs: frozenset[str] | None = None
    strict: bool = False
    narrowed: bool = False
    named: dict[str, set[str] | None] = field(default_factory=dict)
    cut: dict[str, int] = field(default_factory=dict)
    # The YAML selectors dbt runs by selectors.yml where the manifest's copy selects otherwise, or
    # does not have them (LP-pwr6), with which of the two
    rewritten: dict[str, str] = field(default_factory=dict)
    # Whether the command or its environment says the kind of indirect selection, which dbt Fusion
    # takes over a YAML selector's own, and dbt Core does not (LP-7747)
    told: bool = False


@dataclass
class Selection:
    ids: set[str] | None
    reason: str | None = None
    notes: list[str] = field(default_factory=list)
    # Unknown only because it selects what changed (state:modified), which the caller did not give
    state: bool = False
    # When the caller asks for tests: those selected, and of them, those selected with none of the
    # nodes they test, as ``test_type:unit`` does
    tests: set[str] = field(default_factory=set)
    alone: set[str] = field(default_factory=set)
    # The project's default selector, when that is what it ran
    default: str | None = None

    @property
    def unknown(self) -> bool:
        return self.ids is None

    @property
    def why(self) -> str:
        """Why it is unknown, as a link's reason says it. ``state:modified`` is supported, and
        needs what changed, which a scan does not have."""
        return (self.reason or "") if self.state else f"selector not supported: {self.reason}"


@dataclass
class Criteria:
    raw: str
    method: str
    args: list[str]
    value: str
    childrens_parents: bool = False
    parents: bool = False
    parents_depth: int | None = None
    children: bool = False
    children_depth: int | None = None


def _probably_path(value: str) -> bool:
    return "/" in value or "\\" in value


def _default_method(value: str) -> str:
    if _probably_path(value):
        return "path"
    if value.lower().endswith((".sql", ".py", ".csv")):
        return "file"
    return "fqn"


def _depth(raw: str | None) -> int | None:
    if not raw:
        return None
    if len(raw) > 6:
        raise UnsupportedSelector(f"graph depth {shown(raw)} is too large")
    try:
        return int(raw)
    except ValueError:  # as dbt, which refuses a depth that is not an integer (12.3)
        raise UnsupportedSelector(f"graph depth {shown(raw)} is not an integer") from None


def _release(dbt_version: str | None) -> tuple[int, int]:
    """A manifest's dbt, as (major, minor): (1, 12) for one that does not say, which then gets
    Core's current behaviour. Fusion reports 2.x."""
    found = _VERSION.match(dbt_version or "")
    return (int(found[1]), int(found[2])) if found else CURRENT


def fusion(dbt_version: str | None) -> bool:
    """Whether the manifest is dbt Fusion's, which reports 2.x."""
    return _release(dbt_version) >= (2, 0)


def leaf_wildcards(dbt_version: str | None) -> bool:
    """Whether a bare wildcard such as ``stg_*`` also matches a node's leaf name: since dbt 1.10,
    and in Fusion."""
    return _release(dbt_version) >= (1, 10)


def _test_types(schema_version: str | None) -> dict[str, frozenset[str]]:
    """What each ``test_type:`` selects, by the manifest's schema: v12 is dbt 1.8's, the first with
    unit tests. A manifest that does not say gets current behaviour."""
    found = _SCHEMA_VERSION.search(schema_version or "")
    return TEST_TYPES if found is None or int(found[1]) >= 12 else TEST_TYPES_BEFORE_UNIT


def parse_spec(raw: str) -> Criteria:
    if len(raw) > MAX_SELECTOR:
        raise UnsupportedSelector(f"a selector longer than {MAX_SELECTOR} characters")
    m = RAW_SELECTOR_PATTERN.match(raw)
    if m is None:
        raise UnsupportedSelector(f"invalid selector spec {shown(raw)}")
    d = m.groupdict()
    if d.get("childrens_parents") and d.get("parents"):
        raise UnsupportedSelector(f"'@' cannot be combined with a '+' prefix in {shown(raw)}")
    value = d["value"]
    if d.get("method") is None:
        method, args = _default_method(value), []
    else:
        parts = d["method"].split(".")
        method, args = parts[0], parts[1:]
    if method not in KNOWN_DBT_METHODS:
        raise UnsupportedSelector(f"{shown(method)} is not a dbt selector method ({shown(raw)})")
    if method not in SUPPORTED_METHODS:
        raise UnsupportedSelector(
            f"selector method {method!r} is not supported by the static engine ({raw!r})"
        )
    if method == "config" and not args:
        raise UnsupportedSelector(f"config selector without a key ({shown(raw)})")
    return Criteria(
        raw=raw,
        method=method,
        args=args,
        value=value,
        childrens_parents=bool(d.get("childrens_parents")),
        parents=bool(d.get("parents")),
        parents_depth=_depth(d.get("parents_depth")),
        children=bool(d.get("children")),
        children_depth=_depth(d.get("children_depth")),
    )


def is_selected_node(
    fqn: list[str], node_selector: str, is_versioned: bool, leaf_rule: bool = True
) -> bool:
    """dbt-core's fqn matching, with the bare-wildcard-matches-leaf rule from dbt 1.10."""
    if not fqn:
        return False
    if is_versioned and len(fqn) >= 2:
        flat_node_selector = node_selector.split(".")
        if fqn[-2] == node_selector:
            return True
        if "_".join(fqn[-2:]) == "_".join(flat_node_selector[-2:]):
            return True
    elif fqn[-1] == node_selector:
        return True
    flat_fqn = [item for segment in fqn for item in segment.split(".")]
    parts = node_selector.split(".")
    if len(flat_fqn) < len(parts):
        return False
    slurp_from_ix: int | None = None
    for i, part in enumerate(parts):
        if any(w in part for w in WILDCARDS):
            slurp_from_ix = i
            break
        if flat_fqn[i] == part:
            continue
        return False
    if slurp_from_ix is not None:
        if fnmatchcase(".".join(flat_fqn[slurp_from_ix:]), ".".join(parts[slurp_from_ix:])):
            return True
        if leaf_rule and "." not in node_selector:
            leaf = fqn[-2] if (is_versioned and len(fqn) >= 2) else fqn[-1]
            return fnmatchcase(leaf, node_selector)
        return False
    return True


class _PathGlob:
    """A ``path:`` selector's glob, matched one path component at a time: ``*``, ``?`` and
    ``[...]`` within a component, ``**`` for any number of whole components, as pathlib's glob,
    which dbt uses. A regular expression made from the whole pattern backtracked (``*a*a*a*b``
    against one long path took seconds), and an invalid character class in it raised
    ``re.error``, which lost the whole DAG file (audit LP-SEC-05). ``fnmatch`` does neither."""

    def __init__(self, pattern: str) -> None:
        self.parts = [p for p in pattern.split("/") if p not in ("", ".")]

    def match(self, path: str) -> bool:
        names = [n for n in path.split("/") if n]
        reach = {0}  # how many of the path's components the pattern so far can have matched
        for part in self.parts:
            if part == "**":
                reach = set(range(min(reach), len(names) + 1))
            else:
                reach = {i + 1 for i in reach if i < len(names) and fnmatchcase(names[i], part)}
            if not reach:
                return False
        return len(names) in reach


def _norm_rel(p: str) -> str:
    p = p.replace("\\", "/")
    while p.startswith("./"):
        p = p[2:]
    p = posixpath.normpath(p) if p else p
    return "" if p == "." else p


class SelectorEngine:
    """Node selection over one manifest. A scan asks it thousands of times, so what it works out
    is kept: walking every node for each selector took a minute at 5,000 models and 2,000 tasks."""

    def __init__(self, manifest: Manifest):
        self.m = manifest
        self._path_candidates: set[str] | None = None
        self._leaf_rule = leaf_wildcards(manifest.dbt_version)
        release = _release(manifest.dbt_version)
        # Whether ``selector`` is a method, as it is since dbt 1.12, and whether it is Fusion's
        self._selector_method = release >= (1, 12)
        self._fusion = release >= (2, 0)
        self._names: dict[str, set[str]] | None = None
        self._joined: dict[str, set[str]] = {}
        self._methods: dict[tuple[str, tuple[str, ...], str], set[str]] = {}
        self._tests: set[str] | None = None
        self._sources: set[str] | None = None
        # Whether the manifest's copy of a selector selects what selectors.yml's does, by selection
        self._compared: dict[tuple[Any, ...], bool] = {}
        self._compared_for: dict[str, Any] | None = None
        self._cosmos: dict[str, cosmos_selectors.CosmosSelector] | str | None = None

    # --- node sets -------------------------------------------------------------------------
    def _non_source(self) -> Iterable[Node]:
        return (
            n for n in self.m.nodes.values() if n.resource_type not in NON_SOURCE_TYPES_EXCLUDED
        )

    def _all(self) -> Iterable[Node]:
        return self.m.nodes.values()

    def _configurable(self) -> Iterable[Node]:
        return (
            n
            for n in self.m.nodes.values()
            if n.resource_type
            not in ("exposure", "metric", "semantic_model", "saved_query", "unit_test")
        )

    def _candidates(self) -> set[str]:
        if self._path_candidates is None:
            cands: set[str] = set()
            for n in self.m.nodes.values():
                for p in (n.original_file_path, (n.patch_path or "").split("://")[-1]):
                    p = _norm_rel(p)
                    while p:
                        cands.add(p)
                        p = posixpath.dirname(p)
            self._path_candidates = cands
        return self._path_candidates

    # --- methods ---------------------------------------------------------------------------
    def _fqn_names(self) -> dict[str, set[str]]:
        """Every name without a wildcard that selects a node: what ``is_selected_node`` accepts
        for one, computed once. Prefixes of the dotted fqn, the leaf name, and for a versioned
        node the name before its version."""
        if self._names is None:
            self._names = {}
            for node in self._non_source():
                for fqn in (node.fqn, node.fqn[1:]):
                    if not fqn:
                        continue
                    if node.version is not None and len(fqn) >= 2:
                        self._names.setdefault(fqn[-2], set()).add(node.unique_id)
                        self._joined.setdefault("_".join(fqn[-2:]), set()).add(node.unique_id)
                    else:
                        self._names.setdefault(fqn[-1], set()).add(node.unique_id)
                    flat = [item for segment in fqn for item in segment.split(".")]
                    for end in range(1, len(flat) + 1):
                        prefix = ".".join(flat[:end])
                        self._names.setdefault(prefix, set()).add(node.unique_id)
        return self._names

    def _method(self, c: Criteria) -> set[str]:
        key = (c.method, tuple(c.args), c.value)
        if key not in self._methods:
            self._methods[key] = self._select_by(c)
        return self._methods[key]

    def _select_by(self, c: Criteria) -> set[str]:
        v = c.value
        if c.method == "fqn":
            if not any(w in v for w in WILDCARDS):
                found = set(self._fqn_names().get(v, ()))
                return found | self._joined.get("_".join(v.split(".")[-2:]), set())
            return {
                n.unique_id
                for n in self._non_source()
                if n.fqn
                and (
                    is_selected_node(n.fqn, v, n.version is not None, self._leaf_rule)
                    or is_selected_node(n.fqn[1:], v, n.version is not None, self._leaf_rule)
                )
            }
        if c.method == "tag":
            return {n.unique_id for n in self._all() if any(fnmatchcase(t, v) for t in n.tags)}
        if c.method == "path":
            sel = _norm_rel(v)
            if sel.startswith("/") or sel.startswith(".."):
                raise UnsupportedSelector(f"path selector outside the project ({shown(v)})")
            glob = _PathGlob(sel)
            paths = {p for p in self._candidates() if glob.match(p)}
            out = set()
            for n in self._all():
                ofp = _norm_rel(n.original_file_path)
                pfp = _norm_rel((n.patch_path or "").split("://")[-1]) if n.patch_path else ""
                if ofp in paths or (pfp and pfp in paths):
                    out.add(n.unique_id)
                    continue
                parent = posixpath.dirname(ofp)
                while parent:
                    if parent in paths:
                        out.add(n.unique_id)
                        break
                    parent = posixpath.dirname(parent)
            return out
        if c.method == "file":
            out = set()
            for n in self._all():
                base = posixpath.basename(n.original_file_path.replace("\\", "/"))
                stem = base.rsplit(".", 1)[0] if "." in base else base
                if base and (fnmatchcase(base, v) or fnmatchcase(stem, v)):
                    out.add(n.unique_id)
            return out
        if c.method == "package":
            target = self.m.project_name if (v == "this" and self.m.project_name) else v
            return {n.unique_id for n in self._all() if fnmatchcase(n.package_name, target)}
        if c.method == "resource_type":
            if v not in NODE_TYPES:
                raise UnsupportedSelector(f"invalid resource_type {shown(v)}")
            return {n.unique_id for n in self._all() if n.resource_type == v}
        if c.method == "source":
            parts = v.split(".")
            pkg = "*"
            if len(parts) == 1:
                src, tbl = parts[0], "*"
            elif len(parts) == 2:
                src, tbl = parts
            elif len(parts) == 3:
                pkg, src, tbl = parts
            else:
                raise UnsupportedSelector(f"invalid source selector {shown(v)}")
            return {
                n.unique_id
                for n in self._all()
                if n.resource_type == "source"
                and fnmatchcase(n.package_name, pkg)
                and fnmatchcase(n.source_name or "", src)
                and fnmatchcase(n.name, tbl)
            }
        if c.method == "config":
            out = set()
            for n in self._configurable():
                value: Any = n.config
                ok = True
                for key in c.args:
                    if isinstance(value, dict) and key in value:
                        value = value[key]
                    else:
                        ok = False
                        break
                if not ok:
                    continue
                if self._config_match(value, v, c.args):
                    out.add(n.unique_id)
            return out
        if c.method == "test_type":
            types = _test_types(self.m.metadata.get("dbt_schema_version"))
            if v not in types:
                raise UnsupportedSelector(
                    f"invalid test type {v!r}: the manifest's dbt takes {', '.join(sorted(types))}"
                )
            return {n.unique_id for n in self._all() if n.test_type in types[v]}
        if c.method == "group":
            self._not_in_standin(c)
            return {
                n.unique_id
                for n in self._all()
                if n.resource_type not in UNGROUPABLE
                and isinstance(n.config.get("group"), str)
                and n.config["group"]
                and fnmatchcase(n.config["group"], v)
            }
        if c.method == "access":
            self._not_in_standin(c)
            return {
                n.unique_id for n in self._all() if n.resource_type == "model" and n.access == v
            }
        if c.method == "version":
            if v not in VERSION_SELECTORS:
                raise UnsupportedSelector(
                    f"invalid version selector {v!r}: dbt takes latest, prerelease, old or none"
                )
            return {
                n.unique_id for n in self._all() if n.resource_type == "model" and _version_is(n, v)
            }
        raise UnsupportedSelector(f"method {shown(c.method)} not supported")  # pragma: no cover

    def _not_in_standin(self, c: Criteria) -> None:
        if self.m.approximate:
            raise UnsupportedSelector(
                f"{c.method}: selects by {NOT_IN_STANDIN[c.method]}, which a stand-in manifest, "
                f"read from the project's files without dbt, does not have ({c.raw!r})"
            )

    @staticmethod
    def _changed(c: Criteria, changes: Changes | None, nodes: dict[str, Node]) -> set[str]:
        """``state:modified``: dbt compares the project with the manifest ``--state`` names. What
        differs is what changed, so the caller says what that is, as a review knows it."""
        if c.value != "modified":
            raise UnsupportedSelector(
                f"state:{c.value} needs dbt's own comparison with the manifest --state names; "
                f"only state:modified is read, as what changed ({c.raw!r})"
            )
        if changes is None:
            raise NeedsChanges(_needs_changes([c.raw]))
        if changes.ids is None:
            changes.asked.append(c.raw)
            return set()
        return {uid for uid in changes.ids if uid in nodes}

    @staticmethod
    def _config_match(value: Any, sel: str, args: list[str]) -> bool:
        if args == ["severity"] and isinstance(value, str):
            return value.upper() == sel.upper()
        is_true = sel.upper() == "TRUE"
        is_false = sel.upper() == "FALSE"
        if isinstance(value, list):
            return sel in value or (is_true and True in value) or (is_false and False in value)
        return (
            (isinstance(value, str) and value == sel)
            or (is_true and value is True)
            or (is_false and value is False)
        )

    # --- graph -----------------------------------------------------------------------------
    def _parents(self, selected: set[str], depth: int | None = None) -> set[str]:
        found: set[str] = set()
        layer = set(selected)
        i = 0
        while layer and (depth is None or i < depth):
            nxt = {p for uid in layer for p in self.m.parents.get(uid, ()) if p not in found}
            found |= nxt
            layer = nxt
            i += 1
        return found

    def _children(self, selected: set[str], depth: int | None = None) -> set[str]:
        found: set[str] = set()
        layer = set(selected)
        i = 0
        while layer and (depth is None or i < depth):
            nxt = {c for uid in layer for c in self.m.children.get(uid, ()) if c not in found}
            found |= nxt
            layer = nxt
            i += 1
        return found

    @property
    def tests(self) -> set[str]:
        """Every test of the manifest."""
        if self._tests is None:
            self._tests = {n.unique_id for n in self.m.nodes.values() if n.resource_type in TESTS}
        return self._tests

    def tests_of(self, selected: set[str]) -> set[str]:
        """The tests of these nodes: what dbt's eager indirect selection selects with them."""
        tests, children = self.tests, self.m.children
        found: set[str] = set()
        for uid in selected - tests:  # a test has none
            if below := children.get(uid):
                found |= below & tests
        return found

    def _tests_with(self, selected: set[str], indirect: str) -> tuple[set[str], set[str]]:
        """The tests dbt selects with these nodes, and those that wait: a parent of theirs is not
        selected, and another part of the selection may select it. ``expand_selection`` in dbt's
        ``graph/selector.py``."""
        if indirect == EMPTY:
            return set(), set()
        tests = self.tests_of(selected)
        if indirect == EAGER:
            return tests, set()
        if indirect == BUILDABLE:
            if self._sources is None:
                self._sources = {n.unique_id for n in self.m.of_type("source")}
            selected = selected | self._parents(selected) | self._sources
        ready = self._ready(tests, selected)
        return ready, tests - ready

    def _ready(self, tests: set[str], selected: set[str]) -> set[str]:
        """Those of the tests whose every parent is selected."""
        return {t for t in tests if selected.issuperset(self.m.nodes[t].depends_on)}

    def _settled(self, selected: set[str], waiting: set[str], indirect: str | None) -> set[str]:
        """What a combination of parts selects, with the tests that waited for a parent which
        another part selects. ``incorporate_indirect_nodes`` in dbt's ``graph/selector.py``: it
        adds no unit test, and a source counts for a buildable one only if it is above what is
        selected."""
        if indirect not in (CAUTIOUS, BUILDABLE) or waiting <= selected:
            return selected
        tests = {t for t in waiting - selected if self.m.nodes[t].resource_type == "test"}
        if not tests:
            return selected
        near = selected | self._parents(selected) if indirect == BUILDABLE else selected
        return selected | self._ready(tests, near)

    def criteria(
        self,
        c: Criteria,
        changes: Changes | None = None,
        indirect: str | None = None,
        _depth: int = 0,
        own: str | None = None,
    ) -> tuple[set[str], set[str]]:
        """What one part of a selection selects, and its tests that wait for another part to select
        the rest of their parents. ``indirect`` is the kind of indirect selection, or None for a
        caller that does not ask for tests, and ``own`` is the kind the part itself says."""
        if c.method == "state":
            base = self._changed(c, changes, self.m.nodes)
        elif c.method == "selector":
            base = self._named(c, _depth, changes, indirect)
            if not self._fusion:
                # It has its nodes' tests already, but for those it excludes, and Core adds none
                return self._from_what_runs(c, base, changes), set()
        else:
            base = self._method(c)
        found = base | self._around(c, base)
        if indirect is None:
            return found, set()
        kind = indirect if own is None or self._told(changes) else own
        tests, waiting = self._tests_with(found, kind)
        return found | tests, waiting

    def _told(self, changes: Changes | None) -> bool:
        """Whether the kind the command or its environment says is taken over a part's own:
        in dbt Fusion (2.0.9), and not in dbt Core (1.12.6)."""
        return self._fusion and changes is not None and changes.told and changes.by == DBT

    def _around(self, c: Criteria, base: set[str]) -> set[str]:
        """The parents and children a part of a selection asks for, of the nodes it picks."""
        extra: set[str] = set()
        if c.childrens_parents:
            anc_for = self._children(base) | base
            extra |= self._parents(anc_for) | anc_for
        if c.parents:
            extra |= self._parents(base, c.parents_depth)
        if c.children:
            extra |= self._children(base, c.children_depth)
        return extra

    def _named(
        self, c: Criteria, depth: int, changes: Changes | None, indirect: str | None
    ) -> set[str]:
        """What ``selector:`` picks as a method: the YAML selectors whose names match, wildcards
        and all. ``SelectorSelectorMethod`` in dbt 1.12's ``graph/selector_methods.py``."""
        if not self._selector_method:
            raise UnsupportedSelector(
                f"{c.raw!r}: selector is a method only since dbt 1.12, and the manifest is from "
                f"dbt {self.m.dbt_version}"
            )
        if changes is not None and changes.by != DBT:
            raise UnsupportedSelector(
                f"{c.raw!r}: selector is not a method that {changes.by} can use"
            )
        written = self._written(changes)
        names = [n for n in (written or self.m.selectors) if fnmatchcase(n, c.value)]
        if not names:
            where = "selectors.yml" if written is not None else "the manifest"
            raise UnsupportedSelector(f"YAML selector {shown(c.value)} not found in {where}")
        return set().union(
            *(self.select_yaml_selector(name, depth, changes, indirect) for name in names)
        )

    def _from_what_runs(self, c: Criteria, base: set[str], changes: Changes | None) -> set[str]:
        """dbt 1.12 keeps only what the command runs of a named selector, before it follows its
        parents and children. So the children of one that picks sources are none for ``dbt run``,
        and ``dbt test`` runs no test of a child. Fusion does not (2.0.9)."""
        found = base | self._around(c, base)
        if changes is None or changes.runs is None:
            return found
        ran = {uid for uid in base if self.m.nodes[uid].resource_type in changes.runs}
        if len(ran) == len(base):
            return found
        changes.narrowed = True
        followed = self._around(c, ran)
        if missing := len(found - base - followed):
            changes.cut[c.raw] = missing
        return (ran if changes.strict else base) | followed

    # --- CLI-style expressions ---------------------------------------------------------------
    def union(
        self,
        components: list[str],
        changes: Changes | None = None,
        indirect: str | None = None,
    ) -> set[str]:
        out: set[str] = set()
        waiting: set[str] = set()
        for raw in (part for comp in components for part in comp.split(" ")):
            if not raw:
                continue
            parts = [self.criteria(parse_spec(p), changes, indirect) for p in raw.split(",")]
            both = set.intersection(*(ids for ids, _ in parts))
            if indirect in (CAUTIOUS, BUILDABLE):
                # A test waits for another part only where every piece of this one leads to it
                reached = set.intersection(*(ids | later for ids, later in parts))
                both = self._settled(both, reached, indirect)
                waiting |= reached
            out |= both
        return self._settled(out, waiting, indirect)

    def everything(self) -> set[str]:
        """dbt's DEFAULT_INCLUDES (fqn:* source:* exposure:* ...): every node in the manifest."""
        return set(self.m.nodes)

    # --- YAML selectors ----------------------------------------------------------------------
    def select_yaml_selector(
        self,
        name: str,
        _depth: int = 0,
        changes: Changes | None = None,
        indirect: str | None = None,
    ) -> set[str]:
        """What a YAML selector selects. dbt combines its parts with no second look at the tests
        that wait, so a cautious one leaves out a test whose parents two of its parts select.

        Each is worked out once for a selection: one may name many others, and they many more."""
        named = changes.named if changes is not None else {}
        if name in named:
            if (found := named[name]) is None:
                raise UnsupportedSelector(f"YAML selector {shown(name)} names itself")
            return found
        if _depth > 20:
            raise UnsupportedSelector("selector recursion too deep")
        entry = self.m.selectors.get(name)
        if (written := self._written(changes)) is not None:
            entry = self._as_written(name, entry, written)
        if entry is None:
            raise UnsupportedSelector(f"YAML selector {shown(name)} not found in the manifest")
        if isinstance(entry, dict) and isinstance(entry.get(UNRENDERED), str):
            raise UnsupportedSelector(entry[UNRENDERED])
        definition = entry.get("definition") if isinstance(entry, dict) else None
        if definition is None:
            raise UnsupportedSelector(f"YAML selector {shown(name)} has no definition")
        named[name] = None
        found = self._definition(definition, _depth + 1, changes, indirect)
        named[name] = found
        if changes is not None and entry is not self.m.selectors.get(name):
            if not self._same(name, found, _depth, changes, indirect):
                changes.rewritten[name] = "otherwise" if name in self.m.selectors else "only"
        return found

    def _written(self, changes: Changes | None) -> dict[str, Any] | None:
        """The selectors of ``selectors.yml``, read beside a manifest that dbt made, when dbt works
        the selection out: it runs by the file, and leaves the manifest's copy as it was when the
        file was all that changed (LP-pwr6). Cosmos and dagster-dbt read the manifest's."""
        by = changes.by if changes is not None else DBT
        return self.m.selectors_yml if by == DBT else None

    def _as_written(self, name: str, entry: Any, written: dict[str, Any]) -> Any:
        """The entry that dbt runs ``name`` by: ``selectors.yml``'s, but for one in Jinja, which
        the manifest has as dbt rendered it."""
        own = written.get(name)
        if own is None:
            if entry is not None:
                raise UnsupportedSelector(
                    f"YAML selector {name!r} is in the manifest and not in selectors.yml, which "
                    "dbt runs by: run dbt parse --no-partial-parse"
                )
            raise UnsupportedSelector(f"YAML selector {shown(name)} not found in selectors.yml")
        if own.get(UNRENDERED) is None:
            return own
        if entry is None:
            raise UnsupportedSelector(
                f"YAML selector {name!r} is defined in Jinja in selectors.yml, which dbt renders "
                "when the command runs, and the manifest does not have it: run dbt parse"
            )
        return entry

    def _same(
        self, name: str, found: set[str], depth: int, changes: Changes, indirect: str | None
    ) -> bool:
        """Whether the manifest's copy of ``name`` selects what ``selectors.yml``'s does. dbt
        writes a string definition as a mapping, and before 1.12 puts a named selector's
        definition in place of its name, so what they select is compared, not what they say."""
        entry = self.m.selectors.get(name)
        definition = entry.get("definition") if isinstance(entry, dict) else None
        if definition is None or isinstance(entry.get(UNRENDERED), str):
            return False
        if self._compared_for is not self.m.selectors_yml:  # the file was read again
            self._compared, self._compared_for = {}, self.m.selectors_yml
        key = (name, changes.ids, changes.by, changes.runs, changes.strict, changes.told, indirect)
        if key not in self._compared:
            scratch = Changes(
                changes.ids,
                by=changes.by,
                runs=changes.runs,
                strict=changes.strict,
                named=dict(changes.named),
                told=changes.told,
            )
            try:
                theirs = self._definition(definition, depth + 1, scratch, indirect)
            except UnsupportedSelector:
                theirs = None
            self._compared[key] = theirs == found
        return self._compared[key]

    def _definition(
        self, d: Any, depth: int, changes: Changes | None = None, indirect: str | None = None
    ) -> set[str]:
        if isinstance(d, str):
            return self.criteria(parse_spec(d), changes, indirect, depth)[0]
        if not isinstance(d, dict):
            raise UnsupportedSelector(f"unsupported selector definition {shown(d)}")
        if "union" in d or "intersection" in d:
            key = "union" if "union" in d else "intersection"
            by = changes.by if changes is not None else DBT
            items = d[key]
            if not isinstance(items, list):
                raise UnsupportedSelector(f"{key} must be a list")
            include: list[set[str]] = []
            exclude: set[str] | None = None
            for item in items:
                whole = not (isinstance(item, dict) and "exclude" in item)
                if whole or self._keeps_its_exclude(item, by):
                    include.append(self._definition(item, depth, changes, indirect))
                else:
                    exclude = self._exclusions(item["exclude"], depth, changes, indirect)
            if key == "union":
                result = set().union(*include) if include else set()
            else:
                result = set.intersection(*include) if include else set()
            return result - exclude if exclude is not None else result
        if len(d) == 1 and "method" not in d:
            ((k, v),) = d.items()
            d = {"method": k, "value": v}
        if "method" not in d or "value" not in d:
            raise UnsupportedSelector(f"selector definition needs method and value: {shown(d)}")
        method = str(d["method"])
        value = str(d["value"])
        if len(value) > MAX_SELECTOR:
            raise UnsupportedSelector(f"a selector longer than {MAX_SELECTOR} characters")
        if method == "selector" and not self._selector_method:
            # The other's definition, whatever is written beside its name
            return self.select_yaml_selector(value, depth, changes, indirect)
        unknown_keys = set(d) - {
            "method",
            "value",
            "parents",
            "children",
            "parents_depth",
            "children_depth",
            "childrens_parents",
            "indirect_selection",
            "exclude",
            "description",
        }
        if unknown_keys:
            raise UnsupportedSelector(f"unsupported selector keys {shown(sorted(unknown_keys))}")
        own = None
        if "indirect_selection" in d:  # it overrides the command's, for this part alone
            own = d["indirect_selection"]
            if own not in INDIRECT:
                raise UnsupportedSelector(_no_such_kind(own))
        parts = method.split(".")
        if parts[0] not in KNOWN_DBT_METHODS:
            raise UnsupportedSelector(f"{shown(parts[0])} is not a dbt selector method")
        if parts[0] not in SUPPORTED_METHODS:
            raise UnsupportedSelector(
                f"selector method {parts[0]!r} is not supported by the static engine"
            )
        c = Criteria(
            raw=f"{method}:{value}",
            method=parts[0],
            args=parts[1:],
            value=value,
            childrens_parents=bool(d.get("childrens_parents")),
            parents=bool(d.get("parents")),
            parents_depth=_depth(str(d["parents_depth"]))
            if d.get("parents_depth") is not None
            else None,
            children=bool(d.get("children")),
            children_depth=_depth(str(d["children_depth"]))
            if d.get("children_depth") is not None
            else None,
        )
        base, _ = self.criteria(c, changes, indirect, depth, own)
        if "exclude" in d:
            base = base - self._exclusions(d["exclude"], depth, changes, indirect)
        return base

    def as_cosmos_reads(self, name: str) -> cosmos_selectors.CosmosSelector:
        """The YAML selector ``name`` as Cosmos renders it from a manifest: what it selects and
        excludes, by its own parser (LP-ao9g). Unsupported where Cosmos fails on it."""
        if self._cosmos is None:
            self._cosmos = cosmos_selectors.parse(self.m.selectors)
        if isinstance(self._cosmos, str):
            raise UnsupportedSelector(f"{self._cosmos}, and the DAG does not load")
        found = self._cosmos.get(name)
        if found is None:
            raise UnsupportedSelector(f"YAML selector {shown(name)} not found in the manifest")
        if found.errors:
            raise UnsupportedSelector(
                f"Cosmos cannot parse the YAML selector {name!r}, and the DAG does not load: "
                + "; ".join(found.errors)
            )
        return found

    def _keeps_its_exclude(self, item: dict[str, Any], by: str) -> bool:
        """Whether a part of a union or an intersection with an ``exclude`` selects what it says,
        less those. Fusion reads it so (2.0.9), while of a part written so, dbt Core takes the
        ``exclude`` alone, as the whole list's. But before 1.12, the manifest has the definition
        of a named selector in the place of its name, and to dbt that one is still whole. A
        reader of the manifest cannot tell."""
        if self._selector_method:
            return self._fusion and len(item) > 1
        return by == DBT and any(s.get("definition") == item for s in self.m.selectors.values())

    def _exclusions(
        self, items: Any, depth: int, changes: Changes | None = None, indirect: str | None = None
    ) -> set[str]:
        if not isinstance(items, list):
            raise UnsupportedSelector("exclude must be a list")
        out: set[str] = set()
        for item in items:
            out |= self._definition(item, depth, changes, indirect)
        return out


def _rewritten(name: str, how: str) -> str:
    """What a link says of a YAML selector that dbt runs by ``selectors.yml``, where the manifest
    has it otherwise or not at all (LP-pwr6)."""
    there = "selects otherwise" if how == "otherwise" else "does not have it"
    return (
        f"YAML selector {shown(name)}: dbt runs it by selectors.yml, and so does this, where the "
        f"manifest {there}, as dbt leaves it when nothing else changed: run dbt parse "
        "--no-partial-parse"
    )


def _no_such_kind(written: Any) -> str:
    return f"invalid indirect selection {str(written)[:80]!r}: dbt takes {', '.join(INDIRECT)}"


def _needs_changes(asked: list[str]) -> str:
    return (
        f"{', '.join(dict.fromkeys(asked))} selects what differs from the manifest --state names: "
        "the nodes a change touches, so they are known for a given change only"
    )


def _version_order(a: Any, b: Any) -> int:
    """dbt's ``UnparsedVersion`` order: as numbers where both are numbers, else as text."""
    try:
        x: Any = float(a)
        y: Any = float(b)
    except (TypeError, ValueError):
        x, y = str(a), str(b)
    return (x > y) - (x < y)


def _version_is(node: Node, which: str) -> bool:
    """dbt-core 1.12's ``VersionSelectorMethod``, for one model."""
    if which == "latest":
        return node.version is not None and node.version == node.latest_version
    if which == "none":
        return node.version is None
    if not (node.version and node.latest_version):
        return False
    order = _version_order(node.version, node.latest_version)
    return order > 0 if which == "prerelease" else order < 0


def select(
    manifest: Manifest,
    select: list[str] | None = None,
    exclude: list[str] | None = None,
    selector: str | None = None,
    resource_types: Iterable[str] | None = ("model",),
    include_external: bool = False,
    changed: Iterable[str] | None = None,
    tests: bool = False,
    indirect: str = EAGER,
    runs: Iterable[str] | None = None,
    by: str = DBT,
    told: bool = False,
) -> Selection:
    """Evaluate a dbt selection. Returns ``Selection(ids=None, reason=...)`` when unsupported.

    ``changed`` is the IDs of the nodes a change touches, which ``state:modified`` selects. Without
    it, a selection that needs them is unknown, with ``state`` set. ``tests`` is for a command that
    runs tests: ``Selection.tests`` and ``alone`` are then the tests it runs, whatever the
    ``resource_types``, with ``indirect`` as its ``--indirect-selection``.

    ``told`` says that the command or its environment gives ``indirect``, as dbt Fusion then
    takes it over a YAML selector's own ``indirect_selection``, and dbt Core does not (LP-7747).

    ``runs`` is the resource types the command runs, tests too, or None for one that lists them
    all. It does not cut the selection, but for the parents and children of a ``selector:``.

    ``by`` is who works it out. With nothing selected or excluded, dbt runs the project's default
    selector, if it marks one; ``DAGSTER``, and ``COSMOS`` when it is given a manifest, pick from
    the manifest themselves and take every node."""
    eng = manifest.selector_engine(SelectorEngine)
    notes: list[str] = []
    changes = Changes(
        frozenset(changed) if changed is not None else None,
        by=by,
        runs=frozenset(runs) if runs is not None else None,
        told=told,
    )
    if tests and indirect not in INDIRECT:
        return Selection(ids=None, reason=_no_such_kind(indirect))
    kind = indirect if tests else None
    default = None
    if by == DBT and not (select or exclude or selector):
        if manifest.default_unknown:
            return Selection(ids=None, reason=manifest.default_unknown)
        if default := manifest.default_selector:
            notes.append(f"nothing selected: dbt runs the default selector, {shown(default)}")
    if selector and (select or exclude):
        notes.append("--selector given: --select/--exclude are ignored, as dbt does")
    if selector and by == COSMOS:
        # Cosmos, from a manifest, makes a selection of its own of it
        try:
            read = eng.as_cosmos_reads(selector)
        except UnsupportedSelector as exc:
            return Selection(ids=None, reason=str(exc))
        select, exclude, selector = read.select or None, read.exclude or None, None

    def evaluate(changes: Changes) -> set[str]:
        # dbt: a YAML selector replaces --select/--exclude entirely
        if name := default or selector:
            return eng.select_yaml_selector(name, changes=changes, indirect=kind)
        included = eng.union(list(select), changes, kind) if select else eng.everything()
        return included - eng.union(list(exclude), changes, kind) if exclude else included

    try:
        included = evaluate(changes)
    except UnsupportedSelector as exc:
        return Selection(ids=None, reason=str(exc))
    if changes.asked:
        return Selection(ids=None, reason=_needs_changes(changes.asked), notes=notes, state=True)
    types = set(resource_types) if resource_types else None
    out = set()
    for uid in included:
        node = manifest.nodes.get(uid)
        if node is None:
            continue
        if types is not None and node.resource_type not in types:
            continue
        if node.external and not include_external:
            continue
        out.add(uid)
    for name, how in changes.rewritten.items():
        notes.append(_rewritten(name, how))
    for raw, missing in changes.cut.items():
        notes.append(
            f"{shown(raw)}: dbt 1.12 follows its parents and children from only what the command "
            f"runs of that selector, which leaves out {missing} of them"
        )
    if manifest.approximate:
        notes.append("model set computed over an approximate stand-in manifest")
    found = Selection(ids=out, notes=notes, default=default)
    if tests:
        ran = included
        if changes.narrowed:
            ran = evaluate(replace(changes, strict=True, named={}, cut={}))
        found.tests = ran & eng.tests
        # Where every node is selected, every test's nodes are too
        if select or exclude or selector or default:
            found.alone = found.tests - eng.tests_of(included)
    return found
