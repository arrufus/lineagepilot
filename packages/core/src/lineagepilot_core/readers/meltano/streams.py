"""Which streams a Meltano extractor sends, and what stream maps make of them (task 11.5).

**Selection** is Meltano 4.4.1's (``meltano/core/plugin/singer/catalog.py`` and ``tap.py``):

- a ``select`` pattern is ``<stream>.<property>``, split at the first ``.`` that no ``\\`` escapes;
  a ``!`` before it excludes; ``*``, ``?`` and ``[…]`` are wildcards, matched case-sensitively;
- the rules are applied in order: ``!*.*`` first, then the patterns that include, then those that
  exclude, then the ``metadata`` extra's keys, then the ``select_filter`` extra, which keeps only
  the streams its patterns include, less those it excludes. The last rule that matches a stream
  says whether it is selected;
- with the ``catalog`` extra, Meltano applies none of them but ``select_filter``, and the catalog's
  own metadata decides, as singer-sdk reads it: no metadata selects, ``inclusion: unsupported``
  does not, ``automatic`` does, and then ``selected``, then ``selected-by-default``.

A stream is known by name when a pattern, a ``metadata`` key or a ``select_filter`` pattern names it
without a wildcard. A wildcard that includes may select streams known only from the tap's catalog,
and the selection is then ``open``: D-ab, unless the catalog is read, or the tap is one whose config
names every stream it sends (``CONFIG_STREAMS``), when the rules pick among those (LP-8c3m).

**Stream maps** are singer-sdk 0.54.9's (``singer_sdk/mapper.py``), applied by name: a key is a
stream's name, or a pattern of them; ``__alias__`` renames the stream, ``__source__`` adds one made
from another, ``null`` or ``__NULL__`` drops it, and ``__else__: null`` drops every stream that no
key names. An alias is an expression, which singer-sdk evaluates, and takes as written when it
names nothing it knows: so a name such as ``orders_v2`` or ``public-orders`` is itself, and any
other expression is an unknown.
"""

from __future__ import annotations

import fnmatch
import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any

_UNESCAPED_DOT = re.compile(r"(?<!\\)\.")
_WILDCARDS = frozenset("*?[")
SELECTED = "selected"
# What every select starts with, before the extractor's own patterns
DESELECT_ALL = "!*.*"
DEFAULT_SELECT = ("*.*",)
# Taps whose config names every stream they send, by plugin and variant: the setting, and the key
# of each of its entries that is a stream's name. Widen's tap-rest-api-msdk at 1.4.2
# (``tap_rest_api_msdk/tap.py``, ``discover_streams``) makes one stream for each entry of
# ``streams``, named by its required ``name``, and no other.
CONFIG_STREAMS: dict[tuple[str, str], tuple[str, str]] = {
    ("tap-rest-api-msdk", "widen"): ("streams", "name"),
}
NULL_STRING = "__NULL__"
ELSE = "__else__"
ALIAS = "__alias__"
SOURCE = "__source__"
# A name that singer-sdk's alias expression knows, so that it is not taken as written: simpleeval's
# names and functions, and those the SDK adds
_KNOWN_NAMES = frozenset(
    {"True", "False", "None", "rand", "randint", "int", "float", "str", "bool", "len"}
    | {"md5", "sha256", "datetime", "bool", "json", "fake", "Faker", "self", "record"}
    | {"config", "_", "__stream_name__"}
)
_NAME_PART = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_QUOTED = re.compile(r"""^(?:'([^'\\]*)'|"([^"\\]*)")$""")


def has_wildcard(text: str) -> bool:
    return any(c in _WILDCARDS for c in text)


@dataclass(frozen=True)
class Pattern:
    """A ``select`` pattern, as Meltano's ``SelectPattern.parse`` reads it."""

    stream: str
    prop: str | None
    negated: bool


def parse(pattern: str) -> Pattern:
    negated = pattern.startswith("!")
    if negated:
        pattern = pattern[1:]
    if _UNESCAPED_DOT.search(pattern):
        stream, prop = _UNESCAPED_DOT.split(pattern, maxsplit=1)
    else:
        stream, prop = pattern, None
    return Pattern(stream.replace("\\.", "."), prop, negated)


@dataclass(frozen=True)
class Rule:
    """A metadata rule at the stream's level, the only one that selects a stream: ``streams`` are
    patterns, and a ``negated`` rule matches a stream that none of them matches."""

    streams: tuple[str, ...]
    value: Any
    negated: bool = False

    def matches(self, stream: str) -> bool:
        found = any(fnmatch.fnmatchcase(stream, p) for p in self.streams)
        return not found if self.negated else found


def select_rules(patterns: Iterable[str]) -> list[Rule]:
    """``select_metadata_rules``, at the stream's level: a pattern of a stream alone, or of its
    properties that includes, or of ``*`` properties, sets the stream's ``selected``; those that
    include come before those that exclude."""
    including: list[Rule] = []
    excluding: list[Rule] = []
    for raw in patterns:
        pattern = parse(raw)
        selected = not pattern.negated
        rules = including if selected else excluding
        if not pattern.prop or selected or pattern.prop == "*":
            rules.append(Rule((pattern.stream,), selected))
    return including + excluding


def metadata_rules(metadata: Mapping[str, Any]) -> list[Rule]:
    """``config_metadata_rules``, at the stream's level: a key ``<stream>.selected`` of the
    ``metadata`` extra, flattened at ``.``."""
    rules = []
    for key, value in _flatten(metadata):
        stream, *props, name = key.split(".")
        if not props and name == SELECTED:
            rules.append(Rule((stream,), value))
    return rules


def _flatten(value: Mapping[str, Any], prefix: str = "") -> list[tuple[str, Any]]:
    """The leaves of nested mappings, by their dotted keys, in order: with a stack, since the
    nesting is the project's (LP-257.3.1)."""
    found: list[tuple[str, Any]] = []
    stack: list[tuple[str, Iterator[tuple[Any, Any]]]] = [(prefix, iter(value.items()))]
    while stack:
        above, items = stack[-1]
        entry = next(items, None)
        if entry is None:
            stack.pop()
            continue
        name = f"{above}{entry[0]}"
        if isinstance(entry[1], Mapping) and entry[1]:
            stack.append((f"{name}.", iter(entry[1].items())))
        else:
            found.append((name, entry[1]))
    return found


def filter_rules(patterns: Iterable[str]) -> list[Rule]:
    """``select_filter_metadata_rules``: a stream that no pattern includes is not selected, nor
    one that a pattern excludes."""
    including: list[str] = []
    excluding: list[str] = []
    for raw in patterns:
        pattern = parse(raw)
        (excluding if pattern.negated else including).append(pattern.stream)
    rules = []
    if including:
        rules.append(Rule(tuple(including), False, negated=True))
    if excluding:
        rules.append(Rule(tuple(excluding), False))
    return rules


# How many matches of a stream against a rule one selection may take: each stream is matched against
# every rule, so the extractor's lists could make it quadratic (LP-257.3.1)
MAX_RULE_WORK = 1_000_000


class TooManyRules(Exception):
    """The extractor's patterns and the streams they pick are too many to match one against the
    other."""


def _within(streams: int, rules: list[Rule]) -> None:
    if streams * max(len(rules), 1) > MAX_RULE_WORK:
        raise TooManyRules(f"{streams} streams against {len(rules)} rules")


def is_selected(stream: str, rules: Iterable[Rule]) -> bool:
    """Whether the last rule that matches the stream selects it."""
    value: Any = None
    for rule in rules:
        if rule.matches(stream):
            value = rule.value
    return value is True


@dataclass
class Selection:
    """The streams an extractor selects, in the order they are named: ``open`` when a wildcard may
    select more of them, known only from the tap's catalog, and ``excluded`` the names it never
    sends."""

    streams: list[str] = field(default_factory=list)
    open: bool = False
    excluded: list[str] = field(default_factory=list)


def _rules(select: list[str], metadata: Mapping[str, Any], select_filter: list[str]) -> list[Rule]:
    return [
        *select_rules([DESELECT_ALL]),
        *select_rules(select),
        *metadata_rules(metadata),
        *filter_rules(select_filter),
    ]


def among(
    names: Iterable[str],
    select: Iterable[str],
    metadata: Mapping[str, Any],
    select_filter: Iterable[str],
) -> list[str]:
    """Of the streams a tap is known to send, the ones the extractor's extras select."""
    rules = _rules(list(select), metadata, list(select_filter))
    unique = list(dict.fromkeys(names))
    _within(len(unique), rules)
    return [name for name in unique if is_selected(name, rules)]


def selection(
    select: Iterable[str], metadata: Mapping[str, Any], select_filter: Iterable[str]
) -> Selection:
    """What the extractor's extras select, without a catalog."""
    select = list(select)
    select_filter = list(select_filter)
    rules = _rules(select, metadata, select_filter)
    named: list[str] = []
    wildcards: list[str] = []
    # The names a rule may deselect: whether it does is what all the rules say
    mentioned: list[str] = []
    for raw in select:
        pattern = parse(raw)
        if pattern.negated:
            mentioned.append(pattern.stream)
            continue
        (wildcards if has_wildcard(pattern.stream) else named).append(pattern.stream)
    for key, value in _flatten(metadata):
        stream, *props, name = key.split(".")
        if not props and name == SELECTED:
            if value is True:
                (wildcards if has_wildcard(stream) else named).append(stream)
            else:
                mentioned.append(stream)
    kept = [parse(raw) for raw in select_filter]
    including = [p.stream for p in kept if not p.negated]
    named += [s for s in including if not has_wildcard(s)]
    mentioned += [p.stream for p in kept if p.negated]
    # A filter that includes only names closes the selection to them
    closed = bool(including) and not any(has_wildcard(s) for s in including)
    _within(len(named) + len(mentioned), rules)
    streams = [s for s in dict.fromkeys(named) if is_selected(s, rules)]
    excluded = [
        s
        for s in dict.fromkeys(mentioned)
        if not has_wildcard(s) and s not in streams and not is_selected(s, rules)
    ]
    return Selection(streams=streams, open=bool(wildcards) and not closed, excluded=excluded)


def catalog_streams(catalog: Any, select_filter: Iterable[str]) -> list[str] | None:
    """The streams a catalog selects, with the ``select_filter`` extra after it; None when it is
    not a Singer catalog."""
    if not isinstance(catalog, Mapping) or not isinstance(catalog.get("streams"), list):
        return None
    rules = filter_rules(select_filter)
    _within(len(catalog["streams"]), rules)
    found = []
    for entry in catalog["streams"]:
        if not isinstance(entry, Mapping):
            continue
        name = entry.get("tap_stream_id")
        if not isinstance(name, str) or not name:
            name = entry.get("stream")
        if not isinstance(name, str) or not name:
            continue
        if _catalog_selects(entry.get("metadata")) and not any(r.matches(name) for r in rules):
            found.append(name)
    return list(dict.fromkeys(found))


def _catalog_selects(metadata: Any) -> bool:
    """singer-sdk's ``MetadataMapping._breadcrumb_is_selected`` for the stream itself."""
    if not isinstance(metadata, list) or not metadata:
        return True
    entry: Mapping[str, Any] = {}
    for item in metadata:
        if isinstance(item, Mapping) and item.get("breadcrumb") in ([], ()):
            found = item.get("metadata")
            entry = found if isinstance(found, Mapping) else {}
    inclusion = entry.get("inclusion")
    if inclusion == "unsupported":
        return False
    if inclusion == "automatic":
        return True
    if isinstance(entry.get(SELECTED), bool):
        return entry[SELECTED]
    if isinstance(entry.get("selected-by-default"), bool):
        return entry["selected-by-default"]
    return False


class MapError(ValueError):
    """Stream maps that cannot be read, for a reason that is the message."""


def is_literal_maps(maps: Any) -> bool:
    """Stream maps whose keys and treatments are all literal."""
    if not isinstance(maps, Mapping):
        return False
    return all(
        isinstance(key, str) and (isinstance(value, Mapping) or value in (None, NULL_STRING))
        for key, value in maps.items()
    )


def alias_of(expression: Any, stream: str) -> str:
    """An ``__alias__``, as singer-sdk evaluates it: a quoted string is its text, the name
    ``__stream_name__`` the stream's, and a name of parts joined by ``-`` or ``.``, none of which
    the evaluator knows, is taken as written. Anything else is a ``MapError``."""
    if not isinstance(expression, str) or not expression.strip():
        raise MapError(f"__alias__ is {str(expression)[:80]!r}")
    text = expression.strip()
    quoted = _QUOTED.match(text)
    if quoted:
        return quoted.group(1) if quoted.group(1) is not None else quoted.group(2)
    if text == "__stream_name__":
        return stream
    parts = re.split(r"[-.]", text)
    if all(_NAME_PART.fullmatch(p) and p not in _KNOWN_NAMES for p in parts):
        return text
    raise MapError(f"__alias__ is the expression {text[:80]!r}, which is evaluated when it runs")


def apply_maps(streams: Iterable[str], maps: Mapping[str, Any]) -> tuple[list[str], list[str]]:
    """The streams that stream maps send on, and why any could not be named: singer-sdk's
    ``PluginMapper.register_raw_stream_schema`` for each stream."""
    keep_others = True
    if ELSE in maps:
        if maps[ELSE] not in (None, NULL_STRING):
            return [], [f"the stream maps' {ELSE} is {str(maps[ELSE])[:80]!r}"]
        keep_others = False
    out: list[str] = []
    problems: list[str] = []
    for stream in streams:
        primary: str | None = stream if keep_others else None
        extra: list[str | None] = []
        lost = False
        for key, value in maps.items():
            if key == ELSE:
                continue
            source, alias, first = key, key, True
            if isinstance(value, Mapping):
                if SOURCE in value:
                    source, first = value[SOURCE], False
                    if not isinstance(source, str):
                        problems.append(f"the stream map {key}'s {SOURCE} is not a name")
                        continue
                elif ALIAS in value:
                    try:
                        alias = alias_of(value[ALIAS], stream)
                    except MapError as error:
                        if stream == key or fnmatch.fnmatchcase(stream, key):
                            problems.append(f"the stream map {key}'s {error}")
                            lost = True
                        continue
            if stream != source:
                if not fnmatch.fnmatchcase(stream, source):
                    continue
                if alias == source:
                    alias = stream
            name = alias if isinstance(value, Mapping) else None
            if first:
                primary = name
            else:
                extra.append(name)
        if not lost:
            out += [s for s in (primary, *extra) if s]
    return list(dict.fromkeys(out)), problems
