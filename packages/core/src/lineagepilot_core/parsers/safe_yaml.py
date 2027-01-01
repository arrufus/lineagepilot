"""YAML from the workspace, which is untrusted (design section 10).

``yaml.safe_load`` builds nothing but plain data, but two things still get through it (audit
LP-SEC-05):

- An alias is a reference, so a few hundred bytes of nested aliases (a "billion laughs") load as a
  small structure that is enormous to walk or print: 411 bytes became a 312 MB string when one
  value was put in a message. Here a document whose aliases would expand past a budget is refused.
- The composer recurses once per level of nesting, so a deeply nested document raises
  ``RecursionError``, which callers did not expect. Here it is a ``YAMLError``, which they do.
- PyYAML builds a date, a number or a boolean from a scalar without checking it can be one, so
  ``2020-99-99``, ``!!bool maybe`` or an empty ``!!int`` raised ``ValueError``, ``KeyError`` or
  ``IndexError``. Here it is a ``YAMLError`` too (12.3).

``shown`` is for putting a value from such a file in a message: never more than a short line.

PyYAML reads YAML 1.1, where a plain ``on``, ``off``, ``yes`` or ``no`` is a boolean, so a GitHub
Actions workflow's ``on:`` key loads as ``True``. With ``core=True`` a document is read with YAML
1.2's core schema instead (YAML 1.2.2, section 10.3.2), as GitHub reads a workflow and as the
Databricks CLI 1.28.0 reads a bundle, through ``go.yaml.in/yaml/v3`` 3.0.6: the booleans are
``true`` and ``false`` alone, ``0777`` is 777, and a date or ``1:30`` is a string.
"""

from __future__ import annotations

import math
import re
import reprlib
from typing import Any

import yaml

# Nodes, counting every use of an alias in full. A 2 MB file with no aliases has fewer.
MAX_EXPANDED_NODES = 1_000_000
# Characters of the scalars, counting every use of an alias in full, for the whole stream. A file
# with no aliases has no more than its own size, which every reader caps far below this: a long
# string aliased in many places was copied into a reader's record at each (12.3)
MAX_EXPANDED_TEXT = 32 * 2**20
MAX_SHOWN = 120

_INT = "tag:yaml.org,2002:int"
_FLOAT = "tag:yaml.org,2002:float"


class CoreLoader(yaml.SafeLoader):
    """``SafeLoader`` with YAML 1.2's core schema for plain scalars. ``<<`` still merges a
    mapping, as the Databricks CLI's loader does."""

    yaml_implicit_resolvers: dict[Any, list[tuple[str, re.Pattern[str]]]] = {}


for _tag, _pattern, _first in (
    ("tag:yaml.org,2002:null", r"~|null|Null|NULL|", ["~", "n", "N", ""]),
    ("tag:yaml.org,2002:bool", r"true|True|TRUE|false|False|FALSE", list("tTfF")),
    (_INT, r"[-+]?[0-9]+|0o[0-7]+|0x[0-9a-fA-F]+", list("-+0123456789")),
    (
        _FLOAT,
        r"[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)(?:[eE][-+]?[0-9]+)?"
        r"|[-+]?(?:\.inf|\.Inf|\.INF)|\.nan|\.NaN|\.NAN",
        list("-+.0123456789"),
    ),
    ("tag:yaml.org,2002:merge", r"<<", ["<"]),
):
    CoreLoader.add_implicit_resolver(_tag, re.compile(f"^(?:{_pattern})$"), _first)


def _core_int(loader: yaml.SafeLoader, node: yaml.Node) -> int:
    text = str(loader.construct_scalar(node))
    try:
        if text.startswith("0o"):
            return int(text[2:], 8)
        if text.startswith("0x"):
            return int(text[2:], 16)
        return int(text)
    except ValueError:
        raise yaml.constructor.ConstructorError(
            None, None, f"{shown(text)} is not an integer", node.start_mark
        ) from None


def _core_float(loader: yaml.SafeLoader, node: yaml.Node) -> float:
    text = str(loader.construct_scalar(node))
    number = text.lower().lstrip("+-")
    if number == ".inf":
        return -math.inf if text.startswith("-") else math.inf
    if number == ".nan":
        return math.nan
    try:
        return float(text)
    except ValueError:
        raise yaml.constructor.ConstructorError(
            None, None, f"{shown(text)} is not a number", node.start_mark
        ) from None


CoreLoader.add_constructor(_INT, _core_int)
CoreLoader.add_constructor(_FLOAT, _core_float)


class YAMLTooLarge(yaml.YAMLError):
    """The document's aliases expand past the budget, or refer to themselves."""


class YAMLTooDeep(yaml.YAMLError):
    """The document is nested deeper than the parser can follow."""


class YAMLBadValue(yaml.YAMLError):
    """A scalar its tag, or how it looks, makes a type it cannot be, such as the date
    ``2020-99-99`` or ``!!bool maybe``."""


# What PyYAML's constructors raise on such a scalar: they build a date, a number or a boolean from
# what the resolver's pattern matched, or from any text an explicit tag is given, and do not check
# it first. Callers catch ``yaml.YAMLError`` alone (12.3)
_BAD_VALUE = (ValueError, TypeError, LookupError, AttributeError, OverflowError)


def construct(loader: yaml.SafeLoader, build: Any, node: yaml.Node) -> Any:
    """``build(node)``, a loader's ``construct_document`` or ``construct_object``, with a scalar
    it cannot build as ``YAMLBadValue`` and nesting too deep as ``YAMLTooDeep``."""
    try:
        return build(node)
    except RecursionError:
        raise YAMLTooDeep("the YAML is nested too deeply") from None
    except _BAD_VALUE as error:
        raise YAMLBadValue(
            f"the YAML has a value that its tag or its form cannot be ({type(error).__name__}),"
            f" in what starts at line {node.start_mark.line + 1}"
        ) from None


def _loader(text: str | bytes, core: bool) -> yaml.SafeLoader:
    return CoreLoader(text) if core else yaml.SafeLoader(text)


def compose(
    text: str | bytes, max_nodes: int = MAX_EXPANDED_NODES, core: bool = False
) -> yaml.Node | None:
    """The node tree of a one-document YAML text, like ``yaml.compose`` with ``SafeLoader``, or
    with YAML 1.2's core schema if ``core``."""
    loader = _loader(text, core)
    try:
        node = loader.get_single_node()
    except RecursionError:
        raise YAMLTooDeep("the YAML is nested too deeply") from None
    finally:
        loader.dispose()
    if node is not None:
        _check_expansion(node, max_nodes)
    return node


def load(text: str | bytes, max_nodes: int = MAX_EXPANDED_NODES, core: bool = False) -> Any:
    """Like ``yaml.safe_load``, within the budget; with YAML 1.2's core schema if ``core``."""
    node = compose(text, max_nodes, core)
    if node is None:
        return None
    loader = _loader("", core)
    try:
        return construct(loader, loader.construct_document, node)
    finally:
        loader.dispose()


# Documents in one stream, such as a dg project's defs.yaml with several components in it
MAX_DOCUMENTS = 1_000


def load_documents(
    text: str | bytes, max_nodes: int = MAX_EXPANDED_NODES, core: bool = False
) -> list[tuple[Any, int]]:
    """Like ``yaml.safe_load_all``, within the budget: each document with the line it starts on,
    counting from 1. The budget is for the whole stream, so many small documents cannot add up to
    what one large one may not. With YAML 1.2's core schema if ``core``."""
    loader = _loader(text, core)
    documents: list[tuple[Any, int]] = []
    spent = written = 0
    try:
        while loader.check_node():
            if len(documents) >= MAX_DOCUMENTS:
                raise YAMLTooLarge(f"the YAML has more than {MAX_DOCUMENTS} documents")
            node = loader.get_node()
            if node is None:
                continue
            nodes, text = _check_expansion(node, max_nodes - spent, MAX_EXPANDED_TEXT - written)
            spent += nodes
            written += text
            built = construct(loader, loader.construct_document, node)
            documents.append((built, node.start_mark.line + 1))
    except RecursionError:
        raise YAMLTooDeep("the YAML is nested too deeply") from None
    finally:
        loader.dispose()
    return documents


def _children(node: yaml.Node) -> list[yaml.Node]:
    if isinstance(node, yaml.MappingNode):
        return [n for pair in node.value for n in pair]
    if isinstance(node, yaml.SequenceNode):
        return list(node.value)
    return []


def _check_expansion(
    root: yaml.Node, max_nodes: int, max_text: int | None = None
) -> tuple[int, int]:
    """Count the nodes a full walk of the document would visit, and the characters of its
    scalars, without making that walk: an alias is the same node object each time it is used, so
    each node's size is computed once. Returns the two counts. ``max_text`` is
    ``MAX_EXPANDED_TEXT`` when not given, read when called."""
    if max_text is None:
        max_text = MAX_EXPANDED_TEXT
    size: dict[int, int] = {}
    text: dict[int, int] = {}
    open_: set[int] = set()  # being counted: met again below itself, it is a cycle
    stack: list[tuple[yaml.Node, bool]] = [(root, False)]
    while stack:
        node, finished = stack.pop()
        key = id(node)
        if finished:
            open_.discard(key)
            children = _children(node)
            total = 1 + sum(size[id(c)] for c in children)
            if total > max_nodes:
                raise YAMLTooLarge(f"the YAML's aliases expand past {max_nodes} values")
            own = len(node.value) if isinstance(node, yaml.ScalarNode) else 0
            characters = own + sum(text[id(c)] for c in children)
            if characters > max_text:
                raise YAMLTooLarge(f"the YAML's aliases expand past {max_text:,} characters")
            size[key], text[key] = total, characters
            continue
        if key in size:
            continue
        if key in open_:
            raise YAMLTooLarge("the YAML has an alias inside itself")
        open_.add(key)
        stack.append((node, True))
        stack.extend((c, False) for c in _children(node) if id(c) not in size)
    return size[id(root)], text[id(root)]


_REPR = reprlib.Repr()
_REPR.maxlevel = 2
_REPR.maxstring = _REPR.maxother = 80
_REPR.maxlist = _REPR.maxtuple = _REPR.maxdict = _REPR.maxset = 5


def shown(value: Any) -> str:
    """``repr(value)`` cut short, for a message about a value from an untrusted file."""
    text = _REPR.repr(value)
    return text if len(text) <= MAX_SHOWN else text[: MAX_SHOWN - 1] + "…"
