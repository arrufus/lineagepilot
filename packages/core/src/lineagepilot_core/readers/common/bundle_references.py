"""A Databricks bundle's ``${...}`` references, as the Databricks CLI 1.28.0 fills them in (LP-96p),
for the bundle reader (task 10.4) and what it reads: jobs (10.5) and pipelines (10.6).

**A reference** (``libs/dyn/dynvar/ref.go`` at ``v1.28.0``) is ``${``, a path and ``}``. The path is
names between dots: a name is letters, then letters and numbers with ``-`` or ``_`` between them,
after any number of ``_``. A name after a dot may have indexes, ``[0]``, and so may a path of one
name. A reference just after a ``$`` is not one: ``$${x}`` reaches Databricks as ``${x}``.

**What fills one in** before a bundle is deployed (``bundle/phases/initialize.go``):

- ``${var.<name>}`` is ``${variables.<name>.value}``, and ``${var.<name>.<field>}`` a field of a
  complex variable's value. The value is the one given where the bundle is deployed (``--var``,
  ``BUNDLE_VAR_<name>``, or ``.databricks/bundle/<target>/variable-overrides.json``), or else the
  target's default, or else the variable's own (``set_variables.go``). Here it is the default in
  the configuration the reader gives, with the target's merged in its place (D-o), and the reader
  is told which variables it took. One that is looked up (``lookup:``), or has no default, is not
  known until the bundle is deployed.
- ``${bundle.<...>}`` and ``${variables.<...>}`` are the configuration's. What the CLI sets
  itself, such as ``bundle.target`` and ``bundle.git``, is known only if the reader puts it in.
- ``${resources.<...>}`` is the configuration's where it has that field, as the bundle reader
  follows them (task 10.4). An ``id``, or anything else it does not have, Databricks sets when the
  bundle is deployed.
- ``${workspace.<...>}`` is not known: the CLI makes the workspace's paths, and asks the workspace
  who the user is. A path that starts where the bundle's own files are copied to still names one
  of them (``databricks/deployed.py``). Nor is ``${artifacts.<...>}`` known, which is built when
  the bundle is deployed.
- Anything else is left as written, as the CLI leaves it.

A value that is one reference alone becomes what it names, whatever its type. A reference inside
a longer string becomes its text, as Go's ``fmt.Sprint`` writes it, and a list or mapping there is
refused, as the CLI refuses it (``libs/dyn/dynvar/resolve.go``). What a reference names is filled
in too. A reference that is not filled in, in a cycle, past ``MAX_DEPTH``, or growing a value past
``MAX_TEXT``, is left as written and said why, so that the shell parser can name it as one
(``shell.BUNDLE_REFERENCE``).
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from lineagepilot_core.readers.common.categories import UnknownCategory

# References followed inside what a reference names: past any real bundle, and a bound on a
# hostile one's recursion
MAX_DEPTH = 64
# Characters one string may grow to as references are filled in, and references looked up for one
# configuration: a few references to references that each hold several would otherwise grow
# without end
MAX_TEXT = 100_000
MAX_LOOKUPS = 100_000
# Characters built for one configuration, and values in one filled-in value: references to lists
# that hold references would otherwise be a "billion laughs", as YAML's aliases are (safe_yaml)
MAX_WORK = 10_000_000
MAX_NODES = 1_000_000
# Lists and mappings one inside another as references are filled in, across the references: 64
# references to lists nested 20 deep each overflowed Python's stack (12.3)
MAX_NESTING = 100

# One name of a path: Python's \w is Unicode's letters and numbers, as Go's \p{L} and \p{N} are.
# Written so that the regular expression cannot backtrack: a name's middle may hold - and _, but
# it ends in a letter or number
_NAME = r"_*[^\W\d_](?:[\w-]*[^\W_])?"
_INDEX = r"\[[0-9]+\]"
_PATH = rf"{_NAME}(?:(?:\.{_NAME}(?:{_INDEX})*)+|(?:{_INDEX})*)"
REFERENCE = re.compile(rf"\$\{{({_PATH})\}}")
# The first names the CLI fills in, or will at deploy: what the shell parser takes for a bundle's
# reference, where any other ${...} is the shell's own variable
FILLED_IN = ("var", "bundle", "variables", "resources", "workspace", "artifacts")
CLI_REFERENCE = re.compile(rf"(?<!\$)\$\{{(?:{'|'.join(FILLED_IN)})(?:\.{_NAME}(?:{_INDEX})*)+\}}")
_PART = re.compile(r"\[([0-9]+)\]|\.?([^.\[]+)")

PathParts = tuple[str | int, ...]


@dataclass(frozen=True, slots=True)
class Reference:
    """A reference in a string: its path, as ``var.x``, and where it is."""

    path: str
    start: int
    end: int

    @property
    def text(self) -> str:
        return f"${{{self.path}}}"


@dataclass(frozen=True, slots=True)
class Unfilled:
    """A reference left as written, and why: ``not_literal`` for what is known only when the bundle
    is deployed, or is not there; ``limit`` for one past this module's bounds."""

    reference: str
    reason: str
    category: UnknownCategory = UnknownCategory.NOT_LITERAL


@dataclass
class Filled:
    """A value with what could be filled in filled in, as Databricks would get it. ``unfilled``
    are the references left as written, once each, and ``variables`` the variables whose defaults
    were taken, in order."""

    value: Any
    unfilled: list[Unfilled] = field(default_factory=list)
    variables: list[str] = field(default_factory=list)


def find_references(text: str) -> list[Reference]:
    """The references in a string, leaving out each just after a ``$``."""
    return [
        Reference(m.group(1), m.start(), m.end())
        for m in REFERENCE.finditer(text)
        if not (m.start() > 0 and text[m.start() - 1] == "$")
    ]


def path_parts(path: str) -> PathParts:
    """``a.b[0].c`` as ``("a", "b", 0, "c")``."""
    return tuple(int(index) if index else name for index, name in _PART.findall(path))


def unescape(text: str) -> str:
    """``$${x}`` as Databricks gets it: ``${x}``."""
    return text.replace("$${", "${")


class _Missing:
    pass


_MISSING = _Missing()


class BundleReferences:
    """Fills in the references in a bundle's values, from ``config``: the bundle's configuration
    for one target, as the reader merged it (its ``bundle``, ``variables`` and ``resources``).

    Each reference is looked up once. What one fill gives is bounded: no string longer than
    ``MAX_TEXT``, no more than ``MAX_NODES`` values in all, and ``MAX_WORK`` characters built for
    every fill together. Past a bound a value is kept as written, its references unfilled."""

    def __init__(self, config: Mapping[str, Any]) -> None:
        self._config = config
        self._found: dict[str, tuple[Any, int, list[Unfilled], list[str]]] = {}
        self._lookups = 0
        self._built = 0
        self._nesting = 0

    def fill(self, value: Any) -> Filled:
        """``value``, a string, list or mapping, with its references filled in."""
        out = Filled(None)
        filled, _ = self._value(value, (), out)
        out.value = _unescaped(filled)
        out.unfilled = list(dict.fromkeys(out.unfilled))
        out.variables = list(dict.fromkeys(out.variables))
        return out

    def _value(self, value: Any, seen: tuple[str, ...], out: Filled) -> tuple[Any, int]:
        """The value filled in, and how many values it holds, itself included."""
        if isinstance(value, str):
            return self._string(value, seen, out)
        if isinstance(value, Mapping):
            items = list(value.items())
        elif isinstance(value, list):
            items = list(enumerate(value))
        else:
            return value, 1
        if self._nesting >= MAX_NESTING:
            _past_limit(value, f"filled in, the value would nest over {MAX_NESTING} deep", out)
            return value, 1
        self._nesting += 1
        try:
            return self._items(value, items, seen, out)
        finally:
            self._nesting -= 1

    def _items(
        self, value: Any, items: list[tuple[Any, Any]], seen: tuple[str, ...], out: Filled
    ) -> tuple[Any, int]:
        size, filled = 1, []
        for key, item in items:
            new, n = self._value(item, seen, out)
            if size + n > MAX_NODES:  # kept as written: its own size is the file's
                new, n = item, _size(item)
                _past_limit(
                    item, f"filled in, the value would hold more than {MAX_NODES} values", out
                )
            filled.append((key, new))
            size += n
        if isinstance(value, Mapping):
            return dict(filled), size
        return [new for _, new in filled], size

    def _string(self, text: str, seen: tuple[str, ...], out: Filled) -> tuple[Any, int]:
        references = find_references(text)
        if not references:
            return text, 1
        filled = [self._reference(r, seen, out) for r in references]
        if len(references) == 1 and references[0].text == text:
            value, size = filled[0]
            if value is _MISSING:
                return text, 1
            if size > MAX_NODES:
                why = f"filled in, the value would hold more than {MAX_NODES} values"
                out.unfilled.append(Unfilled(text, why, UnknownCategory.LIMIT))
                return text, 1
            return value, size
        pieces, at = [], 0
        for reference, (value, _) in zip(references, filled, strict=True):
            pieces.append(text[at : reference.start])
            words = None if value is _MISSING else _go_text(value)
            if words is None and value is not _MISSING:
                out.unfilled.append(
                    Unfilled(reference.text, "a list or mapping cannot be put inside a string")
                )
            pieces.append(reference.text if words is None else words)
            at = reference.end
        pieces.append(text[at:])
        length = sum(map(len, pieces))
        if length > MAX_TEXT or self._built + length > MAX_WORK:
            why = f"filled in, the value would be longer than {MAX_TEXT} characters"
            if length <= MAX_TEXT:
                why = "the bundle's references would take more work than the reader's limit"
            _past_limit(text, why, out)
            return text, 1
        self._built += length
        return "".join(pieces), 1

    def _reference(
        self, reference: Reference, seen: tuple[str, ...], out: Filled
    ) -> tuple[Any, int]:
        """What a reference names, filled in, and its size; or ``_MISSING``, with the reason in
        ``out``."""
        path = reference.path
        if path in seen:
            chain = " -> ".join((*seen[seen.index(path) :], path))
            out.unfilled.append(Unfilled(reference.text, f"refers to itself: {chain}"))
            return _MISSING, 1
        if path not in self._found:
            if len(seen) >= MAX_DEPTH or self._lookups >= MAX_LOOKUPS:
                why = "references nested or followed past the reader's limit"
                out.unfilled.append(Unfilled(reference.text, why, UnknownCategory.LIMIT))
                return _MISSING, 1
            self._lookups += 1
            inner = Filled(None)
            raw = self._lookup(reference, inner)
            value, size = (
                (_MISSING, 1) if raw is _MISSING else self._value(raw, (*seen, path), inner)
            )
            # Each once: a list of ten references to a list of ten references would otherwise
            # hold ten times its children's, at each level, 10^7 at eight levels (LP-g8p1)
            self._found[path] = (
                value,
                size,
                list(dict.fromkeys(inner.unfilled)),
                list(dict.fromkeys(inner.variables)),
            )
        value, size, unfilled, variables = self._found[path]
        out.unfilled.extend(unfilled)
        out.variables.extend(variables)
        return value, size

    def _lookup(self, reference: Reference, out: Filled) -> Any:
        """The raw value a reference names, before its own references are filled in."""
        parts = path_parts(reference.path)
        head = parts[0]
        if head == "var":
            return self._variable(reference, parts[1:], out)
        if head == "variables" and len(parts) > 2 and parts[2] == "value":
            return self._variable(reference, (parts[1], *parts[3:]), out)
        if head in ("bundle", "variables", "resources"):
            value = _descend(self._config, parts)
            if value is _MISSING:
                out.unfilled.append(Unfilled(reference.text, _NOT_IN_CONFIG[head]))
            return value
        reason = _NOT_KNOWN.get(str(head), "the Databricks CLI leaves it as written")
        out.unfilled.append(Unfilled(reference.text, reason))
        return _MISSING

    def _variable(self, reference: Reference, parts: PathParts, out: Filled) -> Any:
        variables = self._config.get("variables")
        name = parts[0] if parts else None
        variable = variables.get(name) if isinstance(variables, Mapping) else None
        if not isinstance(name, str) or not isinstance(variable, Mapping):
            out.unfilled.append(Unfilled(reference.text, f"no variable {name!r} is defined"))
            return _MISSING
        if variable.get("lookup") is not None:
            why = "the variable is looked up in the workspace when the bundle is deployed"
            out.unfilled.append(Unfilled(reference.text, why))
            return _MISSING
        if variable.get("default") is None:
            why = "the variable has no default: it is given when the bundle is deployed"
            out.unfilled.append(Unfilled(reference.text, why))
            return _MISSING
        value = _descend(variable["default"], parts[1:])
        if value is _MISSING:
            out.unfilled.append(
                Unfilled(reference.text, f"the variable {name!r} has no such field")
            )
            return _MISSING
        out.variables.append(name)
        return value


def _size(value: Any) -> int:
    """How many values a value from the file holds, itself included."""
    if isinstance(value, Mapping):
        return 1 + sum(_size(v) for v in value.values())
    if isinstance(value, list):
        return 1 + sum(_size(v) for v in value)
    return 1


def _past_limit(value: Any, why: str, out: Filled) -> None:
    """Each reference in a value kept as written, past a bound."""
    if isinstance(value, str):
        out.unfilled.extend(
            Unfilled(r.text, why, UnknownCategory.LIMIT) for r in find_references(value)
        )
    elif isinstance(value, Mapping):
        for item in value.values():
            _past_limit(item, why, out)
    elif isinstance(value, list):
        for item in value:
            _past_limit(item, why, out)


_NOT_IN_CONFIG = {
    "bundle": "the bundle's configuration does not set it: the Databricks CLI does, when it "
    "deploys the bundle",
    "variables": "the bundle's configuration has no such value",
    "resources": "the bundle's configuration does not set it: Databricks does, when the bundle "
    "is deployed",
}
_NOT_KNOWN = {
    "workspace": "the workspace's, known when the bundle is deployed",
    "artifacts": "an artifact's, built when the bundle is deployed",
}


def _descend(value: Any, parts: Sequence[str | int]) -> Any:
    for part in parts:
        if isinstance(part, str) and isinstance(value, Mapping) and part in value:
            value = value[part]
        elif isinstance(part, int) and isinstance(value, list) and part < len(value):
            value = value[part]
        else:
            return _MISSING
    return value


def _unescaped(value: Any) -> Any:
    if isinstance(value, str):
        return unescape(value)
    if isinstance(value, Mapping):
        return {k: _unescaped(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_unescaped(v) for v in value]
    return value


def _go_text(value: Any) -> str | None:
    """A value inside a string, as Go's ``fmt.Sprint`` writes it; None for a list or mapping."""
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return _go_float(value)
    if value is None:
        return "<nil>"
    if isinstance(value, (Mapping, list)):
        return None
    return str(value)  # such as a date, which YAML 1.2 does not make


def _go_float(value: float) -> str:
    """``%v`` of a float64: the shortest digits, with an exponent below 1e-4 or from 1e6."""
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "+Inf" if value > 0 else "-Inf"
    sign = "-" if math.copysign(1, value) < 0 else ""
    if value == 0:
        return f"{sign}0"
    exact = Decimal(repr(abs(value)))
    digits = "".join(map(str, exact.normalize().as_tuple().digits))
    point = exact.adjusted() + 1  # where the decimal point is, from the first digit
    exponent = point - 1
    if exponent < -4 or exponent >= 6:
        mantissa = digits[0] + (f".{digits[1:]}" if len(digits) > 1 else "")
        return f"{sign}{mantissa}e{'-' if exponent < 0 else '+'}{abs(exponent):02d}"
    if point <= 0:
        return f"{sign}0.{'0' * -point}{digits}"
    if point >= len(digits):
        return f"{sign}{digits}{'0' * (point - len(digits))}"
    return f"{sign}{digits[:point]}.{digits[point:]}"
