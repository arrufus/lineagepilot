"""LookML projects, their manifests, and constants (task 9.2).

A project's root is the folder of its ``manifest.lkml``, or else the workspace (the mapping note,
design_next_phase section 7.1). Its manifest gives:

- ``project_name``, by which another project's ``local_dependency`` names it;
- ``constant: name { value: "…" export: … }``, used as ``@{name}`` wherever LookML takes a string;
- ``local_dependency: { project: "…" }``, a project on the same Looker instance, followed when it is
  in the workspace; and ``remote_dependency: name { url: … }``, a git repository, which is not.

**Constants**, as Looker's reference describes them (26 November 2026):

- a constant is available only to the files of the project that defines it;
- its value may use other constants of that project: ``"@{city}, California"``;
- a project that imports another sets a value for one of the imported project's constants with
  ``override_constant``, if its ``export`` is ``override_optional`` or ``override_required``. With
  ``override_required`` and no value set, Looker reports an error;
- ``@\\{name}`` is not a constant, and nor is ``@{name`` without its brace.

A constant that cannot be filled in is an unknown, ``not_literal``, at the line that uses it. One
whose value grows past the parser's cap on a value, through the constants it uses, is ``limit``.
"""

from __future__ import annotations

import bisect
import re
from dataclasses import dataclass, field

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.looker.lookml import MAX_VALUE, Block, Item, Pair

_CONSTANT = re.compile(r"@\{(\w+)\}")
OVERRIDABLE = frozenset({"override_optional", "override_required"})
REQUIRED = "override_required"


@dataclass(frozen=True, slots=True)
class Unread:
    """Why a constant cannot be filled in, as an unknown's category and reason."""

    category: UnknownCategory
    reason: str


@dataclass(frozen=True, slots=True)
class Constant:
    value: str
    line: int
    export: str = "none"


@dataclass
class Dependency:
    """A project another one imports: ``local_dependency`` or ``remote_dependency``."""

    name: str
    line: int
    remote: bool
    overrides: dict[str, str] = field(default_factory=dict)


@dataclass
class Project:
    """A LookML project: its root folder, relative to the workspace ("" for the workspace)."""

    root: str
    manifest: str | None = None
    name: str | None = None
    constants: dict[str, Constant] = field(default_factory=dict)
    local: dict[str, Dependency] = field(default_factory=dict)
    remote: dict[str, Dependency] = field(default_factory=dict)


def read_manifest(project: Project, items: tuple[Item, ...]) -> None:
    """Fill in ``project`` from its manifest's items. What it does not use is left alone."""
    for item in items:
        if isinstance(item, Pair) and item.key == "project_name":
            project.name = _unquoted(item.value.text)
        elif isinstance(item, Block) and item.key == "constant" and item.name:
            value, export = None, "none"
            for part in item.items:
                if isinstance(part, Pair) and part.key == "value":
                    value = _unquoted(part.value.text)
                elif isinstance(part, Pair) and part.key == "export":
                    export = part.value.text
            if value is not None:
                project.constants[item.name] = Constant(value, item.line, export)
        elif isinstance(item, Block) and item.key == "local_dependency":
            name = next(
                (
                    _unquoted(p.value.text)
                    for p in item.items
                    if isinstance(p, Pair) and p.key == "project"
                ),
                None,
            )
            if name:
                project.local[name] = Dependency(name, item.line, False, _overrides(item))
        elif isinstance(item, Block) and item.key == "remote_dependency" and item.name:
            project.remote[item.name] = Dependency(item.name, item.line, True, _overrides(item))


def _overrides(dependency: Block) -> dict[str, str]:
    found: dict[str, str] = {}
    for part in dependency.items:
        if isinstance(part, Block) and part.key == "override_constant" and part.name:
            for value in part.items:
                if isinstance(value, Pair) and value.key == "value":
                    found[part.name] = _unquoted(value.value.text)
    return found


def _unquoted(text: str) -> str:
    """A quoted string's text as Looker reads it: the parser keeps ``\\"`` and ``\\\\`` as
    written."""
    return text.replace('\\"', '"').replace("\\\\", "\\")


@dataclass
class Filled:
    """A value with its constants filled in, and where each one was, to map a place in ``text``
    back to the value as written."""

    text: str
    # (start, end) in ``text`` and (start, end) as written, for each constant filled in
    spans: list[tuple[int, int, int, int]] = field(default_factory=list)
    # (where it is used, as written; why it cannot be filled in)
    unread: list[tuple[int, Unread]] = field(default_factory=list)

    def written(self, offset: int) -> int:
        """Where a place in ``text`` is in the value as written: inside a constant's value, the
        place of the ``@{…}`` that put it there."""
        starts = [s[0] for s in self.spans]
        i = bisect.bisect_right(starts, offset) - 1
        if i < 0:
            return offset
        start, end, written_start, written_end = self.spans[i]
        return written_start if offset < end else offset - end + written_end


class Constants:
    """The constants of every project in the workspace, filled in as each file sees them: its own
    project's, with the values set by the project whose model it is read in."""

    def __init__(self) -> None:
        self._values: dict[tuple[int, int, str], str | Unread] = {}

    def fill(self, text: str, own: Project, root: Project) -> Filled:
        """``text`` with the constants of ``own`` filled in, read in a model of ``root``."""
        if "@{" not in text:
            return Filled(text)
        filled = Filled("")
        out: list[str] = []
        pos = length = 0
        for use in _CONSTANT.finditer(text):
            out.append(text[pos : use.start()])
            length += use.start() - pos
            value = self.value(use.group(1), own, root)
            if isinstance(value, Unread):
                filled.unread.append((use.start(), value))
                value = use.group(0)
            else:
                filled.spans.append((length, length + len(value), use.start(), use.end()))
            out.append(value)
            length += len(value)
            pos = use.end()
            if length > MAX_VALUE:
                over = Unread(
                    UnknownCategory.LIMIT,
                    f"with its constants, a value is over {MAX_VALUE:,} characters",
                )
                filled.unread.append((use.start(), over))
                return Filled(text, [], filled.unread)
        out.append(text[pos:])
        filled.text = "".join(out)
        return filled

    def value(self, name: str, own: Project, root: Project) -> str | Unread:
        """The value of ``@{name}`` in a file of ``own``, read in a model of ``root``."""
        return self._value(name, own, root, ())

    def _value(
        self, name: str, own: Project, root: Project, using: tuple[str, ...]
    ) -> str | Unread:
        key = (id(own), id(root), name)
        if key in self._values:
            return self._values[key]
        if name in using:
            return Unread(
                UnknownCategory.NOT_LITERAL,
                f"the constant {name!r} uses itself, through {' and '.join(map(repr, using))}",
            )
        found = self._own_value(name, own, root)
        if isinstance(found, str) and "@{" in found:
            found = self._expand(found, own, root, (*using, name))
        self._values[key] = found
        return found

    def _own_value(self, name: str, own: Project, root: Project) -> str | Unread:
        constant = own.constants.get(name)
        if constant is None:
            where = "its project's manifest.lkml" if own.manifest else "a manifest.lkml"
            return Unread(
                UnknownCategory.NOT_LITERAL, f"the constant {name!r} is not defined in {where}"
            )
        if own is root:
            return constant.value
        dependency = root.local.get(own.name or "")
        override = dependency.overrides.get(name) if dependency else None
        if override is not None and constant.export in OVERRIDABLE:
            return override
        if constant.export == REQUIRED:
            return Unread(
                UnknownCategory.NOT_LITERAL,
                f"the constant {name!r} must be set by the project that imports "
                f"{own.name!r}, and is not",
            )
        return constant.value

    def _expand(
        self, text: str, own: Project, root: Project, using: tuple[str, ...]
    ) -> str | Unread:
        out: list[str] = []
        pos = 0
        length = 0
        for use in _CONSTANT.finditer(text):
            value = self._value(use.group(1), own, root, using)
            if isinstance(value, Unread):
                return value
            out += (text[pos : use.start()], value)
            length += use.start() - pos + len(value)
            if length > MAX_VALUE:
                return Unread(
                    UnknownCategory.LIMIT,
                    f"the constant {using[0]!r} is over {MAX_VALUE:,} characters, with the "
                    "constants it uses",
                )
            pos = use.end()
        out.append(text[pos:])
        return "".join(out)
