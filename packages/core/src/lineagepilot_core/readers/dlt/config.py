"""A dlt project's ``.dlt/config.toml`` (task 11.4, the mapping note's D-ad).

dlt reads the ``.dlt`` folder of the folder it is run from, so the file read is the one in the
script's folder, or else in the nearest folder above it, up to the workspace: where ``dlt init``
puts it. It is read only for what the code leaves out: the arguments of ``dlt.pipeline`` and the
naming convention. A value from it is ``heuristic``, as an environment variable comes before it
when the pipeline runs.

The keys, and the sections they are looked up in, are dlt 1.33.0's
(``dlt/common/configuration/resolve.py``, ``_build_section_lookup_paths``): the sections are
dropped from the right one by one, each lookup first under the pipeline's name, when it has one,
and then without it. ``dlt.pipeline`` looks in ``pipelines.<pipeline_name>``
(``dlt/pipeline/__init__.py``), and a schema's naming in ``sources.<schema>.schema``
(``dlt/common/schema/normalizers.py``).

Python 3.10, which the language server still runs on, has no ``tomllib``, and a TOML parser
would be a dependency for a few keys, as the Dagster reader found for ``pyproject.toml``. So the
file is read here for what these keys can be: tables, dotted keys, and values that are strings,
booleans or integers. A value written any other way, an array, an inline table or a multi-line
string, is ``UNREAD``, which the reader says is not known; an array of tables is passed over.

``.dlt/secrets.toml``, environment variables and ``.env`` are never read.
"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.safe_io import (
    Budget,
    read_capped,
    resolve_inside,
    to_posix,
)

FOLDER = ".dlt"
FILE = "config.toml"
# A configuration is a few lines; one over this is not read
FILE_SIZE_CAP = 1024 * 1024
PIPELINES = "pipelines"
SOURCES = "sources"
SCHEMA = "schema"
# A value the reader does not read: an array, an inline table or a multi-line string
UNREAD = object()
# Nesting this deep is no configuration of dlt's
_MAX_DEPTH = 16


@dataclass
class Config:
    """One ``config.toml``, parsed. ``file`` is relative to the workspace."""

    file: str
    values: dict[str, Any]
    sha256: str

    def get(self, path: tuple[str, ...]) -> Any:
        found: Any = self.values
        for part in path:
            if not isinstance(found, dict) or part not in found:
                return None
            found = found[part]
        return found

    def pipeline_value(self, pipeline_name: str | None, key: str) -> Any:
        """What ``dlt.pipeline`` would read for ``key``, or None."""
        sections = (PIPELINES, pipeline_name) if pipeline_name else (PIPELINES,)
        return self._first(lookup_paths(pipeline_name, sections, (), key))

    def naming(self, pipeline_name: str | None, schema_name: str | None) -> Any:
        """The naming a schema is configured with, or None."""
        sections = (SOURCES, schema_name) if schema_name else (SOURCES,)
        return self._first(lookup_paths(pipeline_name, sections, (SCHEMA,), "naming"))

    def _first(self, paths: list[tuple[str, ...]]) -> Any:
        for path in paths:
            found = self.get(path)
            if found is not None and not isinstance(found, dict):
                return found
        return None


def lookup_paths(
    pipeline_name: str | None, sections: tuple[str, ...], config_section: tuple[str, ...], key: str
) -> list[tuple[str, ...]]:
    """Where dlt looks for ``key``, in order: ``sections`` dropped from the right one by one, with
    the spec's own section after them, under the pipeline's name first."""
    paths: list[tuple[str, ...]] = []
    for prefix in ((pipeline_name,), ()) if pipeline_name else ((),):
        kept = list(sections)
        while True:
            paths.append((*prefix, *kept, *config_section, key))
            if not kept:
                break
            kept.pop()
    return paths


@dataclass
class Configs:
    """The configurations a scan read, each once, by its folder."""

    space: str
    budget: Budget
    found: dict[str, Config | None] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)

    def for_script(self, script: str) -> Config | None:
        """The configuration dlt reads for a script, a real path in the workspace."""
        folder = os.path.dirname(script)
        while True:
            config = self._at(folder)
            if config is not None:
                return config
            if os.path.normcase(folder) == os.path.normcase(self.space):
                return None
            parent = os.path.dirname(folder)
            if parent == folder or not parent.startswith(self.space):
                return None
            folder = parent

    def _at(self, folder: str) -> Config | None:
        if folder in self.found:
            return self.found[folder]
        self.found[folder] = None
        path = os.path.join(folder, FOLDER, FILE)
        # .dlt may be a link out of the workspace, which lexists would follow (LP-257.3.1)
        if resolve_inside(path, self.space) is None:
            return None
        if not os.path.lexists(path) or not self.budget.allows():
            return None
        data = read_capped(path, FILE_SIZE_CAP, self.space)
        relative = to_posix(os.path.relpath(path, self.space))
        if data is None:
            self.problems.append(f"{relative} was not read: it is not a regular file under 1 MB")
            return None
        self.budget.spend(len(data))
        try:
            values = read_toml(data.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as error:
            self.problems.append(f"{relative} was not read: {str(error)[:200]}")
            return None
        config = Config(relative, values, hashlib.sha256(data).hexdigest())
        self.found[folder] = config
        return config


# TOML, as far as dlt's configuration goes (toml.io/en/v1.0.0)
_BARE = r"[A-Za-z0-9_\-]+"
_BASIC = r'"(?:[^"\\\n]|\\.)*"'
_LITERAL = r"'[^'\n]*'"
_KEY = rf"(?:{_BARE}|{_BASIC}|{_LITERAL})"
_DOTTED = rf"{_KEY}(?:[ \t]*\.[ \t]*{_KEY})*"
_HEADER = re.compile(rf"^\[[ \t]*({_DOTTED})[ \t]*\][ \t]*(?:#.*)?$")
_ARRAY_OF_TABLES = re.compile(rf"^\[\[[ \t]*({_DOTTED})[ \t]*\]\][ \t]*(?:#.*)?$")
_PAIR = re.compile(rf"^({_DOTTED})[ \t]*=[ \t]*(.*)$")
_PART = re.compile(_KEY)
_INTEGER = re.compile(r"^[+-]?(?:0|[1-9](?:_?\d)*)$")
_END = re.compile(r"^[ \t]*(?:#.*)?$")
_ESCAPES = {'"': '"', "\\": "\\", "n": "\n", "t": "\t", "r": "\r", "b": "\b", "f": "\f"}


def read_toml(text: str) -> dict[str, Any]:
    """The tables and the plain values of a ``config.toml``. ``ValueError`` for a file whose
    structure is not TOML's, such as a line that is neither a table, a key nor a comment."""
    root: dict[str, Any] = {}
    table: dict[str, Any] | None = root
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i].strip()
        i += 1
        if not line or line.startswith("#"):
            continue
        if _ARRAY_OF_TABLES.match(line):
            table = None  # passed over: dlt's keys are not in one
            continue
        header = _HEADER.match(line)
        if header:
            table = _table(root, _parts(header.group(1)))
            continue
        pair = _PAIR.match(line)
        if pair is None:
            raise ValueError(f"line {i} is not TOML that dlt's configuration has")
        value, i = _value(pair.group(2), lines, i)
        if table is not None:
            *path, key = _parts(pair.group(1))
            _table(table, path).setdefault(key, value)
    return root


def _parts(dotted: str) -> list[str]:
    parts = []
    for match in _PART.finditer(dotted):
        part = match.group(0)
        if part.startswith('"'):
            part = _basic(part[1:-1])
        elif part.startswith("'"):
            part = part[1:-1]
        parts.append(part)
    if len(parts) > _MAX_DEPTH:
        raise ValueError("a key is nested too deep")
    return parts


def _table(root: dict[str, Any], path: list[str]) -> dict[str, Any]:
    found = root
    for part in path:
        made = found.setdefault(part, {})
        if not isinstance(made, dict):
            raise ValueError(f"{part} is both a value and a table")
        found = made
    return found


def _value(text: str, lines: list[str], i: int) -> tuple[Any, int]:
    """A value, and the line after it: a string, a boolean or an integer, or else ``UNREAD``,
    with the lines a multi-line one runs over passed."""
    for quotes in ('"""', "'''"):
        if text.startswith(quotes):
            rest = text[3:]
            while quotes not in rest:
                if i >= len(lines):
                    raise ValueError("a multi-line string is not closed")
                rest, i = lines[i], i + 1
            return UNREAD, i
    for pattern, read in ((_BASIC, _basic), (_LITERAL, lambda s: s)):
        match = re.match(pattern, text)
        if match:
            if not _END.match(text[match.end() :]):
                raise ValueError("a string is followed by more than a comment")
            return read(match.group(0)[1:-1]), i
    bare = text.split("#", 1)[0].strip()
    if bare in ("true", "false"):
        return bare == "true", i
    if _INTEGER.match(bare):
        return int(bare.replace("_", "")), i
    if text.startswith(("[", "{")):
        depth = _depth(text)
        while depth > 0 and i < len(lines):
            depth += _depth(lines[i])
            i += 1
    return UNREAD, i


def _depth(text: str) -> int:
    """How many more brackets a line opens than it closes, outside its strings and comment."""
    depth, quote = 0, None
    for k, char in enumerate(text):
        if quote is not None:
            if char == quote and not (quote == '"' and text[k - 1] == "\\"):
                quote = None
        elif char in "\"'":
            quote = char
        elif char == "#":
            break
        elif char in "[{":
            depth += 1
        elif char in "]}":
            depth -= 1
    return depth


def _basic(text: str) -> str:
    """A basic string's escapes, those a name may have; any other is kept as written."""
    out, k = [], 0
    while k < len(text):
        if text[k] == "\\" and k + 1 < len(text) and text[k + 1] in _ESCAPES:
            out.append(_ESCAPES[text[k + 1]])
            k += 2
        else:
            out.append(text[k])
            k += 1
    return "".join(out)
