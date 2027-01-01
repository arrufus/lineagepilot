"""A Meltano project as Meltano 4.4.1 reads it, without running it (task 11.5).

- **Its files** (``meltano/core/project_files.py``): ``meltano.yml``, then each file its
  ``include_paths`` patterns match in the project's folder, in order, ``meltano.yml`` left out.
  They are merged as Meltano merges them: mappings key by key, lists one after another, and any
  other value replaced. YAML is read with YAML 1.2's core schema, as Meltano's ruamel reads it, and
  within the usual bounds (``safe_yaml``).
- **Its environment** is D-ae's: ``default_environment``, which ``meltano init`` sets to ``dev``.
  Its plugins' ``config`` and extras are laid over the plugins' own, setting by setting, as
  Meltano's settings service layers them. With none, the top-level values are read alone; values
  that only another environment sets are not read.
- **A plugin's definition**, which gives its namespace, its settings' defaults, its commands and its
  ``select``, is the project's own for a plugin with a ``namespace`` and no ``inherit_from``; else
  its lock file, ``plugins/<type>/<name>--<variant>.lock``, where ``<name>`` is what it inherits
  from, if anything; else the Hub's at the pin (``hub``), which is ``heuristic``, since
  ``meltano add`` would take the Hub of its own day. A plugin that inherits from one of the
  project's takes that one's definition, config and extras, below its own.
- **Variables** (``meltano/core/utils``, ``expand_env_vars``): ``$NAME`` and ``${NAME}``, with
  ``\\$`` kept as written. Only Meltano's own are known here, set by the caller; any other comes
  from the shell or ``.env``, which is never read.
"""

from __future__ import annotations

import fnmatch
import hashlib
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import Any

import yaml

from lineagepilot_core.parsers import safe_json, safe_yaml
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.folders import WORKSPACE, files_under
from lineagepilot_core.readers.common.safe_io import (
    MISSING,
    TOO_LARGE,
    Budget,
    read_small,
    regular_file_inside,
)
from lineagepilot_core.readers.common.yaml_values import Value, from_yaml
from lineagepilot_core.readers.meltano import hub
from lineagepilot_core.readers.meltano.discovery import PLUGINS_FOLDER, PROJECT_FILE

# A file over this is not read, as with a Databricks bundle's
FILE_SIZE_CAP = 2 * 1024 * 1024
# A catalog lists every stream's schema, and a database tap's can be large
CATALOG_SIZE_CAP = 16 * 1024 * 1024
# Values in one file, each use of an alias counted: a 2 MB file with no aliases has fewer
MAX_VALUES = 200_000
# The values of every YAML file of the projects, with what aliases repeat: a file's own cap allows
# 200,000, and up to 500 files are included and merged (LP-257.3.1)
MAX_TOTAL_VALUES = 1_000_000
# What one read may take from every file
MAX_TOTAL = 64 * 1024 * 1024
# The files one project's include_paths may name, and the files looked at to match them
MAX_INCLUDES = 500
MAX_WALKED = 50_000
# include_paths: how many patterns are read, and how much matching they may take in all, as a part
# of a pattern tried against a part of a path (LP-257.3.1)
MAX_PATTERNS = 100
MAX_MATCH_WORK = 5_000_000
# Meltano's plugin types, in the order ``find_plugin`` looks through them
PLUGIN_TYPES = (
    "extractors",
    "loaders",
    "transforms",
    "orchestrators",
    "transformers",
    "files",
    "utilities",
    "mappers",
)
# Where a value came from: the project's own files, a lock file, the Hub, or Meltano's default
PROJECT = "project"
LOCK = "lock"
HUB = "hub"
DEFAULT = "default"
_HUB_SHORT = hub.HUB_COMMIT[:7]

# What expand may put into one setting: a variable's value can hold another's, so without a cap a
# small project could expand to gigabytes (LP-257.3.1). Meltano's own values are names and paths.
MAX_EXPANDED = 10_000
_VARIABLE = re.compile(r"(?P<escape>\\)?\$(?:{(?P<curly>\w+)}|(?P<normal>[A-Z][A-Z0-9_]*))")


@dataclass
class Problem:
    """Why a file could not be read, at a line of it."""

    category: UnknownCategory
    reason: str
    line: int = 1


class Files:
    """The files one read takes, each read once, with their hashes, from the workspace ``space``,
    a real path, within one budget."""

    def __init__(self, space: str) -> None:
        self.space = space
        self.budget = Budget(MAX_TOTAL)
        self.values_left = MAX_TOTAL_VALUES
        self.hashes: dict[str, str] = {}
        self._yaml: dict[str, tuple[Value | None, Problem | None]] = {}
        self._json: dict[str, tuple[Any, str, Problem | None]] = {}

    def _bytes(self, file: str, cap: int) -> tuple[bytes | None, Problem | None, bool]:
        """A file's bytes, or why not, and whether it is missing."""
        full = os.path.join(self.space, *file.split("/"))
        spent = self.budget.spent > self.budget.limit
        if spent and regular_file_inside(full, self.space) is None:  # a lock file it has not
            return None, None, True
        if not self.budget.allows():
            why = f"the Meltano projects' files are over {self.budget.megabytes} MB, and this one "
            return None, Problem(UnknownCategory.LIMIT, why + "was not read"), False
        data, why_not = read_small(full, cap, self.space)
        if data is None:
            if why_not == TOO_LARGE:
                why = f"the file is over {cap // 2**20} MB, and was not read"
                return None, Problem(UnknownCategory.LIMIT, why), False
            why = f"the file was not read: {why_not}"
            return None, Problem(UnknownCategory.NOT_FOLLOWED, why), why_not == MISSING
        self.budget.spend(len(data))
        self.hashes[file] = hashlib.sha256(data).hexdigest()
        return data, None, False

    def yaml(self, file: str) -> tuple[Value | None, Problem | None]:
        """A YAML file's mapping, relative to the workspace, or why it could not be read."""
        if file not in self._yaml:
            self._yaml[file] = self._read_yaml(file)
        return self._yaml[file]

    def _read_yaml(self, file: str) -> tuple[Value | None, Problem | None]:
        data, problem, _ = self._bytes(file, FILE_SIZE_CAP)
        if data is None:
            return None, problem
        over_all = (
            f"the Meltano projects' YAML holds over {MAX_TOTAL_VALUES} values, so this was not read"
        )
        if self.values_left <= 0:
            return None, Problem(UnknownCategory.LIMIT, over_all)
        try:
            node = safe_yaml.compose(data, min(MAX_VALUES, self.values_left), core=True)
            value = from_yaml(node, file) if node is not None else Value({}, file, 1)
        except safe_yaml.YAMLTooLarge as error:
            # The file's own cap, or what the files read before it left of the budget for all
            why = str(error) if self.values_left >= MAX_VALUES else over_all
            return None, Problem(UnknownCategory.LIMIT, why)
        except safe_yaml.YAMLTooDeep as error:
            return None, Problem(UnknownCategory.LIMIT, str(error))
        except yaml.YAMLError as error:
            mark = getattr(error, "problem_mark", None) or getattr(error, "context_mark", None)
            text = " ".join(str(getattr(error, "problem", None) or error).split())[:200]
            line = mark.line + 1 if mark is not None else 1
            why = f"the YAML cannot be parsed: {text}"
            return None, Problem(UnknownCategory.SYNTAX_ERROR, why, line)
        self.values_left -= _count(value)
        if value.value is None:  # nothing in it but comments
            return Value({}, file, 1), None
        if not isinstance(value.value, dict):
            why = "the file is not a mapping, so Meltano cannot load it"
            return None, Problem(UnknownCategory.SYNTAX_ERROR, why, value.line)
        return value, None

    def json(self, file: str, cap: int = FILE_SIZE_CAP) -> tuple[Any, str, Problem | None]:
        """A JSON file's value and text, or why it could not be read: missing is ``MISSING``."""
        if file not in self._json:
            self._json[file] = self._read_json(file, cap)
        return self._json[file]

    def _read_json(self, file: str, cap: int) -> tuple[Any, str, Problem | None]:
        data, problem, missing = self._bytes(file, cap)
        if data is None:
            return None, MISSING if missing else "", problem
        text = data.decode("utf-8", errors="replace")
        try:
            return safe_json.loads(data, max_bytes=cap), text, None
        except ValueError as error:
            why = f"the JSON cannot be parsed: {' '.join(str(error).split())[:200]}"
            category = (
                UnknownCategory.LIMIT
                if isinstance(error, safe_json.JSONError)
                else UnknownCategory.SYNTAX_ERROR
            )
            return None, text, Problem(category, why, safe_json.error_line(error))


@dataclass
class Found:
    """A value, with where it came from: ``PROJECT``, ``LOCK``, ``HUB`` or ``DEFAULT``, and its
    file and line for one in a file."""

    value: Any
    source: str
    file: str | None = None
    line: int = 1
    note: str | None = None

    @property
    def confidence(self) -> str:
        """What ``meltano.yml`` or a lock file gives is the project's own (D-aa); the Hub and
        Meltano's defaults are guesses at what ``meltano add`` wrote."""
        return "inferred" if self.source in (PROJECT, LOCK) else "heuristic"


def plain(value: Any) -> Any:
    """A ``Value``, with what is in it, as plain data. With a stack: a lock file's JSON may nest
    as deep as ``safe_json`` lets it, deeper than recursion goes (LP-257.3.1)."""
    root: list[Any] = [None]
    stack: list[tuple[Any, Any, Any]] = [(value, root, 0)]
    while stack:
        item, into, at = stack.pop()
        if isinstance(item, Value):
            item = item.value
        if isinstance(item, dict):
            made: Any = dict.fromkeys(item)
            stack.extend((v, made, k) for k, v in item.items())
        elif isinstance(item, list):
            made = [None] * len(item)
            stack.extend((v, made, i) for i, v in enumerate(item))
        else:
            made = item
        into[at] = made
    return root[0]


def _count(value: Value) -> int:
    """How many values a file's ``Value`` holds, with a stack."""
    count, stack = 0, [value]
    while stack:
        item = stack.pop()
        count += 1
        inner = item.value if isinstance(item, Value) else item
        if isinstance(inner, dict):
            stack.extend(inner.values())
        elif isinstance(inner, list):
            stack.extend(inner)
    return count


def merge(a: Value, b: Value) -> Value:
    """Meltano's ``deep_merge`` of two files: mappings key by key, lists one after another, and
    any other value replaced."""
    if isinstance(a.value, dict) and isinstance(b.value, dict):
        merged = dict(a.value)
        for key, item in b.value.items():
            merged[key] = merge(merged[key], item) if key in merged else item
        return Value(merged, a.file, a.line)
    if isinstance(a.value, list) and isinstance(b.value, list):
        return Value([*a.value, *b.value], a.file, a.line)
    return b


@dataclass
class Expanded:
    """A setting with Meltano's variables put in: ``missing`` names the first that is not known."""

    text: str
    missing: str | None = None
    used: list[str] = field(default_factory=list)


def expand(text: str, known: dict[str, str]) -> Expanded:
    """``expand_env_vars``, with only the variables ``known``. Past ``MAX_EXPANDED`` characters
    put in, a variable is left as written and is the one ``missing``."""
    missing: list[str] = []
    used: list[str] = []
    added = 0

    def put(match: re.Match[str]) -> str:
        nonlocal added
        name = match["curly"] or match["normal"]
        written = f"${{{name}}}" if match["curly"] else f"${name}"
        if match["escape"]:
            return written
        if name in known and added + len(known[name]) <= MAX_EXPANDED:
            used.append(name)
            added += len(known[name])
            return known[name]
        missing.append(name)
        return written

    out = _VARIABLE.sub(put, text)
    return Expanded(out, missing[0] if missing else None, used)


@dataclass
class Definition:
    """What a plugin's definition gives: from the project, its lock file or the Hub."""

    source: str | None  # PROJECT, LOCK, HUB, or None for a plugin nothing defines
    base: str  # the plugin it is, by the name its definition has
    variant: Found | None = None
    namespace: Found | None = None
    settings: dict[str, Found] = field(default_factory=dict)
    commands: dict[str, Found] = field(default_factory=dict)
    executable: Found | None = None
    select: Found | None = None
    lock_file: str | None = None


class Plugin:
    """One of the project's plugins, with its environment's entry for it, if any."""

    def __init__(self, project: Project, kind: str, entry: Value) -> None:
        self.project = project
        self.type = kind
        self.entry = entry
        self.name: str = entry.mapping["name"].value
        self.file = entry.file
        self.line = entry.mapping["name"].line
        self.environment: Value | None = None
        self.looped = False  # its inherit_from goes round a loop, which Meltano cannot load
        self._definition: Definition | None = None

    def _own(self, key: str) -> Value | None:
        for entry in (self.environment, self.entry):
            if entry is not None and key in entry.mapping:
                return entry.mapping[key]
        return None

    @property
    def inherit_from(self) -> str | None:
        found = self.entry.mapping.get("inherit_from")
        return found.value if found is not None and isinstance(found.value, str) else None

    @property
    def parent(self) -> Plugin | None:
        """The project's plugin it inherits from, of its own type."""
        name = self.inherit_from
        if name is None or name == self.name or self.looped:
            return None
        return self.project.plugins.get(self.type, {}).get(name)

    def in_a_loop(self) -> bool:
        """Whether following ``inherit_from`` from it comes back to a plugin already passed."""
        seen = {self.name}
        name = self.inherit_from
        if name == self.name:  # its own name: the plugin it is, not one of the project's
            return False
        while name is not None and name not in seen:
            seen.add(name)
            found = self.project.plugins.get(self.type, {}).get(name)
            name = found.inherit_from if found is not None else None
        return name is not None

    def _ancestors(self) -> Iterator[Plugin]:
        seen = {self.name}
        found = self.parent
        while found is not None and found.name not in seen:
            seen.add(found.name)
            yield found
            found = found.parent

    def config(self, name: str) -> Found | None:
        """A setting, as Meltano layers it: the environment's, the plugin's own, those of what it
        inherits from, and then its definition's default."""
        for plugin in (self, *self._ancestors()):
            for entry in (plugin.environment, plugin.entry):
                config = entry.mapping.get("config") if entry is not None else None
                if config is not None and name in config.mapping:
                    value = config.mapping[name]
                    return Found(value, PROJECT, value.file, value.line)
        return self.definition.settings.get(name)

    def extra(self, name: str) -> Found | None:
        """An extra, such as ``select``, the same way, before its definition's."""
        for plugin in (self, *self._ancestors()):
            value = plugin._own(name)
            if value is not None:
                return Found(value, PROJECT, value.file, value.line)
        if name == "select":
            return self.definition.select
        return None

    @property
    def definition(self) -> Definition:
        if self._definition is None:
            self._definition = self._define()
        return self._definition

    def _define(self) -> Definition:
        entry = self.entry.mapping
        parent = self.parent
        if parent is not None and parent.name != self.name:
            found = parent.definition
            definition = Definition(
                found.source,
                found.base,
                variant=found.variant,
                settings=dict(found.settings),
                commands=dict(found.commands),
                executable=found.executable,
                select=found.select,
                lock_file=found.lock_file,
            )
        elif "namespace" in entry and self.inherit_from is None:
            definition = Definition(PROJECT, self.name)
        else:
            definition = self.project.definition(self.type, self.inherit_from or self.name, self)
        # What the plugin's own entry adds to its definition
        for item in entry.get("settings", Value([], self.file, self.line)).items:
            name, value = item.mapping.get("name"), item.mapping.get("value")
            if name is not None and isinstance(name.value, str) and value is not None:
                definition.settings[name.value] = Found(value, PROJECT, value.file, value.line)
        commands = entry.get("commands")
        for key, value in (commands.mapping if commands is not None else {}).items():
            definition.commands[key] = Found(value, PROJECT, value.file, value.line)
        executable = entry.get("executable")
        if executable is not None and isinstance(executable.value, str):
            definition.executable = Found(executable, PROJECT, executable.file, executable.line)
        variant = entry.get("variant")
        if variant is not None and isinstance(variant.value, str):
            definition.variant = Found(variant.value, PROJECT, variant.file, variant.line)
        definition.namespace = self._namespace(definition)
        return definition

    def _namespace(self, definition: Definition) -> Found:
        """Its namespace: its own, else its own name with ``-`` as ``_`` when it inherits, else
        its lock file's, else the Hub's, else its name with ``-`` as ``_``."""
        own = self.entry.mapping.get("namespace")
        if own is not None and isinstance(own.value, str) and own.value:
            return Found(own.value, PROJECT, own.file, own.line)
        if self.inherit_from is not None:
            return Found(self.name.replace("-", "_"), PROJECT, self.file, self.line)
        if definition.namespace is not None:
            return definition.namespace
        return Found(
            self.name.replace("-", "_"),
            DEFAULT,
            note=f"{self.name}'s namespace is taken to be its name with - as _, as the project "
            "has no lock file for it",
        )

    @property
    def variant(self) -> str | None:
        found = self.definition.variant
        return found.value if found is not None else None


class Project:
    """A Meltano project: its folder, relative to the workspace, and what its files say."""

    def __init__(self, folder: str, files: Files) -> None:
        self.folder = folder
        self.files = files
        self.root = files.space if folder == WORKSPACE else os.path.join(files.space, folder)
        self.file = PROJECT_FILE if folder == WORKSPACE else f"{folder}/{PROJECT_FILE}"
        self.read: list[str] = []  # the files whose values it took, in order
        self.unknowns: list[tuple[str, Problem]] = []  # each with its file
        self.problems: list[str] = []
        self.value: Value = Value({}, self.file, 1)
        self.environment: str | None = None
        self.environment_note: str | None = None
        self._environment_entry: Value | None = None
        self.plugins: dict[str, dict[str, Plugin]] = {}
        self.mappings: dict[str, tuple[Plugin, Value]] = {}
        self.jobs: dict[str, Value] = {}
        self.schedules: list[Value] = []
        self.loaded = False

    def relative(self, path: str) -> str:
        """A path in the project's folder, relative to the workspace."""
        return path if self.folder == WORKSPACE else f"{self.folder}/{path}"

    def load(self) -> None:
        value, problem = self.files.yaml(self.file)
        if value is None:
            if problem is not None:
                self.unknowns.append((self.file, problem))
            return
        self.read.append(self.file)
        for include in self._includes(value):
            more, problem = self.files.yaml(include)
            if more is None:
                if problem is not None:
                    self.unknowns.append((include, problem))
                continue
            self.read.append(include)
            value = merge(value, more)
        self.value = value
        self.loaded = True
        self._environment()
        self._plugins()
        self._jobs()

    # The files

    def _includes(self, value: Value) -> list[str]:
        """The files ``include_paths`` names, relative to the workspace, in order: each pattern's
        matches sorted, once each, never ``meltano.yml`` or a hidden file."""
        patterns = value.mapping.get("include_paths")
        if patterns is None:
            return []
        wanted = []
        if len(patterns.items) > MAX_PATTERNS:
            self.problems.append(
                f"{self.file}: include_paths has more than {MAX_PATTERNS} patterns; "
                "the rest were not read"
            )
        for item in patterns.items[:MAX_PATTERNS]:
            text = item.text
            clean = _clean_pattern(text) if text is not None else None
            if clean is None:
                self.problems.append(
                    f"{self.file}: include_paths {str(item.value)[:80]!r} is not a pattern in the "
                    "project's folder; ignored"
                )
                continue
            wanted.append(clean)
        if not wanted:
            return []
        found: list[str] = []
        files = [PurePosixPath(f).parts for f in self._project_files()]
        work = 0
        for pattern in wanted:
            parts = PurePosixPath(pattern).parts
            work += len(parts) * sum(len(f) + 1 for f in files)
            if work > MAX_MATCH_WORK:
                self.problems.append(
                    f"{self.file}: include_paths takes too long to match; from "
                    f"{str(pattern)[:80]!r} on they were not read"
                )
                break
            found += sorted("/".join(f) for f in files if _glob(f, parts))
        included = [self.relative(f) for f in dict.fromkeys(found) if f != PROJECT_FILE]
        if len(included) > MAX_INCLUDES:
            self.problems.append(
                f"{self.file}: include_paths matches more than {MAX_INCLUDES} files; "
                "the rest were not read"
            )
        return included[:MAX_INCLUDES]

    def _project_files(self) -> list[str]:
        """The files in the project's folder, relative to it: never a hidden one or one in a
        hidden folder, such as ``.env`` or ``.meltano/``."""
        found = []
        for full in files_under(self.root, self.files.space):
            if len(found) >= MAX_WALKED:
                self.problems.append(
                    f"{self.file}: more than {MAX_WALKED} files in the project's folder; "
                    "include_paths was matched among the first"
                )
                break
            relative = os.path.relpath(full, self.root).replace(os.sep, "/")
            if not os.path.basename(full).startswith(".") and relative.endswith((".yml", ".yaml")):
                found.append(relative)
        return found

    def lock(self, kind: str, base: str, variant: str | None) -> tuple[Any, str, str] | None:
        """A plugin's lock file: its value, its text and its path, when it is there and can be
        read. A lock file that cannot be read is an unknown on it."""
        if not _a_name(base) or (variant is not None and not _a_name(variant)):
            return None
        name = f"{base}--{variant}.lock" if variant else f"{base}.lock"
        file = self.relative(f"{PLUGINS_FOLDER}/{kind}/{name}")
        value, text, problem = self.files.json(file)
        if value is None and text == MISSING:
            return None
        if problem is not None:
            self.unknowns.append((file, problem))
            return None
        if not isinstance(value, dict):
            why = "the lock file is not a JSON object, so Meltano cannot read it"
            self.unknowns.append((file, Problem(UnknownCategory.SYNTAX_ERROR, why)))
            return None
        if file not in self.read:
            self.read.append(file)
        return value, text, file

    # The environment (D-ae)

    def _environment(self) -> None:
        default = self.value.mapping.get("default_environment")
        name = default.text if default is not None else None
        if not name:
            return
        environments = self.value.mapping.get("environments")
        for entry in environments.items if environments is not None else []:
            found = entry.mapping.get("name")
            if found is not None and found.value == name:
                self.environment = name
                self.environment_note = (
                    f"read in Meltano's environment {name}, the project's default_environment"
                )
                self._environment_entry = entry
                return
        self.problems.append(
            f"{self.file}: default_environment {name!r} is not one of the project's environments, "
            "so the top-level values are read alone"
        )

    # Plugins

    def _plugins(self) -> None:
        plugins = self.value.mapping.get("plugins")
        for kind in PLUGIN_TYPES:
            entries = plugins.mapping.get(kind) if plugins is not None else None
            found: dict[str, Plugin] = {}
            for entry in entries.items if entries is not None else []:
                name = entry.mapping.get("name")
                if name is None or not isinstance(name.value, str) or not name.value:
                    continue
                if name.value in found:
                    self.problems.append(
                        f"{entry.file}:{name.line}: the {kind[:-1]} {name.value} is defined "
                        "again; the first is read"
                    )
                    continue
                found[name.value] = Plugin(self, kind, entry)
            self.plugins[kind] = found
        for kind, found in self.plugins.items():
            for plugin in found.values():
                if plugin.in_a_loop():
                    plugin.looped = True
                    self.problems.append(
                        f"{plugin.file}:{plugin.line}: the {kind[:-1]} {plugin.name}'s "
                        "inherit_from goes round a loop, which Meltano cannot load; it is read as "
                        "inheriting from no plugin of the project"
                    )
        if self._environment_entry is not None:
            entries = self._environment_entry.get("config", "plugins")
            for kind in PLUGIN_TYPES:
                listed = entries.mapping.get(kind) if entries is not None else None
                for entry in listed.items if listed is not None else []:
                    name = entry.mapping.get("name")
                    plugin = self.plugins[kind].get(name.value) if name is not None else None
                    if plugin is not None and isinstance(entry.value, dict):
                        plugin.environment = entry
        for mapper in self.plugins["mappers"].values():
            mappings = mapper.extra("mappings")
            for item in mappings.value.items if mappings is not None else []:
                name = item.mapping.get("name")
                if name is not None and isinstance(name.value, str):
                    self.mappings.setdefault(name.value, (mapper, item))

    def find(self, name: str) -> Plugin | None:
        """``find_plugin``: a plugin of any type by its name, or the mapper of a mapping."""
        for kind in PLUGIN_TYPES:
            found = self.plugins.get(kind, {}).get(name)
            if found is not None:
                return found
        mapping = self.mappings.get(name)
        return mapping[0] if mapping is not None else None

    def definition(self, kind: str, base: str, plugin: Plugin) -> Definition:
        """The definition of a plugin that is not the project's own: its lock file's, else the
        Hub's at the pin."""
        own = plugin.entry.mapping.get("variant")
        variant = own.value if own is not None and isinstance(own.value, str) else None
        default = hub.DEFAULT_VARIANTS.get(kind, {}).get(base)
        locked = self.lock(kind, base, variant or default)
        if locked is None and variant is None:
            locked = self.lock(kind, base, None)
        if locked is not None:
            return _from_lock(base, *locked)
        return _from_hub(kind, base, variant, default)

    # Jobs and schedules

    def _jobs(self) -> None:
        jobs = self.value.mapping.get("jobs")
        for entry in jobs.items if jobs is not None else []:
            name = entry.mapping.get("name")
            if name is not None and isinstance(name.value, str) and name.value:
                if name.value in self.jobs:
                    self.problems.append(
                        f"{entry.file}:{name.line}: the job {name.value} is defined again; "
                        "the first is read"
                    )
                    continue
                self.jobs[name.value] = entry
        schedules = self.value.mapping.get("schedules")
        self.schedules = [
            s for s in (schedules.items if schedules is not None else []) if s.mapping
        ]


def _from_lock(base: str, value: dict[str, Any], text: str, file: str) -> Definition:
    lines = safe_json.ValueLines(text, ("name",))
    definition = Definition(LOCK, base, lock_file=file)
    variant = value.get("variant")
    if isinstance(variant, str) and variant:
        line = safe_json.key_line(text, "variant")
        definition.variant = Found(variant, LOCK, file, line)
    namespace = value.get("namespace")
    if isinstance(namespace, str) and namespace:
        definition.namespace = Found(namespace, LOCK, file, safe_json.key_line(text, "namespace"))
    after = 0
    for setting in value.get("settings") or []:
        if isinstance(setting, dict) and isinstance(setting.get("name"), str):
            after = lines.find(setting["name"], after)
            if "value" in setting:
                definition.settings[setting["name"]] = Found(setting["value"], LOCK, file, after)
    commands = value.get("commands")
    for key, command in commands.items() if isinstance(commands, dict) else []:
        definition.commands[key] = Found(command, LOCK, file, safe_json.key_line(text, key))
    executable = value.get("executable")
    if isinstance(executable, str) and executable:
        definition.executable = Found(executable, LOCK, file, 1)
    select = value.get("select")
    if isinstance(select, list):
        definition.select = Found(select, LOCK, file, safe_json.key_line(text, "select"))
    return definition


def _from_hub(kind: str, base: str, variant: str | None, default: str | None) -> Definition:
    """The Hub's definition at the pin, as far as the reader needs it."""
    chosen = variant or default
    known = default is not None or base in hub.NAMESPACES
    definition = Definition(HUB if known else None, base)
    note = f"from the Meltano Hub's definition at {_HUB_SHORT}, as the project has no lock file"
    if variant is None and default is not None:
        definition.variant = Found(
            default,
            HUB,
            note=f"{base} is taken to be the Hub's default variant, {default}, as neither "
            "meltano.yml nor a lock file names one",
        )
    if chosen is None:
        return definition
    if kind == "extractors":
        namespace = hub.NAMESPACES.get(base, {}).get(chosen)
        if namespace is not None or known:
            definition.namespace = Found(
                namespace or base.replace("-", "_"), HUB, note=f"its namespace is {note}"
            )
        select = hub.SELECT.get(base, {}).get(chosen)
        if select is not None:
            definition.select = Found(select, HUB, note=f"its select is {note}")
    elif kind == "loaders":
        for key, value in hub.LOADER_SETTINGS.get(base, {}).get(chosen, {}).items():
            definition.settings[key] = Found(value, HUB, note=f"its {key} is {note}")
    elif kind == "utilities":
        utility = hub.DBT_UTILITIES.get(base, {}).get(chosen)
        if utility is not None:
            definition.executable = Found(utility["executable"], HUB, note=note)
            definition.settings["project_dir"] = Found(
                utility["project_dir"], HUB, note=f"its project_dir is {note}"
            )
            for key, command in utility["commands"].items():
                definition.commands[key] = Found(command, HUB, note=f"its {key} command is {note}")
    return definition


def _a_name(name: str) -> bool:
    """A plugin's or a variant's name that can be part of a lock file's name in its folder."""
    return bool(name) and name not in (".", "..") and not any(c in name for c in "/\\:\0")


def _clean_pattern(text: str) -> str | None:
    """An include pattern, relative to the project's folder, or None for one that leaves it."""
    posix = PurePosixPath(text.strip().replace("\\", "/"))
    parts = [p for p in posix.parts if p != "."]
    if not parts or posix.is_absolute() or ".." in parts or ":" in parts[0]:
        return None
    return "/".join(parts)


def _glob(path: tuple[str, ...], pattern: tuple[str, ...]) -> bool:
    """``Path.glob``'s match of a relative path: ``*``, ``?`` and ``[…]`` within a part, and
    ``**`` for any number of folders.

    Matched from the pattern's end, one part at a time, in time proportional to the parts of the
    path times those of the pattern: tried split by split, as it was, a pattern of many ``**``
    took time exponential in them, and recursed once a part (LP-257.3.1)."""
    n = len(path)
    rest = [False] * n + [True]  # rest[i]: path[i:] matches the pattern's parts after this one
    for head in reversed(pattern):
        here = [False] * (n + 1)
        if head == "**":
            seen = False
            for i in range(n, -1, -1):
                seen = seen or rest[i]
                here[i] = seen
        else:
            for i in range(n):
                here[i] = rest[i + 1] and fnmatch.fnmatchcase(path[i], head)
        rest = here
    return rest[0]
