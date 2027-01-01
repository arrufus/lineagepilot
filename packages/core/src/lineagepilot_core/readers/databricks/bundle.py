"""A Databricks bundle, loaded as the Databricks CLI 1.28.0 loads it with no ``-t`` (task 10.4).

What the CLI does, at the tag ``v1.28.0``, and so what the reader does:

- **The root file** is read, then the files its ``include:`` names (``bundle/config/loader``,
  ``process_root_includes.go``). Each entry is a pattern relative to the bundle's folder, expanded
  with Go's ``filepath.Glob`` (``globs.go_glob``); an entry's files are taken in the order of their
  paths. A file is included once, and never a root file. Only ``.yml``, ``.yaml`` and ``.json``
  files may be. An ``include:`` in an included file is not followed, nor one in a target.
- **The files are merged** in that order (``values.merge``). One resource key defined in two files
  is refused, whatever its types.
- **``environments:``** is the old name of ``targets:``.
- **The target** is the one the CLI picks with no ``-t`` (D-o, ``select_default_target.go``): with
  no targets, an empty one called ``default``; with one, that one; with several, the one marked
  ``default: true``. When none of several is, or more than one is, the CLI refuses to choose: the
  reader reads the top-level values alone, and says which values only the targets set.
- **The target is merged over the rest** (``config/root.go``, ``MergeTargetOverrides``): its
  ``bundle``, ``workspace``, ``artifacts``, ``resources``, ``sync``, ``permissions`` and
  ``presets`` as the files are merged; of its ``variables``, each one's ``default`` or ``lookup``,
  either taking the other's place; its ``run_as`` in place of the top level's; its ``mode``,
  ``cluster_id`` (or ``compute_id``) and ``git`` into ``bundle``. ``bundle.target`` is its name.
  Merging a job's tasks by ``task_key`` and the like happens later, for what reads them (10.5).

Where the CLI refuses a bundle, the reader reads as much of it as it can, with an unknown that
says why the CLI refuses it, at the line that causes it. What the reader cannot see is an unknown
too: resources and mutators defined in Python (``databricks-bundles``), and a ``preinit`` script,
which the CLI runs before it reads the includes.

Every file is read with ``safe_yaml``'s core schema, as the CLI reads YAML 1.2, within the
workspace, and within this module's bounds.
"""

from __future__ import annotations

import hashlib
import os
import posixpath
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import yaml

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common.bundle_references import BundleReferences
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.globs import BadPattern, TooMuchWork, go_glob
from lineagepilot_core.readers.common.safe_io import (
    Budget,
    is_regular_file,
    read_capped,
    resolve_inside,
)
from lineagepilot_core.readers.databricks.discovery import ROOT_FILES
from lineagepilot_core.readers.databricks.values import MergeError, Value, from_yaml, merge, plain

# A file over this is not read, as with Dagster's files
FILE_SIZE_CAP = 2 * 1024 * 1024
# Values in one file, each use of an alias counted: a 2 MB file with no aliases has fewer
MAX_VALUES = 200_000
# Files one bundle includes: far more than any real bundle has
MAX_INCLUDED = 1_000
# What a whole read may take from every bundle's files, as the evaluator's MAX_TOTAL
MAX_TOTAL = 64 * 1024 * 1024
# The target of a bundle with none, as the CLI names it (``mutator/default_target.go``)
DEFAULT_TARGET = "default"
INCLUDE_EXTENSIONS = (".yml", ".yaml", ".json")
# What the CLI will not have in a bundle's folder's path (``process_root_includes.go``)
_GLOB_CHARACTERS = frozenset("*?[]^")
# A target's sections merged over the top level's as they are
_MERGED = ("bundle", "workspace", "artifacts", "resources", "sync", "permissions", "presets")
# What says where a bundle's files are when it is deployed (``deployed``)
FILES_SETTINGS = (("workspace", "file_path"), ("workspace", "sync_mode"), ("sync", "paths"))
# The keys of a variable in a target written in full; any other value is its default
_FULL_VARIABLE = (
    {"default", "type", "description"},
    {"default", "type"},
    {"default", "description"},
    {"lookup", "description"},
    {"default"},
    {"lookup"},
)
# A target's settings that go into ``bundle``, as the CLI puts them there; ``compute_id`` is the
# old name of ``cluster_id``, which wins when both are given
_INTO_BUNDLE = (("mode", "mode"), ("compute_id", "cluster_id"), ("cluster_id", "cluster_id"))
# What turns on resources and mutators defined in Python (``config/experimental.go``)
_PYTHON = ("resources", "mutators", "venv_path")
# The resources a file can define for one job or pipeline alone: any other, such as a schema or a
# cluster, any job or pipeline of the bundle can use (LP-07ti)
_OWN_RESOURCES = frozenset({"jobs", "pipelines"})
REFUSED = "the Databricks CLI refuses to load the bundle"


@dataclass
class Bundle:
    """One bundle, as read."""

    folder: str  # relative to the workspace; "." is the workspace itself
    file: str  # its root file, relative to the workspace
    files: list[str] = field(default_factory=list)  # the root file, then what it includes
    # What it includes that sets what any of its jobs and pipelines can use (``shares_settings``)
    settings: list[str] = field(default_factory=list)
    name: str | None = None  # ``bundle.name``, when it is written as it is
    # What starts its resources' IDs (D-t): its name, or its folder, and why it is its folder
    id_name: str = ""
    named_by_folder: str | None = None
    target: str | None = None  # the target read; None when the CLI would not choose one
    targets: list[str] = field(default_factory=list)
    no_target: str | None = None  # why no target was read, when none was
    # When no target was read: each value only targets set, as ``var.x`` or
    # ``resources.jobs.x``, with the targets that set it
    only_in_targets: dict[str, list[str]] = field(default_factory=dict)
    # And each of ``FILES_SETTINGS`` a target sets, as ``sync.paths``, with those targets
    set_by_targets: dict[str, list[str]] = field(default_factory=dict)
    config: Value | None = None  # the files merged, with the target merged over them
    refused: list[str] = field(default_factory=list)  # why the CLI refuses it, if it does
    unknowns: list[dict[str, Any]] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)
    hashes: dict[str, str] = field(default_factory=dict)

    def references(self) -> BundleReferences:
        """What fills in the references in this bundle's values (``bundle_references``)."""
        config = plain(self.config) if self.config is not None else {}
        return BundleReferences(config if isinstance(config, dict) else {})

    def to_json(self) -> dict[str, Any]:
        """What the scan says of the bundle itself."""
        return {
            "folder": self.folder,
            "file": self.file,
            "files": self.files,
            "settings": self.settings,
            "name": self.name,
            "id_name": self.id_name,
            "named_by_folder": self.named_by_folder,
            "target": self.target,
            "targets": self.targets,
            "no_target": self.no_target,
            "only_in_targets": self.only_in_targets,
            "refused": self.refused,
        }


def load_bundle(
    space: str,
    folder: str,
    roots: list[str],
    budget: Budget,
    spend: Callable[[int], None],
) -> Bundle:
    """The bundle in ``folder``, whose root files are ``roots`` (``discovery.Found``), read from
    ``budget`` with Go's globs' work counted through ``spend``."""
    return _Loader(space, folder, roots, budget, spend).load()


class _Loader:
    def __init__(
        self,
        space: str,
        folder: str,
        roots: list[str],
        budget: Budget,
        spend: Callable[[int], None],
    ) -> None:
        self.space = space
        self.budget = budget
        self.spend = spend
        self.bundle = Bundle(folder=folder, file=roots[0])
        self.roots = roots

    def load(self) -> Bundle:
        bundle = self.bundle
        if len(self.roots) > 1:
            names = ", ".join(posixpath.basename(r) for r in self.roots)
            self._refuse(f"its folder has more than one root file ({names})", bundle.file, 1)
            return bundle
        root = self._read(bundle.file)
        if root is None:
            return bundle
        if _GLOB_CHARACTERS.intersection(bundle.folder):
            self._refuse("its folder's path holds one of * ? [ ] ^", bundle.file, 1)
        config: Value | None = root
        for file in self._includes(root):
            included = self._read(file)
            if included is None:
                continue
            ignored = included.mapping.pop("include", None)
            if ignored is not None:
                bundle.problems.append(
                    f"{file}:{ignored.line}: an include: in an included file is not followed, "
                    "as the Databricks CLI does not follow it"
                )
            if shares_settings(included):
                bundle.settings.append(file)
            self._unique_resources(config, included)
            try:
                config = merge(config, included)
            except MergeError as error:
                self._refuse(error.reason, error.file, error.line)
                break
            except RecursionError:
                self._limit("the files are nested too deeply to merge", file, 1)
                break
        assert config is not None  # the root's mapping, with mappings merged over it
        config.mapping.pop("include", None)
        self._environments(config)
        self._defined(config)
        self._hidden(config)
        bundle.config = self._target(config)
        name = config.get("bundle", "name")
        text = name.text if name is not None else None
        bundle.name = text if text and "${" not in text else None
        return bundle

    # Files

    def _read(self, file: str) -> Value | None:
        """A file's top-level mapping, or None with what stopped it said."""
        full = os.path.join(self.space, *file.split("/"))
        real = resolve_inside(full, self.space)
        if real is None or not is_regular_file(real):
            self.bundle.problems.append(f"{file} could not be read")
            return None
        try:
            size = os.path.getsize(real)
        except OSError:
            self.bundle.problems.append(f"{file} could not be read")
            return None
        if size > FILE_SIZE_CAP:
            why = f"the file is over {FILE_SIZE_CAP // 2**20} MB, and was not read"
            self._limit(why, file, 1)
            return None
        if not self.budget.allows():
            why = (
                f"the workspace's bundles have over {self.budget.megabytes} MB of files, and "
                "this one was not read"
            )
            self._limit(why, file, 1)
            return None
        data = read_capped(full, FILE_SIZE_CAP, self.space)
        if data is None:  # replaced or grown since
            self.bundle.problems.append(f"{file} could not be read")
            return None
        self.budget.spend(len(data))
        self.bundle.hashes[file] = hashlib.sha256(data).hexdigest()
        self.bundle.files.append(file)  # includes are unique, and never the root
        try:
            node = safe_yaml.compose(data, MAX_VALUES, core=True)
            value = from_yaml(node, file) if node is not None else Value({}, file, 1)
        except (safe_yaml.YAMLTooLarge, safe_yaml.YAMLTooDeep) as error:
            self._limit(str(error), file, 1)
            return None
        except yaml.YAMLError as error:
            mark = getattr(error, "problem_mark", None) or getattr(error, "context_mark", None)
            problem = " ".join(str(getattr(error, "problem", None) or error).split())[:200]
            line = mark.line + 1 if mark is not None else 1
            self._unknown(
                UnknownCategory.SYNTAX_ERROR, f"the YAML cannot be parsed: {problem}", file, line
            )
            return None
        if value.value is None:  # a file with nothing in it but comments
            return Value({}, file, 1)
        if not isinstance(value.value, dict):
            self._refuse("the file is not a mapping of settings", file, value.line)
            return None
        return value

    def _includes(self, root: Value) -> list[str]:
        """The files the root file includes, relative to the workspace, in the order the CLI
        reads them."""
        bundle = self.bundle
        entries = root.get("include")
        if entries is None or not isinstance(entries.value, list):
            return []
        base = os.path.join(self.space, *bundle.folder.split("/"))
        # Relative to the bundle's folder, as the CLI keeps them apart; root files never count
        seen = set(ROOT_FILES)
        out: list[str] = []
        for entry in entries.items:
            pattern = entry.text
            if pattern is None:
                continue
            if pattern.startswith("/"):
                self._refuse(f"{pattern}: includes must be relative paths", entry.file, entry.line)
                return out
            leads = posixpath.normpath(posixpath.join(bundle.folder, pattern))
            if leads == ".." or leads.startswith("../"):
                why = f"the include {pattern} names files outside the workspace, which are not read"
                self._unknown(UnknownCategory.NOT_LITERAL, why, entry.file, entry.line)
                continue
            try:
                matches = sorted(go_glob(base, pattern, self.space, self.spend))
            except BadPattern as error:
                self._refuse(
                    f"the include {pattern} is not a pattern: {error}", entry.file, entry.line
                )
                return out
            except TooMuchWork:
                why = f"matching the include {pattern} would take more work than the reader's limit"
                self._limit(why, entry.file, entry.line)
                return out
            if not matches and not set("*?[").intersection(pattern):
                named = os.path.join(base, *posixpath.normpath(pattern).split("/"))
                # Whether a link on the way leads out, before anything there is looked at: on
                # Windows a link to a share connects to it (12.3)
                if resolve_inside(named, self.space) is None or os.path.lexists(named):
                    why = f"the include {pattern} leads out of the workspace, and is not read"
                    self._unknown(UnknownCategory.NOT_LITERAL, why, entry.file, entry.line)
                    continue
                why = f"{pattern} defined in 'include' section does not match any files"
                self._refuse(why, entry.file, entry.line)
                return out
            for match in matches:
                if match in seen:
                    continue
                seen.add(match)
                if posixpath.splitext(match)[1] not in INCLUDE_EXTENSIONS:
                    why = f"{match}: an included file must be YAML or JSON"
                    self._refuse(why, entry.file, entry.line)
                    return out
                if len(out) >= MAX_INCLUDED:
                    why = f"the bundle includes over {MAX_INCLUDED} files; the rest were not read"
                    self._limit(why, entry.file, entry.line)
                    return out
                out.append(posixpath.normpath(posixpath.join(bundle.folder, match)))
        return out

    def _unique_resources(self, config: Value | None, included: Value) -> None:
        """One resource key defined in two files is refused, whatever the types of resource."""
        defined: dict[str, Value] = {}
        resources = config.get("resources") if config is not None else None
        for kind in resources.mapping.values() if resources is not None else ():
            for key, value in kind.mapping.items():
                defined.setdefault(key, value)
        more = included.get("resources")
        for kind in more.mapping.values() if more is not None else ():
            for key, value in kind.mapping.items():
                if key in defined:
                    first = defined[key]
                    why = (
                        f"the resource {key} is defined in {first.file}:{first.line} and again "
                        "here: one key may define one resource"
                    )
                    self._refuse(why, value.file, value.line)

    # The configuration

    def _environments(self, config: Value) -> None:
        """``environments:``, the old name of ``targets:``."""
        environments = config.mapping.get("environments")
        if environments is None:
            return
        if "targets" in config.mapping:
            why = "it has both environments: and targets:, and environments: is their old name"
            self._refuse(why, environments.file, environments.line)
            del config.mapping["environments"]
            return
        config.mapping["targets"] = config.mapping.pop("environments")

    def _defined(self, config: Value) -> None:
        """The top level's variables: one written with nothing is defined, with no default; one
        that is not a mapping the CLI ignores, so it is not defined at all."""
        variables = config.get("variables")
        for name, value in list(variables.mapping.items()) if variables is not None else ():
            if value.value is None:
                variables.mapping[name] = Value({}, value.file, value.line)
            elif not isinstance(value.value, dict):
                del variables.mapping[name]
                self.bundle.problems.append(
                    f"{value.file}:{value.line}: the variable {name} is not a mapping, so the "
                    "Databricks CLI ignores it"
                )

    def _hidden(self, config: Value) -> None:
        """What the CLI runs to make or change the configuration, which the reader never runs."""
        python = config.get("python")
        experimental = config.get("experimental")
        old = experimental.get("python") if experimental is not None else None
        for where in (python, old):
            if where is not None and any(_set(where.get(key)) for key in _PYTHON):
                why = (
                    "resources or mutators defined in Python (databricks-bundles) are not read: "
                    "they are known only when the Databricks CLI runs them"
                )
                self._unknown(UnknownCategory.NOT_FOLLOWED, why, where.file, where.line)
                break
        pydabs = experimental.get("pydabs", "enabled") if experimental is not None else None
        if pydabs is not None and pydabs.value is True:
            why = "experimental.pydabs is no longer supported: python: takes its place"
            self._refuse(why, pydabs.file, pydabs.line)
        preinit = experimental.get("scripts", "preinit") if experimental is not None else None
        if preinit is not None and _set(preinit):
            why = (
                "a preinit script runs before the bundle is loaded, and can change it; it is not "
                "run, so what it changes is not read"
            )
            self._unknown(UnknownCategory.NOT_FOLLOWED, why, preinit.file, preinit.line)

    def _target(self, config: Value) -> Value:
        """The configuration with the target the CLI would choose merged over it (D-o)."""
        bundle = self.bundle
        targets = config.mapping.pop("targets", None)
        chosen = targets.mapping if targets is not None else {}
        bundle.targets = list(chosen)
        for target in chosen.values():
            self._shorthands(target)
        if not chosen:
            bundle.target = DEFAULT_TARGET
            return self._apply(config, Value({}, bundle.file, 1), DEFAULT_TARGET)
        if len(chosen) == 1:
            ((name, target),) = chosen.items()
            bundle.target = name
            return self._apply(config, target, name)
        marked = [name for name, t in chosen.items() if _is_true(t.get("default"))]
        if len(marked) == 1:
            bundle.target = marked[0]
            return self._apply(config, chosen[marked[0]], marked[0])
        names = ", ".join(chosen)
        bundle.no_target = (
            f"none of its targets ({names}) is marked default: true"
            if not marked
            else f"more than one of its targets is marked default: true ({', '.join(marked)})"
        )
        bundle.only_in_targets = _only_in_targets(config, chosen)
        for setting in FILES_SETTINGS:
            setters = [name for name, target in chosen.items() if target.get(*setting) is not None]
            if setters:
                bundle.set_by_targets[".".join(setting)] = setters
        self._resources_only_in_targets(config, chosen)
        return config

    def _resources_only_in_targets(self, config: Value, targets: dict[str, Value]) -> None:
        """A job or pipeline only targets define, when no target is read, is not read: an
        unknown that names its targets, where the first of them defines it (D-o)."""
        resources = config.get("resources")
        for kind in ("jobs", "pipelines"):
            done: set[str] = set()
            for target in targets.values():
                defines = target.get("resources", kind)
                for key, value in defines.mapping.items() if defines is not None else ():
                    top = resources.get(kind, key) if resources is not None else None
                    if key in done or top is not None:
                        continue
                    done.add(key)
                    names = ", ".join(self.bundle.only_in_targets[f"resources.{kind}.{key}"])
                    self._unknown(
                        UnknownCategory.NOT_LITERAL,
                        f"the {kind[:-1]} {key} is defined only by the targets {names}, and the "
                        f"Databricks CLI picks none of them: {self.bundle.no_target}",
                        value.file,
                        value.line,
                    )

    def _shorthands(self, target: Value) -> None:
        """A target's variable written as its value alone is its default."""
        variables = target.get("variables")
        for name, value in list(variables.mapping.items()) if variables is not None else ():
            full = isinstance(value.value, dict) and set(value.value) in _FULL_VARIABLE
            if not full:
                variables.mapping[name] = Value({"default": value}, value.file, value.line)

    def _apply(self, config: Value, target: Value, name: str) -> Value:
        """``target`` merged over ``config``, as ``MergeTargetOverrides`` merges it."""
        top = config.mapping
        try:
            for section in _MERGED:
                merged = merge(top.get(section), target.mapping.get(section))
                if merged is not None:
                    top[section] = merged
        except MergeError as error:
            self._refuse(error.reason, error.file, error.line)
        except RecursionError:
            self._limit("the target is nested too deeply to merge", target.file, target.line)
        self._variables(config, target)
        if "run_as" in target.mapping:
            top["run_as"] = target.mapping["run_as"]
        at = target  # at the target's key: where the review says which target was read
        section = top.setdefault("bundle", Value({}, at.file, at.line))
        if not isinstance(section.value, dict):
            section = top["bundle"] = Value({}, at.file, at.line)
        for key, into in _INTO_BUNDLE:
            if key in target.mapping:
                section.mapping[into] = target.mapping[key]
        if "git" in target.mapping:
            try:
                git = merge(section.mapping.get("git"), target.mapping["git"])
            except MergeError as error:
                self._refuse(error.reason, error.file, error.line)
            else:
                assert git is not None  # merged with a value, never None
                section.mapping["git"] = git
        section.mapping["target"] = Value(name, at.file, at.line)
        section.mapping["environment"] = Value(name, at.file, at.line)
        return config

    def _variables(self, config: Value, target: Value) -> None:
        """Each of the target's variables gives its default or its lookup, either taking the
        other's place; one the top level does not define is refused."""
        mine = target.get("variables")
        if mine is None:
            return
        defined = config.get("variables")
        for name, value in mine.mapping.items():
            variable = defined.mapping.get(name) if defined is not None else None
            if variable is None or not isinstance(variable.value, dict):
                why = f"variable {name} is not defined but is assigned a value"
                self._refuse(why, value.file, value.line)
                continue
            for key, other in (("default", "lookup"), ("lookup", "default")):
                if key in value.mapping:
                    variable.mapping[key] = value.mapping[key]
                    variable.mapping.pop(other, None)

    # What the scan says

    def _unknown(self, category: UnknownCategory, reason: str, file: str, line: int) -> None:
        self.bundle.unknowns.append(
            {"category": category.value, "reason": reason, "file": file, "line": line}
        )

    def _limit(self, reason: str, file: str, line: int) -> None:
        self._unknown(UnknownCategory.LIMIT, reason, file, line)

    def _refuse(self, reason: str, file: str, line: int) -> None:
        """What the CLI refuses: the bundle cannot be deployed as it is."""
        self.bundle.refused.append(reason)
        self._unknown(UnknownCategory.SYNTAX_ERROR, f"{REFUSED}: {reason}", file, line)


def _set(value: Value | None) -> bool:
    """Whether a setting is given: not missing, null or empty."""
    return value is not None and value.value not in (None, "", [], {})


def _is_true(value: Value | None) -> bool:
    return value is not None and value.value is True


def _only_in_targets(config: Value, targets: dict[str, Value]) -> dict[str, list[str]]:
    """What only the targets set, when no target is read: a variable's default or lookup that the
    top level does not give, and a resource the top level does not define."""
    out: dict[str, list[str]] = {}
    variables = config.get("variables")
    resources = config.get("resources")
    for name, target in targets.items():
        mine = target.get("variables")
        for variable, value in mine.mapping.items() if mine is not None else ():
            top = variables.get(variable) if variables is not None else None
            given = top is not None and any(_set(top.get(k)) for k in ("default", "lookup"))
            if not given and any(k in value.mapping for k in ("default", "lookup")):
                out.setdefault(f"var.{variable}", []).append(name)
        defines = target.get("resources")
        for kind, keys in defines.mapping.items() if defines is not None else ():
            for key in keys.mapping:
                if resources is None or resources.get(kind, key) is None:
                    out.setdefault(f"resources.{kind}.{key}", []).append(name)
    return out


def shares_settings(included: Value) -> bool:
    """Whether an included file sets what any of the bundle's jobs and pipelines can use: a
    top-level key other than ``resources``, such as ``variables`` or ``targets``, or a resource
    other than a job or pipeline (LP-07ti). Such a file is the bundle's settings as well as the
    file of the jobs and pipelines it defines."""
    for key, value in included.mapping.items():
        if key != "resources":
            return True
        if any(kind not in _OWN_RESOURCES for kind in value.mapping):
            return True
    return False
