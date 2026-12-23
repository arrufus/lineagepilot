"""A dbt project's manifest, written from its files, for scoring the readers that link to the
dbt graph (tasks 9.9 and 10.9; ``score.py`` runs them).

The BI readers link what their files name to the relations, columns and ``meta`` of the manifest
the user's dbt writes, and the pipeline readers of Phase 10 link a dbt command to the nodes it
selects there. Most repositories in their corpora commit none, and dbt is never run on
them: a repository's files are read as text and syntax only. So the scorer gives each dbt project
the manifest ``dbt parse`` would write, as far as the files show, and indexes it as the extension
does (``index_project``). This module is the scorer's, not a reader's. It decides no link itself,
and the readers' hashes do not cover it.

The repository's entry in ``corpus/<tool>/targets.json`` names, for each dbt project, either a
committed manifest to use as it is, or what the files cannot say:

- ``adapter``: the warehouse's dbt adapter;
- ``database`` and ``schema``: the target's;
- ``schema_rule``: ``default``, dbt's own ``<target schema>_<custom schema>``; ``custom``, a
  project's generate_schema_name that uses a custom schema as it is; or ``target``, one that
  ignores it and always gives the target's schema;
- ``jinja``: the value of each Jinja expression the project's configs use, worked out by hand;
- ``source``: where each value was found.

Each value was recorded from the repository's own files before any reader was run on it.

What is written, by dbt's rules:

- models (``.sql`` and ``.py`` under the model paths), seeds (``.csv`` under the seed paths) and
  snapshots (``{% snapshot %}`` blocks under the snapshot paths, and those YAML defines with a
  ``relation``). A disabled node is left out, as dbt leaves it out of ``nodes``;
- their configs: dbt_project.yml's folders, then the YAML properties, then ``config()`` in the
  file, the last winning. Tags add up, and ``meta`` merges;
- their YAML columns, with data types, descriptions and ``meta``, and the node's ``meta``. dbt
  1.10 and later mirror ``meta`` into ``config.meta``, for nodes and columns, and so does this;
- sources, with their tables, identifiers and columns;
- each relation's name, from the target, the configs and the schema rule, quoted as the adapter
  quotes it;
- edges from literal ``ref()`` and ``source()`` calls;
- tests, each with the nodes it depends on, as ``dbt test`` runs those of the nodes it selects:
  generic ones from the YAML of models, seeds, snapshots and sources, with the ``ref()`` and
  ``source()`` calls in their arguments; singular ones from the test paths; and unit tests;
- the YAML selectors of ``selectors.yml``.

Jinja is never rendered. An expression is looked up, by its text, in the entry's ``jinja``; one
that is not there is not literal, the config it sets keeps its default, and a note says so. A
package the project installs from its own repository (``local:``) is written with it, as dbt writes
it: its configs are its own, with the project's for it last. Other packages are not installed, so
their models are absent, as in the stand-in manifest.
"""

from __future__ import annotations

import ast
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from lineagepilot_core.parsers import safe_yaml

SCHEMA_URL = "https://schemas.getdbt.com/dbt/manifest/v12.json"
# What this writes is not any dbt's: the version says so
DBT_VERSION = "0.0.0+corpus-files"
FILE_CAP = 4 * 1024 * 1024
SKIP_DIRS = frozenset(
    {
        "target",
        "dbt_packages",
        "dbt_modules",
        "dbt_internal_packages",
        "logs",
        "node_modules",
        "__pycache__",
        ".venv",
        "venv",
    }
)
# Configs that add up through the folders, the YAML and the file, rather than being replaced
_TAGS, _META = "tags", "meta"
# The configs a key without "+" in dbt_project.yml can be, when its value is not a folder
_CONFIG_KEYS = frozenset(
    {
        "materialized",
        "enabled",
        "schema",
        "database",
        "alias",
        "tags",
        "meta",
        "docs",
        "persist_docs",
        "full_refresh",
        "grants",
        "contract",
        "group",
        "access",
        "pre-hook",
        "post-hook",
        "on_schema_change",
        "unique_key",
        "incremental_strategy",
        "sql_header",
        "quoting",
        "column_types",
        "event_time",
        "target_schema",
        "target_database",
        "strategy",
    }
)
# What some adapters call the database and the schema: dbt reads these as the same configs, in
# every config and in a source's YAML (its credentials' translate_aliases)
_ALIASES = {
    "bigquery": {
        "project": "database",
        "dataset": "schema",
        "target_project": "target_database",
        "target_dataset": "target_schema",
    },
    "databricks": {"catalog": "database"},
}
_BACKTICK_ADAPTERS = frozenset({"bigquery", "databricks", "spark"})
_UNQUOTED_ADAPTERS = frozenset({"snowflake"})
_REF = re.compile(
    r"""\bref\(\s*(['"])([^'"]+)\1\s*(?:,\s*(['"])([^'"]+)\3\s*)?(?:,\s*v(?:ersion)?\s*=\s*['"]?([\w.]+)['"]?\s*)?\)"""
)
_SOURCE = re.compile(r"""\bsource\(\s*(['"])([^'"]+)\1\s*,\s*(['"])([^'"]+)\3\s*\)""")
_CONFIG_CALL = re.compile(r"\bconfig\s*\(")
_SNAPSHOT = re.compile(r"\{%-?\s*snapshot\s+(\w+)\s*-?%\}(.*?)\{%-?\s*endsnapshot\s*-?%\}", re.S)
_JINJA_COMMENT = re.compile(r"\{#.*?#\}", re.S)
_JINJA_OPEN = re.compile(r"\{\{|\{%")
# A generic test's definition, which is a macro and no test of its own
_TEST_BLOCK = re.compile(r"\{%-?\s*(?:data_)?test\s+\w+")
# What a test's YAML sets beside its arguments
_TEST_CONFIGS = frozenset(
    {
        "alias",
        "config",
        "database",
        "description",
        "enabled",
        "error_if",
        "fail_calc",
        "limit",
        "meta",
        "name",
        "schema",
        "severity",
        "store_failures",
        "store_failures_as",
        "tags",
        "test_name",
        "warn_if",
        "where",
    }
)
_SPACE = re.compile(r"\s+")
_LINE_END = re.compile(r"[ \t]+(?=\r?$)", re.M)


class NotLiteral:
    """A value the files give only as Jinja, which no entry worked out."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return f"NotLiteral({self.text!r})"


def jinja_key(text: str) -> str:
    """An expression as the entry's ``jinja`` names it: its text, with runs of space as one."""
    return _SPACE.sub(" ", text.strip())


# Reading the files


def _read(path: Path) -> str:
    try:
        if not path.is_file() or path.is_symlink() or path.stat().st_size > FILE_CAP:
            return ""
        return path.read_bytes().decode("utf-8", errors="replace")
    except OSError:
        return ""


def _yaml(path: Path, notes: list[str], root: Path) -> Any:
    try:
        # A tab at a line's end is nothing to libyaml, which dbt reads YAML with, and an error to
        # PyYAML's own scanner
        return safe_yaml.load(_LINE_END.sub("", _read(path)))
    except Exception as exc:  # untrusted input: one file lost, never the manifest
        notes.append(f"YAML not read ({path.relative_to(root).as_posix()}): {type(exc).__name__}")
        return None


def _walk(base: Path, suffixes: tuple[str, ...]) -> list[Path]:
    found = []
    if not base.is_dir():
        return found
    for dirpath, dirnames, filenames in os.walk(base):
        dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS and not d.startswith("."))
        for name in sorted(filenames):
            if name.lower().endswith(suffixes):
                path = Path(dirpath) / name
                if not path.is_symlink():
                    found.append(path)
    return found


def _list(value: Any) -> list[Any]:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def _dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _merged(base: dict[str, Any], over: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for key, value in over.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = _merged(out[key], value)
        else:
            out[key] = value
    return out


# Values: literal, worked out by hand, or not literal


class Values:
    """Turns what a project writes into values, with the entry's worked-out Jinja."""

    def __init__(self, entry: dict[str, Any], notes: list[str]) -> None:
        self.jinja = {jinja_key(k): v for k, v in _dict(entry.get("jinja")).items()}
        target = {
            "name": entry.get("target_name"),
            "database": entry.get("database"),
            "schema": entry.get("schema"),
            "project": entry.get("database"),
            "dataset": entry.get("schema"),
        }
        # The target's own fields are not Jinja to work out: the entry gives them
        for field, value in target.items():
            if value is not None:
                for text in (f"{{{{ target.{field} }}}}", f"{{{{target.{field}}}}}"):
                    self.jinja.setdefault(jinja_key(text), value)
        self.notes = notes
        self.unknown: set[str] = set()

    def value(self, raw: Any) -> Any:
        """A YAML value: strings holding Jinja are looked up."""
        if isinstance(raw, str) and ("{{" in raw or "{%" in raw):
            return self.text(raw)
        if isinstance(raw, dict):
            return {k: self.value(v) for k, v in raw.items()}
        if isinstance(raw, list):
            return [self.value(v) for v in raw]
        return raw

    def text(self, text: str) -> Any:
        key = jinja_key(text)
        if key in self.jinja:
            return self.jinja[key]
        if key not in self.unknown:
            self.unknown.add(key)
            self.notes.append(f"not literal, and not worked out: {key[:200]}")
        return NotLiteral(key)


def _python_value(node: ast.AST, source: str, values: Values) -> Any:
    """A config() argument: a literal, Jinja's true/false/none, or else its text looked up."""
    if isinstance(node, ast.Constant) and isinstance(node.value, (str, int, float, type(None))):
        return node.value
    if isinstance(node, ast.Name) and node.id.lower() in ("true", "false", "none"):
        return {"true": True, "false": False, "none": None}[node.id.lower()]
    if isinstance(node, (ast.List, ast.Tuple)):
        return [_python_value(e, source, values) for e in node.elts]
    if isinstance(node, ast.Dict):
        out = {}
        for k, v in zip(node.keys, node.values, strict=True):
            key = _python_value(k, source, values) if k is not None else None
            if isinstance(key, str):
                out[key] = _python_value(v, source, values)
        return out
    text = ast.get_source_segment(source, node) or ""
    return values.text("{{ " + text + " }}")


def _jinja_of(text: str) -> str:
    """A SQL file's Jinja alone, without its comments: dbt reads a call nowhere else, so one that
    a plain SQL comment only mentions is none. Quotes are respected: a hook often holds Jinja of
    its own."""
    text = _JINJA_COMMENT.sub("", text)
    found, i = [], 0
    while (opening := _JINJA_OPEN.search(text, i)) is not None:
        closing = "}}" if opening.group() == "{{" else "%}"
        i, quote = opening.end(), None
        while i < len(text) and (quote or not text.startswith(closing, i)):
            if quote:
                if text[i] == "\\":
                    i += 1
                elif text[i] == quote:
                    quote = None
            elif text[i] in "'\"":
                quote = text[i]
            i += 1
        found.append(text[opening.start() : i + 2])
        i += 2
    return "\n".join(found)


def _call_body(text: str, start: int) -> str | None:
    """The text between ``(`` at ``start`` and its closing ``)``, quotes respected."""
    depth, i, quote = 0, start, None
    while i < len(text):
        c = text[i]
        if quote:
            if c == "\\":
                i += 1
            elif c == quote:
                quote = None
        elif c in "'\"":
            quote = c
        elif c in "([{":
            depth += 1
        elif c in ")]}":
            depth -= 1
            if depth == 0:
                return text[start + 1 : i]
        i += 1
    return None


def _split_top(body: str) -> list[str]:
    parts, depth, quote, current = [], 0, None, []
    i = 0
    while i < len(body):
        c = body[i]
        if quote:
            if c == "\\" and i + 1 < len(body):
                current.append(c + body[i + 1])
                i += 2
                continue
            if c == quote:
                quote = None
        elif c in "'\"":
            quote = c
        elif c in "([{":
            depth += 1
        elif c in ")]}":
            depth -= 1
        elif c == "," and depth == 0:
            parts.append("".join(current))
            current = []
            i += 1
            continue
        current.append(c)
        i += 1
    if "".join(current).strip():
        parts.append("".join(current))
    return parts


def file_configs(text: str, values: Values) -> dict[str, Any]:
    """What a file's ``config(...)`` calls set, read as syntax, never run."""
    found: dict[str, Any] = {}
    for match in _CONFIG_CALL.finditer(text):
        body = _call_body(text, match.end() - 1)
        if body is None:
            continue
        for part in _split_top(body):
            name, sep, raw = part.partition("=")
            name = name.strip()
            if not sep or not name.isidentifier():
                continue
            raw = raw.strip()
            try:
                tree = ast.parse(raw, mode="eval")
                value = _python_value(tree.body, raw, values)
            except SyntaxError:
                value = values.text("{{ " + raw + " }}")
            _set(found, name, value)
    return found


def _set(config: dict[str, Any], key: str, value: Any) -> None:
    if key == _TAGS:
        tags = [t for t in _list(value) if isinstance(t, str)]
        config[_TAGS] = list(dict.fromkeys(_list(config.get(_TAGS)) + tags))
    elif key == _META and isinstance(value, dict):
        config[_META] = _merged(_dict(config.get(_META)), value)
    else:
        config[key] = value


def _apply(config: dict[str, Any], over: dict[str, Any]) -> dict[str, Any]:
    out = dict(config)
    for key, value in over.items():
        _set(out, key, value)
    return out


def folder_config(tree: Any, parts: list[str], values: Values) -> dict[str, Any]:
    """dbt_project.yml's configs for a node at ``parts``: its project, its folders, its name."""
    config: dict[str, Any] = {}
    node = tree
    for depth in range(len(parts) + 1):
        if not isinstance(node, dict):
            break
        for key, value in node.items():
            if not isinstance(key, str):
                continue
            name = key[1:] if key.startswith("+") else key
            if key.startswith("+") or (name in _CONFIG_KEYS and not isinstance(value, dict)):
                _set(config, name, values.value(value))
        if depth < len(parts):
            node = node.get(parts[depth])
    return config


# Relations


def quoted(adapter: str, parts: list[str]) -> str:
    if adapter in _BACKTICK_ADAPTERS:
        return ".".join(f"`{p}`" for p in parts)
    if adapter in _UNQUOTED_ADAPTERS:
        return ".".join(parts)
    return ".".join(f'"{p}"' for p in parts)


def _literal(value: Any) -> str | None:
    if isinstance(value, NotLiteral) or value is None:
        return None
    text = str(value).strip()
    return text or None


class Target:
    def __init__(self, entry: dict[str, Any]) -> None:
        self.adapter = str(entry["adapter"])
        self.database = entry.get("database")
        self.schema = entry.get("schema")
        self.rule = entry.get("schema_rule", "default")
        if self.rule not in ("default", "custom", "target"):
            raise ValueError(f"schema_rule {self.rule!r} is not 'default', 'custom' or 'target'")

    def schema_for(self, custom: Any) -> str | None:
        custom = _literal(custom)
        if custom is None or self.rule == "target":
            return self.schema
        if self.rule == "custom" or self.schema is None:
            return custom
        return f"{self.schema}_{custom}"

    def named(self, configs: dict[str, Any]) -> dict[str, Any]:
        """Configs with the adapter's own names for the database and the schema as dbt's."""
        aliases = _ALIASES.get(self.adapter, {})
        return {aliases.get(key, key): value for key, value in configs.items()}

    def relation(self, database: str | None, schema: str | None, name: str) -> str:
        return quoted(self.adapter, [p for p in (database, schema, name) if p])


# The manifest


@dataclass
class Package:
    """A dbt project's nodes and sources, with what is left to write once every package's are
    known: what they depend on, and the tests."""

    name: str
    folder: Path
    project: dict[str, Any]
    found: dict[tuple[str, str], dict[str, Any]]
    nodes: dict[str, dict[str, Any]]
    sources: dict[str, list[dict[str, Any]]]  # each source's YAML entries, in order
    written_sources: dict[str, dict[str, Any]]
    unit_tests: list[tuple[dict[str, Any], str]]
    in_folders: dict[str, list[str]]  # each YAML file's folders, for its tests' fqn


def write_manifest(
    project_dir: Path, entry: dict[str, Any], root: Path | None = None
) -> tuple[dict[str, Any], list[str]]:
    """The manifest dbt parse would write for the project, as far as its files show, and notes
    on what they could not show. ``root`` is the repository, which local packages must be in."""
    notes: list[str] = []
    values = Values(entry, notes)
    target = Target(entry)
    packages: list[Package] = []
    installed = []
    waiting = [project_dir]
    while waiting:
        folder = waiting.pop(0)
        if folder.resolve() in installed:
            continue
        installed.append(folder.resolve())
        top = packages[0].project if packages else None
        packages.append(_package(folder, values, target, notes, top))
        waiting += _local_packages(folder, root or project_dir, notes)
    if (project_dir / "selectors.yml").is_file():
        selectors = _selectors(project_dir, notes, values)
    else:
        selectors = {}

    nodes: dict[str, dict[str, Any]] = {}
    manifest_sources: dict[str, dict[str, Any]] = {}
    unit_tests: dict[str, dict[str, Any]] = {}
    for package in packages:
        nodes.update(package.nodes)
        manifest_sources.update(package.written_sources)
    for package in packages:
        # A name is the package's own node first, then the project's, then any other's
        order = [package, *(p for p in packages if p is not package)]
        depends_on = _Dependencies(order)
        by_id = {f["unique_id"]: f for f in package.found.values() if "unique_id" in f}
        for node in package.nodes.values():
            found = by_id[node["unique_id"]]
            node["depends_on"]["nodes"] = depends_on(found["refs"], found["sources"])
        nodes.update(_tests(package, depends_on, values))
        unit_tests.update(_unit_tests(package))
    manifest = {
        "metadata": {
            "dbt_schema_version": SCHEMA_URL,
            "dbt_version": DBT_VERSION,
            "generated_at": None,
            "project_name": packages[0].name,
            "adapter_type": target.adapter,
        },
        "nodes": nodes,
        "sources": manifest_sources,
        "exposures": {},
        "metrics": {},
        "semantic_models": {},
        "saved_queries": {},
        "unit_tests": unit_tests,
        "selectors": selectors,
        "disabled": {},
        "parent_map": {uid: n["depends_on"]["nodes"] for uid, n in {**nodes, **unit_tests}.items()},
    }
    return manifest, notes


class _Dependencies:
    """The nodes that ``ref()`` and ``source()`` calls name, of those written."""

    def __init__(self, packages: list[Package]) -> None:
        self.packages = packages
        # A versioned model's latest version, by package and name
        self.latest = {
            (p.name, n["name"]): n["latest_version"]
            for p in packages
            for n in p.nodes.values()
            if "latest_version" in n
        }

    def __call__(
        self, refs: list[tuple[str, str | None, str | None]], tables: list[tuple[str, str]]
    ) -> list[str]:
        deps = [self._ref(name, package, version) for name, package, version in refs]
        deps += [self._source(source, table) for source, table in tables]
        return list(dict.fromkeys(d for d in deps if d is not None))

    def _ref(self, name: str, package: str | None, version: str | None = None) -> str | None:
        for found in self.packages:
            if package not in (None, found.name):
                continue
            for kind in ("model", "seed", "snapshot"):
                if version is None and (uid := f"{kind}.{found.name}.{name}") in found.nodes:
                    return uid
            # A versioned model: the version named, or else its latest
            v = version if version is not None else self.latest.get((found.name, name))
            if v is not None and (uid := f"model.{found.name}.{name}.v{v}") in found.nodes:
                return uid
        return None

    def _source(self, source: str, table: str) -> str | None:
        ids = [(p, f"source.{p.name}.{source}.{table}") for p in self.packages]
        return next((uid for p, uid in ids if uid in p.written_sources), None)


def _version_order(v: Any) -> tuple[int, float, str]:
    """dbt compares versions as numbers when both are, and as text otherwise."""
    try:
        return (0, float(v), "")
    except (TypeError, ValueError):
        return (1, 0.0, str(v))


def _patch_versions(
    found: dict[tuple[str, str], dict[str, Any]],
    item: dict[str, Any],
    patch_path: str,
    rel: str,
    notes: list[str],
) -> None:
    """A model's versions, as dbt's parser makes them: each version is the model file named
    ``defined_in``, or ``<name>_v<v>``, or for the latest version ``<name>`` itself, given the
    model's YAML with the version's over it. A version with no file is left out, as dbt warns."""
    model = item["name"]
    versions = [v for v in _list(item.get("versions")) if isinstance(v, dict) and "v" in v]
    if not versions:
        return
    latest = item.get("latest_version")
    if latest is None:
        latest = max((v["v"] for v in versions), key=_version_order)
    shared = {k: v for k, v in item.items() if k not in ("versions", "latest_version")}
    for version in versions:
        v = version["v"]
        defined_in = version.get("defined_in")
        file = defined_in if isinstance(defined_in, str) else f"{model}_v{v}"
        node = found.get(("model", file))
        if node is None and str(v) == str(latest):
            node = found.get(("model", model))
        if node is None or "version" in node:
            notes.append(
                f"model {model}'s version {v} has no file of its own, so it is not written"
            )
            continue
        own = {k: x for k, x in version.items() if k not in ("v", "defined_in")}
        apart = ("columns", "tests", "data_tests")
        yaml = _merged(shared, {k: x for k, x in own.items() if k not in apart})
        named = {
            c["name"]: c for c in _list(own.get("columns")) if isinstance(c, dict) and "name" in c
        }
        yaml["columns"] = [
            named.pop(c["name"], c) if isinstance(c, dict) and "name" in c else c
            for c in _list(shared.get("columns"))
        ] + list(named.values())
        for key in ("tests", "data_tests"):
            if own.get(key) is not None:
                yaml[key] = _list(shared.get(key)) + _list(own.get(key))
        node.update(version=v, model=model, latest_version=latest, yaml=yaml)
        node.update(patch_path=patch_path, yaml_file=rel)


def _local_packages(project_dir: Path, root: Path, notes: list[str]) -> list[Path]:
    """The packages a project installs from its own repository."""
    found = []
    for file in ("packages.yml", "dependencies.yml"):
        listed = _list(_dict(_yaml(project_dir / file, notes, project_dir)).get("packages"))
        for item in listed:
            local = _dict(item).get("local")
            if not isinstance(local, str):
                notes.append(f"{file} installs a package whose models are not written: {item}")
                continue
            folder = (project_dir / local).resolve()
            marker = folder / "dbt_project.yml"
            if folder.is_relative_to(root.resolve()) and marker.is_file():
                found.append(folder)
            else:
                notes.append(f"{file}: the local package {local!r} is not in the repository")
    return found


def _package(
    project_dir: Path,
    values: Values,
    target: Target,
    notes: list[str],
    installed_by: dict[str, Any] | None,
) -> Package:
    """A project's nodes and sources. ``installed_by``: the dbt_project.yml of the project that
    installs it, whose configs for it come last."""
    project = _dict(_yaml(project_dir / "dbt_project.yml", notes, project_dir))
    name = project.get("name") if isinstance(project.get("name"), str) else project_dir.name
    paths = {
        "model": _list(project.get("model-paths") or project.get("source-paths") or ["models"]),
        "seed": _list(project.get("seed-paths") or project.get("data-paths") or ["seeds"]),
        "snapshot": _list(project.get("snapshot-paths") or ["snapshots"]),
    }
    yaml_paths = (
        paths["model"]
        + paths["seed"]
        + paths["snapshot"]
        + _list(project.get("analysis-paths") or ["analyses"])
        + _list(project.get("macro-paths") or ["macros"])
        + _list(project.get("test-paths") or ["tests"])
    )
    trees = {kind: _dict(project.get(f"{kind}s")) for kind in ("model", "seed", "snapshot")}
    over = {
        kind: _dict((installed_by or {}).get(f"{kind}s"))
        for kind in ("model", "seed", "snapshot", "source")
    }
    sources_tree = _dict(project.get("sources"))

    # Each node: (kind, name, file, folders, file's config, refs, sources)
    found: dict[tuple[str, str], dict[str, Any]] = {}

    def add(kind: str, node: str, file: Path, folders: list[str], text: str, own: dict) -> None:
        key = (kind, node)
        if key in found:
            notes.append(f"{kind} {node} is defined twice; the first is kept")
            return
        refs, tables = _calls(text)
        found[key] = {
            "kind": kind,
            "name": node,
            "file": file.relative_to(project_dir).as_posix(),
            "folders": folders,
            "own": own,
            "refs": refs,
            "sources": tables,
            "yaml": {},
            "patch_path": None,
        }

    for folder in paths["model"]:
        base = project_dir / str(folder)
        for file in _walk(base, (".sql", ".py")):
            text = _read(file) if file.suffix == ".py" else _jinja_of(_read(file))
            folders = list(file.relative_to(base).parent.parts)
            add("model", file.stem, file, folders, text, file_configs(text, values))
    for folder in paths["seed"]:
        base = project_dir / str(folder)
        for file in _walk(base, (".csv",)):
            add("seed", file.stem, file, list(file.relative_to(base).parent.parts), "", {})
    for folder in paths["snapshot"]:
        base = project_dir / str(folder)
        for file in _walk(base, (".sql",)):
            text = _JINJA_COMMENT.sub("", _read(file))
            for match in _SNAPSHOT.finditer(text):
                body = _jinja_of(match.group(2))
                add("snapshot", match.group(1), file, [], body, file_configs(body, values))

    # The YAML properties
    sources: dict[str, list[dict[str, Any]]] = {}
    versioned: list[tuple[dict[str, Any], str]] = []
    unit_tests: list[tuple[dict[str, Any], str]] = []
    in_folders: dict[str, list[str]] = {}
    for folder in dict.fromkeys(str(f) for f in yaml_paths):
        for file in _walk(project_dir / folder, (".yml", ".yaml")):
            doc = _yaml(file, notes, project_dir)
            if not isinstance(doc, dict):
                continue
            rel = file.relative_to(project_dir).as_posix()
            in_folders.setdefault(rel, list(file.relative_to(project_dir / folder).parent.parts))
            unit_tests += [
                (t, rel)
                for t in _list(doc.get("unit_tests"))
                if isinstance(t, dict) and isinstance(t.get("name"), str)
            ]
            for kind in ("model", "seed", "snapshot"):
                for item in _list(doc.get(f"{kind}s")):
                    if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                        continue
                    if kind == "snapshot" and isinstance(item.get("relation"), str):
                        # dbt 1.9's snapshots are YAML alone
                        add(kind, item["name"], file, [], item["relation"], {})
                    if kind == "model" and _list(item.get("versions")):
                        versioned.append((item, rel))
                        continue
                    node = found.get((kind, item["name"]))
                    if node is None:
                        continue
                    if node["patch_path"] is None:
                        node["patch_path"] = f"{name}://{rel}"
                        node["yaml"] = item
                        node["yaml_file"] = rel
            for source in _list(doc.get("sources")):
                if isinstance(source, dict) and isinstance(source.get("name"), str):
                    # dbt keys a source by its table, so one source's tables may be split
                    # over several entries, in one file or more: each is written with its
                    # own database, schema and config
                    sources.setdefault(source["name"], []).append({"yaml": source, "file": rel})

    for item, rel in versioned:
        _patch_versions(found, item, f"{name}://{rel}", rel, notes)

    nodes: dict[str, dict[str, Any]] = {}
    for (kind, node_name), node in sorted(found.items()):
        item = node["yaml"]
        config = {"materialized": {"model": "view", "seed": "seed", "snapshot": "snapshot"}[kind]}
        # A version is named after its model, and its fqn ends in the version (dbt's parser)
        version = node.get("version")
        shown = node_name if version is None else node["model"]
        # Every level of its fqn, its own name included
        fqn = [name, *node["folders"], shown, *([] if version is None else [f"v{version}"])]
        config = _apply(config, target.named(folder_config(trees[kind], fqn, values)))
        yaml_config = values.value(_dict(item.get("config")))
        config = _apply(config, target.named(yaml_config))
        for key in (_TAGS, _META):
            if key in item:
                _set(config, key, values.value(item[key]))
        config = _apply(config, target.named(node["own"]))
        config = _apply(config, target.named(folder_config(over[kind], fqn, values)))
        enabled = config.get("enabled", True)
        if isinstance(enabled, NotLiteral):
            enabled = True
        if enabled is False or (isinstance(enabled, str) and enabled.strip().lower() == "false"):
            continue
        materialized = config.get("materialized")
        materialized = materialized if isinstance(materialized, str) else "view"
        # dbt's generate_alias_name gives a version <name>_v<version>
        alias = _literal(config.get("alias")) or (
            node_name if version is None else f"{shown}_v{str(version).replace('.', '_')}"
        )
        if kind == "snapshot" and _literal(config.get("target_schema")):
            schema = _literal(config.get("target_schema"))
        else:
            schema = target.schema_for(config.get("schema"))
        database = (
            (_literal(config.get("target_database")) if kind == "snapshot" else None)
            or _literal(config.get("database"))
            or target.database
        )
        meta = _dict(config.get(_META))
        config[_META] = meta
        uid = f"{kind}.{name}.{shown}" + ("" if version is None else f".v{version}")
        node["unique_id"] = uid
        nodes[uid] = {
            "unique_id": uid,
            "resource_type": kind,
            "name": shown,
            "package_name": name,
            "path": node["file"],
            "original_file_path": node["file"],
            "patch_path": node["patch_path"],
            "fqn": fqn,
            "database": database,
            "schema": schema,
            "alias": alias,
            "relation_name": (
                None if materialized == "ephemeral" else target.relation(database, schema, alias)
            ),
            "description": item.get("description")
            if isinstance(item.get("description"), str)
            else "",
            "meta": _plain(meta),
            "tags": [t for t in _list(config.get(_TAGS)) if isinstance(t, str)],
            "config": _plain(config),
            "columns": _columns(item, values),
            "depends_on": {"nodes": [], "macros": []},
            "language": "python" if node["file"].endswith(".py") else "sql",
        }
        if version is not None:
            nodes[uid].update(version=version, latest_version=node["latest_version"])

    manifest_sources: dict[str, dict[str, Any]] = {}
    entries = ((source, entry) for source, found in sorted(sources.items()) for entry in found)
    for source_name, found_source in entries:
        source = target.named(found_source["yaml"])
        source_config = _apply(
            folder_config(sources_tree, [name, source_name], values),
            values.value(_dict(source.get("config"))),
        )
        source_config = _apply(
            source_config, folder_config(over["source"], [name, source_name], values)
        )
        if source_config.get("enabled") is False:
            continue
        database = _literal(values.value(source.get("database"))) or target.database
        schema = _literal(values.value(source.get("schema"))) or source_name
        for table in _list(source.get("tables")):
            if not isinstance(table, dict) or not isinstance(table.get("name"), str):
                continue
            table_config = _apply(source_config, values.value(_dict(table.get("config"))))
            if table_config.get("enabled") is False:
                continue
            identifier = _literal(values.value(table.get("identifier"))) or table["name"]
            uid = f"source.{name}.{source_name}.{table['name']}"
            if uid in manifest_sources:
                # dbt refuses a table declared twice; the first is kept
                continue
            meta = _merged(
                _merged(_dict(values.value(source.get("meta"))), _dict(table_config.get(_META))),
                _dict(values.value(table.get("meta"))),
            )
            manifest_sources[uid] = {
                "unique_id": uid,
                "resource_type": "source",
                "name": table["name"],
                "source_name": source_name,
                "identifier": identifier,
                "package_name": name,
                "path": found_source["file"],
                "original_file_path": found_source["file"],
                "patch_path": None,
                "fqn": [name, source_name, table["name"]],
                "database": database,
                "schema": schema,
                "relation_name": target.relation(database, schema, identifier),
                "meta": _plain(meta),
                "tags": [],
                "config": _plain({**table_config, _META: meta}),
                "columns": _columns(table, values),
            }

    return Package(
        name, project_dir, project, found, nodes, sources, manifest_sources, unit_tests, in_folders
    )


def _tests(package: Package, depends_on: _Dependencies, values: Values) -> dict[str, Any]:
    """The generic tests of a package's YAML, and its singular ones."""
    name, project, project_dir = package.name, package.project, package.folder
    tests: dict[str, dict[str, Any]] = {}
    tests_tree = _dict(project.get("data_tests")) or _dict(project.get("tests"))

    def add_test(
        test: str, file: str, folders: list[str], own: dict[str, Any], deps: list[str], **more: Any
    ) -> None:
        config = {"materialized": "test", "severity": "ERROR"}
        config = _apply(config, folder_config(tests_tree, [name, *folders], values))
        config = _apply(config, own)
        if config.get("enabled") is False or not deps:
            return
        uid = f"test.{name}.{test}"
        if more:  # a generic test's ID ends in a hash of what it says: a count does as well here
            uid = f"{uid}.{len(tests)}"
        tests[uid] = {
            "unique_id": uid,
            "resource_type": "test",
            "name": test,
            "package_name": name,
            "path": f"{test}.sql" if more else file,
            "original_file_path": file,
            "patch_path": None,
            "fqn": [name, *folders, test],
            "alias": test,
            "relation_name": None,
            "description": "",
            "meta": _plain(_dict(config.get(_META))),
            "tags": [t for t in _list(config.get(_TAGS)) if isinstance(t, str)],
            "config": _plain(config),
            "columns": {},
            "depends_on": {"nodes": deps, "macros": []},
            "language": "sql",
            **more,
        }

    def generic_tests(item: dict[str, Any], on: str, label: str, file: str) -> None:
        """The tests a node's YAML gives it and its columns."""
        owners = [(item, None)] + [
            (c, c["name"])
            for c in _list(item.get("columns"))
            if isinstance(c, dict) and isinstance(c.get("name"), str)
        ]
        for owner, column in owners:
            for written in _list(owner.get("tests")) + _list(owner.get("data_tests")):
                test, arguments, own = _generic_test(written, values)
                if test is None:
                    continue
                refs, tables = _calls(arguments)
                namespace, _, short = test.rpartition(".")
                shown = own.pop("name", None) or "_".join(
                    part for part in (test.replace(".", "_"), label, column) if part
                )
                add_test(
                    shown,
                    file,
                    package.in_folders.get(file, []),
                    own,
                    list(dict.fromkeys([*depends_on(refs, tables), on])),
                    column_name=column,
                    # dbt attaches a test to a node, not to a source
                    attached_node=None if on.startswith("source.") else on,
                    test_metadata={
                        "name": short,
                        "namespace": namespace or None,
                        "kwargs": _plain(arguments),
                    },
                )

    for (_kind, node_name), node in sorted(package.found.items()):
        uid = node.get("unique_id")
        if uid in package.nodes and node.get("yaml_file"):
            # dbt names a version's tests after the model and the version
            label = node_name if "version" not in node else f"{node['model']}_v{node['version']}"
            generic_tests(node["yaml"], uid, label, node["yaml_file"])
    tested: set[str] = set()
    for source_name, entries in sorted(package.sources.items()):
        for found_source in entries:
            for table in _list(found_source["yaml"].get("tables")):
                uid = f"source.{name}.{source_name}.{_dict(table).get('name')}"
                if uid in package.written_sources and uid not in tested:
                    tested.add(uid)
                    label = f"source_{source_name}_{table['name']}"
                    generic_tests(table, uid, label, found_source["file"])
    for folder in _list(project.get("test-paths") or ["tests"]):
        base = project_dir / str(folder)
        for file in _walk(base, (".sql",)):
            text = _jinja_of(_read(file))
            if _TEST_BLOCK.search(text):
                continue
            rel = file.relative_to(project_dir).as_posix()
            folders = list(file.relative_to(base).parent.parts)
            add_test(file.stem, rel, folders, file_configs(text, values), depends_on(*_calls(text)))
    return tests


def _unit_tests(package: Package) -> dict[str, Any]:
    written = {}
    for test, rel in package.unit_tests:
        model = f"model.{package.name}.{test.get('model')}"
        if model not in package.nodes or _dict(test.get("config")).get("enabled") is False:
            continue
        uid = f"unit_test.{package.name}.{test['model']}.{test['name']}"
        written[uid] = {
            "unique_id": uid,
            "resource_type": "unit_test",
            "name": test["name"],
            "model": test["model"],
            "package_name": package.name,
            "path": rel,
            "original_file_path": rel,
            "fqn": [
                package.name,
                *package.in_folders.get(rel, []),
                test["model"],
                test["name"],
            ],
            "config": {"tags": [], "meta": {}, "enabled": True},
            "depends_on": {"nodes": [model], "macros": []},
        }
    return written


def _calls(
    value: Any,
) -> tuple[list[tuple[str, str | None, str | None]], list[tuple[str, str]]]:
    """The literal ``ref()`` calls, each with the package and the version it names, and
    ``source()`` calls in a text, or in the texts of a YAML value."""
    if isinstance(value, NotLiteral):
        value = value.text
    if isinstance(value, str):
        return (
            [
                (m.group(4) or m.group(2), m.group(2) if m.group(4) else None, m.group(5))
                for m in _REF.finditer(value)
            ],
            [(m.group(2), m.group(4)) for m in _SOURCE.finditer(value)],
        )
    parts = value.values() if isinstance(value, dict) else value if isinstance(value, list) else ()
    refs, tables = [], []
    for part in parts:
        found = _calls(part)
        refs += found[0]
        tables += found[1]
    return refs, tables


def _generic_test(
    written: Any, values: Values
) -> tuple[str | None, dict[str, Any], dict[str, Any]]:
    """A test as YAML writes it, ``unique`` or ``{relationships: {to: ..., field: ...}}``: its
    name, its arguments and its configs."""
    if isinstance(written, str):
        return written, {}, {}
    if not isinstance(written, dict) or not written:
        return None, {}, {}
    if isinstance(written.get("test_name"), str):
        test, body = written["test_name"], written
    else:
        test, body = next(iter(written.items()))
        body = {**_dict(body), **{k: v for k, v in written.items() if k != test}}
    if not isinstance(test, str):
        return None, {}, {}
    arguments = {k: v for k, v in body.items() if k not in _TEST_CONFIGS and k != "arguments"}
    arguments.update(_dict(body.get("arguments")))
    own = {k: v for k, v in body.items() if k in _TEST_CONFIGS - {"config", "test_name"}}
    own.update(_dict(body.get("config")))
    return test, arguments, values.value(own)


def _selectors(project_dir: Path, notes: list[str], values: Values) -> dict[str, Any]:
    """``selectors.yml``'s selectors, as the manifest has them: by name, with the definition."""
    doc = _dict(_yaml(project_dir / "selectors.yml", notes, project_dir))
    return {
        item["name"]: {
            "name": item["name"],
            "description": item.get("description") or "",
            "default": item.get("default") is True,
            "definition": _plain(values.value(item["definition"])),
        }
        for item in _list(doc.get("selectors"))
        if isinstance(item, dict) and isinstance(item.get("name"), str) and item.get("definition")
    }


def _columns(item: dict[str, Any], values: Values) -> dict[str, Any]:
    columns: dict[str, Any] = {}
    for column in _list(item.get("columns")):
        if not isinstance(column, dict) or not isinstance(column.get("name"), str):
            continue
        config = _dict(values.value(column.get("config")))
        meta = _plain(_merged(_dict(values.value(column.get("meta"))), _dict(config.get(_META))))
        tags = [
            t for t in _list(column.get(_TAGS)) + _list(config.get(_TAGS)) if isinstance(t, str)
        ]
        data_type = column.get("data_type") or config.get("data_type")
        columns[column["name"]] = {
            "name": column["name"],
            "description": column.get("description")
            if isinstance(column.get("description"), str)
            else "",
            "meta": meta,
            "data_type": data_type if isinstance(data_type, str) else None,
            "tags": tags,
            "config": {"meta": meta, "tags": tags},
        }
    return columns


def _plain(value: Any) -> Any:
    """Configs as JSON: a value no entry worked out is left out."""
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items() if not isinstance(v, NotLiteral)}
    if isinstance(value, list):
        return [_plain(v) for v in value if not isinstance(v, NotLiteral)]
    return value


# Indexing


def manifest_paths(
    root: Path, project: str, entry: dict[str, Any], scratch: Path
) -> tuple[Path, Path | None, list[str]]:
    """The manifest to index a project with, and its catalog: those the entry names, committed
    in the repository, or one written from the files into ``scratch``."""
    if entry.get("manifest"):
        manifest = root / entry["manifest"]
        catalog = root / entry["catalog"] if entry.get("catalog") else None
        return manifest, catalog, []
    written, notes = write_manifest(root / project, entry, root)
    folder = scratch / (project.replace("/", "__") or "root")
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "manifest.json"
    path.write_text(json.dumps(written), encoding="utf-8")
    return path, None, notes


def index(root: Path, project: str, entry: dict[str, Any], scratch: Path):
    """The project's graph, indexed as the extension indexes it, with the manifest's path and
    notes on what the files could not show."""
    from lineagepilot_core.indexer import IndexStatus, index_project

    manifest, catalog, notes = manifest_paths(root, project, entry, scratch)
    result = index_project(root / project, manifest=manifest, catalog=catalog, cache=None)
    if result.status is not IndexStatus.OK or result.graph is None:
        problems = "; ".join(str(e.message) for e in result.errors)[:500]
        raise SystemExit(f"{project}: the manifest was not indexed: {problems}")
    return result.graph, manifest, notes


def targets(path: Path) -> dict[str, Any]:
    """A tool's ``targets.json``: each repository's dbt projects' entries, with those of the tool's
    other corpora (``corpus/<tool>/<name>/targets.json``, such as a fresh corpus). A repository is
    in one corpus only: if two name it, the tool's own entry stands."""
    found = _read_targets(path)
    for other in sorted(path.parent.glob(f"*/{path.name}")):
        if not (other.parent / "labels").is_dir():  # a corpus has labels; work/ holds repositories
            continue
        for repo, entry in _read_targets(other).items():
            if repo != "about":
                found.setdefault(repo, entry)
    return found


def _read_targets(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}


def entry_for(found: dict[str, Any], repo: str, project: str) -> dict[str, Any]:
    entry = _dict(found.get(repo)).get(project)
    if not isinstance(entry, dict):
        raise SystemExit(f"targets.json has no entry for {repo}'s dbt project {project!r}")
    return entry
