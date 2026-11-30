"""A dbt project's manifest, written from its files, for scoring the readers that link to the
dbt graph (task 9.9; ``score.py`` runs them).

The BI readers link what their files name to the relations, columns and ``meta`` of the manifest
the user's dbt writes. Most repositories in their corpora commit none, and dbt is never run on
them: a repository's files are read as text and syntax only. So the scorer gives each dbt project
the manifest ``dbt parse`` would write, as far as the files show, and indexes it as the extension
does (``index_project``). This module is the scorer's, not a reader's. It decides no link itself,
and the readers' hashes do not cover it.

The repository's entry in ``corpus/<tool>/targets.json`` names, for each dbt project, either a
committed manifest to use as it is, or what the files cannot say:

- ``adapter``: the warehouse's dbt adapter;
- ``database`` and ``schema``: the target's;
- ``schema_rule``: ``default``, dbt's own ``<target schema>_<custom schema>``, or ``custom``, a
  project's generate_schema_name that uses a custom schema as it is;
- ``jinja``: the value of each Jinja expression the project's configs use, worked out by hand;
- ``source``: where each value was found.

Each value was recorded from the repository's own files before any reader was run on it.

What is written, by dbt's rules:

- models (``.sql`` and ``.py`` under the model paths), seeds (``.csv`` under the seed paths) and
  snapshots (``{% snapshot %}`` blocks under the snapshot paths). A disabled node is left out, as
  dbt leaves it out of ``nodes``;
- their configs: dbt_project.yml's folders, then the YAML properties, then ``config()`` in the
  file, the last winning. Tags add up, and ``meta`` merges;
- their YAML columns, with data types, descriptions and ``meta``, and the node's ``meta``. dbt
  1.10 and later mirror ``meta`` into ``config.meta``, for nodes and columns, and so does this;
- sources, with their tables, identifiers and columns;
- each relation's name, from the target, the configs and the schema rule, quoted as the adapter
  quotes it;
- edges from literal ``ref()`` and ``source()`` calls.

Jinja is never rendered. An expression is looked up, by its text, in the entry's ``jinja``; one
that is not there is not literal, the config it sets keeps its default, and a note says so.
Packages are not installed, so their models are absent, as in the stand-in manifest.
"""

from __future__ import annotations

import ast
import json
import os
import re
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
_BACKTICK_ADAPTERS = frozenset({"bigquery", "databricks", "spark"})
_UNQUOTED_ADAPTERS = frozenset({"snowflake"})
_REF = re.compile(
    r"""\bref\(\s*(['"])([^'"]+)\1\s*(?:,\s*(['"])([^'"]+)\3\s*)?(?:,\s*v(?:ersion)?\s*=\s*['"]?\w+['"]?\s*)?\)"""
)
_SOURCE = re.compile(r"""\bsource\(\s*(['"])([^'"]+)\1\s*,\s*(['"])([^'"]+)\3\s*\)""")
_CONFIG_CALL = re.compile(r"\bconfig\s*\(")
_SNAPSHOT = re.compile(r"\{%-?\s*snapshot\s+(\w+)\s*-?%\}(.*?)\{%-?\s*endsnapshot\s*-?%\}", re.S)
_JINJA_COMMENT = re.compile(r"\{#.*?#\}", re.S)
_SPACE = re.compile(r"\s+")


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
        return safe_yaml.load(_read(path))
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
    if isinstance(node, ast.Constant):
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
    """dbt_project.yml's configs for a node at ``parts`` (its project, then its folders)."""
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
        if self.rule not in ("default", "custom"):
            raise ValueError(f"schema_rule {self.rule!r} is neither 'default' nor 'custom'")

    def schema_for(self, custom: Any) -> str | None:
        custom = _literal(custom)
        if custom is None:
            return self.schema
        if self.rule == "custom" or self.schema is None:
            return custom
        return f"{self.schema}_{custom}"

    def relation(self, database: str | None, schema: str | None, name: str) -> str:
        return quoted(self.adapter, [p for p in (database, schema, name) if p])


# The manifest


def write_manifest(project_dir: Path, entry: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """The manifest dbt parse would write for the project, as far as its files show, and notes
    on what they could not show."""
    notes: list[str] = []
    values = Values(entry, notes)
    target = Target(entry)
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
    sources_tree = _dict(project.get("sources"))

    # Each node: (kind, name, file, folders, file's config, refs, sources)
    found: dict[tuple[str, str], dict[str, Any]] = {}

    def add(kind: str, node: str, file: Path, folders: list[str], text: str, own: dict) -> None:
        key = (kind, node)
        if key in found:
            notes.append(f"{kind} {node} is defined twice; the first is kept")
            return
        found[key] = {
            "kind": kind,
            "name": node,
            "file": file.relative_to(project_dir).as_posix(),
            "folders": folders,
            "own": own,
            "refs": [
                (m.group(4) or m.group(2), m.group(2) if m.group(4) else None)
                for m in _REF.finditer(text)
            ],
            "sources": [(m.group(2), m.group(4)) for m in _SOURCE.finditer(text)],
            "yaml": {},
            "patch_path": None,
        }

    for folder in paths["model"]:
        base = project_dir / str(folder)
        for file in _walk(base, (".sql", ".py")):
            text = _JINJA_COMMENT.sub("", _read(file))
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
                body = match.group(2)
                add("snapshot", match.group(1), file, [], body, file_configs(body, values))

    # The YAML properties
    sources: dict[str, dict[str, Any]] = {}
    for folder in dict.fromkeys(str(f) for f in yaml_paths):
        for file in _walk(project_dir / folder, (".yml", ".yaml")):
            doc = _yaml(file, notes, project_dir)
            if not isinstance(doc, dict):
                continue
            rel = file.relative_to(project_dir).as_posix()
            for kind in ("model", "seed", "snapshot"):
                for item in _list(doc.get(f"{kind}s")):
                    if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                        continue
                    if item.get("versions"):
                        notes.append(f"{kind} {item['name']} has versions, which are not written")
                    node = found.get((kind, item["name"]))
                    if node is None:
                        continue
                    if node["patch_path"] is None:
                        node["patch_path"] = f"{name}://{rel}"
                        node["yaml"] = item
            for source in _list(doc.get("sources")):
                if isinstance(source, dict) and isinstance(source.get("name"), str):
                    sources.setdefault(source["name"], {"yaml": source, "file": rel})

    nodes: dict[str, dict[str, Any]] = {}
    by_name: dict[str, str] = {}
    for (kind, node_name), node in sorted(found.items()):
        item = node["yaml"]
        config = {"materialized": {"model": "view", "seed": "seed", "snapshot": "snapshot"}[kind]}
        config = _apply(config, folder_config(trees[kind], [name] + node["folders"], values))
        yaml_config = values.value(_dict(item.get("config")))
        config = _apply(config, yaml_config)
        for key in (_TAGS, _META):
            if key in item:
                _set(config, key, values.value(item[key]))
        config = _apply(config, node["own"])
        enabled = config.get("enabled", True)
        if isinstance(enabled, NotLiteral):
            enabled = True
        if enabled is False or (isinstance(enabled, str) and enabled.strip().lower() == "false"):
            continue
        materialized = config.get("materialized")
        materialized = materialized if isinstance(materialized, str) else "view"
        alias = _literal(config.get("alias")) or node_name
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
        uid = f"{kind}.{name}.{node_name}"
        nodes[uid] = {
            "unique_id": uid,
            "resource_type": kind,
            "name": node_name,
            "package_name": name,
            "path": node["file"],
            "original_file_path": node["file"],
            "patch_path": node["patch_path"],
            "fqn": [name, *node["folders"], node_name],
            "database": database,
            "schema": schema,
            "alias": alias,
            "relation_name": (
                None if materialized == "ephemeral" else target.relation(database, schema, alias)
            ),
            "description": item.get("description")
            if isinstance(item.get("description"), str)
            else "",
            "meta": meta,
            "tags": [t for t in _list(config.get(_TAGS)) if isinstance(t, str)],
            "config": _plain(config),
            "columns": _columns(item, values),
            "depends_on": {"nodes": [], "macros": []},
            "language": "python" if node["file"].endswith(".py") else "sql",
        }
        by_name.setdefault(node_name, uid)

    manifest_sources: dict[str, dict[str, Any]] = {}
    for source_name, found_source in sorted(sources.items()):
        source = found_source["yaml"]
        source_config = _apply(
            folder_config(sources_tree, [name, source_name], values),
            values.value(_dict(source.get("config"))),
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
                "meta": meta,
                "tags": [],
                "config": _plain({**table_config, _META: meta}),
                "columns": _columns(table, values),
            }

    for node in nodes.values():
        found_node = found[(node["resource_type"], node["name"])]
        deps = []
        for ref, package in found_node["refs"]:
            if package and package != name:
                continue
            if ref in by_name:
                deps.append(by_name[ref])
        for source_name, table in found_node["sources"]:
            sid = f"source.{name}.{source_name}.{table}"
            if sid in manifest_sources:
                deps.append(sid)
        node["depends_on"]["nodes"] = list(dict.fromkeys(deps))
    if (project_dir / "packages.yml").exists() or (project_dir / "dependencies.yml").exists():
        notes.append("the project installs dbt packages, whose models are not written")
    manifest = {
        "metadata": {
            "dbt_schema_version": SCHEMA_URL,
            "dbt_version": DBT_VERSION,
            "generated_at": None,
            "project_name": name,
            "adapter_type": target.adapter,
        },
        "nodes": nodes,
        "sources": manifest_sources,
        "exposures": {},
        "metrics": {},
        "semantic_models": {},
        "saved_queries": {},
        "disabled": {},
        "parent_map": {uid: n["depends_on"]["nodes"] for uid, n in nodes.items()},
    }
    return manifest, notes


def _columns(item: dict[str, Any], values: Values) -> dict[str, Any]:
    columns: dict[str, Any] = {}
    for column in _list(item.get("columns")):
        if not isinstance(column, dict) or not isinstance(column.get("name"), str):
            continue
        config = _dict(values.value(column.get("config")))
        meta = _merged(_dict(values.value(column.get("meta"))), _dict(config.get(_META)))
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
    written, notes = write_manifest(root / project, entry)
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
    """A tool's ``targets.json``: each repository's dbt projects' entries."""
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}


def entry_for(found: dict[str, Any], repo: str, project: str) -> dict[str, Any]:
    entry = _dict(found.get(repo)).get(project)
    if not isinstance(entry, dict):
        raise SystemExit(f"targets.json has no entry for {repo}'s dbt project {project!r}")
    return entry
