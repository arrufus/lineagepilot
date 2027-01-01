"""Approximate stand-in manifest for a dbt project that has no ``target/manifest.json``.

Built from text only, without running dbt or its Jinja:

- models from ``<model-paths>/**/*.sql|py``; seeds from ``<seed-paths>/**/*.csv``;
  snapshots from ``{% snapshot name %}`` blocks, and from a properties file's ``snapshots`` that
  name a ``relation``, as dbt 1.9 defines them in YAML (LP-8yt);
- edges from literal ``ref('...')`` / ``source('...', '...')`` calls;
- tags and materializations from literal ``config(...)`` calls, ``schema.yml`` and
  ``dbt_project.yml``. A properties file is read from any of the project's resource paths, as dbt
  reads one: models', seeds', snapshots', tests', analyses' and macros' (LP-248);
- tests from ``tests``/``data_tests`` entries in ``schema.yml`` (for Cosmos task-id mapping), but
  not one that a literal ``enabled: false`` turns off, as dbt leaves it out (LP-ykj);
- singular tests from ``<test-paths>/**/*.sql``, and unit tests from ``unit_tests`` entries (for
  ``test_type:``, LP-9329). A unit test's ``versions`` are not read: it tests every version.

Packages under ``dbt_packages/`` are not installed, so their models are missing. Everything this
module produces is labelled ``approximate``.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterator
from typing import Any

import yaml

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.parsers.safe_yaml import shown
from lineagepilot_core.readers.common import delimited
from lineagepilot_core.readers.common.manifest import UNRENDERED, Manifest, manifest_from_dict
from lineagepilot_core.readers.common.safe_io import (
    Budget,
    read_capped,
    resolve_inside,
    walk_inside,
)

FILE_CAP = 2 * 1024 * 1024
# What the stand-in reads of the project's model, test and YAML files in all: each was capped, and
# their total was not (12.3). As much as the Python readers read of a workspace
MAX_TOTAL = 64 * 1024 * 1024
REF_RE = re.compile(
    r"""\bref\(\s*(['"])([^'"]+)\1\s*(?:,\s*(['"])([^'"]+)\3\s*)?(?:,\s*v(?:ersion)?\s*=\s*['"]?(\w+)['"]?\s*)?\)"""
)
SOURCE_RE = re.compile(r"""\bsource\(\s*(['"])([^'"]+)\1\s*,\s*(['"])([^'"]+)\3\s*\)""")
DYN_REF_RE = re.compile(r"""\bref\(\s*[^'"\s)]""")
CONFIG_RE = re.compile(r"""\bconfig\((?P<body>[^)]*)\)""", re.S)
MAT_RE = re.compile(r"""materialized\s*=\s*['"](\w+)['"]""")
TAGS_RE = re.compile(r"""tags\s*=\s*(\[[^\]]*\]|['"][^'"]+['"])""")
ENABLED_RE = re.compile(r"""enabled\s*=\s*(False|false)""")
SNAPSHOT_RE = re.compile(r"""\{%-?\s*snapshot\s+(\w+)\s*-?%\}""")
# ``{# … #}``, found as ``\{#.*?#\}`` finds it, in linear time: the pattern took 1.9 s for 40 KB
# of ``{#`` (12.3)
JINJA_COMMENT = (("{#", "#}"),)
CONFIG_KEYS = {
    "materialized",
    "tags",
    "schema",
    "database",
    "alias",
    "enabled",
    "persist_docs",
    "full_refresh",
    "meta",
    "grants",
    "contract",
    "docs",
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
}
# What dbt keeps in the test paths beside singular tests: generic tests' macros, and unit tests'
# rows
NOT_SINGULAR = {"generic", "fixtures"}
SKIP_DIRS = {
    "target",
    "dbt_packages",
    "dbt_modules",
    "logs",
    ".git",
    "node_modules",
    "__pycache__",
    ".venv",
    "venv",
}


def _read(path: str, space: str, budget: Budget | None = None) -> str:
    """The file's text, or nothing for one that cannot be read, or once ``budget`` is spent."""
    if budget is not None and not budget.allows():
        return ""
    data = read_capped(path, FILE_CAP, space)
    if budget is not None and data is not None:
        budget.spend(len(data))
    return data.decode("utf-8", errors="replace") if data is not None else ""


def _load_yaml(
    path: str, notes: list[str], project_dir: str, space: str, budget: Budget | None = None
) -> Any:
    try:
        return safe_yaml.load(_read(path, space, budget))
    except yaml.YAMLError as exc:
        where = os.path.relpath(path, project_dir).replace(os.sep, "/")
        notes.append(f"YAML not parsed ({where}): {type(exc).__name__}")
        return None


def _inside_project(project_dir: str, folders: list[Any], notes: list[str]) -> list[str]:
    """The real folders, from an untrusted dbt_project.yml, that stay inside the project. A path
    is checked as a string before it is looked at (see ``safe_io.resolve_inside``)."""
    inside = []
    for folder in folders:
        real = (
            resolve_inside(os.path.join(project_dir, folder), project_dir)
            if isinstance(folder, str) and folder
            else None
        )
        if real is not None:
            inside.append(real)
        else:
            notes.append(f"{shown(folder)} in dbt_project.yml leaves the project; ignored")
    return inside


def _as_list(v: Any) -> list[Any]:
    if v is None:
        return []
    return v if isinstance(v, list) else [v]


def _literal_tags(text: str) -> list[str]:
    raw = text.strip()
    if raw.startswith("["):
        return re.findall(r"""['"]([^'"]+)['"]""", raw)
    return [raw.strip("'\"")]


def _walk(base: str, exts: tuple[str, ...], space: str):
    for dirpath, dirnames, filenames in walk_inside(base, space):
        dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS and not d.startswith("."))
        for fn in sorted(filenames):
            if fn.lower().endswith(exts):
                yield os.path.join(dirpath, fn)


def _folders(path: str, base: str) -> list[str]:
    """The folders between ``base`` and the file, which are part of a node's fqn."""
    dirs = os.path.relpath(os.path.dirname(path), base).replace(os.sep, "/")
    return [] if dirs == "." else dirs.split("/")


def _folder_config(tree: Any, parts: list[str]) -> dict[str, Any]:
    """Resolve dbt_project.yml folder-level config for a node at ``parts`` (project, dirs...)."""
    cfg: dict[str, Any] = {"tags": []}
    node = tree
    for depth in range(len(parts) + 1):
        if not isinstance(node, dict):
            break
        for k, v in node.items():
            if not isinstance(k, str):
                continue
            key = k[1:] if k.startswith("+") else k
            if k.startswith("+") or (key in CONFIG_KEYS and not isinstance(v, dict)):
                if key == "tags":
                    cfg["tags"] = cfg["tags"] + [t for t in _as_list(v) if isinstance(t, str)]
                else:
                    cfg[key] = v
        if depth < len(parts):
            node = node.get(parts[depth]) if isinstance(node, dict) else None
    return cfg


def build_standin(project_dir: str, workspace: str | None = None) -> Manifest:
    """An approximate manifest from the project's files. Only files inside ``workspace`` (by
    default the project) are read: a model file may be a link anywhere."""
    notes: list[str] = []
    folder_name = os.path.basename(os.path.normpath(project_dir))
    project_dir = os.path.realpath(project_dir)
    space = os.path.realpath(workspace) if workspace else project_dir
    proj = _load_yaml(os.path.join(project_dir, "dbt_project.yml"), notes, project_dir, space)
    proj = proj if isinstance(proj, dict) else {}
    name = proj.get("name") if isinstance(proj.get("name"), str) and proj["name"] else folder_name
    model_paths = _as_list(proj.get("model-paths") or proj.get("source-paths") or ["models"])
    seed_paths = _as_list(proj.get("seed-paths") or proj.get("data-paths") or ["seeds", "data"])
    snapshot_paths = _as_list(proj.get("snapshot-paths") or ["snapshots"])
    test_paths = _as_list(proj.get("test-paths") or ["tests"])
    models_tree = proj.get("models") if isinstance(proj.get("models"), dict) else {}
    seeds_tree = proj.get("seeds") if isinstance(proj.get("seeds"), dict) else {}
    tests_tree = proj.get("data_tests") or proj.get("tests")

    nodes: dict[str, dict[str, Any]] = {}
    by_name: dict[str, str] = {}
    pending_refs: dict[str, list[tuple[str, str | None]]] = {}
    pending_sources: dict[str, list[tuple[str, str]]] = {}
    yml_files: list[tuple[str, list[str]]] = []  # each with its folders, for its tests' fqn
    dynamic_refs = 0
    budget = Budget(MAX_TOTAL)

    def add_node(
        uid: str, rtype: str, nm: str, rel: str, fqn: list[str], cfg: dict[str, Any]
    ) -> None:
        nodes[uid] = {
            "unique_id": uid,
            "resource_type": rtype,
            "name": nm,
            "package_name": name,
            "fqn": fqn,
            "original_file_path": rel,
            "tags": list(dict.fromkeys(cfg.get("tags") or [])),
            "config": cfg,
            "depends_on": {"nodes": []},
        }
        by_name.setdefault(nm, uid)

    for base in _inside_project(project_dir, model_paths, notes):
        for path in _walk(base, (".sql", ".py", ".yml", ".yaml"), space):
            rel = os.path.relpath(path, project_dir).replace(os.sep, "/")
            dir_parts = _folders(path, base)
            if path.endswith((".yml", ".yaml")):
                yml_files.append((path, dir_parts))
                continue
            text = delimited.sub(_read(path, space, budget), JINJA_COMMENT, lambda _: "")
            stem = os.path.splitext(os.path.basename(path))[0]
            cfg = _folder_config(models_tree, [name] + dir_parts)
            cfg.setdefault("materialized", "view")
            _file_config(cfg, text)
            if cfg.get("enabled") is False:
                continue
            uid = f"model.{name}.{stem}"
            add_node(uid, "model", stem, rel, [name] + dir_parts + [stem], cfg)
            pending_refs[uid] = [
                (m.group(4) or m.group(2), m.group(2) if m.group(4) else None, m.group(5))
                for m in REF_RE.finditer(text)
            ]
            pending_sources[uid] = [(m.group(2), m.group(4)) for m in SOURCE_RE.finditer(text)]
            if DYN_REF_RE.search(text):
                dynamic_refs += 1

    for base in _inside_project(project_dir, seed_paths, notes):
        if not os.path.isdir(base):
            continue
        for path in _walk(base, (".csv",), space):
            rel = os.path.relpath(path, project_dir).replace(os.sep, "/")
            stem = os.path.splitext(os.path.basename(path))[0]
            dir_parts = _folders(path, base)
            cfg = _folder_config(seeds_tree, [name] + dir_parts)
            cfg["materialized"] = "seed"
            add_node(f"seed.{name}.{stem}", "seed", stem, rel, [name] + dir_parts + [stem], cfg)

    for base in _inside_project(project_dir, snapshot_paths, notes):
        if not os.path.isdir(base):
            continue
        for path in _walk(base, (".sql",), space):
            text = _read(path, space, budget)
            rel = os.path.relpath(path, project_dir).replace(os.sep, "/")
            for m in SNAPSHOT_RE.finditer(text):
                uid = f"snapshot.{name}.{m.group(1)}"
                add_node(
                    uid,
                    "snapshot",
                    m.group(1),
                    rel,
                    [name, m.group(1)],
                    {"materialized": "snapshot", "tags": []},
                )
                pending_refs[uid] = [
                    (r.group(4) or r.group(2), None, r.group(5)) for r in REF_RE.finditer(text)
                ]
                pending_sources[uid] = [(r.group(2), r.group(4)) for r in SOURCE_RE.finditer(text)]

    # Properties files in every resource path, as dbt reads them: a project may keep its tests in
    # a YAML file under test-paths (LP-248). Each folder was checked above, or is checked here
    # without a second note.
    seen_yml = {path for path, _ in yml_files}
    other_paths = (
        seed_paths,
        snapshot_paths,
        test_paths,
        _as_list(proj.get("analysis-paths") or ["analyses"]),
        _as_list(proj.get("macro-paths") or ["macros"]),
    )
    for paths in other_paths:
        for base in _inside_project(project_dir, paths, []):
            if not os.path.isdir(base):
                continue
            for path in _walk(base, (".yml", ".yaml"), space):
                if path not in seen_yml:
                    seen_yml.add(path)
                    yml_files.append((path, _folders(path, base)))

    singular: dict[str, dict[str, Any]] = {}
    for base in _inside_project(project_dir, test_paths, notes):
        if not os.path.isdir(base):
            continue
        for path in _walk(base, (".sql",), space):
            dir_parts = _folders(path, base)
            text = delimited.sub(_read(path, space, budget), JINJA_COMMENT, lambda _: "")
            if (dir_parts and dir_parts[0] in NOT_SINGULAR) or not text.strip():
                continue
            cfg = _file_config(_folder_config(tests_tree, [name] + dir_parts), text)
            if cfg.get("enabled") is False:
                continue
            stem = os.path.splitext(os.path.basename(path))[0]
            uid = f"test.{name}.{stem}"
            singular[uid] = {
                "unique_id": uid,
                "resource_type": "test",
                "name": stem,
                "package_name": name,
                "fqn": [name, *dir_parts, stem],
                "original_file_path": os.path.relpath(path, project_dir).replace(os.sep, "/"),
                "tags": list(dict.fromkeys(cfg["tags"])),
                "config": cfg,
                "depends_on": {"nodes": []},
            }
            pending_refs[uid] = [
                (m.group(4) or m.group(2), m.group(2) if m.group(4) else None, m.group(5))
                for m in REF_RE.finditer(text)
            ]
            pending_sources[uid] = [(m.group(2), m.group(4)) for m in SOURCE_RE.finditer(text)]

    # schema.yml: model configs, versions, sources and tests
    tests: list[
        tuple[str, list[str], list[str]]
    ] = []  # (test name, depends on model names, ref targets)
    unit_tests: list[tuple[dict[str, Any], list[str], str]] = []  # (as written, folders, file)
    for path, dir_parts in yml_files:
        doc = _load_yaml(path, notes, project_dir, space, budget)
        if not isinstance(doc, dict):
            continue
        rel = os.path.relpath(path, project_dir).replace(os.sep, "/")
        for unit in _as_list(doc.get("unit_tests")):
            if isinstance(unit, dict) and unit.get("name") and isinstance(unit.get("model"), str):
                unit_tests.append((unit, dir_parts, rel))
        for snap in _as_list(doc.get("snapshots")):
            # dbt 1.9's snapshot in YAML: its relation is what it snapshots (LP-8yt)
            if not isinstance(snap, dict) or not isinstance(snap.get("relation"), str):
                continue
            sname = str(snap.get("name") or "")
            cfg = dict(snap["config"]) if isinstance(snap.get("config"), dict) else {}
            if not sname or sname in by_name or cfg.get("enabled") is False:
                continue
            cfg["materialized"] = "snapshot"
            cfg["tags"] = [t for t in _as_list(cfg.get("tags")) if isinstance(t, str)]
            uid = f"snapshot.{name}.{sname}"
            add_node(uid, "snapshot", sname, rel, [name, *dir_parts, sname], cfg)
            relation = snap["relation"]
            pending_refs[uid] = [
                (m.group(4) or m.group(2), m.group(2) if m.group(4) else None, m.group(5))
                for m in REF_RE.finditer(relation)
            ]
            pending_sources[uid] = [(m.group(2), m.group(4)) for m in SOURCE_RE.finditer(relation)]
        for src in _as_list(doc.get("sources")):
            if not isinstance(src, dict) or not src.get("name"):
                continue
            stags = [t for t in _as_list(src.get("tags")) if isinstance(t, str)]
            for tbl in _as_list(src.get("tables")):
                if not isinstance(tbl, dict) or not tbl.get("name"):
                    continue
                uid = f"source.{name}.{src['name']}.{tbl['name']}"
                nodes[uid] = {
                    "unique_id": uid,
                    "resource_type": "source",
                    "name": tbl["name"],
                    "source_name": src["name"],
                    "package_name": name,
                    "fqn": [name, src["name"], tbl["name"]],
                    "original_file_path": rel,
                    "tags": stags + [t for t in _as_list(tbl.get("tags")) if isinstance(t, str)],
                    "config": {},
                    "depends_on": {"nodes": []},
                }
        for mdl in (
            _as_list(doc.get("models"))
            + _as_list(doc.get("seeds"))
            + _as_list(doc.get("snapshots"))
        ):
            if not isinstance(mdl, dict) or not mdl.get("name"):
                continue
            mname = str(mdl["name"])
            uid = by_name.get(mname)
            versions = [
                v for v in _as_list(mdl.get("versions")) if isinstance(v, dict) and "v" in v
            ]
            if versions:
                latest = mdl.get("latest_version")
                _apply_versions(
                    nodes, by_name, pending_refs, pending_sources, name, mname, versions, latest
                )
                uid = None
            if uid and uid in nodes:
                node = nodes[uid]
                node["patch_path"] = f"{name}://{rel}"
                cfg = mdl.get("config") if isinstance(mdl.get("config"), dict) else {}
                if "materialized" in cfg:
                    node["config"]["materialized"] = cfg["materialized"]
                extra = _as_list(cfg.get("tags")) + _as_list(mdl.get("tags"))
                node["tags"] = list(
                    dict.fromkeys(node["tags"] + [t for t in extra if isinstance(t, str)])
                )
                node["config"]["tags"] = node["tags"]
            folder = _folder_config(tests_tree, [name] + dir_parts)
            for t in _as_list(mdl.get("tests")) + _as_list(mdl.get("data_tests")):
                if _test_enabled(t, folder):
                    tests.append((_test_name(t), [mname], _test_refs(t)))
            for col in _as_list(mdl.get("columns")):
                if not isinstance(col, dict):
                    continue
                for t in _as_list(col.get("tests")) + _as_list(col.get("data_tests")):
                    if _test_enabled(t, folder):
                        test = f"{_test_name(t)}_{col.get('name')}"
                        tests.append((test, [mname], _test_refs(t)))

    # resolve edges
    nodes.update(singular)
    unresolved_refs: set[str] = set()
    for uid, refs in pending_refs.items():
        deps = nodes[uid]["depends_on"]["nodes"]
        for target, package, version in refs:
            tuid = (by_name.get(f"{target}_v{version}") if version else None) or by_name.get(target)
            if package and package != name:
                unresolved_refs.add(f"{package}.{target}")
                continue
            if tuid:
                deps.append(tuid)
            else:
                unresolved_refs.add(target)
        for sname, tname in pending_sources.get(uid, []):
            suid = f"source.{name}.{sname}.{tname}"
            if suid in nodes:
                deps.append(suid)
            else:
                unresolved_refs.add(f"source:{sname}.{tname}")
    for i, (tname, models, refs) in enumerate(tests):
        deps = [by_name[m] for m in models + refs if m in by_name]
        if not deps:
            continue
        uid = f"test.{name}.{tname}_{models[0]}.{i}"
        nodes[uid] = {
            "unique_id": uid,
            "resource_type": "test",
            "name": f"{tname}_{models[0]}",
            "package_name": name,
            "fqn": [name, f"{tname}_{models[0]}"],
            "original_file_path": "",
            "tags": [],
            "config": {},
            "depends_on": {"nodes": list(dict.fromkeys(deps))},
            "test_metadata": {"name": tname},
        }
    nodes.update(_unit_tests(nodes, name, unit_tests))
    if unresolved_refs:
        notes.append(f"refs not resolved in the stand-in: {sorted(unresolved_refs)}")
    if dynamic_refs:
        notes.append(
            f"{dynamic_refs} model file(s) contain non-literal ref() calls; edges may be missing"
        )
    if os.path.lexists(os.path.join(project_dir, "packages.yml")) or os.path.lexists(
        os.path.join(project_dir, "dependencies.yml")
    ):
        notes.append("project declares dbt packages; package models are not in the stand-in")
    data = {
        "metadata": {
            "project_name": name,
            "dbt_version": None,
            "generated_at": None,
            "approximate": True,
        },
        "nodes": {k: v for k, v in nodes.items() if v["resource_type"] != "source"},
        "sources": {k: v for k, v in nodes.items() if v["resource_type"] == "source"},
        "selectors": _selectors(project_dir, notes, space),
    }
    if budget.left_out:
        notes.append(
            f"{budget.left_out} file{'s were' if budget.left_out > 1 else ' was'} not read: the "
            f"stand-in reads at most {budget.megabytes} MB of the project's files"
        )
    manifest = manifest_from_dict(data, path=None)
    manifest.approximate = True
    manifest.notes = notes
    return manifest


def _selectors(project_dir: str, notes: list[str], space: str) -> dict[str, Any]:
    """``selectors.yml``'s selectors, by name, as a manifest has them (LP-t2zz). dbt renders the
    file's Jinja first, which the stand-in does not: a selector whose definition has any is kept
    without it, with why, so that what runs by it is an unknown and not a guess."""
    path = os.path.join(project_dir, "selectors.yml")
    if not os.path.lexists(path):
        return {}
    return selectors_of(_load_yaml(path, notes, project_dir, space))


def selectors_of(doc: Any) -> dict[str, Any]:
    """The selectors of a parsed ``selectors.yml``, by name, as a manifest has them, with any
    whose definition has Jinja kept without it, saying why."""
    items = doc.get("selectors") if isinstance(doc, dict) else None
    selectors: dict[str, Any] = {}
    for item in items if isinstance(items, list) else []:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            continue
        name, definition = item["name"], item.get("definition")
        if not name or definition is None:
            continue  # dbt takes neither
        description = item.get("description")
        entry: dict[str, Any] = {
            "name": name,
            "description": description if isinstance(description, str) else "",
            "default": item.get("default") is True,
            "definition": definition,
        }
        if _has_jinja(definition):
            entry["definition"] = None
            entry[UNRENDERED] = (
                f"YAML selector {shown(name)} is defined in Jinja, which dbt renders when the "
                "command runs and a stand-in manifest, read from the project's files without "
                "dbt, does not"
            )
        selectors[name] = entry
    return selectors


def _has_jinja(value: Any) -> bool:
    """Whether a string in ``value``, a key or a value at any depth, has a Jinja tag. Not
    recursive: a crafted file may nest deeper than Python's stack."""
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, str):
            if "{{" in item or "{%" in item:
                return True
        elif isinstance(item, dict):
            stack.extend(item.keys())
            stack.extend(item.values())
        elif isinstance(item, list):
            stack.extend(item)
    return False


_WORD = re.compile(r"\w")
_TAGS_AT = re.compile(r"""tags\s*=\s*""")
_QUOTED = re.compile(r"""['"][^'"]+['"]""")


def configs(text: str) -> Iterator[str]:
    """The body of each ``config(…)`` call, as ``CONFIG_RE.finditer`` finds it, in linear time:
    the pattern looked from each ``config(`` to the end for a ``)``, 5 s for 140 KB of them (12.3).
    Once a ``config(`` has no ``)`` after it, no later one has."""
    at = 0
    while True:
        start = text.find("config(", at)
        if start < 0:
            return
        if start > 0 and _WORD.match(text, start - 1):  # \bconfig
            at = start + 1
            continue
        end = text.find(")", start + len("config("))
        if end < 0:
            return
        yield text[start + len("config(") : end]
        at = end + 1


def tags_in(body: str) -> str | None:
    """What the first ``tags=`` of a ``config()`` body gives, as ``TAGS_RE.search`` finds it, in
    linear time: its ``\\[[^\\]]*\\]`` looked from each ``tags=[`` to the end for a ``]`` (12.3).
    Once a ``[`` has no ``]`` after it, no later one has."""
    unclosed = False
    for found in _TAGS_AT.finditer(body):
        at = found.end()
        if body.startswith("[", at):
            if unclosed:
                continue
            end = body.find("]", at + 1)
            if end < 0:
                unclosed = True
                continue
            return body[at : end + 1]
        quoted = _QUOTED.match(body, at)
        if quoted:
            return quoted.group()
    return None


def _file_config(cfg: dict[str, Any], text: str) -> dict[str, Any]:
    """``cfg`` with what the file's literal ``config()`` calls set."""
    for body in configs(text):
        mm = MAT_RE.search(body)
        if mm:
            cfg["materialized"] = mm.group(1)
        written = tags_in(body)
        if written is not None:
            cfg["tags"] = cfg["tags"] + _literal_tags(written)
        if ENABLED_RE.search(body):
            cfg["enabled"] = False
    return cfg


def _unit_tests(
    nodes: dict[str, dict[str, Any]],
    project: str,
    written: list[tuple[dict[str, Any], list[str], str]],
) -> dict[str, dict[str, Any]]:
    """The unit tests of models in the project, one for each version of a versioned model."""
    models: dict[str, list[dict[str, Any]]] = {}
    for node in nodes.values():
        if node["resource_type"] == "model":
            models.setdefault(node["name"], []).append(node)
    found = {}
    for test, folders, file in written:
        cfg = test.get("config") if isinstance(test.get("config"), dict) else {}
        if cfg.get("enabled") is False:
            continue
        for model in models.get(test["model"], []):
            version = model.get("version")
            uid = f"unit_test.{project}.{test['model']}.{test['name']}"
            uid += "" if version is None else f"_v{version}"
            found[uid] = {
                "unique_id": uid,
                "resource_type": "unit_test",
                "name": str(test["name"]),
                "package_name": project,
                "fqn": [project, *folders, test["model"], str(test["name"])],
                "original_file_path": file,
                "tags": [t for t in _as_list(cfg.get("tags")) if isinstance(t, str)],
                "config": cfg,
                "depends_on": {"nodes": [model["unique_id"]]},
                "version": version,
            }
    return found


def _apply_versions(
    nodes, by_name, pending_refs, pending_sources, project, mname, versions, latest
) -> None:
    """dbt's rule: version v is in ``defined_in`` or ``<name>_v<v>``; the latest in ``<name>``."""

    def _key(x: Any) -> Any:
        try:
            return float(x)
        except (TypeError, ValueError):
            return str(x)

    latest_v = latest if latest is not None else max((v["v"] for v in versions), key=_key)
    for ver in versions:
        v = ver["v"]
        fname = ver.get("defined_in") or f"{mname}_v{v}"
        old = by_name.get(fname)
        if (not old or old not in nodes) and str(v) == str(latest_v):
            fname = mname
            old = by_name.get(mname)
        if not old or old not in nodes or nodes[old].get("version") is not None:
            continue
        node = nodes.pop(old)
        uid = f"model.{project}.{mname}.v{v}"
        node.update(
            {
                "unique_id": uid,
                "name": mname,
                "version": v,
                "latest_version": latest_v,
                "fqn": node["fqn"][:-1] + [mname, f"v{v}"],
            }
        )
        nodes[uid] = node
        by_name[fname] = uid
        if str(v) == str(latest_v):
            by_name[mname] = uid
        pending_refs[uid] = pending_refs.pop(old, [])
        pending_sources[uid] = pending_sources.pop(old, [])


def _test_enabled(t: Any, folder: dict[str, Any]) -> bool:
    """Whether dbt makes a generic test of this entry: not when its ``config:``, or ``enabled``
    written beside its arguments as dbt still takes it, is ``false``; nor, when it says nothing,
    when its folder's ``data_tests:`` config in ``dbt_project.yml`` is (LP-ykj). Only a literal
    ``false`` turns one off."""
    enabled = None
    body = next(iter(t.values())) if isinstance(t, dict) and len(t) == 1 else None
    if isinstance(body, dict):
        config = body.get("config")
        if isinstance(config, dict) and "enabled" in config:
            enabled = config["enabled"]
        elif "enabled" in body:
            enabled = body["enabled"]
    if enabled is None:
        enabled = folder.get("enabled")
    return enabled is not False


def _test_name(t: Any) -> str:
    if isinstance(t, str):
        return t
    if isinstance(t, dict) and t:
        return str(next(iter(t)))
    return "test"


def _test_refs(t: Any) -> list[str]:
    out: list[str] = []
    if isinstance(t, dict):
        for body in t.values():
            if isinstance(body, dict):
                for scope in (
                    body,
                    body.get("arguments") if isinstance(body.get("arguments"), dict) else {},
                ):
                    to = scope.get("to") if isinstance(scope, dict) else None
                    if isinstance(to, str):
                        m = REF_RE.search(to)
                        if m:
                            out.append(m.group(4) or m.group(2))
    return out
