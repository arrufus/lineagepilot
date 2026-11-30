"""One read of a workspace's LookML, as JSON (task 9.2).

It runs in the reader's child process, with its time and memory limits (``readers.contract``).
Nothing in the files is run: they are parsed as text by ``readers.looker.lookml``.

The steps:

1. **Discovery** (``discovery``): the LookML files in the setting's folders, and each one's project.
2. **Manifests** (``projects``): each project's name, constants and imported projects.
3. **Parsing**: each LookML file. A file the parser cannot read is an unknown at the line it
   stopped: ``syntax_error``, or ``limit`` when a cap was reached (the owner's decision, 27
   November 2026). A file over 2 MB is not read, and is ``limit`` too.
4. **Includes** (``includes``): what each file includes, inside its project, or in a project it
   imports that is in the workspace. An include from a ``remote_dependency`` is
   ``remote_manifest``; one that names no project in the workspace, leaves its project, or names a
   file that is not there, is ``not_literal``.
5. **Structure** (``structure``): each model, and each file no other includes, resolved with its
   extends and refinements; constants filled in, and Liquid an unknown.
6. **Tables** (``tables``, task 9.3): what each view's table, derived table or native derived
   table reads, as names, parsed by sqlglot in the scan's ``dialect``.
7. **Fields, explores and dashboards** (``fields`` and ``dashboards``, task 9.4): what each field
   reads, the views each explore joins, and the fields each LookML dashboard reads.

Paths in the result are relative to the workspace; the linker makes them relative to the project.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import LOOKER
from lineagepilot_core.parsers.data_flow_annotations import DataFlowAnnotationLoader
from lineagepilot_core.parsers.sql_lineage import sqlglot_dialect
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.manifest import adapter_type
from lineagepilot_core.readers.common.safe_io import read_capped, to_posix
from lineagepilot_core.readers.common.workspace import load_annotations, project_and_workspace
from lineagepilot_core.readers.looker import includes as includes_module
from lineagepilot_core.readers.looker import lookml, structure
from lineagepilot_core.readers.looker.dashboards import Dashboards
from lineagepilot_core.readers.looker.discovery import DEFAULT_PATHS, FILE_SIZE_CAP, Found, discover
from lineagepilot_core.readers.looker.fields import Fields
from lineagepilot_core.readers.looker.ids import explore_id
from lineagepilot_core.readers.looker.includes import Includes
from lineagepilot_core.readers.looker.lookml import Item, LookMLError, Pair
from lineagepilot_core.readers.looker.projects import Constants, Project, read_manifest
from lineagepilot_core.readers.looker.structure import LookMLFile, Structure
from lineagepilot_core.readers.looker.tables import Tables, view_of

# LookML read in all, in one workspace: the parser takes about a second for each 8 MB
MAX_TOTAL = 64 * 1024 * 1024
# The setting that chooses the SQL dialect, as the reader's ``settings`` name it
DIALECT_SETTING = "lookerSqlDialect"


def scan_looker(
    project_root: str | Path,
    workspace: str | Path | None = None,
    paths: Iterable[Any] = DEFAULT_PATHS,
    manifest: str | Path | None = None,
    sql_dialect: Any = None,
) -> dict[str, Any]:
    """The workspace's LookML, for this dbt project, as JSON: read it with ``link_looker``.
    Its SQL is parsed in ``sql_dialect`` (``lineagePilot.looker.sqlDialect``) if it is a dialect
    sqlglot knows, else in that of ``manifest``'s adapter."""
    root, space = project_and_workspace(project_root, workspace)
    found = discover(space, paths)
    read = _Read(space, found)
    dialect = _dialect(sql_dialect, manifest, read.problems)
    read.manifests()
    read.lookml()
    edges = read.includes()
    tree = Structure(read.files, edges, read.projects, Constants(), read.unknowns)
    try:
        tree.read()
    except (structure.TooMuchWork, includes_module.TooMuchWork):
        read.problems.append(
            "the includes and objects are over the reader's limit of work; some models were "
            "not read"
        )
    views = sorted(tree.views.values(), key=lambda v: (v["name"], v["file"], v["line"]))
    for view in views:
        view["models"].sort()
    explores = sorted(
        tree.explores.values(),
        key=lambda e: (e["model"] or "", e["name"], e["file"], e["line"]),
    )
    tables = Tables(dialect, read.unknown, views, explores)
    fields = Fields(dialect, read.unknown)
    for view in views:
        tables.read(view)
        fields.read(view)
    for explore in explores:
        tables.read_explore(explore)
    _explore_views(explores, {v["name"] for v in views}, read)
    dashboards = Dashboards(space, explores, read.unknown)
    boards = dashboards.read(found.dashboards)
    read.hashes.update(dashboards.hashes)
    read.problems += dashboards.problems
    unknowns = sorted(
        read.unknowns.values(),
        key=lambda u: (u["file"], u["line"], u["category"], u["subject"] or "", u["reason"]),
    )
    return {
        "tool": LOOKER,
        "project": to_posix(os.path.relpath(root, space)),
        "paths": found.paths,
        "dialect": dialect,
        "files": found.to_json(),
        "hashes": read.hashes,
        "projects": [
            {"root": p.root or ".", "name": p.name, "manifest": p.manifest}
            for p in sorted(read.projects.values(), key=lambda p: p.root)
        ],
        "models": [{"name": m, "file": f} for m, f in sorted(tree.models.items())],
        "views": views,
        "explores": explores,
        "dashboards": boards,
        "unknowns": unknowns,
        "annotations": _annotations(root, space),
        "problems": read.problems,
    }


class _Read:
    """What one read has found so far."""

    def __init__(self, space: str, found: Found) -> None:
        self.space = space
        self.found = found
        self.projects = {r: Project(r) for r in sorted(set(found.roots.values()))}
        self.files: dict[str, LookMLFile] = {}
        self.hashes: dict[str, str] = {}
        self.unknowns: dict[tuple[Any, ...], dict[str, Any]] = {}
        self.problems = list(found.problems)
        self.total = 0

    def project(self, relative: str) -> Project:
        return self.projects[self.found.roots.get(relative, "")]

    def manifests(self) -> None:
        for relative in self.found.manifests:
            items = self._parse(relative)
            if items is not None:
                project = self.project(relative)
                project.manifest = relative
                read_manifest(project, items)

    def lookml(self) -> None:
        for relative in self.found.lookml:
            items = self._parse(relative)
            self.files[relative] = LookMLFile(relative, self.project(relative), items or ())
        for relative in self.found.over_cap:
            self.unknown(
                UnknownCategory.LIMIT,
                f"the file is over {FILE_SIZE_CAP // 2**20} MB, and was not read",
                relative,
                1,
            )

    def _parse(self, relative: str) -> tuple[Item, ...] | None:
        """A file's items; None, with the unknown or the problem that says why, if it cannot be
        read or parsed."""
        if self.total > MAX_TOTAL:
            self.unknown(
                UnknownCategory.LIMIT,
                f"the workspace has over {MAX_TOTAL // 2**20} MB of LookML, and this file was not "
                "read",
                relative,
                1,
            )
            return None
        data = read_capped(os.path.join(self.space, relative), FILE_SIZE_CAP, self.space)
        if data is None:  # replaced or grown since discovery
            self.problems.append(f"{relative} could not be read")
            return None
        self.total += len(data)
        self.hashes[relative] = hashlib.sha256(data).hexdigest()
        try:
            return lookml.parse(data.decode("utf-8", errors="replace"))
        except LookMLError as error:
            category = UnknownCategory.LIMIT if error.limit else UnknownCategory.SYNTAX_ERROR
            self.unknown(
                category, f"LookML that cannot be parsed: {error.reason}", relative, error.line
            )
            return None

    def includes(self) -> dict[str, list[str]]:
        """What each file includes, in order, each file once."""
        by_project: dict[str, list[str]] = {}
        for relative in self.found.lookml + self.found.dashboards + self.found.over_cap:
            by_project.setdefault(self.found.roots.get(relative, ""), []).append(relative)
        matcher = Includes(by_project, self.projects)
        edges: dict[str, list[str]] = {}
        try:
            for relative, lookml_file in self.files.items():
                targets: list[str] = []
                for item in lookml_file.items:
                    if isinstance(item, Pair) and item.key == "include":
                        targets += self._include(matcher, lookml_file, item)
                edges[relative] = [t for t in dict.fromkeys(targets) if t != relative]
        except includes_module.TooMuchWork:
            self.problems.append(
                "the includes are over the reader's limit of work; the rest were not followed"
            )
        return edges

    def _include(self, matcher: Includes, lookml_file: LookMLFile, item: Pair) -> list[str]:
        pattern = item.value.text
        found = matcher.match(pattern, lookml_file.path, lookml_file.project)
        if found.how == "files":
            return list(found.files)
        project = lookml_file.project
        if found.how == "remote":
            category = UnknownCategory.REMOTE_MANIFEST
            reason = (
                f"includes {pattern!r}, from the remote project {found.project!r}: Looker "
                "fetches it from its git repository"
            )
        elif found.how == "project" and found.project in project.local:
            category = UnknownCategory.NOT_LITERAL
            reason = (
                f"includes {pattern!r}, from the project {found.project!r}, which is not in the "
                "folders read (no manifest.lkml there names it)"
            )
        elif found.how == "project":
            category = UnknownCategory.NOT_LITERAL
            reason = (
                f"includes {pattern!r}, from the project {found.project!r}, which "
                f"{project.manifest or 'its project'} does not import"
            )
        elif found.how == "outside":
            category = UnknownCategory.NOT_LITERAL
            reason = f"includes {pattern!r}, which leaves its LookML project, and is not followed"
        else:
            category = UnknownCategory.NOT_LITERAL
            reason = f"includes {pattern!r}, which names no LookML file the reader found"
        self.unknown(category, reason, lookml_file.path, item.line)
        return []

    def unknown(
        self,
        category: UnknownCategory,
        reason: str,
        file: str,
        line: int,
        subject: str | None = None,
    ) -> None:
        record = {
            "category": category.value,
            "reason": reason,
            "file": file,
            "line": line,
            "subject": subject,
        }
        if subject is None:
            # About the whole file: one not read, or an include not followed, may hold any view
            record["whole_file"] = True
        self.unknowns.setdefault((category.value, subject, file, line, reason), record)


def _explore_views(explores: list[dict[str, Any]], names: set[str], read: _Read) -> None:
    """Each explore's ``views``: its base view and the views it joins, each found or an unknown.
    An explore in no model, or one that must be extended, is not queried, and has none."""
    for explore in explores:
        explore["views"] = []
        if explore["model"] is None or explore["extension_required"]:
            continue
        subject = explore_id(explore["model"], explore["name"])
        explore["base"] = view_of(explore, explore["name"])
        parts = [(explore["name"], explore["file"], explore["line"], "its base view")]
        parts += [
            (j["name"], j["file"], j["line"], f"its join {j['name']!r}") for j in explore["joins"]
        ]
        for alias, file, line, what in parts:
            name = view_of(explore, alias)
            if name is None:  # pragma: no cover - every part's alias is the explore's own
                continue
            if name in names:
                explore["views"].append({"name": name, "file": file, "line": line})
            else:
                read.unknown(
                    UnknownCategory.NOT_LITERAL,
                    f"{what} names the view {name!r}, which the reader did not find",
                    file,
                    line,
                    subject,
                )


def _dialect(chosen: Any, manifest: str | Path | None, problems: list[str]) -> str | None:
    """The sqlglot dialect the SQL is parsed in: the setting's, else the dbt adapter's, else
    sqlglot's own."""
    if isinstance(chosen, str) and chosen.strip():
        name = sqlglot_dialect(chosen.strip()[:64])
        if name is not None:
            return name
        problems.append(
            f"lineagePilot.looker.sqlDialect is {chosen.strip()[:64]!r}, which is not a SQL "
            "dialect LineagePilot knows; the dbt adapter's is used"
        )
    return sqlglot_dialect(adapter_type(manifest))


def _annotations(root: str, space: str) -> dict[str, Any]:
    """What the annotation file acknowledges, by file and line. The file is read with the dbt
    project's, as the DAG scan reads it; its problems are the DAG scan's to report."""
    loader = DataFlowAnnotationLoader()
    file = load_annotations(loader, root, space)
    # Consumers declared with a Looker ID are this reader's to link (task 9.4)
    consumers = [c.to_json() for c in loader.get_consumers().values() if c.tool == LOOKER]
    return {"file": file, "acknowledged": loader.acknowledged, "consumers": consumers}
