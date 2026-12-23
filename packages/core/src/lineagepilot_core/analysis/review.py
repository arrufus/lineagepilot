"""The Change Impact Review: from a list of changed files to a structured result (design
section 8, tasks 4.2 and 4.3).

1. Map each changed file to the nodes it defines or documents. A file that maps to nothing
   but could matter (a macro, ``dbt_project.yml``, a model the manifest has not seen) is an
   unknown, not a pass. A file no dbt node maps to, such as a DAG file, a LookML view or a TMDL
   table, maps to the nodes a reader read in it, wherever it is in the workspace (U3, LP-o59).
2. For each node whose definition changed, compare the columns its compiled SQL selects now
   with a baseline: a baseline manifest, else ``catalog.json``, else nothing, and then every
   column is ``unknown``. The compiled SQL only counts if the manifest has seen the file's
   current text: otherwise the comparison would miss the very change under review.
3. Traverse downstream on the current graph. Changed columns follow column lineage. Everything
   else below a changed node is listed too, at model level and marked ``inferred``, because
   comparing names cannot rule out a change in how an unchanged column is computed. A baseline
   manifest can (LP-85e): when its compiled SQL and the node's settings are there, the same
   columns come out, and the SQL dbt compiled now can be read, the two are compared
   (``analysis.sql_compare``). The same query is no change to follow; one whose selects only
   output some columns differently is followed from those columns alone. Anything else is
   followed at model level, as before.
4. Group the result, with its evidence and owners, and list every unknown met on the way.
5. List what loads each changed source: the tasks with a ``loads`` edge into it or into its table
   (design_next_phase section 7.5, item 5). The path upstream ends at a loader (LP-5d3), so what
   a loader waits for, and what that runs, is not listed. A changed ingestion file's own loaders
   are listed too, each with what it loads (section 6.7, LP-256.7): the change is upstream of dbt.

Airflow tasks come through the ``orchestrates`` edges a DAG scan adds (task 5.3), grouped by DAG.
A changed task says what it runs, follows and loads, and what is below it is followed as below a
changed model, at model level.
The semantic layer's metrics and saved queries come through ``consumes`` edges (task 7.8), down to
the measures and dimensions that read a changed column; a changed semantic YAML is a definition.
Heuristic links are shown by default and labelled: most correct links are heuristic (spike S3), so
hiding them would hide most of the real ones.

A change to a properties file alone is listed but not followed downstream: it documents the
data rather than changing it, and one file often documents dozens of models. That is said in
the Unknowns section rather than left out.

The result is plain JSON in the shape of the protocol's ``ReviewResult``, apart from the
``locations`` the language server adds. Nothing in it depends on the machine, the time or the
order of the input: the same inputs give the same review, so the panel and ``lineagepilot
review`` agree and reviews can be compared across pull requests.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import Enum
from typing import Any

from lineagepilot_core.analysis.baseline import BaselineNode, ManifestBaseline
from lineagepilot_core.analysis.impact import (
    Checks,
    Impact,
    ImpactedNode,
    impact,
)
from lineagepilot_core.analysis.sql_compare import SqlComparison, compare_sql, relation_names
from lineagepilot_core.analysis.traversal import (
    Direction,
    Granularity,
    Step,
    loads_step,
    steps,
)
from lineagepilot_core.export.review_markdown import render_markdown
from lineagepilot_core.graph.column_lineage import SQL_KINDS
from lineagepilot_core.graph.ids import column_id, normalise_identifier, split_column_id
from lineagepilot_core.graph.model import (
    DBT_KINDS,
    PIPELINE_KINDS,
    ColumnLineageStatus,
    Confidence,
    EdgeKind,
    MetadataGraph,
    Node,
    NodeKind,
    ReaderSummary,
    Unresolved,
    strongest,
    weakest,
)
from lineagepilot_core.parsers.base import source_sha256
from lineagepilot_core.parsers.dbt_semantic import (
    FUSION_NOTE,
    SEMANTIC_TOOL,
    without_semantic_layer,
)
from lineagepilot_core.parsers.sql_lineage import sqlglot_dialect
from lineagepilot_core.project import PROJECT_FILE, DbtProject, relative_to
from lineagepilot_core.readers.common.summary import bundles_json
from lineagepilot_core.readers.exposures import MAX_SAME_AS, match_exposures
from lineagepilot_core.readers.tools import tool_label
from lineagepilot_core.readers.views import pipeline_of, reader_summaries

# Free text from the workspace is cut to this many characters (design section 9)
TEXT_LIMIT = 4000
# A changed source file larger than this is not read to check it against the manifest
MAX_SOURCE_BYTES = 5_000_000
# How many steps into a node are kept as its evidence, the rest only counted
MAX_EVIDENCE = 5
# How many of the nodes a task runs, and the task ids Cosmos derives for them, are listed
MAX_TASK_DETAIL = 20
# How many of a saved query's exports are listed
MAX_EXPORTS = 20

# The order of the review's rows, by the kind as it is written out (``kind_name``)
KIND_ORDER = (
    "model",
    "snapshot",
    "seed",
    "source",
    "exposure",
    "consumer",
    "task",
    "pipeline",
)
_KIND_RANK = {kind: n for n, kind in enumerate(KIND_ORDER)}
_PROJECT_FILES = frozenset(
    {PROJECT_FILE, "packages.yml", "dependencies.yml", "package-lock.yml", "selectors.yml"}
)
_DEFINITION_SUFFIXES = (".sql", ".py", ".csv")
_YAML_SUFFIXES = (".yml", ".yaml")
_MANIFEST_SOURCE_SUFFIXES = (*_DEFINITION_SUFFIXES, *_YAML_SUFFIXES)
_NODE_PATH_KEYS = ("model-paths", "seed-paths", "snapshot-paths")

CATALOG_NOTE = (
    "catalog.json lists what the warehouse held when dbt docs generate last ran. If a changed "
    "model was built before that, a rename no longer shows as a change: set a baseline manifest "
    "to compare with what is deployed."
)
COMPUTING_NOTE = (
    "Column lineage was still being computed, so some models are reached at model level. "
    "This review updates when it finishes."
)
COLUMNS_OFF_NOTE = "Column lineage is turned off, so impact is at model level throughout."
# dbt_project.yml's problems shown as notes: one is usually the cause of the rest
MAX_PROJECT_NOTES = 5
STALE = "its file changed after the manifest was written; run dbt compile to compare its columns"
# How a changed node's SQL compares with its baseline's, in its column diff until it is followed
_COMPARED = "_compared"
# The macros dbt calls itself for each node it builds, which no node's depends_on.macros lists,
# and their implementations for an adapter, such as default__generate_schema_name (LP-a04)
IMPLICIT_MACROS = ("generate_schema_name", "generate_alias_name", "generate_database_name")
# A materialization is the macro materialization_<name>_<adapter>, or _default for any adapter
_MATERIALIZATION = re.compile(r"materialization_(.+)_([^_]+)")


class FileStatus(str, Enum):
    ADDED = "added"
    MODIFIED = "modified"
    DELETED = "deleted"
    RENAMED = "renamed"
    UNTRACKED = "untracked"


_NEW = (FileStatus.ADDED, FileStatus.UNTRACKED)


@dataclass(frozen=True, slots=True)
class ChangedFile:
    """A file that differs from the base, by its path relative to the project. A file beside the
    project, in the workspace, starts with ``../``, as the graph writes a reader's files."""

    path: str
    status: FileStatus
    previous_path: str | None = None  # where a renamed file was


@dataclass(frozen=True, slots=True)
class BaseRef:
    """What the changes are compared with: the ref asked for, and the commit it came to."""

    ref: str | None = None
    commit: str | None = None


def clip(text: str | None, limit: int = TEXT_LIMIT) -> str | None:
    if text is None or len(text) <= limit:
        return text
    return text[: limit - 1] + "…"


def baseline_inputs(
    graph: MetadataGraph, changed: Iterable[ChangedFile], project: DbtProject | None = None
) -> tuple[list[str], list[str]]:
    """What to read from a baseline manifest: the changed nodes, and the changed files.

    The files find what the current graph no longer has, such as a deleted model.
    """
    nodes: set[str] = set()
    files: set[str] = set()
    for file in changed:
        for path in (file.path, file.previous_path):
            if path:
                files.add(path)
                nodes.update(n.id for n in _nodes_for(graph, path, project))
    return sorted(nodes), sorted(files)


def review_changes(
    graph: MetadataGraph,
    changed: Iterable[ChangedFile],
    project: DbtProject,
    baseline: ManifestBaseline | None = None,
    base: BaseRef | None = None,
    outside_workspace: int = 0,
    column_lineage: Callable[[str], ColumnLineageStatus | None] | None = None,
    column_stage: str = "done",
) -> dict[str, Any]:
    """The review of ``changed``, as JSON.

    Args:
        project: the project the paths are relative to; its files are read to check them
            against the manifest
        baseline: a baseline manifest, when one is configured
        outside_workspace: how many changed files are outside the workspace, for the record
        column_lineage: returns a model's column-lineage status, computing it if needed, as in
            ``impact``. Defaults to what the graph has.
        column_stage: how far the indexer is with column lineage (``computing``, ``done``, ``off``)
    """
    status_of = column_lineage or graph.column_lineage.get
    files = sorted(
        {f for f in changed if not _is_output(f.path, project)}, key=lambda f: (f.path, f.status)
    )
    unknowns: list[dict[str, Any]] = []
    other_files: list[dict[str, Any]] = []
    touched: dict[str, _Touched] = {}
    baseline_only: dict[str, _Touched] = {}

    for file in files:
        nodes = _mapped(graph, file, project)
        if nodes:
            for node in nodes:
                touched.setdefault(node.id, _Touched()).add(file, _role(node, file))
            continue
        gone = _baseline_files(baseline, file)
        if gone:
            for node_id in gone:
                baseline_only.setdefault(node_id, _Touched()).add(file, "definition")
            continue
        macro = _macro_change(graph, file, project)
        if macro is not None:
            users, reasons = macro
            for node_id, called in sorted(users.items()):
                touched.setdefault(node_id, _Touched()).add(file, "definition", macro=called)
            unknowns += [_unknown(file.path, "changed file", reason) for reason in reasons]
            continue
        unknown = _unmapped(file, project)
        if unknown is None:
            other_files.append({"path": clip(file.path), "status": file.status.value})
        else:
            unknowns.append(_unknown(file.path, "changed file", unknown))

    if baseline is not None and baseline.error:
        unknowns.append(_unknown(baseline.name, "baseline manifest", baseline.error))

    changed_nodes = []
    column_targets: list[str] = []
    node_targets: list[str] = []
    baselines_used: set[str] = set()
    for node_id in sorted(touched):
        entry = touched[node_id]
        node = graph.nodes[node_id]
        diff = _compare_columns(graph, node, entry, project, baseline, status_of)
        baselines_used.add(diff["baseline"])
        if diff["state"] == "unknown":
            unknowns.append(_unknown(node_id, "column changes", diff["reason"]))
        narrowed = _narrowed(graph, node_id, diff)
        if entry.definition is not None and narrowed is not None:
            column_targets += narrowed  # how its columns are computed is known (LP-85e)
        elif entry.definition is not None:
            node_targets.append(node_id)
            column_targets += _changed_column_ids(graph, node_id, diff)
        elif entry.macro is not None:
            node_targets.append(node_id)  # what it compiles to changed: at model level
        else:
            unknowns.append(
                _unknown(
                    node_id,
                    "properties",
                    f"{entry.files[0]['path']} changed, which documents this node. Properties "
                    "are not followed downstream: if this changes the data, such as the table a "
                    "source reads, analyze the node's impact.",
                )
            )
        changed_nodes.append(_changed_node(graph, node, entry, diff))
    for node_id in sorted(baseline_only):
        changed_nodes.append(_removed_node(baseline, node_id, baseline_only[node_id]))
    changed_nodes.sort(key=lambda n: (KIND_ORDER.index(n["kind"]), n["id"]))

    by_column = _impact_of(graph, column_targets, status_of)
    by_node = _impact_of(graph, node_targets, status_of)
    loads = _loads_reached(graph, by_column, by_node)
    impacted = _merge_impact(graph, by_column, by_node, set(touched), bool(column_targets), loads)
    also_owned: list[tuple[str, str]] = []
    impacted = _one_row(graph, impacted, also_owned)
    upstream = _upstream(
        graph,
        [n for n in sorted(touched) if graph.nodes[n].kind is NodeKind.SOURCE],
        [n for n in sorted(touched) if graph.nodes[n].kind in PIPELINE_KINDS],
    )
    unknowns += [
        _unknown(u.subject, u.reference, u.reason) for u in _all_unknowns(by_column, by_node)
    ]

    result: dict[str, Any] = {
        "project": clip(graph.project_name or project.name),
        "base": {"ref": clip(base.ref), "commit": clip(base.commit)} if base else None,
        "artifacts": {
            "manifestGeneratedAt": clip(graph.manifest.generated_at if graph.manifest else None),
            "dbtVersion": clip(graph.manifest.dbt_version if graph.manifest else None),
            "baselineManifest": _baseline_json(baseline),
        },
        "columnLineage": column_stage,
        "summary": _summary(files, changed_nodes, impacted, unknowns),
        "changedNodes": changed_nodes,
        "impacted": impacted,
        "owners": _owners(impacted, also_owned),
        "pipelines": _pipeline_summaries(
            graph, [*changed_nodes, *impacted, *upstream], by_column, by_node
        ),
        "consumers": reader_summaries(graph, {NodeKind.CONSUMER}),
        "upstream": upstream,
        "unknowns": _deduplicated(unknowns),
        "otherFiles": other_files,
        "outsideWorkspace": outside_workspace,
        "notes": _notes(baselines_used, column_stage, project, graph),
    }
    result["summary"]["unknowns"] = len(result["unknowns"])
    result["markdown"] = render_markdown(result)
    return result


# Files


class _Touched:
    """The changed files that touch a node."""

    def __init__(self) -> None:
        self.files: list[dict[str, str | None]] = []
        self.definition: ChangedFile | None = None
        # A macro it calls that changed, by name, with the file that holds it (LP-a04)
        self.macro: tuple[str, ChangedFile] | None = None

    def add(self, file: ChangedFile, role: str, macro: str | None = None) -> None:
        self.files.append({"path": clip(file.path), "status": file.status.value, "role": role})
        if macro is not None:
            self.macro = self.macro or (macro, file)
        elif role == "definition":
            self.definition = file

    @property
    def status(self) -> str:
        if self.definition:
            return self.definition.status.value
        # What it compiles to changed, though its own file did not
        return FileStatus.MODIFIED.value if self.macro else "properties"


def _mapped(graph: MetadataGraph, file: ChangedFile, project: DbtProject) -> list[Node]:
    """The nodes a changed file defines or documents: dbt's, at its path or where it was, else a
    reader's. A model's YAML can also define a Lightdash table, which is reached from the model
    when it changes, so a file that dbt's nodes map to is theirs alone."""
    paths = [path for path in (file.path, file.previous_path) if path]
    for path in paths:
        nodes = _nodes_for(graph, path, project)
        if nodes:
            return nodes
    for path in paths:
        nodes = [n for n in graph.nodes_for_file(path) if not _in_manifest(n)]
        if nodes:
            return nodes
    return []


def _nodes_for(graph: MetadataGraph, path: str, project: DbtProject | None) -> list[Node]:
    """dbt's nodes for a file, in the project or in one of its packages."""
    nodes = [n for n in graph.nodes_for_file(path) if _in_manifest(n)]
    packages = (project.packages_path if project else "dbt_packages").rstrip("/") + "/"
    if not nodes and path.startswith(packages):
        package, _, inner = path[len(packages) :].partition("/")
        nodes = [n for n in graph.nodes_for_file(inner) if n.package == package and _in_manifest(n)]
    return nodes


def _in_manifest(node: Node) -> bool:
    """dbt's own nodes, the semantic layer's among them."""
    return node.kind in DBT_KINDS or node.tool == SEMANTIC_TOOL


def _is_output(path: str, project: DbtProject) -> bool:
    """dbt writes these: its artifacts and the snapshot cache, when not ignored by git."""
    return path == project.target_path or path.startswith(project.target_path.rstrip("/") + "/")


def _role(node: Node, file: ChangedFile) -> str:
    """How a file relates to a node. A YAML file only describes what it defines, except for the
    semantic layer, whose YAML is its definition, and a tool's, such as a Lightdash chart."""
    if node.tool is not None:
        return "definition"
    if node.kind is NodeKind.EXPOSURE or file.path.endswith(_YAML_SUFFIXES):
        return "properties"
    return "definition"


def _baseline_files(baseline: ManifestBaseline | None, file: ChangedFile) -> list[str]:
    if baseline is None or file.status is not FileStatus.DELETED:
        return []
    return baseline.files.get(file.path, [])


def _macro_change(
    graph: MetadataGraph, file: ChangedFile, project: DbtProject
) -> tuple[dict[str, str], list[str]] | None:
    """The nodes a changed file's macros reach, each with the macro it calls that they reach
    through, and why more may be reached; None if the manifest has no macro in the file.

    A node calls a macro if its depends_on.macros lists it, or one that calls it, however far
    down; a model calls the materialization it is materialized with. dbt calls some macros
    itself, which no depends_on lists, and a test, a hook or an operation may call one (LP-a04).
    """
    found: list[str] = []
    for path in (file.path, file.previous_path):
        if path and not found:
            found = _macros_at(graph, path, project)
    if not found:
        if graph.macros and project.is_under(file.path, "macro-paths"):
            return {}, [
                "a macro the manifest has no record of: run dbt parse or dbt compile, and the "
                "models that call it are followed"
            ]
        return None
    callers: dict[str, list[str]] = {}
    for macro_id, macro in graph.macros.items():
        for called in macro.calls:
            callers.setdefault(called, []).append(macro_id)
    reached = set(found)
    frontier = list(found)
    while frontier:
        for caller in callers.get(frontier.pop(), ()):
            if caller not in reached:
                reached.add(caller)
                frontier.append(caller)

    def name(macro_id: str) -> str:
        return graph.macros[macro_id].name

    users: dict[str, str] = {}
    for node_id, calls in graph.node_macros.items():
        hit = sorted(name(c) for c in calls if c in reached)
        if hit:
            users[node_id] = hit[0]
    materialized: dict[str, str] = {}
    for macro_id in sorted(reached):
        match = _MATERIALIZATION.fullmatch(name(macro_id))
        if match and match.group(2) in ("default", graph.adapter_type or match.group(2)):
            materialized.setdefault(match.group(1), name(macro_id))
    for node in graph.nodes.values():
        if node.id not in users and _in_manifest(node) and node.materialization in materialized:
            users[node.id] = materialized[node.materialization]
    reasons: list[str] = []
    implicit = sorted({name(m) for m in reached if name(m).rpartition("__")[2] in IMPLICIT_MACROS})
    if implicit:
        reasons.append(
            f"dbt calls {', '.join(implicit)} itself, for every node it builds: which ones it "
            "changes is not known"
        )
    elif not users:
        reasons.append(
            "a macro that no model, seed or snapshot calls, as the manifest records it: a test, "
            "a hook or dbt run-operation may call it"
        )
    return users, reasons


def _macros_at(graph: MetadataGraph, path: str, project: DbtProject) -> list[str]:
    """The manifest's macros in a file of the project, or of one of its packages."""
    package: str | None = graph.project_name or project.name
    inner = path
    packages = project.packages_path.rstrip("/") + "/"
    if path.startswith(packages):
        package, _, inner = path[len(packages) :].partition("/")
    return sorted(
        macro_id
        for macro_id, macro in graph.macros.items()
        if macro.path == inner and macro.package == package
    )


def _unmapped(file: ChangedFile, project: DbtProject) -> str | None:
    """Why a file no node maps to matters, or None if it does not."""
    path = file.path
    if path.startswith("../"):
        return None  # beside the project, where no dbt file is
    if path in _PROJECT_FILES:
        return "project configuration: it can change any node, and which ones is not known"
    if project.is_under(path, "macro-paths"):
        return "a macro: it can change any model that calls it, and which ones is not known"
    if any(project.is_under(path, key) for key in _NODE_PATH_KEYS):
        if not path.endswith(_MANIFEST_SOURCE_SUFFIXES):
            return None
        if file.status is FileStatus.DELETED:
            return "deleted, and neither the manifest nor a baseline has a node for it"
        return "not in the manifest yet; run dbt parse or dbt compile to include it"
    return None


# Columns


def _compare_columns(
    graph: MetadataGraph,
    node: Node,
    entry: _Touched,
    project: DbtProject,
    baseline: ManifestBaseline | None,
    status_of: Callable[[str], ColumnLineageStatus | None],
) -> dict[str, Any]:
    if entry.definition is None and entry.macro is not None:
        called, file = entry.macro
        return _not_compared(
            f"it calls {called}, and {file.path} changed, which holds it or a macro it calls: "
            "its columns are not compared, and what is below it is listed at model level"
        )
    if entry.definition is None:
        return _not_compared("only its properties file changed")
    if node.tool == SEMANTIC_TOOL:
        return _not_compared("a change to the semantic layer is followed as a whole")
    if node.tool is not None:
        return _not_compared(f"a change to {tool_label(node.tool)}'s files is followed as a whole")
    if node.kind not in SQL_KINDS:
        return _unknown_columns(f"a {node.kind.value} has no compiled SQL to compare")
    file = entry.definition
    if file.status is FileStatus.DELETED:
        return _not_compared("its file was deleted")
    fresh = _manifest_has_seen(node, project, file)
    if fresh is not None:
        return _unknown_columns(fresh, stale=fresh is STALE)
    status = status_of(node.id)  # may compute it on demand, which records the output columns
    current = graph.output_columns.get(node.id)
    if current is None:
        reason = status.reason if status and status.reason else "column lineage has not reached it"
        return _unknown_columns(f"what it selects is not known: {reason}")

    note = None
    if baseline is not None and not baseline.error:
        before = baseline.nodes.get(node.id)
        if before is None:
            return _diff(graph, current, (), {}, "baseline_manifest", "not in the baseline", node)
        if before.columns is not None:
            diff = _diff(
                graph, current, before.columns, before.types, "baseline_manifest", None, node
            )
            return _with_sql(graph, node, project, before, current, diff)
        note = f"The baseline manifest cannot say: {before.reason}."
    if node.in_catalog:
        columns = [c.name for c in _by_position(graph, node.id) if c.in_catalog]
        return _diff(graph, current, columns, {}, "catalog", note, node)
    if file.status in _NEW:
        return _diff(graph, current, (), {}, "none", "a new file", node)
    advice = "No baseline has it: set lineagePilot.baseline.manifestPath, or run dbt docs generate."
    return _unknown_columns(f"{note} {advice}" if note else advice)


def _with_sql(
    graph: MetadataGraph,
    node: Node,
    project: DbtProject,
    before: BaselineNode,
    current: list[str],
    diff: dict[str, Any],
) -> dict[str, Any]:
    """``diff``, with how its compiled SQL computes each column against the baseline's, when
    that can be said (LP-85e): its columns and settings are the same, and both sides' SQL can be
    read. A column added could be read by a ``*`` below, so then it is followed as before."""
    if diff["added"] or diff["removed"] or before.sql is None:
        return diff
    if before.settings != node.settings_sha256:
        return diff
    sql = _compiled_sql(node, project)
    if sql is None:
        return diff
    found = compare_sql(
        before.sql,
        sql,
        sqlglot_dialect(graph.adapter_type),
        list(current),
        before.relations,
        relation_names(graph, node.id),
    )
    return {**diff, _COMPARED: found}


def _compiled_sql(node: Node, project: DbtProject) -> str | None:
    """The SQL dbt compiled for a node, from its compiled file in the project, or None. Only
    the file the manifest describes: one a later compile of other nodes left behind is not."""
    if not node.compiled_path or node.compiled_sha256 is None:
        return None
    # The manifest is untrusted: placed in the project through any link without the system
    # resolving it (LP-j5h), and read where it leads
    relative = relative_to(project.root / node.compiled_path, project.root)
    if relative is None:
        return None
    path = project.root / relative
    try:
        if not path.is_file() or path.stat().st_size > MAX_SOURCE_BYTES:
            return None
        text = path.read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError):
        return None
    return text if source_sha256(text) == node.compiled_sha256 else None


def _narrowed(graph: MetadataGraph, node_id: str, diff: dict[str, Any]) -> list[str] | None:
    """The columns to follow from a node whose SQL was compared with its baseline's, and says
    so in ``diff``'s reason; None to follow the node as a whole. A column computed differently
    that the graph does not have cannot be followed, so then neither can the others."""
    found: SqlComparison | None = diff.pop(_COMPARED, None)
    if found is None:
        return None
    if found.modified is None:
        diff["reason"] = clip(f"Each of its columns may be computed differently: {found.reason}.")
        return None
    types = [t["name"] for t in diff["typeChanged"]]
    ids = [column_id(node_id, name, graph.adapter_type) for name in (*found.modified, *types)]
    if any(cid not in graph.columns for cid in ids):
        return None
    if found.same:
        reason = (
            "Its compiled SQL and settings are the baseline's, but for the names an environment "
            "gives its relations: nothing below it is listed for its SQL."
        )
    elif found.modified:
        reason = (
            f"Its compiled SQL computes {', '.join(found.modified)} differently from the "
            "baseline's, and its other columns as before: only what reads those is listed."
        )
    else:
        reason = (
            "Its compiled SQL computes each of its columns as the baseline's does: nothing below "
            "it is listed for its SQL."
        )
    if types:
        reason += " What reads a column whose type changed is listed too."
    diff["reason"] = clip(reason)
    return ids


def _manifest_has_seen(node: Node, project: DbtProject, file: ChangedFile) -> str | None:
    """None if the manifest has this model's current text, or why that cannot be said."""
    if node.source_sha256 is None:
        return "the manifest has no source text to check it against, so its compiled SQL may be old"
    path = project.root / file.path
    try:
        # A repository can hold a symlink to anything: a device reports size 0 and never ends
        if relative_to(path, project.root) is None or not path.is_file():
            return "the file is not a regular file inside the project"
        if path.stat().st_size > MAX_SOURCE_BYTES:
            return "the file is too large to check against the manifest"
        # Bytes, because reading as text would change line endings on some platforms only
        text = path.read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError) as e:
        return f"the file cannot be read: {type(e).__name__}"
    return None if source_sha256(text) == node.source_sha256 else STALE


def _by_position(graph: MetadataGraph, node_id: str) -> list[Any]:
    return sorted(
        graph.columns_of(node_id), key=lambda c: (c.ordinal is None, c.ordinal or 0, c.name)
    )


def _diff(
    graph: MetadataGraph,
    current: Iterable[str],
    before: Iterable[str],
    types_before: dict[str, str],
    baseline: str,
    reason: str | None,
    node: Node,
) -> dict[str, Any]:
    adapter = graph.adapter_type
    now = {normalise_identifier(name, adapter): name for name in current}
    then = {normalise_identifier(name, adapter): name for name in before}
    type_changes = []
    for folded in sorted(now.keys() & then.keys()):
        column = graph.columns.get(column_id(node.id, folded, adapter))
        old, new = types_before.get(folded), column.data_type if column else None
        if old and new and old.lower() != new.lower():
            type_changes.append(
                {"name": clip(now[folded]), "before": clip(old), "after": clip(new)}
            )
    return {
        "state": "known",
        "baseline": baseline,
        "added": [clip(now[f]) for f in sorted(now.keys() - then.keys())],
        "removed": [clip(then[f]) for f in sorted(then.keys() - now.keys())],
        "typeChanged": type_changes,
        "stale": False,
        "reason": clip(reason),
    }


def _not_compared(reason: str) -> dict[str, Any]:
    return {**_no_diff("not_compared", reason), "stale": False}


def _unknown_columns(reason: str, stale: bool = False) -> dict[str, Any]:
    return {**_no_diff("unknown", reason), "stale": stale}


def _no_diff(state: str, reason: str) -> dict[str, Any]:
    return {
        "state": state,
        "baseline": "none",
        "added": [],
        "removed": [],
        "typeChanged": [],
        "reason": clip(reason),
    }


def _changed_column_ids(graph: MetadataGraph, node_id: str, diff: dict[str, Any]) -> list[str]:
    """The changed columns the graph has. A removed column is in the graph while the catalog
    still lists it; once it is not, nothing can be traced from it, and what depends on the
    node is reached at model level."""
    if diff["state"] != "known":
        return []
    names = [*diff["removed"], *(t["name"] for t in diff["typeChanged"])]
    ids = (column_id(node_id, name, graph.adapter_type) for name in names)
    return [cid for cid in ids if cid in graph.columns]


def _changed_node(
    graph: MetadataGraph, node: Node, entry: _Touched, diff: dict[str, Any]
) -> dict[str, Any]:
    return {
        "id": node.id,
        "kind": node.kind_name,
        "name": clip(node.name),
        "owner": clip(node.owner or node.group),
        "status": entry.status,
        "files": sorted(entry.files, key=lambda f: (f["path"], f["role"])),
        "columns": diff,
        "tool": node.tool,
        "subkind": node.subkind,
        "pipeline": _own_detail(graph, node) if node.kind in PIPELINE_KINDS else None,
    }


def _removed_node(
    baseline: ManifestBaseline | None, node_id: str, entry: _Touched
) -> dict[str, Any]:
    """A node the baseline has and the current graph does not."""
    assert baseline is not None  # only a baseline can name it
    before = baseline.nodes[node_id]
    return {
        "id": node_id,
        "kind": before.kind,
        "name": clip(before.name),
        "owner": clip(before.owner),
        "status": "deleted",
        "files": sorted(entry.files, key=lambda f: (f["path"], f["role"])),
        "columns": _not_compared("it is in the baseline manifest, but no longer in the manifest"),
        "tool": None,
        "subkind": None,
        "pipeline": None,
    }


# Impact


def _pipeline_summaries(
    graph: MetadataGraph, rows: Iterable[dict[str, Any]], *impacts: Impact | None
) -> list[dict[str, Any]]:
    """Each reader of pipelines, with how many of its pipelines that run on pull requests only run
    something changed or downstream, or may: they have no rows (design D-p). Of Databricks'
    bundles, those that ``rows`` are in, or with no such row all of them (design D-o)."""
    shown = {row["pipeline"]["pipeline"] for row in rows if row.get("pipeline")}
    checks = Checks()
    for result in impacts:
        checks |= result.checks if result else Checks()
    summaries = reader_summaries(graph, PIPELINE_KINDS)
    for summary in summaries:
        if counted := checks.of(summary["tool"]):
            summary["pullRequestOnly"] = counted.to_json()
        read = graph.readers[summary["tool"]]
        bundles = read.bundles if isinstance(read, ReaderSummary) else ()
        of_rows = [bundle for bundle in bundles if not shown.isdisjoint(bundle.pipelines)]
        if of_rows:
            summary["bundles"] = bundles_json(of_rows)
    return summaries


def _impact_of(
    graph: MetadataGraph,
    targets: list[str],
    status_of: Callable[[str], ColumnLineageStatus | None],
) -> Impact | None:
    return impact(graph, targets, column_lineage=status_of) if targets else None


def _merge_impact(
    graph: MetadataGraph,
    by_column: Impact | None,
    by_node: Impact | None,
    changed: set[str],
    columns_known: bool,
    loads: dict[str, set[str]] | None = None,
) -> list[dict[str, Any]]:
    """One entry per node: what column lineage says if it reached it, else the model-level
    fallback. A node that changed itself is listed as changed, not again as impacted. ``loads``
    is what each task loads that the change reaches through it (``_loads_reached``).

    A task reached both ways has what it does from both (LP-60p): column lineage may reach it
    through some of the models it runs, and the model-level fallback through the others, so
    each alone would leave some of them out of its row."""
    loads = loads or {}
    merged: dict[str, dict[str, Any]] = {}
    model_level = by_node.nodes if by_node else {}
    for hit in model_level.values():
        if hit.id not in changed:
            merged[hit.id] = _impacted_json(graph, hit, columns_known, False, loads)
    for hit in by_column.nodes.values() if by_column else ():
        if hit.id not in changed:
            entry = _impacted_json(graph, hit, columns_known, True, loads)
            if hit.id in merged:
                entry["depth"] = min(entry["depth"], merged[hit.id]["depth"])
                node = graph.nodes[hit.id]
                if entry["pipeline"] is not None:
                    via = [*hit.via, *model_level[hit.id].via]
                    entry["pipeline"] = _pipeline_detail(graph, node, via, loads.get(hit.id, set()))
            merged[hit.id] = entry
    return sorted(
        merged.values(),
        key=lambda n: (_KIND_RANK[n["kind"]], n["reach"] != "column", n["depth"], n["id"]),
    )


def _loads_reached(graph: MetadataGraph, *impacts: Impact | None) -> dict[str, set[str]]:
    """What each task loads that the change reaches through it: the impacted nodes reached by a
    step through a ``loads`` edge from it. Only a task reached through what it reads has one."""
    found: dict[str, set[str]] = {}
    for result in impacts:
        for hit in result.nodes.values() if result else ():
            for origin, step in hit.via:
                if loads_step(step) and origin in graph.nodes:
                    found.setdefault(origin, set()).add(hit.id)
    return found


def _upstream(
    graph: MetadataGraph, sources: list[str], changed: Iterable[str] = ()
) -> list[dict[str, Any]]:
    """What loads the changed sources: each task with a ``loads`` edge into one, or into its
    table (design_next_phase section 7.5, item 5). Upstream from a source, a task is reached
    only through what it loads, and the path ends there (``traversal.closes``, LP-5d3), so the
    tasks it waits for are not listed.

    And each of the ``changed`` tasks that loads a dbt node, with what it loads: the change of an
    ingestion file, such as a dlt pipeline or a ``meltano.yml``, is upstream of dbt (section 6.7,
    LP-256.7). Its row is the one a changed source would give it.

    A loader is listed for what it is known to do, not as impacted: its confidence is its
    ``loads`` evidence's, never capped at ``inferred`` as a model-level fallback is."""
    loaders = set(changed)
    loaded = {
        step.ref
        for task in sorted(loaders)
        for step in steps(graph, task, Direction.DOWNSTREAM, Granularity.MODEL)
        if loads_step(step)
    }
    via: dict[str, list[tuple[str, Step]]] = {}
    for target in sorted({*sources, *loaded}):
        every = target in sources
        for step in steps(graph, target, Direction.UPSTREAM, Granularity.MODEL):
            node = graph.nodes.get(step.ref)
            if node is None or node.kind not in PIPELINE_KINDS:
                continue
            if every or (step.ref in loaders and loads_step(step)):
                via.setdefault(step.ref, []).append((target, step))
    rows = []
    for task, reached in via.items():
        node = graph.nodes[task]
        hit = ImpactedNode(
            id=task,
            kind=node.kind,
            depth=1,
            granularity=Granularity.MODEL,
            confidence=strongest(
                *(weakest(*(e.confidence for e in step.edges)) for _, step in reached)
            ),
            via=reached,
            tool=node.tool,
            subkind=node.subkind,
        )
        rows.append(_impacted_json(graph, hit, False, False, {}, upstream=True))
    return sorted(rows, key=lambda n: (_KIND_RANK[n["kind"]], n["id"]))


def _impacted_json(
    graph: MetadataGraph,
    hit: ImpactedNode,
    columns_known: bool,
    by_column: bool,
    loads: dict[str, set[str]],
    upstream: bool = False,
) -> dict[str, Any]:
    node = graph.nodes[hit.id]
    traced = by_column and hit.granularity is Granularity.COLUMN
    capped = not traced and not upstream
    confidence = weakest(hit.confidence, Confidence.INFERRED) if capped else hit.confidence
    reason = hit.reason
    pipeline = (
        _pipeline_detail(graph, node, hit.via, loads.get(hit.id, set()))
        if node.kind in PIPELINE_KINDS
        else None
    )
    if pipeline is not None:
        reason = None
    elif not traced and reason is None:
        reason = (
            "depends on a changed model, but on none of the columns known to have changed"
            if columns_known
            else "the changed columns are not known, so impact is assumed"
        )
    via = [_via_json(origin, step) for origin, step in hit.via]
    # Most rows are reached one way, from one step's evidence: nothing to sort or merge (LP-6ny)
    if len(via) == 1:
        origins = list(via[0]["origins"])
    else:
        via.sort(key=_via_order)
        origins = sorted({origin for v in via for origin in v["origins"]})
    return {
        "id": hit.id,
        "kind": node.kind_name,
        "name": clip(node.name),
        "owner": clip(node.owner or node.group),
        "file": clip(node.file_path),
        "depth": hit.depth,
        "reach": "column" if traced else "model",
        "confidence": confidence.value,
        "origins": origins,
        # A metric's are the fields it reads: it has no columns of its own
        "columns": (
            sorted(clip(split_column_id(c)[1]) for c in (*hit.columns, *hit.reads))
            if hit.columns or hit.reads
            else []
        ),
        "reason": clip(reason),
        "via": via[:MAX_EVIDENCE],
        "viaMore": max(0, len(via) - MAX_EVIDENCE),
        "tool": node.tool,
        "subkind": node.subkind,
        "pipeline": pipeline,
        "exports": _exports(node),
        "sameAs": [],
    }


# The exposures one row lists, as the protocol bounds it


def _one_row(
    graph: MetadataGraph,
    impacted: list[dict[str, Any]],
    also_owned: list[tuple[str, str]] | None = None,
) -> list[dict[str, Any]]:
    """A dbt exposure and the dashboard, chart or page it names that a BI reader found are one
    row (task 9.8, ``readers.exposures``): the reader's, which says which fields it reads, with the
    exposure in its ``sameAs`` and the exposure's owner if it has none. An exposure whose consumer
    the change does not reach keeps its row, with the consumer in its ``sameAs``.

    Nothing is lost (LP-t6n): an exposure the consumer's ``sameAs`` has no room for keeps its own
    row, and the owner of an exposure folded into a row with an owner of its own is added to
    ``also_owned``, with the row, for the owners' table.
    """
    pairs = match_exposures(graph)
    if not pairs:
        return impacted
    rows = {row["id"]: row for row in impacted}
    folded: set[str] = set()
    for exposure, consumer in sorted(pairs.items()):
        exposure_row, consumer_row = rows.get(exposure), rows.get(consumer)
        if consumer_row is not None and len(consumer_row["sameAs"]) < MAX_SAME_AS:
            node = graph.nodes[exposure]
            consumer_row["sameAs"].append(_same_as(node))
            owner = clip(node.owner or node.group)
            if not consumer_row["owner"]:
                consumer_row["owner"] = owner
            elif owner and owner != consumer_row["owner"] and also_owned is not None:
                also_owned.append((owner, consumer))
            if exposure_row is not None:
                folded.add(exposure)
        elif exposure_row is not None:
            exposure_row["sameAs"].append(_same_as(graph.nodes[consumer]))
    return [row for row in impacted if row["id"] not in folded]


def _same_as(node: Node) -> dict[str, Any]:
    return {
        "id": node.id,
        "name": clip(node.name),
        "kind": node.kind_name,
        "tool": node.tool,
        "subkind": node.subkind,
    }


def _exports(node: Node) -> list[str]:
    """The tables a saved query's exports write (task 7.8)."""
    exports = node.properties.get("exports") if node.tool == SEMANTIC_TOOL else None
    if not isinstance(exports, list):
        return []
    names = [clip(e.get("relation") or e.get("name")) for e in exports if isinstance(e, dict)]
    return [name for name in names if name][:MAX_EXPORTS]


def _own_detail(graph: MetadataGraph, node: Node) -> dict[str, Any]:
    """What a changed task runs or reads, the tasks it follows, and what it loads: each step from
    it upstream, and each ``loads`` step downstream, as if each had reached it (LP-o59)."""
    via = [(s.ref, s) for s in steps(graph, node.id, Direction.UPSTREAM, Granularity.MODEL)]
    for step in steps(graph, node.id, Direction.DOWNSTREAM, Granularity.MODEL):
        if loads_step(step):
            via.append((step.ref, step))
    return _pipeline_detail(graph, node, via, set())


def _pipeline_detail(
    graph: MetadataGraph, node: Node, via: list[tuple[str, Step]], reached: set[str]
) -> dict[str, Any]:
    """What a task has to do with the change, from the steps ``via`` that reached it: the nodes
    it runs or reads, the tasks it follows, and what it loads: a changed source, upstream, or
    ``reached``, what the change reaches through it downstream.

    For Cosmos the file states one link for the whole group; the task ids here are derived from
    the manifest, by the mapping in spike S3's README, so they are labelled as such in the UI.
    """
    runs: set[str] = set()
    how: set[str] = set()
    after: set[str] = set()
    loads = set(reached)
    for origin, step in via:
        source = origin.partition("#")[0]
        edge = step.edges[0]
        if loads_step(step):  # upstream: the changed source it loads
            loads.add(source)
        # What it runs, or reads, as a Dagster asset that is not dbt's does (D-b)
        elif edge.kind in (EdgeKind.ORCHESTRATES, EdgeKind.CONSUMES):
            runs.add(source)
            if edge.transformation:
                how.add(edge.transformation)
        else:
            after.add(source)
    properties = node.properties
    derived = properties.get("tasks", {})
    tasks = sorted({task for source in runs for task in derived.get(source, ())})
    names = sorted(graph.nodes[source].name for source in runs)
    loaded = sorted(graph.nodes[target].name for target in loads)
    detail = {
        "tool": node.tool,
        "pipeline": clip(properties.get("pipeline") or properties.get("dag")),
        "operator": clip(properties.get("operator")),
        "how": sorted(clip(h) for h in how),
        "runs": [clip(n) for n in names[:MAX_TASK_DETAIL]],
        "runsMore": max(0, len(names) - MAX_TASK_DETAIL),
        "tasks": [clip(t) for t in tasks[:MAX_TASK_DETAIL]],
        "tasksMore": max(0, len(tasks) - MAX_TASK_DETAIL),
        "after": sorted(clip(graph.nodes[source].name) for source in after)[:MAX_TASK_DETAIL],
        "notes": [clip(n) for n in properties.get("notes", ())],
        "loads": [clip(n) for n in loaded[:MAX_TASK_DETAIL]],
        "loadsMore": max(0, len(loaded) - MAX_TASK_DETAIL),
    }
    # A Dagster schedule's job, which the review shows beside what it runs (task 8.9)
    if isinstance(properties.get("job"), str):
        detail["job"] = clip(properties["job"])
    cron = _cron(graph, node)
    if cron is not None:
        detail["cron"] = cron
    return detail


def _cron(graph: MetadataGraph, node: Node) -> str | None:
    """When a row's node runs, whatever its subkind (LP-1wo, the final phases' L2): its own
    ``cron`` property, as a Dagster schedule's is, or else its pipeline's, as a GitHub Actions
    workflow's ``on.schedule`` and a Databricks job's schedule are, whose rows are their jobs and
    tasks. The property is a cron or a list of them, as a workflow may have several, joined by
    ``; ``: a cron's own fields hold commas and spaces, never a semicolon. ``clip`` marks a cut;
    more crons than it keeps characters could not show, so they are not joined."""
    pipeline = graph.nodes.get(pipeline_of(node))
    holders = [node]
    if pipeline is not None and pipeline is not node and pipeline.kind is NodeKind.PIPELINE:
        holders.append(pipeline)
    for holder in holders:
        value = holder.properties.get("cron")
        crons = [value] if isinstance(value, str) else value if isinstance(value, list) else []
        crons = [c for c in crons[:TEXT_LIMIT] if isinstance(c, str) and c.strip()]
        if crons:
            return clip("; ".join(crons))
    return None


def _via_order(via: dict[str, Any]) -> tuple[str, str]:
    return (via["source"], via["target"])


def _via_json(origin: str, step: Step) -> dict[str, Any]:
    """One step that reached a row, with its evidence. ``_value_`` is ``value`` without a call, for
    tens of thousands of steps."""
    edges = step.edges
    if len(edges) == 1 and len(edges[0].evidence) == 1:  # nearly every step (LP-6ny)
        evidence = edges[0].evidence[0]
        confidence, origins = evidence.confidence, [evidence.origin._value_]
    else:
        confidence = weakest(*(e.confidence for e in edges))
        origins = sorted({ev.origin._value_ for e in edges for ev in e.evidence})
    return {
        "source": origin,
        "target": step.ref,
        "confidence": confidence._value_,
        "origins": origins,
    }


def _all_unknowns(*impacts: Impact | None) -> list[Unresolved]:
    return [u for found in impacts if found is not None for u in found.unknowns]


# Summary


def _unknown(subject: str, reference: str, reason: str) -> dict[str, Any]:
    return {"subject": clip(subject), "reference": clip(reference), "reason": clip(reason)}


def _deduplicated(unknowns: list[dict[str, Any]]) -> list[dict[str, Any]]:
    unique = {(u["subject"], u["reference"], u["reason"]): u for u in unknowns}
    return [unique[key] for key in sorted(unique)]


def _summary(
    files: list[ChangedFile],
    changed_nodes: list[dict[str, Any]],
    impacted: list[dict[str, Any]],
    unknowns: list[dict[str, Any]],
) -> dict[str, Any]:
    kinds: dict[str, int] = {}
    for node in impacted:
        kinds[node["kind"]] = kinds.get(node["kind"], 0) + 1
    columns = 0
    stale = 0
    for node in changed_nodes:
        diff = node["columns"]
        columns += len(diff["added"]) + len(diff["removed"]) + len(diff["typeChanged"])
        stale += diff["stale"]
    return {
        "changedFiles": len(files),
        "changedNodes": len(changed_nodes),
        "changedColumns": columns,
        "staleNodes": stale,
        "impacted": dict(sorted(kinds.items())),
        "impactedByColumn": sum(1 for n in impacted if n["reach"] == "column"),
        "unknowns": len(unknowns),
    }


def _owners(
    impacted: list[dict[str, Any]], also_owned: Iterable[tuple[str, str]] = ()
) -> list[dict[str, Any]]:
    """Impacted nodes by owner, named owners first; nobody's nodes are listed, not lost. A row
    is also listed under each owner in ``also_owned``: an exposure's, folded into it."""
    by_owner: dict[str | None, set[str]] = {}
    for node in impacted:
        by_owner.setdefault(node["owner"], set()).add(node["id"])
    for owner, node_id in also_owned:
        by_owner.setdefault(owner, set()).add(node_id)
    named = sorted(owner for owner in by_owner if owner is not None)
    order: list[str | None] = [*named, *([None] if None in by_owner else [])]
    return [{"owner": owner, "nodes": sorted(by_owner[owner])} for owner in order]


def _baseline_json(baseline: ManifestBaseline | None) -> dict[str, Any] | None:
    if baseline is None:
        return None
    return {
        "name": clip(baseline.name),
        "sha256": baseline.sha256,
        "generatedAt": clip(baseline.generated_at),
        "dbtVersion": clip(baseline.dbt_version),
    }


def _notes(
    baselines_used: set[str],
    column_stage: str,
    project: DbtProject | None = None,
    graph: MetadataGraph | None = None,
) -> list[str]:
    notes = []
    if graph is not None and graph.manifest is not None:
        semantic = any(node.tool == SEMANTIC_TOOL for node in graph.nodes.values())
        if without_semantic_layer(graph.manifest.dbt_version, int(semantic)):
            notes.append(FUSION_NOTE)
    if "catalog" in baselines_used:
        notes.append(CATALOG_NOTE)
    if column_stage == "computing":
        notes.append(COMPUTING_NOTE)
    elif column_stage == "off":
        notes.append(COLUMNS_OFF_NOTE)
    # What dbt_project.yml could not give, and the default used instead, changes what the review
    # can follow: a templated macro-paths makes a changed macro an "other file" (LP-gi7). Never
    # with the project's folder, which is this machine's, not the pull request's.
    for problem in (project.problems if project is not None else ())[:MAX_PROJECT_NOTES]:
        problem = problem.replace(str(project.root), "the project's folder")
        notes.append(clip(problem if PROJECT_FILE in problem else f"{PROJECT_FILE}: {problem}"))
    return notes
