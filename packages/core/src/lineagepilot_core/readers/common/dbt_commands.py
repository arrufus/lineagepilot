"""What a dbt command runs: the dbt project, and the nodes its selection picks (task 10.3, S1).

A reader that finds a dbt command turns it into a link: the Airflow reader in a ``BashOperator``,
a dbt operator or Cosmos, and Phase 10's readers in a Databricks ``dbt_task`` and a GitHub Actions
step. The project and the nodes are worked out here, from plain strings, the same way for every
reader. How the strings are read from a reader's own files, such as the evaluator's values in a
DAG file, stays with that reader. ``command_link`` does it all for a command in a declarative file.

Each function writes to the record the reader keeps for the link:

- ``notes``: what was assumed, in order;
- ``confidence``: the weakest of what the link was read from;
- ``unknown_reasons`` and ``categories``: why the link cannot be resolved, if it cannot (``why``);
- ``project_path_raw``: the project path as it was written;
- ``manifest``, ``resolved_nodes`` and ``resolved_models``: the manifest the selection ran over,
  and the nodes it picked.

A dbt asset definition in Dagster has no command, so the Dagster reader keeps its own records and
takes only ``SELECTABLE`` from here.
"""

from __future__ import annotations

import posixpath
from dataclasses import dataclass
from typing import Any

from lineagepilot_core.readers.common.categories import UnknownCategory, most_specific
from lineagepilot_core.readers.common.manifest import Manifest
from lineagepilot_core.readers.common.projects import ManifestChoice, ProjectIndex
from lineagepilot_core.readers.common.safe_io import env_tail, is_absolute
from lineagepilot_core.readers.common.selector import select as run_select
from lineagepilot_core.readers.common.shell import DbtInvocation
from lineagepilot_core.readers.common.values import weakest

# What a dbt command, or a dbt asset definition, can select
SELECTABLE = ("model", "seed", "snapshot")
# What each command runs, of what it selects: ``dbt test`` the selected nodes that have a test.
# Any other command runs no node.
RESOURCE_TYPES_FOR_COMMAND = {
    "run": ("model",),
    "test": ("model", "seed", "snapshot"),
    "build": ("model", "seed", "snapshot"),
    "seed": ("seed",),
    "snapshot": ("snapshot",),
}


@dataclass(frozen=True)
class Container:
    """dbt runs in a container, so the paths it is given are the container's (LP-c05).
    ``mounts`` are its bind mounts that could be read: (the path in the container, the host
    folder)."""

    mounts: tuple[tuple[str, str], ...] = ()


def why(record: dict[str, Any], category: UnknownCategory, reason: str) -> None:
    """The link cannot be resolved, for this reason."""
    record["unknown_reasons"].append(reason)
    record["categories"].append(category.value)


def find_project(
    record: dict[str, Any],
    path: str | None,
    base_dir: str | None,
    index: ProjectIndex,
    label: str = "project_dir",
    container: Container | None = None,
) -> str | None:
    """The dbt project directory in the workspace that ``path`` names, relative to ``base_dir``,
    the command's working directory. Without a ``path``, dbt uses its working directory, so it is
    the working directory's project, or else the workspace's only one. ``label`` names the path
    in notes and reasons. None when there is no project, with the reason in the record.

    ``container`` says dbt runs in a container, so a path is the container's: one that matches
    no project goes through the container's bind mounts, and then, with exactly one dbt project
    in the workspace, to that project (LP-c05). Both are ``heuristic``.
    """
    if path is None:
        if base_dir:
            m = index.match(base_dir)
            if m.path:
                record["notes"].append(
                    f"project taken from the working directory {base_dir}"
                    + (f"; {m.note}" if m.note else "")
                )
                record["confidence"] = weakest(record["confidence"], m.conf)
                return m.path
            if container is not None:
                mounted = _through_mount(record, base_dir, container, index)
                if mounted:
                    return mounted
            record["notes"].append(f"the working directory {base_dir} is not known: {m.reason}")
        only = index.only_project()
        if only:
            record["notes"].append(
                f"no {label}: dbt uses its working directory; "
                "assumed the only dbt project in the workspace"
            )
            record["confidence"] = weakest(record["confidence"], "heuristic")
            return only
        why(record, UnknownCategory.NO_PROJECT, f"no {label} and the working directory is unknown")
        return None
    record["project_path_raw"] = path
    if "{{" in path:
        why(record, UnknownCategory.JINJA, f"{label} contains a Jinja template: {path}")
        return None
    m = index.match(path, base_dir)
    if m.path is None and container is not None:
        inside = path
        if base_dir and not is_absolute(path) and env_tail(path) is None:
            inside = posixpath.normpath(posixpath.join(base_dir, path))
        found = _through_mount(record, inside, container, index) or _only_in_container(
            record, path, label, index
        )
        if found:
            return found
    if m.path is None:
        why(record, UnknownCategory.NO_PROJECT, m.reason or f"{label} {path!r} not found")
        return None
    if m.note:
        record["notes"].append(m.note)
    record["confidence"] = weakest(record["confidence"], m.conf)
    return m.path


def _through_mount(
    record: dict[str, Any], path: str, container: Container, index: ProjectIndex
) -> str | None:
    """A path in the container, through the bind mount whose target holds it: the longest
    one decides. The host folder is matched as any project path is (LP-c05)."""
    for target, source in sorted(container.mounts, key=lambda m: -len(m[0])):
        root = target.rstrip("/")
        if path != root and not path.startswith(f"{root}/"):
            continue
        rest = path[len(root) :].strip("/")
        host = posixpath.join(source, rest) if rest else source
        m = index.match(host)
        if m.path is None:
            return None
        record["notes"].append(
            f"container path {path!r} is mounted from the host folder {host!r}"
            + (f"; {m.note}" if m.note else "")
        )
        record["confidence"] = weakest(record["confidence"], "heuristic")
        return m.path
    return None


def _only_in_container(
    record: dict[str, Any], raw: str, label: str, index: ProjectIndex
) -> str | None:
    """A container path that names no project, and no mount: the workspace's only project,
    if it has exactly one (LP-c05). With two or more, it stays unknown."""
    only = index.only_project()
    if only is None:
        return None
    record["notes"].append(
        f"{label} {raw!r} is a path in the container, and neither it nor a mount names a dbt "
        "project here; assumed the only dbt project in the workspace"
    )
    record["confidence"] = weakest(record["confidence"], "heuristic")
    return only


def select_nodes(
    record: dict[str, Any],
    choice: ManifestChoice,
    command: str | None,
    select: list[str],
    exclude: list[str],
    selector: str | None,
    index: ProjectIndex,
) -> Manifest | None:
    """The nodes ``command`` runs, of those its selection picks in the project's manifest, as
    ``choice`` gives it. A command that runs no node, such as ``dbt deps``, resolves to none. The
    manifest the selection ran over, or None when there is none."""
    if choice.manifest is None:
        why(record, UnknownCategory.NO_PROJECT, choice.reason or "no manifest available")
        return None
    m = choice.manifest
    if choice.kind == "stand_in" and not m.of_type("model"):
        why(
            record,
            UnknownCategory.GENERATED_PROJECT,
            "dbt project has no model files in the workspace (generated at build time?)",
        )
    record["manifest"] = {
        "kind": choice.kind,
        "path": index.relative(m.path) if m.path else None,
        **m.artifact_version(),
    }
    record["notes"].extend(choice.notes)
    record["confidence"] = weakest(record["confidence"], choice.conf)
    types = RESOURCE_TYPES_FOR_COMMAND.get(command or "", None)
    if types is None:
        record["resolved_models"], record["resolved_nodes"] = [], []
        return m
    sel = run_select(m, select or None, exclude or None, selector, resource_types=SELECTABLE)
    if sel.unknown:
        why(record, UnknownCategory.UNSUPPORTED_SELECTOR, sel.why)
        return m
    record["notes"].extend(sel.notes)
    ids = sorted(sel.ids)  # type: ignore[arg-type]
    nodes = [i for i in ids if m.nodes[i].resource_type in types]
    if command == "test":
        nodes = [i for i in nodes if i in m.tested]
        record["notes"].append("dbt test: linked to selected nodes that have at least one test")
    record["resolved_nodes"] = nodes
    record["resolved_models"] = [i for i in nodes if m.nodes[i].resource_type == "model"]
    return m


def command_link(
    invocation: DbtInvocation,
    index: ProjectIndex,
    *,
    file: str,
    line: int,
    text: str,
    label: str = "project_dir",
    container: Container | None = None,
) -> dict[str, Any]:
    """What one dbt command runs, as a link a declarative file's reader writes: a Databricks
    ``dbt_task``'s command, or one in a GitHub Actions step, at ``file`` and ``line``.

    Its ``status`` is ``resolved``, with the nodes it runs in ``resolved_nodes``, or ``unknown``,
    with why: the most specific ``category``, and every ``reason``. ``other_project`` is set when
    it runs another of the workspace's dbt projects, which that project's own server reads."""
    link: dict[str, Any] = {
        "file": file,
        "line": line,
        "command": text[:500],
        "dbt_command": invocation.command,
        "select": invocation.select,
        "exclude": invocation.exclude,
        "selector": invocation.selector,
        "confidence": "declared",
        "notes": list(invocation.notes),
        "unknown_reasons": [],
        "categories": [],
        "project_path": None,
        "manifest": None,
        "resolved_nodes": None,
    }
    for category, reason in invocation.unknowns():
        why(link, category, reason)
    project = find_project(
        link, invocation.project_dir, invocation.cwd, index, label, container=container
    )
    if project is not None:
        link["project_path"] = index.relative(project)
        if index.is_other_project(project):
            link["other_project"] = True
        elif "dbt_command" not in invocation.unknown_fields:
            select_nodes(
                link,
                index.manifest_for(project),
                invocation.command,
                invocation.select,
                invocation.exclude,
                invocation.selector,
                index,
            )
    finish_link(link)
    return link


def finish_link(link: dict[str, Any]) -> None:
    """Whether a link is resolved or unknown, once everything about it is known."""
    link.pop("resolved_models", None)
    link["notes"] = list(dict.fromkeys(link["notes"]))
    if link["resolved_nodes"] is not None and not link["unknown_reasons"]:
        link["status"] = "resolved"
        return
    if not link["unknown_reasons"]:
        why(link, UnknownCategory.NOT_LITERAL, "the nodes it runs cannot be worked out")
    link["status"] = "unknown"
    link["category"] = most_specific(link["categories"])
    link["reason"] = "; ".join(dict.fromkeys(link["unknown_reasons"]))
    link["resolved_nodes"] = None
