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
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from lineagepilot_core.readers.common.categories import UnknownCategory, most_specific
from lineagepilot_core.readers.common.manifest import Manifest
from lineagepilot_core.readers.common.projects import ManifestChoice, ProjectIndex
from lineagepilot_core.readers.common.safe_io import env_tail, is_absolute
from lineagepilot_core.readers.common.selector import EAGER, TESTS, fusion
from lineagepilot_core.readers.common.selector import select as run_select
from lineagepilot_core.readers.common.shell import TAKES_RESOURCE_TYPES, DbtInvocation
from lineagepilot_core.readers.common.values import weakest

# What a dbt command, or a dbt asset definition, can select
SELECTABLE = ("model", "seed", "snapshot")
# What each command runs, of what it selects: ``dbt test`` the selected nodes that have a test it
# runs. Any other command runs no node, but for ``RETRY``.
RESOURCE_TYPES_FOR_COMMAND = {
    "run": ("model",),
    "test": ("model", "seed", "snapshot"),
    "build": ("model", "seed", "snapshot"),
    "seed": ("seed",),
    "snapshot": ("snapshot",),
}
# The resource types each command runs, tests too: what dbt 1.12 keeps of a YAML selector that
# another names, before it follows its parents and children (LP-9xqb)
RUNS = {
    "run": ("model",),
    "test": TESTS,
    "build": (*SELECTABLE, *TESTS, "exposure", "saved_query", "function"),
    "seed": ("seed",),
    "snapshot": ("snapshot",),
}
# What runs again the nodes that failed, or were skipped, in an earlier command's run
RETRY = "retry"


def runs_of(
    command: str | None,
    resource_types: Sequence[str] = (),
    exclude_resource_types: Sequence[str] = (),
) -> tuple[str, ...]:
    """The resource types ``command`` runs, tests too: ``RUNS``, cut to its ``--resource-type``
    and less its ``--exclude-resource-type``, which dbt build and dbt test take, as dbt 1.11's
    ``resource_types_from_args`` does (LP-tsrw). ``all`` and ``default`` are every type the
    command runs."""
    every = RUNS.get(command or "", ())
    if command not in TAKES_RESOURCE_TYPES:
        return every
    given = set(resource_types) or set(every)
    if given & {"all", "default"}:
        given |= set(every)
    given -= set(exclude_resource_types)
    return tuple(kind for kind in every if kind in given)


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
    earlier: bool = False,
    indirect: str | None = None,
    resource_types: Sequence[str] = (),
    exclude_resource_types: Sequence[str] = (),
) -> Manifest | None:
    """The nodes ``command`` runs, of those its selection picks in the project's manifest, as
    ``choice`` gives it. A command that runs no node, such as ``dbt deps``, resolves to none. The
    manifest the selection ran over, or None when there is none.

    ``earlier`` says the same task runs the project's nodes before this command, which then are
    all that ``dbt retry`` can run. Without it, they are an unknown: those of another run.

    ``indirect`` is the command's ``--indirect-selection``, or its environment's: which tests are
    selected with the nodes they test. Without it, it is the project's (LP-ishc), but for dbt
    Fusion, which does not read that, and takes the command's over a YAML selector's (LP-7747).
    A test selected with none of the nodes it tests, as ``test_type:unit`` selects one, is read
    as those nodes.

    ``resource_types`` and ``exclude_resource_types`` are the command's ``--resource-type`` and
    ``--exclude-resource-type``, which cut what it runs (LP-tsrw). A selected node of a type it
    does not run is linked when it runs one of the node's tests, as ``dbt test`` is."""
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
    if command == RETRY and not earlier:
        reason = (
            "dbt retry runs again what failed, or was skipped, in an earlier run of dbt, which is "
            "known only when it runs"
        )
        why(record, UnknownCategory.UNSUPPORTED_SELECTOR, reason)
        return m
    if command == RETRY:
        record["notes"].append("dbt retry: linked by the task's earlier dbt commands")
    types = RESOURCE_TYPES_FOR_COMMAND.get(command or "", None)
    if types is None:
        record["resolved_models"], record["resolved_nodes"] = [], []
        return m
    runs = runs_of(command, resource_types, exclude_resource_types)
    if runs != RUNS[command or ""]:
        given = " ".join(
            [*(f"--resource-type {t}" for t in resource_types)]
            + [f"--exclude-resource-type {t}" for t in exclude_resource_types]
        )
        shown = ", ".join(runs) if runs else "none of the resource types"
        record["notes"].append(f"{given}: it runs {shown}")
    built = [kind for kind in types if kind in runs]
    run_tests = [kind for kind in TESTS if kind in runs]
    # dbt Fusion does not read the kind in dbt_project.yml's flags: (2.0.9, LP-7747)
    project = None if fusion(m.dbt_version) else choice.indirect_selection
    sel = run_select(
        m,
        select or None,
        exclude or None,
        selector,
        resource_types=SELECTABLE,
        tests=bool(run_tests),
        indirect=indirect or project or EAGER,
        runs=runs,
        told=indirect is not None,
    )
    if sel.unknown:
        why(record, UnknownCategory.UNSUPPORTED_SELECTOR, sel.why)
        return m
    record["notes"].extend(sel.notes)
    if sel.default:
        record["default_selector"] = sel.default
    if run_tests and (kind := indirect or project):
        where = "" if indirect else ", in dbt_project.yml"
        record["notes"].append(f"which tests it selects: --indirect-selection {kind}{where}")
    elif run_tests and choice.indirect_selection:
        record["notes"].append(
            f"dbt_project.yml's flags: set indirect_selection: {choice.indirect_selection}, "
            "which dbt Fusion does not read (2.0.9)"
        )
    ids = sorted(sel.ids)  # type: ignore[arg-type]
    tests = {t for t in sel.tests if m.nodes[t].resource_type in run_tests}
    nodes = [i for i in ids if m.nodes[i].resource_type in built]
    if run_tests and len(built) < len(types):
        # dbt test, or dbt build cut to fewer types: a node it does not run, by its tests
        nodes += [
            i
            for i in ids
            if m.nodes[i].resource_type in types
            and m.nodes[i].resource_type not in built
            and not m.children[i].isdisjoint(tests)
        ]
        nodes.sort()
        if command == "test":
            record["notes"].append("dbt test: linked to selected nodes that have at least one test")
        else:
            record["notes"].append(
                "linked to the selected nodes of a type it does not run that have at least one "
                "test it runs"
            )
    alone = {t for t in sel.alone if m.nodes[t].resource_type in run_tests}
    if alone:
        tested = {
            parent
            for test in alone
            for parent in m.parents[test]
            if m.nodes[parent].resource_type in SELECTABLE and not m.nodes[parent].external
        }
        if tested:
            nodes = sorted({*nodes, *tested})
            record["notes"].append(
                "selects tests without the nodes they test: linked to those nodes"
            )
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
    ran: set[str] | None = None,
) -> dict[str, Any]:
    """What one dbt command runs, as a link a declarative file's reader writes: a Databricks
    ``dbt_task``'s command, or one in a GitHub Actions step, at ``file`` and ``line``. ``ran``
    holds the dbt projects whose nodes the same task has run so far, by path, for ``dbt retry``:
    a reader keeps one set for each task, and this command's project is added to it.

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
        path = link["project_path"] = index.relative(project)
        earlier = ran is not None and path in ran
        if ran is not None and invocation.command in RESOURCE_TYPES_FOR_COMMAND:
            ran.add(path)
        if index.is_other_project(project):
            link["other_project"] = True
        elif "dbt_command" not in invocation.unknown_fields:
            manifest = select_nodes(
                link,
                index.manifest_for(project),
                invocation.command,
                invocation.select,
                invocation.exclude,
                invocation.selector,
                index,
                earlier=earlier,
                indirect=invocation.indirect_selection,
                resource_types=invocation.resource_types,
                exclude_resource_types=invocation.exclude_resource_types,
            )
            if manifest is not None and not link["resolved_nodes"] and not link["unknown_reasons"]:
                _selects_nothing(link, manifest, invocation)
    finish_link(link)
    return link


def _selects_nothing(link: dict[str, Any], manifest: Manifest, invocation: DbtInvocation) -> None:
    """A selection that matches nothing dbt runs in the manifest is not known to run nothing: a
    model may be renamed, or disabled in this manifest and switched on where the command runs
    (LP-2stu). One that matches what this command does not run, as ``dbt seed -s a_model`` does,
    runs nothing, and so does a command with no selection in a project with nothing for it, unless
    the project has a default selector."""
    if invocation.command not in RESOURCE_TYPES_FOR_COMMAND:
        return
    selection = (
        invocation.selector or " ".join(invocation.select) or link.get("default_selector") or ""
    )
    if not (selection or invocation.select):
        return
    matched = run_select(
        manifest,
        invocation.select or None,
        None,
        invocation.selector,
        resource_types=(*SELECTABLE, *TESTS),
        include_external=True,
    )
    if not matched.ids:
        reason = (
            f"{selection[:200]} matches nothing dbt runs in this manifest: was a model renamed, "
            "or is it disabled there?"
        )
        why(link, UnknownCategory.SELECTS_NOTHING, reason)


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
