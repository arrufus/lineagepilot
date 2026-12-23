"""What is particular to scoring the GitHub Actions reader (task 10.9; ../score.py runs it).

The unit is a **step** that runs dbt, as the labels have it (README.md). A step is no node of the
graph: it is the evidence of its job's links, with its file and line. So the reader is scored on
its read, the JSON its linker turns into those links, where each dbt command and each unknown has
its place. A command or an unknown is a step's when its line is in the step, read as syntax from
the file it is written in: a step of a composite action or a reusable workflow is one step,
whichever jobs call it, and does what it does for any of them.

A link is **correct** when the step's commands build or test exactly the label's models. Seeds and
snapshots are compared apart, as ``other_nodes``, so a wrong one is reported without changing what
the miss rate means; a step whose label names nothing else is compared by them. A label that
expects ``none`` is correct when the step links to nothing and nothing about it is unknown, whether
the reader read a command that builds nothing, such as ``dbt deps``, or said nothing. A step with
an unknown is ``unknown``, even when another of its commands was read, unless its nodes are all
the label's.

A job that runs a script with nothing said of dbt is only counted by the reader. The one that was
frozen counted it only in a workflow that runs dbt elsewhere, and said nothing of the others' jobs.
A workflow that only others call, and none here does, is only in the reader's problems. Where a
label expects a link each is a miss, with its own reason.

The nodes a command selects are worked out in the manifest ``dbt parse`` would write for the
project (``../dbt_files.py`` and ``targets.json``), as in the user's editor. Each repository is
read once for each of its dbt projects, as the server reads one at a time, and the reads are
pooled: the reader keeps a command that runs another project for that project's read. It is read
with the default paths, as no label names any others.

Frozen on 16 December 2026 at f6e40a4 (0.6.0's reader, after task 10.9's fixtures):
reader_sha256 83606721e078c7e56276c87b6d36293e59132c97692c777f08227ef3106c9d52
"""

from __future__ import annotations

import json
import sys
import tempfile
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import yaml

HERE = Path(__file__).resolve().parent
if str(HERE.parent) not in sys.path:
    sys.path.insert(0, str(HERE.parent))

import bi  # noqa: E402
import dbt_files  # noqa: E402

# What decides the answer, under lineagepilot_core: the reader, its linker included; the shared
# reading and matching code, which reads a dbt command and selects its nodes; the parsers it
# reads YAML and JSON with; the dbt parser; and how identifiers are folded. More than may be
# needed, so that the freeze is strict.
# Since LP-5hw it also holds every parser and rule these import, and what those import
# (test_corpus_score.py checks it), so results scored before then have other hashes.
HASH_FILES = (
    "readers/github_actions/*.py",
    "readers/common/*.py",
    "parsers/safe_yaml.py",
    "parsers/_json.py",
    "parsers/data_flow_annotations.py",
    "parsers/sql_lineage.py",
    "parsers/dbt_parser.py",
    "parsers/dbt_config.py",
    "graph/ids.py",
    "parsers/base.py",
    "parsers/dbt_semantic.py",
    "parsers/sql_parser.py",
)
# What the results are broken down by: what the label expects, as every unit is a step
GROUP = "expect"
# Each repository's dbt projects' targets (../dbt_files.py)
TARGETS = HERE / "targets.json"
# A workflow larger than this is not parsed for its steps' places: a place is then its line
_MAX_PARSE = 2 * 1024 * 1024


class Places:
    """Which step a line of a workflow or an action is in: the step's first line."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.steps: dict[str, list[tuple[int, int]]] = {}

    def step(self, file: str, line: int) -> tuple[str, int]:
        if file not in self.steps:
            self.steps[file] = self._read(self.root / file)
        around = [
            (last - first, first) for first, last in self.steps[file] if first <= line <= last
        ]
        # The smallest, as a step may hold others that run together
        return file, min(around)[1] if around else line

    @staticmethod
    def _read(path: Path) -> list[tuple[int, int]]:
        try:
            if path.is_symlink() or path.stat().st_size > _MAX_PARSE:
                return []
            text = path.read_bytes().decode("utf-8", errors="replace")
            document = yaml.compose(text, Loader=yaml.SafeLoader)
        except (OSError, yaml.YAMLError, RecursionError):
            return []
        owners = [_child(document, "runs")]
        jobs = _child(document, "jobs")
        if isinstance(jobs, yaml.MappingNode):
            owners += [job for _, job in jobs.value]
        return [place for owner in owners for place in _extents(_child(owner, "steps"), text)]


def _child(node: Any, key: str) -> Any:
    if isinstance(node, yaml.MappingNode):
        return next((v for k, v in node.value if getattr(k, "value", None) == key), None)
    return None


def _extents(steps: Any, text: str) -> Iterator[tuple[int, int]]:
    """Each step's first and last lines, those that run together after the step that holds them."""
    if not isinstance(steps, yaml.SequenceNode):
        return
    for n, step in enumerate(steps.value):
        first = step.start_mark.line + 1
        # A block's end is where what follows it starts, on a later line unless the file ends
        # there; a {...} ends on its own last line
        end = steps.value[n + 1].start_mark if n + 1 < len(steps.value) else step.end_mark
        inside = end is step.end_mark and (step.flow_style or end.index >= len(text))
        yield first, max(first, end.line + 1 if inside else end.line)
        yield from _extents(_child(step, "parallel"), text)


def _scan(root: Path, label: dict[str, Any], paths: Any) -> dict[str, Any]:
    """Each step the reader says something about, by its place, with what it builds."""
    from lineagepilot_core.graph.ids import pipeline_node_id
    from lineagepilot_core.readers.github_actions.link import link_github_actions
    from lineagepilot_core.readers.github_actions.scan import scan_github_actions

    found = dbt_files.targets(TARGETS)
    places = Places(root)
    steps: dict[tuple[str, int], dict[str, Any]] = {}
    out: dict[str, Any] = {
        "files": [],
        "problems": [],
        "notes": [],
        "file_unknowns": {},
        "opaque_jobs": set(),
        "left_out_jobs": set(),
    }
    with tempfile.TemporaryDirectory() as scratch:
        for project in label.get("dbt_projects") or ["."]:
            project = bi.norm(project)
            entry = dbt_files.entry_for(found, label["repo"], project)
            graph, manifest, notes = dbt_files.index(root, project, entry, Path(scratch))
            out["notes"] += [f"{project}: {n}" for n in notes]
            # Through JSON, as it comes from the child process
            scan = json.loads(
                json.dumps(scan_github_actions(root / project, root, paths, manifest=manifest))
            )
            link_github_actions(graph, scan)
            out["problems"] += [p for p in scan["problems"] if p not in out["problems"]]
            out["files"] = sorted({*out["files"], *scan["files"]["workflows"]})
            for unknown in scan["unknowns"]:
                reasons = out["file_unknowns"].setdefault(unknown["file"], [])
                if unknown["reason"][:300] not in reasons:
                    reasons.append(unknown["reason"][:300])
            # A job that runs dbt as well is in the graph, and is not counted
            unread = sum(
                job["opaque"] and not job["dbt"] for w in scan["workflows"] for job in w["jobs"]
            )
            counts_all = graph.readers["github_actions"].opaque_tasks >= unread
            for workflow in scan["workflows"]:
                listed = pipeline_node_id("github_actions", workflow["id_name"]) in graph.nodes
                for job in workflow["jobs"]:
                    if job["opaque"]:
                        jobs = out["opaque_jobs" if listed or counts_all else "left_out_jobs"]
                        jobs.add((job["file"], job["key"]))
                    for said in [*job["runs"], *job["unknowns"]]:
                        place = places.step(said["file"], said["line"])
                        step = steps.setdefault(place, _step(place))
                        _add(step, said, project, f"{workflow['file']}:{job['key']}")
    out["left_out_jobs"] -= out["opaque_jobs"]  # counted in another project's read
    return {"root": root, "places": places, "records": steps, **out}


def _step(place: tuple[str, int]) -> dict[str, Any]:
    return {
        "file": place[0],
        "line": place[1],
        "jobs": [],
        "projects": [],
        "commands": [],
        "nodes": [],
        "confidences": [],
        "unknowns": [],
    }


def _add(step: dict[str, Any], said: dict[str, Any], project: str, job: str) -> None:
    """A dbt command the reader read in the step, or an unknown it gives there."""
    if job not in step["jobs"]:
        step["jobs"].append(job)
    if "command" in said and said["command"] not in step["commands"]:
        step["commands"].append(said["command"])
    if said.get("status") == "resolved":
        if said["resolved_nodes"]:
            step["nodes"] = sorted({*step["nodes"], *said["resolved_nodes"]})
            step["confidences"].append(said["confidence"])
            if project not in step["projects"]:
                step["projects"].append(project)
        return
    unknown = {"category": said.get("category"), "reason": str(said.get("reason"))[:300]}
    if unknown not in step["unknowns"]:
        step["unknowns"].append(unknown)


def _default_paths(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    from lineagepilot_core.readers.github_actions.discovery import DEFAULT_PATHS

    return _scan(root, label, DEFAULT_PATHS)


SCANS = {"default_paths": _default_paths}


def expected(entry: dict[str, Any]) -> tuple[set[str], set[str], set[str]]:
    """The label's models, its seeds and snapshots, as dbt's unique IDs, and the dbt project its
    command runs in, where the label names one."""
    models: set[str] = set()
    others: set[str] = set()
    projects: set[str] = set()
    if entry.get("project_path") is not None:
        projects.add(bi.norm(entry["project_path"]))
    for part in [entry, *(entry.get("projects") or [])]:
        # Under ``projects``, project_path is the folder of the package the nodes belong to, not of
        # the project dbt runs in (repos.json, conventions). The nodes' IDs name the package
        package = part.get("package")
        models |= {_unique_id("model", m, package) for m in part.get("models") or []}
        for name in part.get("other_nodes") or []:
            kind, _, short = name.partition(".")
            others.add(_unique_id(kind, short, package))
    return models, others, projects


def _unique_id(kind: str, name: str, package: str | None) -> str:
    return name if name.startswith(f"{kind}.") else f"{kind}.{package}.{name}"


def _split(nodes: Iterable[str]) -> tuple[set[str], set[str]]:
    nodes = set(nodes)
    models = {n for n in nodes if n.startswith("model.")}
    return models, nodes - models


def score(label: dict[str, Any], scan: dict[str, Any]) -> dict[str, Any]:
    """Each labelled step's outcome, what was found that no label expects, and counts."""
    records, places = scan["records"], scan["places"]
    used: set[tuple[str, int]] = set()
    rows: list[dict[str, Any]] = []
    false_positives: list[dict[str, Any]] = []
    out_of_scope = {o.get("file") for o in label.get("out_of_scope") or []}
    for entry in label["links"]:
        row: dict[str, Any] = {
            "id": entry["id"],
            "file": entry["file"],
            "line": entry["line"],
            "unit": entry["unit"],
            "expect": entry["expect"],
            "unsure": str(entry.get("reason", "")).startswith(bi.UNSURE),
        }
        rows.append(row)
        place = places.step(bi.norm(entry["file"]), entry["line"])
        step = records.get(place)
        if step is not None:
            used.add(place)
            row["confidence"] = bi.weakest(step["confidences"])
        unknown = step["unknowns"][0] if step and step["unknowns"] else None
        about_file = scan["file_unknowns"].get(place[0])
        nodes = step["nodes"] if step else []
        if entry["expect"] == "none":
            if nodes:
                row.update(
                    outcome="miss", reason="linked where the label expects no link", got=nodes
                )
                false_positives.append(_brief(step, out_of_scope, "the label expects no link"))
            elif unknown:
                row.update(outcome="miss", reason="unknown where the label expects no link")
                row.update(category=unknown["category"], detail=unknown["reason"])
            else:
                row["outcome"] = "correct"
            continue
        if entry["expect"] == "unknown":
            if unknown:
                row.update(outcome="unknown_legit", category=unknown["category"])
            elif step is None and about_file:
                row.update(outcome="unknown_legit", detail=about_file[0])
            elif nodes:
                row.update(
                    outcome="miss",
                    reason="resolved to a guess where only unknown is correct",
                    got=nodes,
                )
            else:
                why = _not_read(scan, entry, place[0]) if step is None else None
                row.update(outcome="miss", reason=why or "silently dropped: no link and no unknown")
            continue
        models, others, projects = expected(entry)
        row["expected_models"] = len(models)
        if step is None:
            row.update(outcome="miss", reason=_absent(scan, entry, place[0]))
            if about_file:
                row["detail"] = about_file[0]
            continue
        got_models, got_others = _split(nodes)
        # A step that only seeds or snapshots is compared by what it seeds
        right = got_models == models and (bool(models) or got_others == others)
        if nodes or not unknown:
            row["other_nodes_match"] = got_others == others
            if got_others != others:
                row["other_nodes_diff"] = _diff(others, got_others)
        if right and (nodes or not unknown):
            row["outcome"] = "correct"
            if projects and nodes and not projects & set(step["projects"]):
                row.update(outcome="miss", reason="wrong project", got=step["projects"])
            elif unknown:
                row["also_unknown"] = unknown["reason"]
        elif unknown:
            row.update(outcome="miss", reason="unknown")
            row.update(category=unknown["category"], detail=unknown["reason"])
        elif not nodes:
            row.update(
                outcome="miss",
                reason="its commands were read, and link to nothing",
                commands=step["commands"],
            )
        else:
            wrong = _diff(models, got_models) if models or got_models else _diff(others, got_others)
            row.update(outcome="miss", reason="wrong node set", **wrong)
    left = [step for place, step in records.items() if place not in used]
    return {
        "rows": rows,
        "false_positives": false_positives
        + [_brief(s, out_of_scope, "no label expects it") for s in left if s["nodes"]],
        "unexpected_unknown_links": [
            _brief(s, out_of_scope, None) for s in left if s["unknowns"] and not s["nodes"]
        ],
        "stats": {
            "workflow_files": len(scan["files"]),
            "steps_read": len(records),
            "steps_building_nothing_unlabelled": sum(
                not s["nodes"] and not s["unknowns"] for s in left
            ),
            "jobs_only_counted": len(scan["opaque_jobs"]),
            "jobs_not_read_and_left_out": len(scan["left_out_jobs"]),
            "files_with_unknowns": len(scan["file_unknowns"]),
            "problems": len(scan["problems"]),
            "manifest_notes": scan["notes"],
        },
    }


def _diff(want: set[str], have: set[str]) -> dict[str, list[str]]:
    return {"missing": sorted(want - have), "extra": sorted(have - want)}


def _absent(scan: dict[str, Any], entry: dict[str, Any], file: str) -> str:
    """Why the reader says nothing of a step."""
    if file in scan["file_unknowns"]:
        return "only an unknown about its file"
    if why := _not_read(scan, entry, file):
        return why
    if any(p.startswith(f"{file} runs dbt") for p in scan["problems"]):
        return "nothing here calls its workflow: only in the read's problems"
    return "not found: no link and no unknown"


def _not_read(scan: dict[str, Any], entry: dict[str, Any], file: str) -> str | None:
    """Whether a step's job runs a script or a container that is not read, and what says so."""
    if (file, entry.get("job")) in scan["opaque_jobs"]:
        return "its job runs a script that is not read: counted only"
    if (file, entry.get("job")) in scan["left_out_jobs"]:
        return (
            "its job runs a script that is not read, and nothing says so: its workflow is left "
            "out, as it runs no dbt"
        )
    return None


def _brief(step: dict[str, Any], out_of_scope: set[str], why: str | None) -> dict[str, Any]:
    models, others = _split(step["nodes"])
    found: dict[str, Any] = {
        "file": step["file"],
        "line": step["line"],
        "jobs": step["jobs"],
        "projects": step["projects"],
        "commands": step["commands"][:5],
        "models": len(models),
        "other_nodes": len(others),
        "confidence": bi.weakest(step["confidences"]),
        "unknowns": step["unknowns"][:3],
    }
    if why:
        found["why"] = why
    if step["file"] in out_of_scope:
        found["in_out_of_scope_file"] = True
    return found
