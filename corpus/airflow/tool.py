"""What is particular to scoring the Airflow reader (task 5.5; ../score.py runs it, task 7.9).

A link is **correct** when the scanner found it with the right DAG, the right task or group, the
right dbt project, status ``resolved`` and a model set equal to the labelled one (spike S3's
definition). Everything else that was expected is a **miss**. Seeds and snapshots are scored
separately, so a wrong one is reported without changing what S3's number means.

Each repository is scanned twice: in the folders its label names, which measures the scanner, and
with the default ``**/dags``, which measures what a user gets without touching a setting.

The assets corpus (``assets/``, task 11.3) is scored on the graph instead, as the labels describe
what is linked: each dbt project's graph is indexed from a manifest written from its files
(``../dbt_files.py`` and ``assets/targets.json``), which is put in the project's ``target/`` while
the DAG files are scanned, as dbt parse leaves it, the scan is linked into it, and each labelled
unit's ``writes``, ``reads`` and ``runs`` are read back from the edges. A task's are those of its
outlets, its inlets and its dbt commands; a DAG scheduled on assets reads what its schedule's
assets name and what each task it runs after writes or runs, and runs what its own tasks run.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import sys
import tempfile
from collections.abc import Iterator
from pathlib import Path, PurePosixPath
from typing import Any

HERE = Path(__file__).resolve().parent
if str(HERE.parent) not in sys.path:
    sys.path.insert(0, str(HERE.parent))

import dbt_files  # noqa: E402

# What decides the answer, under lineagepilot_core: the scanner, the shared reading code, and the
# parsers and rules they lean on. Paths are part of the hash, so the move to readers/ in task 7.2
# gave a new hash for the same code.
# Since LP-5hw it also holds every parser and rule these import, and what those import
# (test_corpus_score.py checks it), so results scored before then have other hashes.
HASH_FILES = (
    "readers/airflow/*.py",
    "readers/common/*.py",
    "parsers/_json.py",
    "parsers/base.py",
    "parsers/data_flow_annotations.py",
    "parsers/dbt_semantic.py",
    "parsers/safe_yaml.py",
    "parsers/sql_parser.py",
    "rules/safe_regex.py",
)
# What the results are broken down by: a label's operator
GROUP = "operator"


def _labelled_folders(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    from lineagepilot_core.readers.airflow.scan import scan_workspace

    if _about_assets(label):
        return _asset_scan(root, label, _unit_folders(label))
    return scan_workspace(root, label["scan"]["paths"])


def _default_folders(root: Path, label: dict[str, Any]) -> dict[str, Any]:
    from lineagepilot_core.readers.airflow.dag_static import DEFAULT_DAG_FOLDERS
    from lineagepilot_core.readers.airflow.scan import scan_workspace

    if _about_assets(label):
        return _asset_scan(root, label, list(DEFAULT_DAG_FOLDERS))
    return scan_workspace(root, DEFAULT_DAG_FOLDERS)


# Each repository's scans, the first in full in the results, the others by their metrics
SCANS = {"labelled_folders": _labelled_folders, "default_folders": _default_folders}


def expected_models(entry: dict[str, Any]) -> list[str]:
    package = entry.get("package")
    return sorted(m if m.startswith("model.") else f"model.{package}.{m}" for m in entry.get("models", []))


def _identity(entry: dict[str, Any], link: dict[str, Any]) -> bool:
    if link["location"]["file"] != entry["file"] or link.get("dag_id") != entry.get("dag_id"):
        return False
    unit = entry.get("unit")
    if unit == "cosmos_dag":
        return link["kind"] == "cosmos_dag"
    if unit == "cosmos_task_group":
        return link["kind"] == "cosmos_task_group" and link.get("group_id") == entry.get("group_id")
    if unit == "task":
        if entry.get("command_index") and link.get("command_index", 0) != entry["command_index"]:
            return False
        return link.get("task_id") == entry.get("task_id") and link.get("dbt_command") == entry.get("dbt_command")
    return False


def _lines(link: dict[str, Any]) -> set[int]:
    found = {link["location"]["line"]}
    if link.get("constructed_at"):
        found.add(link["constructed_at"]["line"])
    for site in link.get("via_call_at") or []:
        found.add(site[0])
    return found


def score(label: dict[str, Any], scan: dict[str, Any]) -> dict[str, Any]:
    """Each labelled link's outcome, what was found that no label expects, and the scan's counts."""
    if _about_assets(label):
        return score_assets(label, scan)
    links = scan["links"]
    unresolved = scan["unresolved"]
    used: set[int] = set()
    rows: list[dict[str, Any]] = []
    for entry in label["links"]:
        lines = set(entry.get("lines") or []) | {entry.get("line")}
        row: dict[str, Any] = {
            "id": entry["id"],
            "file": entry["file"],
            "operator": entry.get("operator"),
            "expect": entry["expect"],
            "unsure": str(entry.get("reason", "")).startswith("UNSURE:"),
        }
        match = next((i for i, x in enumerate(links) if i not in used and _identity(entry, x)), None)
        here = [i for i, x in enumerate(links) if x["location"]["file"] == entry["file"] and _lines(x) & lines]
        flagged = [u for u in unresolved if u["file"] == entry["file"] and u["line"] in lines]
        if entry["expect"] == "unknown":
            candidates = ([match] if match is not None else []) + [i for i in here if i != match]
            guesses = [i for i in candidates if links[i]["status"] == "resolved" and links[i]["in_scope"]]
            unknown_links = [i for i in candidates if links[i]["status"] == "unknown"]
            used.update(candidates)
            if guesses and not unknown_links:
                row.update(outcome="miss", reason="resolved to a guess where only unknown is correct", got=links[guesses[0]]["resolved_models"])
            elif unknown_links or flagged:
                row.update(outcome="unknown_legit" if entry.get("legit") else "unknown_not_legit")
                row["category"] = next((u.get("category") for u in flagged), None)
            else:
                row.update(outcome="miss", reason="silently dropped: no link and no unresolved record")
            rows.append(row)
            continue
        expected = expected_models(entry)
        row["expected_models"] = len(expected)
        if match is None:
            same_place = [i for i in here if i not in used]
            if same_place:
                link = links[same_place[0]]
                used.add(same_place[0])
                row.update(
                    outcome="miss",
                    reason="found with the wrong identity",
                    got={k: link.get(k) for k in ("dag_id", "task_id", "group_id", "dbt_command", "command_index")},
                )
            elif flagged:
                row.update(outcome="miss", reason="only an unresolved record", category=flagged[0].get("category"), detail=flagged[0]["reason"][:300])
            else:
                row.update(outcome="miss", reason="not found: no link and no unresolved record")
            rows.append(row)
            continue
        used.add(match)
        link = links[match]
        row["confidence"] = link["confidence"]
        if link["status"] != "resolved":
            row.update(outcome="miss", reason="unknown", category=link.get("category"), detail="; ".join(link["unknown_reasons"])[:300])
        elif (link.get("project_path") or None) != entry.get("project_path"):
            row.update(outcome="miss", reason="wrong project", got=link.get("project_path"), expected=entry.get("project_path"))
        elif sorted(link["resolved_models"]) != expected:
            got = set(link["resolved_models"])
            row.update(outcome="miss", reason="wrong model set", missing=sorted(set(expected) - got), extra=sorted(got - set(expected)))
        else:
            row["outcome"] = "correct"
        if link["status"] == "resolved" and "other_nodes" in entry:
            models = set(link["resolved_models"])
            others = {n for n in link["resolved_nodes"] if n not in models}
            row["other_nodes_match"] = others == set(entry["other_nodes"] or [])
            if not row["other_nodes_match"]:
                row["other_nodes_diff"] = {"missing": sorted(set(entry["other_nodes"] or []) - others), "extra": sorted(others - set(entry["other_nodes"] or []))}
        rows.append(row)
    unmatched = [links[i] for i, x in enumerate(links) if i not in used and x["in_scope"]]
    return {
        "rows": rows,
        "false_positives": [_brief(x) for x in unmatched if x["status"] == "resolved"],
        "unexpected_unknown_links": [_brief(x) for x in unmatched if x["status"] == "unknown"],
        "stats": {"dag_files": scan["stats"]["files_scanned"], "unresolved_records": scan["stats"]["unresolved"]},
    }


def _brief(link: dict[str, Any]) -> dict[str, Any]:
    return {
        "file": link["location"]["file"],
        "line": link["location"]["line"],
        "dag_id": link.get("dag_id"),
        "task_or_group": link.get("group_id") or link.get("task_id"),
        "dbt_command": link.get("dbt_command"),
        "status": link["status"],
        "models": len(link.get("resolved_models") or []),
        "reasons": link.get("unknown_reasons"),
    }


# The assets corpus (task 11.3)

ASSET_UNITS = ("asset_task", "asset_schedule")
# Each repository's dbt project's target, for the manifest written from its files
ASSET_TARGETS = HERE / "assets" / "targets.json"
LISTS = ("writes", "reads", "runs")
# dbt's nodes that a label lists: never a test
_LISTED = ("model.", "seed.", "snapshot.", "source.")


def _about_assets(label: dict[str, Any]) -> bool:
    return any(entry.get("unit") in ASSET_UNITS for entry in label["links"])


def _unit_folders(label: dict[str, Any]) -> list[str]:
    """The folders that hold the labelled units' files: the folders the label names."""
    return sorted({str(PurePosixPath(entry["file"]).parent) for entry in label["links"]})


def _asset_scan(root: Path, label: dict[str, Any], paths: list[str]) -> dict[str, Any]:
    """Each Airflow task and DAG in the linked graph of each dbt project, with what it writes,
    reads and runs, and what could not be read."""
    from lineagepilot_core.readers.airflow.link import link_airflow
    from lineagepilot_core.readers.airflow.scan import scan_airflow

    found = dbt_files.targets(ASSET_TARGETS)
    units: dict[str, dict[str, Any]] = {}
    out: dict[str, Any] = {"unresolved": [], "notes": [], "stats": {}}
    with tempfile.TemporaryDirectory() as scratch:
        for project in label.get("dbt_projects") or ["."]:
            entry = dbt_files.entry_for(found, label["repo"], project)
            graph, manifest, notes = dbt_files.index(root, project, entry, Path(scratch))
            out["notes"] += [f"{project}: {n}" for n in notes]
            with _parsed(root / project, Path(manifest)):
                # Through JSON, as it comes from the child process
                scan = json.loads(
                    json.dumps(scan_airflow(root / project, root, paths, manifest=manifest))
                )
            link_airflow(graph, scan)
            for unit_id, unit in _graph_units(graph).items():
                kept = units.setdefault(unit_id, {**{k: set() for k in LISTS}, "confidence": set()})
                for key in (*LISTS, "confidence"):
                    kept[key] |= unit[key]
            out["unresolved"] += [u for u in scan["unresolved"] if u not in out["unresolved"]]
            out["unresolved"] += [
                _place(root, project, u) for u in graph.unresolved if u.subject.startswith("airflow:")
            ]
            out["stats"] = {
                "dag_files": scan["stats"]["files_scanned"],
                "unresolved_records": scan["stats"]["unresolved"],
                "assets": scan["stats"].get("assets", 0),
            }
    return {"units": units, **out}


@contextlib.contextmanager
def _parsed(project: Path, manifest: Path) -> Iterator[None]:
    """The project as dbt parse leaves it: its manifest in ``target/``, where a Cosmos DAG's
    ``manifest_path`` names it, while the scan runs. A manifest the repository commits stays."""
    own = project / "target" / "manifest.json"
    if own.exists() or own.is_symlink():
        yield
        return
    made = not own.parent.exists()
    own.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(manifest, own)
    try:
        yield
    finally:
        own.unlink()
        if made:
            own.parent.rmdir()


def _place(root: Path, project: str, unknown: Any) -> dict[str, Any]:
    """A graph's unknown at its file, from the repository's root, and its line, from 1."""
    location = unknown.evidence.location
    file, line = None, None
    if location is not None:
        path = Path(location.path)
        path = path if path.is_absolute() else root / project / path
        try:
            file = Path(os.path.normpath(path)).relative_to(root.resolve()).as_posix()
        except ValueError:
            file = location.path
        line = None if location.start_line is None else location.start_line + 1
    return {"file": file, "line": line, "subject": unknown.subject, "reason": unknown.reason}


def _graph_units(graph: Any) -> dict[str, dict[str, set[str]]]:
    """Each Airflow task's and DAG's lists, from the graph's edges (task 11.3's labels)."""
    from lineagepilot_core.graph.model import EdgeKind, NodeKind

    tasks = {
        n.id: n
        for n in graph.nodes.values()
        if n.kind is NodeKind.TASK and n.id.startswith("airflow:")
    }
    # A task with no assets is not a unit, but what it runs is its DAG's
    with_assets = {t for t, n in tasks.items() if "outlets" in n.properties or "inlets" in n.properties}
    dags = {
        n.id: n
        for n in graph.nodes.values()
        if n.kind is NodeKind.PIPELINE and n.id.startswith("airflow:")
    }
    own: dict[str, dict[str, set[str]]] = {
        node_id: {**{k: set() for k in LISTS}, "confidence": set()} for node_id in (*tasks, *dags)
    }
    # The graph keeps one edge where an outlet and a dbt command name the same model, so what an
    # asset names is read from its task's outlets and inlets, and what a command runs from the edges
    for node_id, lists in own.items():
        properties = graph.nodes[node_id].properties
        for key, role in (("writes", "outlets"), ("reads", "inlets")):
            for entry in properties.get(role) or []:
                lists[key] |= {u for u in entry.get("nodes") or [] if u.startswith(_LISTED)}
    producers: dict[str, set[str]] = {d: set() for d in dags}
    for edge in graph.edges:
        lists = own.get(edge.upstream)
        if lists is None:
            continue
        how = edge.transformation or ""
        if edge.kind is EdgeKind.TASK_DEPENDS_ON and how == "asset schedule":
            if edge.downstream in producers:
                producers[edge.downstream].add(edge.upstream)
            continue
        if not edge.downstream.startswith(_LISTED):
            continue
        running = edge.kind is EdgeKind.ORCHESTRATES and how.startswith("dbt")
        if running:
            lists["runs"].add(edge.downstream)
        if running or edge.downstream in lists["writes"] | lists["reads"]:
            lists["confidence"] |= {e.confidence.value for e in edge.evidence}
    units: dict[str, dict[str, set[str]]] = {}
    for node_id in sorted(with_assets):
        node = tasks[node_id]
        units[f"asset_task:{node.properties.get('dag')}.{node.name}"] = own[node_id]
    for node_id, node in dags.items():
        if "schedule" not in node.properties and not producers[node_id]:
            continue
        reads = {
            uid
            for entry in node.properties.get("schedule") or []
            for uid in entry.get("nodes") or []
            if uid.startswith(_LISTED)
        }
        confidence = set()
        for producer in producers[node_id]:
            reads |= own[producer]["writes"] | own[producer]["runs"]
            confidence |= own[producer]["confidence"]
        dag_name = node.properties.get("dag_id") or node.name
        mine = [own[t] for t, n in tasks.items() if n.properties.get("dag") == dag_name]
        runs = set().union(own[node_id]["runs"], *(t["runs"] for t in mine))
        if runs:
            confidence |= set().union(own[node_id]["confidence"], *(t["confidence"] for t in mine))
        units[f"asset_schedule:{dag_name}"] = {
            "writes": set(),
            "reads": reads,
            "runs": runs,
            "confidence": (confidence | {"declared"}) if producers[node_id] else confidence,
        }
    return units


_ORDER = ("heuristic", "inferred", "declared")


def _weakest(found: set[str]) -> str | None:
    return next((c for c in _ORDER if c in found), None)


def score_assets(label: dict[str, Any], scan: dict[str, Any]) -> dict[str, Any]:
    """Each labelled unit's outcome: correct when its three lists are the labelled ones, empty
    for a link that expects none; an expected unknown is legitimate when the unit links nothing
    and an unknown is at its place."""
    units = scan["units"]
    rows: list[dict[str, Any]] = []
    labelled = set()
    for entry in label["links"]:
        labelled.add(entry["id"])
        unit = units.get(entry["id"])
        got = {k: sorted(unit[k]) if unit else [] for k in LISTS}
        want = {k: sorted(entry.get(k) or []) for k in LISTS}
        row: dict[str, Any] = {
            "id": entry["id"],
            "file": entry["file"],
            "operator": entry.get("operator") or "(schedule)",
            "expect": entry["expect"],
            "unsure": "UNSURE:" in str(entry.get("notes", "")),
        }
        lines = set(entry.get("lines") or []) | {entry.get("line")}
        flagged = [u for u in scan["unresolved"] if u.get("file") == entry["file"] and u.get("line") in lines]
        linked = any(got.values())
        if entry["expect"] == "unknown":
            if linked:
                row.update(outcome="miss", reason="resolved to a guess where only unknown is correct", got=got)
            elif flagged:
                row.update(outcome="unknown_legit", category=flagged[0].get("category"))
            else:
                row.update(outcome="miss", reason="silently dropped: no link and no unresolved record")
            rows.append(row)
            continue
        if got == want:
            row["outcome"] = "correct"
            if linked:
                row["confidence"] = _weakest(unit["confidence"]) if unit else None
        elif not linked:
            reason = "only an unresolved record" if flagged else "not found: no link and no unresolved record"
            row.update(outcome="miss", reason=reason)
            if flagged:
                row["detail"] = str(flagged[0].get("reason", ""))[:300]
        else:
            row.update(outcome="miss", reason="wrong node set")
            for key in LISTS:
                missing = sorted(set(want[key]) - set(got[key]))
                extra = sorted(set(got[key]) - set(want[key]))
                if missing or extra:
                    row[key] = {"missing": missing, "extra": extra}
        rows.append(row)
    false_positives = [
        {"unit": unit_id, **{k: sorted(v) for k, v in unit.items() if k in LISTS and v}}
        for unit_id, unit in sorted(units.items())
        if unit_id not in labelled and any(unit[k] for k in LISTS)
    ]
    return {
        "rows": rows,
        "false_positives": false_positives,
        "unexpected_unknown_links": [],
        "stats": scan["stats"],
    }
