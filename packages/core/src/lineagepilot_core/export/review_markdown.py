"""The Change Impact Review as Markdown, for pasting into a pull request (tasks 4.4 and 7.7).

This one function produces the text for both the panel's "Copy as Markdown" and ``lineagepilot
review``, so they cannot differ. It reads only the review, whose order is already stable, and
adds nothing about the machine or the time, so the same inputs give the same bytes.

Its sections are in the order of design_next_phase section 7.5: what changed; dbt's nodes, with
the semantic layer; the pipelines that run them, by tool and then by pipeline; the consumers that
read them, by tool; what loads a changed source, by tool; the owners, across tools; the unknowns,
by tool; then the other files.

Almost everything here comes from the workspace, and the text is pasted where other people read
it and where GitHub renders it. So a name never reaches the page as Markdown: names and paths are
code spans, in which nothing is rendered and ``@team`` mentions nobody, and other text has its
punctuation escaped.

GitHub refuses a comment over 65,536 characters. Each part of the review (each list, each table,
and each tool's) is cut on its own, with a count of what it leaves out: the longest is cut first,
a step at a time, until the whole fits. So a long list from one tool cannot push another tool's
rows, or the unknowns, out of the review.
"""

from __future__ import annotations

import heapq
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from lineagepilot_core.readers.tools import (
    BOUNDARIES,
    DERIVED_TASKS,
    KIND_WORDS,
    ROW_WORDS,
    TOOL_LABELS,
    bundle_target,
    count_key,
    counted,
    file_word,
    in_words,
    kind_label,
    not_listed,
    pull_request_only,
    row_words,
    subkind_label,
    tool_label,
    tool_of_id,
    whole_word,
)

# GitHub refuses a comment over 65,536 characters; leave room for what a person adds
MAX_CHARS = 60_000
# How many rows a list or table shows, in the steps the longest part is cut by
ROW_LIMITS = (100, 50, 25, 10, 5, 2, 1, 0)
NAME_LIMIT = 120
TEXT_LIMIT = 300
CELL_TEXT_LIMIT = 120  # the Unknowns section has the whole reason
PROBLEMS_SHOWN = 5  # of a reader's problems, in its part
BUNDLES_SHOWN = 5  # of the Databricks bundles whose target is named
SHORT_COMMIT = 12

_KIND_WORDS = {kind: (one, many) for kind, one, many in KIND_WORDS}
# dbt's own nodes, each kind a table of its own
_DBT_KINDS = ("model", "snapshot", "seed", "source", "exposure")
_PIPELINE_KINDS = ("pipeline", "task")
# Consumers that are dbt's own, listed with dbt's nodes rather than with the other tools'
_DBT_TOOLS = frozenset({"dbt_semantic"})
_ORIGINS = {
    "manifest": "manifest",
    "compiled_sql": "compiled SQL",
    "catalog": "catalog",
    "dag_static": "DAG file",
    "annotation": "annotation",
    "dagster_defs": "Dagster definitions",
    "lookml": "LookML",
    "lightdash": "Lightdash",
    "powerbi_project": "Power BI Project",
    "databricks_bundle": "Databricks bundle",
    "github_workflow": "GitHub Actions workflow",
    "dlt_static": "dlt pipeline code",
    "meltano": "Meltano project",
    "openlineage": "OpenLineage events",
    "export": "export",
}
_BASELINES = {
    "baseline_manifest": "the baseline manifest",
    "catalog": "`catalog.json`",
    "none": "no baseline",
}
_STATUSES = {
    "added": "added",
    "modified": "modified",
    "deleted": "deleted",
    "renamed": "renamed",
    "untracked": "new",
    "properties": "properties changed",
}
# Enough to stop text mid-line becoming markup, a link, HTML or a new table cell
_ESCAPED = re.compile(r"([\\`*_\[\]<>|~&])")
# Where GitHub starts a mention, an issue reference, an email link or a bare-URL link. Whatever
# comes before: GitHub's word characters are ASCII only, and an escaped backtick is just text.
_LINKING = re.compile(r"[@#](?=\w)|:(?=//)|(?i:www)(?=\.)")
_ZERO_WIDTH_SPACE = "\u200b"
# The last line when even the shortest parts do not fit
_CUT = "...and the rest of the review, which is too long for a GitHub comment."
# Control characters, keeping the whitespace that _flatten then folds. Also the characters that
# reorder text when displayed (bidirectional controls), which could disguise a name.
_CONTROL = re.compile(r"[\x00-\x08\x0e-\x1f\x7f-\x9f\u200e\u200f\u202a-\u202e\u2066-\u2069]")


@dataclass(frozen=True)
class _Part:
    """A part of the review: its lines for a number of rows. A heading is never cut."""

    lines: Callable[[int], list[str]]
    cut: bool = True


def render_markdown(review: dict[str, Any]) -> str:
    parts = _parts(review)
    steps = [0] * len(parts)
    rendered = [part.lines(ROW_LIMITS[0]) for part in parts]
    sizes = [_size(lines) for lines in rendered]
    total = sum(sizes)
    # The longest part that can still be cut loses a step, and the others stay as they are
    longest = [(-size, i) for i, size in enumerate(sizes) if parts[i].cut]
    heapq.heapify(longest)
    while total > MAX_CHARS and longest:
        _, i = heapq.heappop(longest)
        steps[i] += 1
        rendered[i] = parts[i].lines(ROW_LIMITS[steps[i]])
        total += _size(rendered[i]) - sizes[i]
        sizes[i] = _size(rendered[i])
        if steps[i] < len(ROW_LIMITS) - 1:
            heapq.heappush(longest, (-sizes[i], i))
    lines = [line for part in rendered for line in part]
    while lines and not lines[-1]:
        lines.pop()
    text = "\n".join(lines) + "\n"
    return text if len(text) <= MAX_CHARS else _cut(text)


def _size(lines: list[str]) -> int:
    return sum(len(line) + 1 for line in lines)


def _cut(text: str) -> str:
    """The whole lines that fit, then a note that the rest is missing: only when even every
    part at its shortest is too long, such as with thousands of tools.

    Each line is complete, with every code span closed, so a cut between lines cannot leave one
    open; a cut inside a code span would turn the rest of its name into Markdown. The other
    files' ``<details>`` comes last, so if it was started, it is closed again here.
    """
    close, end = "\n</details>\n", f"\n{_CUT}\n"
    kept = text[: text.rfind("\n", 0, MAX_CHARS - len(close) - len(end)) + 1]
    return kept + (close if "\n<details>" in kept else "") + end


def _parts(review: dict[str, Any]) -> list[_Part]:
    """The review's parts, in order. Each list, table and tool is a part that is cut on its own."""
    head = [f"## Change impact review: {_code(review['project'] or 'dbt project')}", ""]
    head += [_compared_with(review), "", _headline(review), ""]
    parts = [_Part(lambda _: head, cut=False)]
    if review["notes"]:
        parts.append(_Part(lambda limit: _notes(review["notes"], limit)))
    parts.append(_Part(lambda limit: _changed(review, limit)))
    parts += _downstream(review)
    parts += _pipelines(review)
    parts += _consumers(review)
    parts += _upstream(review)
    if review["owners"]:
        parts.append(_Part(lambda limit: _owners(review["owners"], limit)))
    parts += _unknowns(review)
    parts.append(_Part(lambda limit: _other_files(review, limit)))
    return parts


def _heading(*lines: str) -> _Part:
    return _Part(lambda _: [*lines, ""], cut=False)


def _notes(notes: list[str], limit: int) -> list[str]:
    lines = []
    for note in notes[:limit]:
        lines += [f"> {_plain(note, 600)}", ""]
    if len(notes) > limit:
        lines += [f"...and {len(notes) - limit} more notes.", ""]
    return lines


def _compared_with(review: dict[str, Any]) -> str:
    parts = []
    base = review["base"]
    if base is None:
        parts.append("Changes as listed, with no base commit.")
    elif base["ref"] and base["commit"]:
        commit = base["commit"][:SHORT_COMMIT]
        parts.append(
            f"Compared with the merge-base of `HEAD` and {_code(base['ref'])} ({_code(commit)})."
        )
    else:
        parts.append(f"Compared with {_code(base['commit'] or base['ref'] or 'the base')}.")
    artifacts = review["artifacts"]
    if artifacts["manifestGeneratedAt"]:
        version = f" by dbt {_code(artifacts['dbtVersion'])}" if artifacts["dbtVersion"] else ""
        parts.append(f"Manifest written {_code(artifacts['manifestGeneratedAt'])}{version}.")
    baseline = artifacts["baselineManifest"]
    if baseline:
        generated = (
            f" (written {_code(baseline['generatedAt'])})" if baseline["generatedAt"] else ""
        )
        parts.append(f"Baseline manifest {_code(baseline['name'])}{generated}.")
    return " ".join(parts)


def _headline(review: dict[str, Any]) -> str:
    summary = review["summary"]
    parts = [
        _count(summary["changedNodes"], "changed node"),
        _count(summary["changedColumns"], "changed column"),
    ]
    impacted = review["impacted"]
    if impacted:
        kinds: dict[tuple[str, str | None], int] = {}
        for node in impacted:
            key = count_key(node["kind"], node.get("tool"), node.get("subkind"))
            kinds[key] = kinds.get(key, 0) + 1
        # A tool's name comes from the workspace when no reader knows it
        names = ", ".join(_plain(part, NAME_LIMIT) for part in counted(kinds))
        parts.append(f"{len(impacted)} impacted ({names})")
    else:
        parts.append("nothing downstream")
    upstream = review.get("upstream") or []
    if upstream:
        parts.append(f"{len(upstream)} upstream")
    parts.append(_count(summary["unknowns"], "unknown"))
    return "**" + " · ".join(parts) + "**"


def _changed(review: dict[str, Any], row_limit: int) -> list[str]:
    nodes = review["changedNodes"]
    lines = ["### Changed", ""]
    if not nodes:
        return [*lines, "No changed file maps to a node.", ""]
    for node in nodes[:row_limit]:
        files = _codes([f["path"] for f in node["files"]], row_limit)
        owner = f"; owner {_code(node['owner'])}" if node["owner"] else ""
        status = _label(_STATUSES, node["status"])
        lines.append(f"- {_code(node['name'])} ({_what_it_is(node)}, {status}): {files}{owner}")
        lines += [f"  - {line}" for line in _column_lines(node["columns"], row_limit)]
        lines += [f"  - {line}" for line in _own_detail(node)]
    lines += _more(len(nodes), row_limit, "changed nodes")
    lines.append("")
    return lines


def _what_it_is(node: dict[str, Any]) -> str:
    """``model``; for a tool's node, the tool and what it calls it, as the review page says it:
    ``Airflow DAG``, ``Airflow task group``, ``Looker view``. The semantic layer's are dbt's own.
    A tool or subkind comes from the workspace when no reader knows it."""
    tool = node.get("tool")
    if tool is None or tool in _DBT_TOOLS:
        return _title(node["kind"])
    return _plain(kind_label(node["kind"], tool, node.get("subkind")), NAME_LIMIT)


def _own_detail(node: dict[str, Any]) -> list[str]:
    """A changed task's line: what its rows are grouped by, its DAG or Dagster's code location,
    then what it runs, follows and loads (LP-o59). A DAG is not said to be in itself."""
    detail = node.get("pipeline")
    if detail is None:
        return []
    parts = []
    group = detail["pipeline"]
    if group and not (node["kind"] == "pipeline" and group == node["name"]):
        _, _, (word, _) = in_words(node.get("tool"), node.get("subkind"))
        parts.append(f"{word} {_code(group)}")
    parts += _doings(detail, _code)
    tasks = _derived(detail, _code)
    if tasks:
        parts.append(tasks)
    return ["; ".join(parts)] if parts else []


def _column_lines(diff: dict[str, Any], row_limit: int) -> list[str]:
    """What happened to a node's columns. A wide table's lists are cut like the rows are."""
    if diff["state"] == "unknown":
        return [f"Columns unknown: {_plain(diff['reason'])}"]
    if diff["state"] == "not_compared":
        return []
    lines = []
    if diff["removed"]:
        lines.append(f"Removed: {_codes(diff['removed'], row_limit)}")
    if diff["added"]:
        lines.append(f"Added: {_codes(diff['added'], row_limit)}")
    changes = diff["typeChanged"]
    for change in changes[:row_limit]:
        before, after = _code(change["before"]), _code(change["after"])
        lines.append(f"Type of {_code(change['name'])}: {before} to {after}")
    if len(changes) > row_limit:
        lines.append(f"...and {len(changes) - row_limit} more type changes.")
    against = _label(_BASELINES, diff["baseline"])
    if lines:
        lines.append(f"Compared with {against}.")
    else:
        lines.append(f"No column added, removed or retyped, compared with {against}.")
    if diff["reason"]:
        lines[-1] += f" {_plain(diff['reason'])}"
    return lines


def _downstream(review: dict[str, Any]) -> list[_Part]:
    """dbt's nodes, a table for each kind, then the semantic layer."""
    impacted = review["impacted"]
    parts = [_heading("### Downstream impact")]
    if not impacted:
        parts.append(_heading("Nothing is known to be downstream of the changed nodes."))
    for kind in _DBT_KINDS:
        nodes = [n for n in impacted if n["kind"] == kind]
        if nodes:
            plural = _KIND_WORDS[kind][1]
            parts.append(_table_part(f"{plural[0].upper()}{plural[1:]}", plural, nodes))
    semantic = [n for n in impacted if n["kind"] == "consumer" and n.get("tool") in _DBT_TOOLS]
    if semantic:
        parts.append(_table_part("Semantic layer", "semantic layer nodes", semantic))
    return parts


def _table_part(title: str, what: str, nodes: list[dict[str, Any]]) -> _Part:
    """A table of impacted nodes: how each is reached, how sure that is, and whose it is."""
    first = _first(nodes, _impact_row)

    def lines(limit: int) -> list[str]:
        rows = [f"#### {title} ({len(nodes)})", ""]
        rows += ["| Name | Reached | Confidence | Evidence | Owner |", "|---|---|---|---|---|"]
        return [*rows, *first(limit), *_more(len(nodes), limit, what), ""]

    return _Part(lines)


def _first(
    nodes: list[dict[str, Any]], write: Callable[[dict[str, Any]], str]
) -> Callable[[int], list[str]]:
    """The first rows of a table, for a number of them. A review that is too long is tried with
    fewer and fewer rows, and each row is written once."""
    written: list[str] = []

    def rows(limit: int) -> list[str]:
        written.extend(write(node) for node in nodes[len(written) : limit])
        return written[:limit]

    return rows


def _tools(summaries: list[dict[str, Any]], nodes: list[dict[str, Any]]) -> list[str]:
    """The tools a section is about, by name: each reader's, and any other a row has. A reader that
    read and found none of its tool's files has nothing to say here (task 8.2)."""
    readers = {s["tool"] for s in summaries if not (s["analysed"] and not s["files"])}
    tools = readers | {n["tool"] for n in nodes if n.get("tool")}
    return sorted(tools, key=lambda tool: (tool_label(tool).casefold(), tool))


def _summary(summaries: list[dict[str, Any]], tool: str) -> dict[str, Any] | None:
    return next((s for s in summaries if s["tool"] == tool), None)


def _not_analysed(name: str, summary: dict[str, Any] | None, files: str) -> list[str] | None:
    if summary is None or summary["analysed"]:
        return None
    reason = _sentence(_plain(summary["reason"] or f"the {files}s were not read"))
    return [f"#### {name}", "", f"Not analysed: {reason}", "", *_problems(summary)]


def _problems(summary: dict[str, Any] | None) -> list[str]:
    """What a reader could not use, which no unknown says: an annotation entry it ignored, a
    file it could not parse (LP-gi7). The first few: one is usually the cause of the rest."""
    problems = (summary or {}).get("problems") or []
    if not problems:
        return []
    lines = ["Problems:", ""]
    lines += [f"- {_plain(problem, CELL_TEXT_LIMIT)}" for problem in problems[:PROBLEMS_SHOWN]]
    if len(problems) > PROBLEMS_SHOWN:
        lines.append(f"- and {len(problems) - PROBLEMS_SHOWN} more")
    return [*lines, ""]


def _pipelines(review: dict[str, Any]) -> list[_Part]:
    """Each tool's tasks, by pipeline, each with what it runs. A heuristic link is shown, with
    why it is one."""
    summaries = review.get("pipelines") or []
    nodes = [n for n in review["impacted"] if n["kind"] in _PIPELINE_KINDS]
    tools = _tools(summaries, nodes)
    if not tools:
        return []
    parts = [_heading("### Pipelines")]
    for tool in tools:
        found = [n for n in nodes if n.get("tool") == tool]
        parts.append(_pipeline_part(tool, _summary(summaries, tool), found, _other(review, tool)))
    return parts


def _other(review: dict[str, Any], tool: str) -> str:
    """``other `` when a node of ``tool`` changed itself, which its part does not list again."""
    changed = review.get("changedNodes") or ()
    return "other " if any(n.get("tool") == tool for n in changed) else ""


def _pipeline_part(
    tool: str, summary: dict[str, Any] | None, nodes: list[dict[str, Any]], other: str = ""
) -> _Part:
    name = _plain(tool_label(tool), NAME_LIMIT)
    word = file_word(tool)
    _, (one, _), _ = in_words(tool, None)
    nodes = sorted(nodes, key=_row_order)
    checks = (summary or {}).get("pullRequestOnly") or {"runs": 0, "mayRun": 0}
    counted = pull_request_only(tool, checks["runs"], checks["mayRun"])
    table = _task_table(name, nodes) if nodes else None

    def lines(limit: int) -> list[str]:
        not_analysed = _not_analysed(name, summary, f"{word} file")
        if not_analysed is not None:
            return not_analysed
        rows = [f"#### {name}"]
        if table is not None:
            rows = table(limit)
        elif summary is not None and not checks["runs"]:
            files = _count(summary["files"], f"{word} file")
            rows += ["", f"No {other}{one} in the {files} read runs a changed or downstream node."]
        if counted is not None:
            rows += ["", counted]
        rows += _bundles((summary or {}).get("bundles") or [])
        if summary is not None and summary["opaqueTasks"]:
            rows += ["", not_listed(tool, summary["opaqueTasks"])]
        return [*rows, "", *_problems(summary)]

    return _Part(lines)


def _bundles(bundles: list[dict[str, Any]]) -> list[str]:
    """Which target each Databricks bundle was read with, or why with none (design D-o)."""
    lines = []
    for bundle in bundles[:BUNDLES_SHOWN]:
        target = None if bundle["target"] is None else _code(bundle["target"])
        reason = _plain(bundle["reason"]) or None
        lines += ["", bundle_target(_code(bundle["name"]), target, reason)]
    if len(bundles) > BUNDLES_SHOWN:
        more = len(bundles) - BUNDLES_SHOWN
        lines += ["", f"...and {more} more {'bundle' if more == 1 else 'bundles'}."]
    return lines


def _task_table(name: str, nodes: list[dict[str, Any]]) -> Callable[[int], list[str]]:
    """A tool's tasks for a number of rows: a heading, with how many there are in how many of its
    pipelines, then a row each, by pipeline. The words are the same however many rows are shown,
    so they are worked out once, not for each number tried."""
    group, row = _headings(nodes)
    head = [
        f"#### {name} ({_what(nodes)} in {_groups(nodes)})",
        "",
        f"| {group} | {row} | What it has to do with this | Confidence | Evidence | Owner |",
        "|---|---|---|---|---|---|",
    ]
    listed = f"{name} {_listed(nodes)}"
    first = _first(nodes, _task_row)

    def lines(limit: int) -> list[str]:
        return [*head, *first(limit), *_more(len(nodes), limit, listed)]

    return lines


def _headings(nodes: list[dict[str, Any]]) -> tuple[str, str]:
    """The headings of a table of rows: ``Job or pipeline`` and ``Task or dataset``."""
    words = _words(nodes)
    group = " or ".join(dict.fromkeys(one for _, (one, _) in words))
    row = " or ".join(dict.fromkeys(one for (one, _), _ in words))
    return _capital(group), "Definition" if _labelled(nodes) else _capital(row)


def _listed(nodes: list[dict[str, Any]]) -> str:
    """What a table of rows lists: ``tasks and datasets``."""
    return " and ".join(dict.fromkeys(many for (_, many), _ in _words(nodes)))


_NO_DETAIL: dict[str, Any] = {
    "pipeline": None,
    "how": [],
    "runs": [],
    "runsMore": 0,
    "tasks": [],
    "tasksMore": 0,
    "after": [],
    "notes": [],
    "loads": [],
    "loadsMore": 0,
}


def _detail(node: dict[str, Any]) -> dict[str, Any]:
    return node.get("pipeline") or _NO_DETAIL


# The review page orders and counts the rows as these do (extension/webview/src/review/rows.ts):
# both are checked against the cases in tests/fixtures/review/rows.json (LP-m5a)


def _row(node: dict[str, Any]) -> tuple[int, str, str] | None:
    """How a row is labelled, by its tool and subkind (LP-mwj), and its place among them."""
    return row_words(node.get("tool"), node.get("subkind"))


def _labelled(nodes: list[dict[str, Any]]) -> bool:
    """Whether every row is labelled with what it is, as Dagster's are."""
    return bool(nodes) and all(_row(n) is not None for n in nodes)


def _row_order(node: dict[str, Any]) -> tuple[Any, ...]:
    """By pipeline; Dagster's by definitions, then each job with its schedules, then assets."""
    detail = _detail(node)
    pipeline = detail["pipeline"] or ""
    row = _row(node)
    if row is None:
        return (pipeline, 0, node["kind"], 0, node["name"])
    job = row_words(node.get("tool"), "job")
    if job is not None and node.get("subkind") in ("job", "schedule"):
        # A job, then each schedule that runs it
        name = node["name"] if node["subkind"] == "job" else detail.get("job") or node["name"]
        return (pipeline, job[0], name, row[0], node["name"])
    return (pipeline, row[0], "", 0, node["name"])


def _in(node: dict[str, Any]) -> tuple[int, tuple[str, str], tuple[str, str]]:
    """What a row is called and counted as, and what it is in, by its tool and subkind."""
    return in_words(node.get("tool"), node.get("subkind"))


def _words(nodes: list[dict[str, Any]]) -> list[tuple[tuple[str, str], tuple[str, str]]]:
    """What a tool's rows are called, each with what those are in, in the tool's order."""
    return [(row, group) for _, row, group in sorted({_in(n) for n in nodes})]


def _what(nodes: list[dict[str, Any]]) -> str:
    """How many rows there are, by what each is: ``2 tasks and 3 datasets``; by each one's label
    when every one has one, as Dagster's do."""
    counts = []
    if not _labelled(nodes):
        for one, many in dict.fromkeys(row for row, _ in _words(nodes)):
            found = sum(_in(n)[1] == (one, many) for n in nodes)
            counts.append(f"{found} {one if found == 1 else many}")
        return _and(counts)
    for tool in dict.fromkeys(n.get("tool") for n in nodes):
        for subkind, one, many in ROW_WORDS[tool]:
            found = sum(n.get("tool") == tool and n.get("subkind") == subkind for n in nodes)
            if found:
                counts.append(f"{found} {one if found == 1 else many}")
    return _and(counts)


def _groups(nodes: list[dict[str, Any]]) -> str:
    """How many of a tool's pipelines the rows are in: ``1 job and 1 pipeline``."""
    counts = []
    for one, many in dict.fromkeys(group for _, group in _words(nodes)):
        found = len({_detail(n)["pipeline"] for n in nodes if _in(n)[2] == (one, many)})
        counts.append(f"{found} {one if found == 1 else many}")
    return _and(counts)


def _and(parts: list[str]) -> str:
    return parts[0] if len(parts) == 1 else f"{', '.join(parts[:-1])} and {parts[-1]}"


def _capital(text: str) -> str:
    return text[0].upper() + text[1:]


def _row_word(node: dict[str, Any]) -> str | None:
    """What a row says it is, before its name: a labelled one, as Dagster's are, and a Databricks
    pipeline's dataset, ``streaming table`` (design D-n). None for a row that is a name alone."""
    row = _row(node)
    if row is not None:
        return row[1]
    return subkind_label(node["subkind"]) if node["kind"] != "pipeline" and _in(node)[0] else None


def _task_row(node: dict[str, Any]) -> str:
    detail = _detail(node)
    word = _row_word(node)
    if word is None and node["kind"] == "pipeline":
        task = f"The whole {whole_word(node.get('tool'), node.get('subkind'))}"
    else:
        task = f"{word} {_cell_code(node['name'])}" if word else _cell_code(node["name"])
    derived = _derived(detail)
    if derived:
        task += f". {derived}"
    parts = _doings(detail)
    origins = ", ".join(_label(_ORIGINS, o) for o in node["origins"])
    evidence = origins + (f" {_cell_code(node['file'])}" if node["file"] else "")
    if detail["notes"]:
        evidence += f": {_plain(detail['notes'][0], CELL_TEXT_LIMIT)}"
    owner = _cell_code(node["owner"]) if node["owner"] else "No owner"
    return (
        f"| {_cell_code(detail['pipeline'] or '')} | {task} | {'; '.join(parts)} | "
        f"{_plain(node['confidence'])} | {evidence} | {owner} |"
    )


def _derived(detail: dict[str, Any], code: Callable[[str], str] | None = None) -> str:
    """The task IDs Cosmos should render for what a task runs, five of them and a count, each as
    ``code`` writes it: ``_cell_code`` in a table, the default, or ``_code`` in a list."""
    code = code or _cell_code
    if not detail["tasks"]:
        return ""
    shown = ", ".join(code(t) for t in detail["tasks"][:5])
    more = len(detail["tasks"]) - 5 + detail["tasksMore"]
    return f"{DERIVED_TASKS}: {shown}" + (f" and {more} more" if more > 0 else "")


def _doings(detail: dict[str, Any], code: Callable[[str], str] | None = None) -> list[str]:
    """What a task does that matters here: what it runs, how, what it runs after, what it loads,
    a schedule's job, and when it runs, five names of each and a count, as ``code`` writes them.
    A cron is shown whatever the row's subkind, as a workflow's job has its workflow's (L2)."""
    code = code or _cell_code
    parts = []
    if detail["runs"]:
        names = ", ".join(code(n) for n in detail["runs"][:5])
        more = len(detail["runs"]) - 5 + detail["runsMore"]
        how = ", ".join(_plain(h, 40) for h in detail["how"][:5]) or "runs"
        if len(detail["how"]) > 5:
            how += f" and {len(detail['how']) - 5} more"
        parts.append(f"{how}: {names}" + (f" and {more} more" if more > 0 else ""))
    if detail["after"]:
        parts.append("runs after " + ", ".join(code(n) for n in detail["after"][:5]))
    loads = detail.get("loads") or []
    if loads:
        more = len(loads) - 5 + detail.get("loadsMore", 0)
        names = ", ".join(code(n) for n in loads[:5])
        parts.append(f"loads {names}" + (f" and {more} more" if more > 0 else ""))
    if detail.get("job"):
        cron = f", {code(detail['cron'])}" if detail.get("cron") else ""
        parts.append(f"job {code(detail['job'])}{cron}")
    elif detail.get("cron"):
        parts.append(f"cron {code(detail['cron'])}")
    return parts


def _consumers(review: dict[str, Any]) -> list[_Part]:
    """What reads the changed nodes from outside dbt, by tool, with the fields of each that
    break. Only when a reader of consumers is turned on, or something declares a consumer."""
    summaries = [s for s in review.get("consumers") or [] if s["tool"] not in _DBT_TOOLS]
    nodes = [
        n for n in review["impacted"] if n["kind"] == "consumer" and n.get("tool") not in _DBT_TOOLS
    ]
    tools = _tools(summaries, nodes)
    if not tools:
        return []
    parts = [_heading("### Consumers")]
    for tool in tools:
        found = [n for n in nodes if n.get("tool") == tool]
        parts.append(_consumer_part(tool, _summary(summaries, tool), found, _other(review, tool)))
    return parts


def _consumer_part(
    tool: str, summary: dict[str, Any] | None, nodes: list[dict[str, Any]], other: str = ""
) -> _Part:
    name = _plain(tool_label(tool), NAME_LIMIT)
    table = _table_part(name, f"{name} consumers", nodes)

    def lines(limit: int) -> list[str]:
        not_analysed = _not_analysed(name, summary, "file")
        if not_analysed is not None:
            return not_analysed
        if nodes:
            found = table.lines(limit)
            if tool in BOUNDARIES:
                found += [_plain(BOUNDARIES[tool]), ""]
        else:
            files = _count(summary["files"] if summary else 0, "file")
            found = [
                f"#### {name}",
                "",
                f"No {other}consumer in the {files} read uses a changed or downstream node.",
                "",
            ]
        unlinked = summary.get("unlinked", 0) if summary is not None else 0
        if unlinked:
            found += [_unlinked(unlinked), ""]
        return [*found, *_problems(summary)]

    return _Part(lines)


def _upstream(review: dict[str, Any]) -> list[_Part]:
    """What loads the changed sources, by tool, each task with the sources it loads
    (design_next_phase section 7.5, item 5). Only when a source changed, or something loads one."""
    nodes = review.get("upstream") or []
    if not nodes and not any(n["kind"] == "source" for n in review["changedNodes"]):
        return []
    parts = [_heading("### Upstream")]
    if not nodes:
        return [*parts, _heading("No task read loads a changed source.")]
    for tool in _tools([], nodes):
        found = sorted((n for n in nodes if n.get("tool") == tool), key=_row_order)
        name = _plain(tool_label(tool), NAME_LIMIT)
        table = _task_table(name, found)
        parts.append(_Part(lambda limit, table=table: [*table(limit), ""]))
    return parts


def _unlinked(count: int) -> str:
    """The consumers a reader found that read nothing of this dbt project (task 9.3)."""
    if count == 1:
        return "1 consumer reads only tables outside this dbt project, so it is not listed."
    return f"{count} consumers read only tables outside this dbt project, so they are not listed."


def _owners(owners: list[dict[str, Any]], limit: int) -> list[str]:
    lines = ["### Owners", "", "| Owner | Impacted |", "|---|---|"]
    for entry in owners[:limit]:
        nodes = entry["nodes"]
        names = ", ".join(_cell_code(_short_id(n)) for n in nodes[:10])
        more = f" and {len(nodes) - 10} more" if len(nodes) > 10 else ""
        who = _cell_code(entry["owner"]) if entry["owner"] else "No owner"
        lines.append(f"| {who} | {names}{more} |")
    return [*lines, *_more(len(owners), limit, "owners"), ""]


def _impact_row(node: dict[str, Any]) -> str:
    reached = "Model level"
    if node["reason"]:
        reached += f": {_plain(node['reason'], CELL_TEXT_LIMIT)}"
    if node["columns"]:
        shown = ", ".join(_cell_code(c) for c in node["columns"][:5])
        more = f" and {len(node['columns']) - 5} more" if len(node["columns"]) > 5 else ""
        # A consumer's columns are its fields: a metric's measures, a view's dimensions
        word = "Field" if node["kind"] == "consumer" else "Column"
        label = f"{word}s" if len(node["columns"]) > 1 else word
        columns = f"{label} {shown}{more}"
        reached = columns if node["reach"] == "column" else f"{reached}. {columns}"
    owner = _cell_code(node["owner"]) if node["owner"] else "No owner"
    name = _cell_code(node["name"])
    about = []
    if node.get("tool") and node.get("subkind"):
        about.append(_plain(node["subkind"].replace("_", " "), NAME_LIMIT))
    if node.get("exports"):  # a saved query's: the tables it writes change too
        about.append(f"exports {', '.join(_cell_code(e) for e in node['exports'][:3])}")
        if len(node["exports"]) > 3:
            about[-1] += f" and {len(node['exports']) - 3} more"
    for same in node.get("sameAs") or []:  # a dbt exposure and the dashboard it names (task 9.8)
        about.append(f"{_same_as(same)} {_cell_code(same['name'])}")
    if about:
        name += f" ({'; '.join(about)})"
    return f"| {name} | {reached} | {_plain(node['confidence'])} | {_evidence(node)} | {owner} |"


def _same_as(node: dict[str, Any]) -> str:
    """What a row's other self is: ``the dbt exposure``, or ``the Looker dashboard``."""
    if node.get("tool") is None:
        return f"the dbt {_plain(node['kind'], NAME_LIMIT)}"
    what = _plain((node.get("subkind") or node["kind"]).replace("_", " "), NAME_LIMIT)
    return f"the {_plain(tool_label(node['tool']), NAME_LIMIT)} {what}"


def _evidence(node: dict[str, Any]) -> str:
    """Where the claim comes from: the kinds of evidence, and what it was reached from."""
    origins = ", ".join(_label(_ORIGINS, o) for o in node["origins"])
    via = node["via"]
    if not via:
        return origins
    sources = list(dict.fromkeys(_short_ref(v["source"]) for v in via))
    shown = ", ".join(_cell_code(s) for s in sources[:2])
    more = len(sources) - 2 + node["viaMore"]
    return f"{origins}, from {shown}" + (f" and {more} more" if more > 0 else "")


def _unknowns(review: dict[str, Any]) -> list[_Part]:
    """The unknowns, a list for each tool, dbt's first."""
    unknowns = review["unknowns"]
    parts = [_heading(f"### Unknowns ({len(unknowns)})")]
    if not unknowns:
        return [*parts, _heading("None.")]
    groups = _unknown_groups(review)
    for name, found in groups:
        title = f"#### {name} ({len(found)})" if len(groups) > 1 else None
        parts.append(
            _Part(lambda limit, title=title, found=found: _unknown_list(title, found, limit))
        )
    return parts


def _unknown_groups(review: dict[str, Any]) -> list[tuple[str, list[dict[str, Any]]]]:
    """A review's unknowns are about a node, a column or a changed file. A pipeline's, task's or
    consumer's ID starts with its tool; anything else is dbt's."""
    rows = [*review["impacted"], *(review.get("upstream") or [])]
    known = set(TOOL_LABELS) | {n["tool"] for n in rows if n.get("tool")}
    known |= {s["tool"] for s in (review.get("pipelines") or []) + (review.get("consumers") or [])}
    groups: dict[str, list[dict[str, Any]]] = {}
    for unknown in review["unknowns"]:
        tool = tool_of_id(unknown["subject"])
        name = _plain(tool_label(tool), NAME_LIMIT) if tool in known else "dbt"
        groups.setdefault(name, []).append(unknown)
    return sorted(groups.items(), key=lambda group: (group[0] != "dbt", group[0].casefold()))


def _unknown_list(title: str | None, unknowns: list[dict[str, Any]], limit: int) -> list[str]:
    lines = [title, ""] if title else []
    for unknown in unknowns[:limit]:
        lines.append(
            f"- {_code(unknown['subject'])}, {_code(unknown['reference'])}: "
            f"{_plain(unknown['reason'])}"
        )
    return [*lines, *_more(len(unknowns), limit, "unknowns"), ""]


def _other_files(review: dict[str, Any], row_limit: int) -> list[str]:
    files = review["otherFiles"]
    outside = review["outsideWorkspace"]
    if not files and not outside:
        return []
    lines = [f"<details><summary>Other changed files ({len(files) + outside})</summary>", ""]
    for file in files[:row_limit]:
        lines.append(f"- {_code(file['path'])} ({_label(_STATUSES, file['status'])})")
    lines += _more(len(files), row_limit, "files")
    if outside:
        lines.append(f"- {_count(outside, 'file')} outside the workspace")
    lines += ["", "</details>", ""]
    return lines


# Text


def _more(total: int, limit: int, what: str) -> list[str]:
    """How many more there are, after a blank line so that a table or a list ends first."""
    return [f"\n...and {total - limit} more {what}."] if total > limit else []


def _count(count: int, singular: str) -> str:
    return f"{count} {singular}{'' if count == 1 else 's'}"


def _title(kind: str) -> str:
    return _KIND_WORDS[kind][0] if kind in _KIND_WORDS else _plain(kind)


def _sentence(text: str) -> str:
    return text if text.endswith((".", "!", "?")) else f"{text}."


def _label(labels: dict[str, str], value: str) -> str:
    """Our words for a value we know. Any other value is not ours, so it is escaped like text."""
    return labels[value] if value in labels else _plain(value)


def _short_id(node_id: str) -> str:
    """``orders`` for ``model.shop.orders``; ``daily.marts`` for ``airflow:daily.marts``."""
    tool = tool_of_id(node_id)
    if tool is not None:
        return node_id[len(tool) + 1 :]
    return node_id.rsplit(".", 1)[-1] or node_id


def _short_ref(ref: str) -> str:
    """``model.shop.orders#total`` as ``orders.total``."""
    node_id, sep, column = ref.partition("#")
    return f"{_short_id(node_id)}.{column}" if sep else _short_id(node_id)


def _codes(names: list[str], limit: int) -> str:
    """The first names of a list as code spans, and how many more there are."""
    shown = ", ".join(_code(name) for name in names[:limit])
    return shown + (f" and {len(names) - limit} more" if len(names) > limit else "")


def _flatten(text: str, limit: int) -> str:
    """One line, with nothing a terminal or an editor would act on, and no longer than a limit."""
    text = " ".join(_CONTROL.sub("", text).split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _code(text: str, limit: int = NAME_LIMIT) -> str:
    """A code span: its content is shown exactly, and nothing in it is rendered or linked."""
    flat = _flatten(text, limit)
    if not flat:
        # Two backticks with nothing between them are not a span: they wait for the next two,
        # which can be the opening of a later name's span, and that name is then Markdown
        return "` `"
    run = max((len(r) for r in re.findall(r"`+", flat)), default=0)
    fence = "`" * (run + 1)
    pad = " " if flat.startswith("`") or flat.endswith("`") else ""
    return f"{fence}{pad}{flat}{pad}{fence}"


def _cell_code(text: str, limit: int = NAME_LIMIT) -> str:
    """A code span in a table, where a pipe ends the cell unless it is escaped, even here."""
    return _code(text, limit).replace("|", "\\|")


def _plain(text: str | None, limit: int = TEXT_LIMIT) -> str:
    """Text with its Markdown punctuation escaped, and nothing GitHub would link or mention."""
    flat = _flatten(text or "", limit)
    flat = _LINKING.sub(lambda m: m.group() + _ZERO_WIDTH_SPACE, flat)
    return _ESCAPED.sub(r"\\\1", flat)
