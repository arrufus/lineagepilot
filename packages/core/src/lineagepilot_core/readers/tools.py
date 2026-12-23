"""What each tool is called where people read it: CodeLens, hovers and the review (tasks 7.6, 7.7).

Plain names, never logos (design_next_phase section 7.4). A tool missing here is shown by its own
name. The extension keeps the same tables in ``extension/src/kinds.ts``, for the tree views and the
review page; each phase that adds a reader adds its tool to both, and a test fails when they
differ (``tests/readers/test_tools.py``, LP-m5a).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from functools import lru_cache

from lineagepilot_core.parsers.dbt_semantic import SEMANTIC_KEYS, SEMANTIC_TOOL

TOOL_LABELS = {
    "airflow": "Airflow",
    "dagster": "Dagster",
    "databricks": "Databricks",
    "github_actions": "GitHub Actions",
    "dlt": "dlt",
    "meltano": "Meltano",
    "openlineage": "OpenLineage",
    "dbt_semantic": "dbt semantic layer",
    "looker": "Looker",
    "powerbi": "Power BI",
    "lightdash": "Lightdash",
    "tableau": "Tableau",
}

# What a tool's files cannot show, said in its part of the review whenever it has rows (the
# mapping note, design_next_phase section 7.1)
BOUNDARIES = {
    "looker": (
        "Looks and dashboards saved in the Looker instance are not in the files, so they are not "
        "listed."
    ),
    "lightdash": (
        "Charts and dashboards not downloaded with lightdash download are not in the files, so "
        "they are not listed."
    ),
    "powerbi": (
        "Reports in the Power BI service, and models published from .pbix files, are not in the "
        "files, so they are not listed."
    ),
}

# What a tool calls its pipelines, where that is not "pipeline": (one, many)
PIPELINE_WORDS = {"airflow": ("DAG", "DAGs"), "github_actions": ("workflow", "workflows")}

# What the review groups a tool's rows by, where that is not its pipelines: Dagster's are grouped
# by code location, with its jobs and schedules among them (task 8.9)
GROUP_WORDS = {"dagster": ("code location", "code locations")}

# A tool's rows in the review that are one of these are each labelled with what it is, in this
# order within their pipeline: Dagster's definitions, its jobs each with its schedules, and the
# assets downstream (task 8.9). By tool, since a subkind is one thing in one tool and another in
# the next: a Databricks job or a GitHub Actions schedule is not Dagster's (LP-mwj).
# {tool: ((subkind, one, many), ...)}
ROW_WORDS = {
    "dagster": (
        ("dbt_assets", "dbt asset definition", "dbt asset definitions"),
        ("job", "job", "jobs"),
        ("schedule", "schedule", "schedules"),
        ("asset", "asset", "assets"),
    ),
}

# What a tool's rows that are not labelled are called and counted as, and what each is in, where
# that is not a task in one of the tool's pipelines (task 10.9). The first is any row's, and each
# after it the rows' of the subkinds it names: a Databricks job has tasks, and a Databricks
# pipeline has the datasets it defines, each shown with what it is (design D-n).
# {tool: ((subkinds, (row, rows), (group, groups)), ...)}
IN_WORDS = {
    "databricks": (
        ((), ("task", "tasks"), ("job", "jobs")),
        (
            ("table", "materialized_view", "streaming_table", "view", "declarative_pipeline"),
            ("dataset", "datasets"),
            ("pipeline", "pipelines"),
        ),
    ),
    "github_actions": (((), ("job", "jobs"), ("workflow", "workflows")),),
}

# What a tool's files are called, where that is not what its pipelines are
FILE_WORDS = {"databricks": "bundle"}

# What a task's derived task IDs are called: those Cosmos should render for the dbt nodes a DbtDag
# or DbtTaskGroup runs, which only Airflow's reader derives (LP-m5a)
DERIVED_TASKS = "Tasks Cosmos should render"

# A subkind as people write it, where that is not the subkind with spaces for underscores
# dlt's own tables, as dlt calls them: "dlt system tables" (task 11.4); a Meltano block of an
# extractor and its loader: "Meltano extract-load block" (task 11.5)
SUBKIND_LABELS = {
    "dag": "DAG",
    "dlt_tables": "system tables",
    "extract_load": "extract-load block",
}

# The kinds that carry a tool, which ``kind_label`` names by it
_TOOL_KINDS = frozenset({"pipeline", "task", "consumer"})

# A review asks for the words of thousands of rows, of a few tools and subkinds. A subkind may come
# from the workspace, so only so many are kept.
_WORDS_KEPT = 256


@lru_cache(maxsize=_WORDS_KEPT)
def row_words(tool: str | None, subkind: str | None) -> tuple[int, str, str] | None:
    """How a row of ``tool`` that is a ``subkind`` is labelled, with its place among the tool's
    rows: ``(rank, one, many)``; None for a row that is not labelled."""
    for rank, (each, one, many) in enumerate(ROW_WORDS.get(tool or "", ())):
        if each == subkind:
            return rank, one, many
    return None


def subkind_label(subkind: str | None) -> str | None:
    """``task group`` for ``task_group``, ``DAG`` for ``dag``."""
    if not subkind:
        return None
    return SUBKIND_LABELS.get(subkind, subkind.replace("_", " "))


def kind_label(kind: str, tool: str | None, subkind: str | None) -> str:
    """What a node is: ``model``; ``Airflow task``, ``Airflow DAG``, ``Looker view``, as the tree
    views and the review page call it (``kindLabel`` in kinds.ts). Without a subkind, what its tool
    calls its kind, so tasks and task groups read alike."""
    if not tool or kind not in _TOOL_KINDS:
        return kind
    word = subkind_label(subkind) or (pipeline_word(tool, 1) if kind == "pipeline" else kind)
    return f"{tool_label(tool)} {word}"


def tool_label(tool: str | None) -> str:
    """A tool's name as people write it; ``other`` for a node with no tool."""
    if tool is None:
        return "other"
    return TOOL_LABELS.get(tool, tool)


def group_word(tool: str | None, count: int) -> str:
    """What the review groups ``count`` of a tool's rows by: its pipelines, or Dagster's code
    locations."""
    if (tool or "") in GROUP_WORDS:
        one, many = GROUP_WORDS[tool or ""]
        return one if count == 1 else many
    return pipeline_word(tool, count)


def pipeline_word(tool: str | None, count: int) -> str:
    """What ``tool`` calls ``count`` pipelines: ``DAG`` or ``DAGs`` for Airflow."""
    one, many = PIPELINE_WORDS.get(tool or "", ("pipeline", "pipelines"))
    return one if count == 1 else many


@lru_cache(maxsize=_WORDS_KEPT)
def in_words(tool: str | None, subkind: str | None) -> tuple[int, tuple[str, str], tuple[str, str]]:
    """What a row of ``tool`` that is a ``subkind`` is called and counted as, and what it is in:
    ``(0, ("job", "jobs"), ("workflow", "workflows"))``. The number is its place among the tool's,
    above 0 for a row that is shown with its subkind."""
    found = IN_WORDS.get(tool or "")
    if found is None:
        return 0, ("task", "tasks"), (group_word(tool, 1), group_word(tool, 2))
    at = next((i for i, (subkinds, *_) in enumerate(found) if subkind in subkinds), 0)
    return at, found[at][1], found[at][2]


def whole_word(tool: str | None, subkind: str | None) -> str:
    """What a row that is a pipeline itself is the whole of: a ``DAG``, or a Databricks ``job``."""
    return in_words(tool, subkind)[2][0] if tool in IN_WORDS else pipeline_word(tool, 1)


def file_word(tool: str | None) -> str:
    """What a file of ``tool`` is called: a ``DAG`` file, a ``workflow`` file, a ``bundle`` file."""
    return FILE_WORDS.get(tool or "") or pipeline_word(tool, 1)


def not_listed(tool: str | None, count: int) -> str:
    """A tool's tasks whose commands could not be read and do not mention dbt: counted, not
    listed. As ``notListed`` in kinds.ts."""
    _, (one, many), _ = in_words(tool, None)
    if count == 1:
        return f"1 {one} could not be read and does not mention dbt, so it is not listed."
    return f"{count} {many} could not be read and do not mention dbt, so they are not listed."


def bundle_target(name: str, target: str | None, reason: str | None) -> str:
    """Which of a Databricks bundle's targets it was read with (design D-o), where ``name`` and
    ``target`` are as the reader of the review sees them, and ``reason`` is why there is none. As
    ``bundleTarget`` in kinds.ts."""
    if target is not None:
        return (
            f"Bundle {name} is read with its target {target}, which the Databricks CLI picks when "
            "none is named."
        )
    why = f": {reason}" if reason else ""
    return f"Bundle {name} is read with no target{why}."


def pull_request_only(tool: str | None, runs: int, may_run: int) -> str | None:
    """How many of a tool's pipelines that run on pull requests only run something changed or
    downstream, and how many may: they check a change, so the review counts them, without rows
    (design D-p). None when there are none. As ``pullRequestOnly`` in kinds.ts."""
    count = runs or may_run
    if not count:
        return None
    one = count == 1
    which = f"{count} {pipeline_word(tool, count)} that {'runs' if one else 'run'} on pull requests"
    if not runs:
        return f"{which} only may run a changed or downstream node: counted, not listed."
    more = f", and {may_run} more may" if may_run else ""
    verb = "runs" if one else "run"
    return f"{which} only also {verb} a changed or downstream node{more}: counted, not listed."


# What is downstream, in the order it is counted: dbt's own nodes, then what runs them, then what
# reads them (design_next_phase section 7.5). (kind, one, many). The semantic layer is dbt's own,
# so it is counted as dbt's nodes are, by what each is (``count_key``).
KIND_WORDS = (
    ("model", "model", "models"),
    ("snapshot", "snapshot", "snapshots"),
    ("seed", "seed", "seeds"),
    ("source", "source", "sources"),
    ("exposure", "exposure", "exposures"),
    ("semantic_model", "semantic model", "semantic models"),
    ("metric", "metric", "metrics"),
    ("saved_query", "saved query", "saved queries"),
    ("task", "task", "tasks"),
    ("pipeline", "pipeline", "pipelines"),
    ("consumer", "consumer", "consumers"),
)

_SEMANTIC_SUBKINDS = frozenset(SEMANTIC_KEYS)

# The tool a pipeline's, task's or consumer's ID starts with: ``airflow:daily.marts``
_TOOL_ID = re.compile(r"^([a-z][a-z0-9_]*):")


def tool_of_id(node_id: str) -> str | None:
    """The tool an ID starts with: ``airflow`` for ``airflow:daily.marts``; None for a dbt ID."""
    found = _TOOL_ID.match(node_id)
    return found.group(1) if found else None


def count_key(kind: str, tool: str | None, subkind: str | None) -> tuple[str, str | None]:
    """What a node is counted as: its kind and tool, or for the semantic layer what it is, with
    no tool (``4 metrics``, not ``4 dbt semantic layer consumers``)."""
    if tool == SEMANTIC_TOOL and subkind in _SEMANTIC_SUBKINDS:
        return subkind, None
    return kind, tool


def counted(counts: Mapping[tuple[str, str | None], int]) -> list[str]:
    """Counts by kind and tool, in words, in ``KIND_WORDS`` order: ``14 models``; one tool named
    in front, ``3 Airflow tasks``; several counted after, ``3 tasks (Airflow 2, Dagster 1)``."""
    parts = []
    for kind, one, many in KIND_WORDS:
        tools = {tool: n for (k, tool), n in counts.items() if k == kind and n}
        if tools:
            parts.append(_counted(kind, one, many, tools))
    return parts


def _counted(kind: str, one: str, many: str, tools: dict[str | None, int]) -> str:
    total = sum(tools.values())
    if kind == "pipeline":
        only = next(iter(tools)) if len(tools) == 1 else None
        one, many = pipeline_word(only, 1), pipeline_word(only, 2)
    word = one if total == 1 else many
    if list(tools) == [None]:
        return f"{total} {word}"
    if len(tools) == 1:
        return f"{total} {tool_label(next(iter(tools)))} {word}"
    # Most first, then by name whatever its case, as the extension sorts them
    by_tool = sorted(tools.items(), key=lambda item: (-item[1], tool_label(item[0]).casefold()))
    return f"{total} {word} (" + ", ".join(f"{tool_label(t)} {n}" for t, n in by_tool) + ")"
