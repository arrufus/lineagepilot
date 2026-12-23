"""Tool names where people read them (task 7.6)."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from lineagepilot_core.parsers.data_flow_annotations import PIPELINE_TOOLS
from lineagepilot_core.readers.databricks.pipeline_sql import (
    MATERIALIZED_VIEW,
    STREAMING_TABLE,
    TABLE,
    VIEW,
)
from lineagepilot_core.readers.registry import READERS
from lineagepilot_core.readers.tools import (
    BOUNDARIES,
    DERIVED_TASKS,
    FILE_WORDS,
    GROUP_WORDS,
    IN_WORDS,
    PIPELINE_WORDS,
    ROW_WORDS,
    SUBKIND_LABELS,
    TOOL_LABELS,
    counted,
    group_word,
    in_words,
    kind_label,
    pipeline_word,
    row_words,
    subkind_label,
    tool_label,
    tool_of_id,
)


def test_every_tool_read_or_declared_has_a_name():
    assert set(READERS) | PIPELINE_TOOLS | {"dbt_semantic"} <= set(TOOL_LABELS)


def test_names():
    assert tool_label("airflow") == "Airflow"
    assert tool_label("powerbi") == "Power BI"
    assert tool_label("acme_bi") == "acme_bi"  # one this version does not know
    assert tool_label(None) == "other"


def test_pipeline_words():
    assert (pipeline_word("airflow", 1), pipeline_word("airflow", 3)) == ("DAG", "DAGs")
    assert (pipeline_word("dagster", 1), pipeline_word(None, 0)) == ("pipeline", "pipelines")
    assert pipeline_word("github_actions", 2) == "workflows"


def test_the_review_groups_dagster_by_code_location():
    """Its jobs and schedules are pipelines, so CodeLens still counts them as such (task 8.9)."""
    assert (group_word("dagster", 1), group_word("dagster", 2)) == (
        "code location",
        "code locations",
    )
    assert (group_word("airflow", 2), group_word(None, 1)) == ("DAGs", "pipeline")


def test_a_rows_words_are_its_tools():
    """A subkind is one thing in one tool and another in the next (LP-mwj)."""
    definitions = (0, "dbt asset definition", "dbt asset definitions")
    assert row_words("dagster", "dbt_assets") == definitions
    assert row_words("dagster", "schedule") == (2, "schedule", "schedules")
    assert row_words("databricks", "job") is None
    assert row_words("github_actions", "schedule") is None
    assert row_words("airflow", "asset") is None
    assert row_words(None, "job") is None
    assert row_words("dagster", None) is None


def test_what_a_row_is_counted_as_and_is_in():
    """A Databricks job has tasks, and a Databricks pipeline datasets (task 10.9)."""
    task, dataset = ("task", "tasks"), ("dataset", "datasets")
    assert in_words("databricks", "dbt_task") == (0, task, ("job", "jobs"))
    assert in_words("databricks", None) == (0, task, ("job", "jobs"))
    assert in_words("databricks", "streaming_table") == (1, dataset, ("pipeline", "pipelines"))
    assert in_words("github_actions", "job") == (0, ("job", "jobs"), ("workflow", "workflows"))
    # Any other tool's are tasks in what the review groups its rows by, whatever the subkind
    assert in_words("airflow", "table") == (0, task, ("DAG", "DAGs"))
    assert in_words("dagster", None) == (0, task, ("code location", "code locations"))
    assert in_words(None, None) == (0, task, ("pipeline", "pipelines"))


def test_the_datasets_are_those_the_databricks_reader_gives():
    """A dataset type added to the reader and not here would be counted as a job's task."""
    (_, *_), (subkinds, *_) = IN_WORDS["databricks"]
    datasets = {TABLE, MATERIALIZED_VIEW, STREAMING_TABLE, VIEW}
    assert set(subkinds) == datasets | {"declarative_pipeline"}


def test_what_a_node_is():
    """As the tree views and the review page call it: a changed DAG file's DAG and tasks (U3)."""
    assert kind_label("model", None, None) == "model"
    assert kind_label("pipeline", "airflow", "dag") == "Airflow DAG"
    assert kind_label("task", "airflow", "task_group") == "Airflow task group"
    assert kind_label("consumer", "looker", "view") == "Looker view"
    assert kind_label("consumer", "powerbi", "semantic_model") == "Power BI semantic model"
    # dlt's tasks, and the one that loads its own tables, as dlt calls them (task 11.4)
    assert kind_label("task", "dlt", "resource") == "dlt resource"
    assert kind_label("task", "dlt", "dlt_tables") == "dlt system tables"
    # Meltano's blocks and its pipelines (task 11.5)
    assert kind_label("task", "meltano", "extract_load") == "Meltano extract-load block"
    assert kind_label("task", "meltano", "command") == "Meltano command"
    assert kind_label("pipeline", "meltano", "job") == "Meltano job"
    # OpenLineage's jobs, and a root job by its jobType (task 11.6)
    assert kind_label("task", "openlineage", "job") == "OpenLineage job"
    assert kind_label("pipeline", "openlineage", "dag") == "OpenLineage DAG"
    # Without a subkind, what its tool calls its kind
    assert kind_label("pipeline", "airflow", None) == "Airflow DAG"
    assert kind_label("pipeline", "dagster", None) == "Dagster pipeline"
    assert kind_label("task", "acme", None) == "acme task"
    # A kind with no tool is never named by one
    assert kind_label("relation", "airflow", "dag") == "relation"
    assert (subkind_label("dbt_assets"), subkind_label(None), subkind_label("")) == (
        "dbt assets",
        None,
        None,
    )


def test_counted_by_kind_and_tool():
    """CodeLens and the review's headline say counts the same way (tasks 7.6 and 7.7)."""
    counts = {
        ("consumer", "looker"): 3,
        ("model", None): 14,
        ("task", "airflow"): 2,
        ("task", "dagster"): 1,
        ("pipeline", "airflow"): 1,
        ("consumer", "powerbi"): 1,
    }
    assert counted(counts) == [
        "14 models",
        "3 tasks (Airflow 2, Dagster 1)",
        "1 Airflow DAG",
        "4 consumers (Looker 3, Power BI 1)",
    ]
    assert counted({("relation", None): 2}) == []


def test_the_tool_an_id_names():
    assert tool_of_id("airflow:daily.marts") == "airflow"
    assert tool_of_id("dbt_semantic:revenue") == "dbt_semantic"
    assert tool_of_id("model.shop.orders") is None
    assert tool_of_id("metric.shop.revenue") is None  # the semantic layer keeps dbt's IDs
    assert tool_of_id("macros/m.sql") is None


# The extension keeps the same tables, for the tree views and the review page (LP-m5a). The core's
# workflow runs these tests when kinds.ts changes too.

KINDS = Path(__file__).resolve().parents[4] / "extension" / "src" / "kinds.ts"


def kinds_table(name: str) -> dict:
    """One of kinds.ts's tables, ``const NAME ... = new Map([...])``, as a dict. Its entries are
    written as Python would write them: lists of quoted strings and numbers."""
    text = KINDS.read_text(encoding="utf-8")
    found = re.search(rf"const {name}\b[^=]*= new Map\(", text)
    assert found, f"no table {name} in kinds.ts"
    depth, start = 0, found.end()
    for end in range(start, len(text)):
        depth += {"(": 1, "[": 1, ")": -1, "]": -1}.get(text[end], 0)
        if depth < 0:
            break
    return {key: value for key, value in ast.literal_eval(text[start:end])}


@pytest.mark.parametrize(
    "name, core",
    [
        ("TOOL_LABELS", TOOL_LABELS),
        ("BOUNDARIES", BOUNDARIES),
        ("PIPELINE_WORDS", {tool: list(words) for tool, words in PIPELINE_WORDS.items()}),
        ("GROUP_WORDS", {tool: list(words) for tool, words in GROUP_WORDS.items()}),
        # Each tool's rows in their order
        ("ROW_WORDS", {tool: [list(row) for row in rows] for tool, rows in ROW_WORDS.items()}),
        (
            "IN_WORDS",
            {
                tool: [[list(part) for part in row] for row in rows]
                for tool, rows in IN_WORDS.items()
            },
        ),
        ("FILE_WORDS", FILE_WORDS),
        ("SUBKIND_LABELS", SUBKIND_LABELS),
    ],
)
def test_each_table_is_the_same_in_the_extension(name, core):
    """The core writes CodeLens and the review's Markdown from these, and the extension its tree
    views and the review page, so a tool added to one and not the other is named two ways."""
    assert kinds_table(name) == core


def test_the_derived_tasks_are_called_the_same_in_the_extension():
    """The review page and the Pipelines view's tooltip say what the Markdown does (LP-m5a)."""
    text = KINDS.read_text(encoding="utf-8")
    assert f"export const DERIVED_TASKS = '{DERIVED_TASKS}';" in text


def test_a_table_that_is_not_there_fails():
    with pytest.raises(AssertionError, match="no table NOT_A_TABLE"):
        kinds_table("NOT_A_TABLE")
