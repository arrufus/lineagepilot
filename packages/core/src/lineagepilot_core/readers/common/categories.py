"""The named reasons a file cannot be fully read (design section 6.2, task 5.4), for every reader.

A dynamic DAG produces an ``unknown`` record at the call site rather than a guess. Each record
carries one of these categories, so the review can say in one line what happened and what to do
about it. Every category can be answered in the annotation file (tasks 5.2 and 7.4). They began
with the Airflow scanner; from task 7.2 they are shared, and each reader adds what its tool needs.
"""

from __future__ import annotations

from enum import Enum

from lineagepilot_core.parsers.data_flow_annotations import LINEAGE_FILE

# The way out of every unknown. airflow.yml is still read, but lineage.yml is the file (D-14).
ANNOTATE = f"Declare what it runs in {LINEAGE_FILE}."


class UnknownCategory(str, Enum):
    REMOTE_MANIFEST = "remote_manifest"
    MANIFEST_GENERATED = "manifest_generated"
    CUSTOM_TRANSLATOR = "custom_translator"
    WRAPPER = "wrapper"
    LOOP_OR_FACTORY = "loop_or_factory"
    GENERATED_PROJECT = "generated_project"
    UNSUPPORTED_SELECTOR = "unsupported_selector"
    SELECTS_NOTHING = "selects_nothing"
    JINJA = "jinja"
    LIQUID = "liquid"
    DAG_NOT_LOADABLE = "dag_not_loadable"
    SYNTAX_ERROR = "syntax_error"
    FORMAT_VERSION = "format_version"
    SERVICE_OBJECT = "service_object"
    BINARY_FILE = "binary_file"
    NOT_FOLLOWED = "call_not_followed"
    SHELL_SCRIPT = "shell_script"
    PYTHON_DBT = "python_dbt_call"
    OTHER_OPERATOR = "other_operator"
    NOT_LITERAL = "not_literal"
    NO_PROJECT = "no_project"
    DEPENDENCY = "dependency"
    SQL = "sql"
    DBT_TABLE = "dbt_table"
    LIMIT = "limit"


# (a short label, one line saying why it cannot be read). The lines name no one tool's terms, as
# every reader shares them (task 8.8); a reader's own words go in each unknown's reason.
_EXPLANATIONS = {
    UnknownCategory.REMOTE_MANIFEST: (
        "remote manifest",
        "The manifest or the project is fetched from remote storage, which is not read offline.",
    ),
    UnknownCategory.MANIFEST_GENERATED: (
        "tasks generated from a manifest",
        "The file builds its tasks from manifest.json when the tool loads it.",
    ),
    UnknownCategory.CUSTOM_TRANSLATOR: (
        "custom translator",
        "Dagster's asset keys come from code that runs only when Dagster loads the definitions.",
    ),
    UnknownCategory.WRAPPER: (
        "wrapper",
        "A class or helper in the workspace builds tasks from values that cannot be read.",
    ),
    UnknownCategory.LOOP_OR_FACTORY: (
        "loop or factory",
        "How many tasks, assets or datasets are made is only known when the file runs.",
    ),
    UnknownCategory.GENERATED_PROJECT: (
        "generated project",
        "The dbt project has no model files in the workspace; they are generated at build time.",
    ),
    UnknownCategory.UNSUPPORTED_SELECTOR: (
        "unsupported selector",
        "This selector needs state dbt has at run time, or a method the reader does not support.",
    ),
    UnknownCategory.SELECTS_NOTHING: (
        "selects nothing",
        "Nothing dbt runs in the manifest matches the selection, so what it runs is not known.",
    ),
    UnknownCategory.JINJA: (
        "Jinja",
        "A template is only filled in when the task runs or the tool loads the file.",
    ),
    UnknownCategory.LIQUID: (
        "Liquid",
        "Looker fills in this template when it runs a query.",
    ),
    UnknownCategory.DAG_NOT_LOADABLE: (
        "DAG cannot load",
        "The file cannot be parsed, so the tool could not load it either.",
    ),
    # A file of a BI tool's that its reader cannot parse: LookML, and from tasks 9.5 to 9.7 YAML,
    # JSON and TMDL. Airflow's DAG files keep their own category (task 9.2, the owner's decision)
    UnknownCategory.SYNTAX_ERROR: (
        "syntax error",
        "The file cannot be parsed, so the tool cannot load it either.",
    ),
    # A file whose format is versioned, at a version its reader was not built for: Lightdash's
    # charts and dashboards (task 9.5), and Power BI's report files (task 9.7)
    UnknownCategory.FORMAT_VERSION: (
        "format version",
        "The file is in a version of its format that the reader does not know.",
    ),
    # What a BI tool's files say is defined in its service, not in the workspace: a Power BI
    # dataflow or a model built on another model (task 9.6), and a report bound to a model in the
    # service (task 9.7)
    UnknownCategory.SERVICE_OBJECT: (
        "service object",
        "It reads something defined in the tool's service, not in the workspace's files.",
    ),
    # A file its tool saves in a binary format, which a reader of text cannot read: a Power BI .pbix
    # (task 9.7)
    UnknownCategory.BINARY_FILE: (
        "binary file",
        "The file is binary. Save it as a Power BI Project (.pbip) to include it.",
    ),
    UnknownCategory.NOT_FOLLOWED: (
        "call not followed",
        "A function or module that makes tasks or reads tables is used, and it is not followed.",
    ),
    UnknownCategory.SHELL_SCRIPT: (
        "shell script",
        "The task runs a script, and scripts are not analysed.",
    ),
    UnknownCategory.PYTHON_DBT: (
        "dbt from Python",
        "dbt is run from Python code inside a task or an asset, which is not analysed.",
    ),
    UnknownCategory.OTHER_OPERATOR: (
        "other operator",
        "This task mentions dbt, but what it runs cannot be read from its file.",
    ),
    UnknownCategory.NOT_LITERAL: (
        "value not known",
        "A value this link needs cannot be worked out from the source.",
    ),
    UnknownCategory.NO_PROJECT: (
        "no dbt project",
        "The path in the file matches no dbt project in the workspace; map it if it moved.",
    ),
    UnknownCategory.DEPENDENCY: (
        "task order",
        "An operand of a task dependency is not a task the reader knows.",
    ),
    UnknownCategory.SQL: (
        "SQL not read",
        "The SQL cannot be parsed, is of a kind not read, or names a table only when it runs.",
    ),
    # What a Spark Declarative Pipeline defines in the place of a table dbt builds (task 10.6, D-u):
    # neither loads nor consumes says it
    UnknownCategory.DBT_TABLE: (
        "table dbt builds",
        "Two tools write this table, so which of them its readers get is not known.",
    ),
    UnknownCategory.LIMIT: (
        "limit reached",
        "The file or the workspace is over a limit that keeps the analysis safe.",
    ),
}

# Most specific first: which category a link with several reasons is filed under
PRIORITY = tuple(_EXPLANATIONS)


def label(category: str) -> str:
    """A short name for a category, for the Unknowns section."""
    return _EXPLANATIONS[UnknownCategory(category)][0]


def explanation(category: str) -> str:
    """One line for the UI: what happened, and the way out."""
    return f"{_EXPLANATIONS[UnknownCategory(category)][1]} {ANNOTATE}"


def most_specific(categories: list[str]) -> str:
    return min(categories, key=lambda c: PRIORITY.index(UnknownCategory(c)))
