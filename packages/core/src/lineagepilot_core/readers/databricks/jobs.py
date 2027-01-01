"""A bundle's jobs and their tasks, as JSON for the linker (task 10.5).

What the Databricks CLI 1.28.0 does to a job before it deploys it, and so what the reader does:

- **Tasks with one ``task_key`` are one task**, merged in the order they were written, the later
  winning, and the tasks are sorted by key (``resourcemutator/merge_job_tasks.go``): a target that
  changes a task writes that task alone.
- **A relative path is relative to the file that wrote it** (``mutator/normalize_paths.go``): a
  ``dbt_task``'s ``project_directory``, a ``sql_task``'s file and a ``notebook_task``'s notebook.
  A path that starts with ``/`` is in the Databricks workspace; where the bundle's own files are
  copied to, it is the file here (``deployed``). In a job with a ``git_source``, and in a task
  whose ``source`` is ``GIT``, a path is in the Git repository the job checks out when it runs,
  relative to its root. When that repository is the one the bundle is in (``git_source``), the
  path is read from the repository's root here, ``inferred`` at best and with a note that names
  what the job checks out, which may not be what is checked out here (LP-oous). In any other
  repository it is not read.
- **References** are filled in as ``bundle_references`` fills them. One left unfilled, and a
  ``{{ ... }}`` dynamic value reference, which Databricks fills in when the job runs, are named by
  the shell parser where a dbt command needs them. In ``--project-dir`` and ``--profiles-dir``,
  one that names where the bundle's own files are copied to is the folder here (LP-ve9j). In
  ``--profiles-dir`` or ``--target``, any other is a note: neither decides which nodes run.

What each task type gives:

- ``dbt_task``: each of its ``commands`` goes through the shared pieces (``dbt_commands``, the shell
  parser and the selector), starting in its ``project_directory``. ``source: GIT`` is
  ``remote_manifest``, unless the repository is the bundle's own. With a ``warehouse_id``,
  Databricks makes the task's dbt profile from its ``catalog`` and ``schema``: when both are
  known, each model, seed and snapshot a command runs has the table it builds there, as dbt's own
  ``generate_schema_name`` and ``generate_database_name`` name it (``builds``), for the linker to
  match to a source that reads it (LP-uf2r).
- ``sql_task``: a SQL file's tables, parsed by sqlglot in the Databricks dialect. A saved query,
  dashboard or alert is ``service_object``.
- ``notebook_task``: a SQL notebook's tables, as a SQL file's, and a Python notebook's, as
  ``task_python`` reads them, with the widgets the job and the task give it. A notebook in another
  language, a Jupyter notebook, and a notebook's cells in another language, are an unknown.
- ``spark_python_task``: the tables its file reads and writes, as ``task_python`` reads them, when
  the file is in the bundle.
- ``pipeline_task`` and ``run_job_task``: the bundle's pipeline or job it runs. One that is not the
  bundle's is ``service_object``. The file that defines the job a ``run_job_task`` runs is the
  file it runs, and the parameters it gives the job are named, not read (LP-yn14).
- ``for_each_task``: the task it runs, read once for each of its ``inputs`` when they are a
  literal JSON list, with ``{{input}}`` and ``{{input.<key>}}`` filled in (LP-1r8j); else
  ``loop_or_factory``.
- ``dbt_cloud_task`` and ``dbt_platform_task``: dbt runs in dbt's service, ``service_object``.
- A task type the pinned schema does not have is an unknown that names it (D-r). The other types
  run code the reader does not analyse, such as a wheel, and are counted as such, as Airflow's are,
  and so is a Python file that is not in the bundle.
- **A task that names dbt and was not read, or not whole,** may run dbt, so it is said to: one that
  would only be counted is an unknown (LP-4dz6). The word is looked for in the task's key, in what
  it is given, and in the Python file or notebook it runs, when that is in the bundle.

Whether a job is in the graph is the linker's to say: one that touches nothing of dbt is not.
"""

from __future__ import annotations

import json
import os
import posixpath
import re
import shlex
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.bundle_references import (
    CLI_REFERENCE,
    Filled,
    Unfilled,
    find_references,
)
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.dbt_commands import command_link
from lineagepilot_core.readers.common.globs import TooMuchWork, Work
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import (
    Budget,
    is_regular_file,
    resolve_inside,
    to_posix,
)
from lineagepilot_core.readers.common.shell import (
    BUNDLE_REFERENCE,
    DBT_NAME,
    SHELL_VARIABLE,
    DbtInvocation,
    TemplateSyntax,
    find_dbt_in_shell,
)
from lineagepilot_core.readers.common.sql_tables import tables_of
from lineagepilot_core.readers.common.values import weakest
from lineagepilot_core.readers.databricks.bundle import MAX_TOTAL, Bundle
from lineagepilot_core.readers.databricks.deployed import NOTEBOOK_EXTENSIONS
from lineagepilot_core.readers.databricks.git_source import Checkout, find_checkout, shown
from lineagepilot_core.readers.databricks.jupyter import (
    LINE_IN_REASON,
    NotNotebook,
    read_notebook,
    sql_text,
)
from lineagepilot_core.readers.databricks.pipeline_sql import SqlSource, TableRead
from lineagepilot_core.readers.databricks.resources import (
    DIALECT,
    PYTHON_NOTEBOOK_HEADER,
    ResourceReader,
    has_sql,
    is_remote,
    magic_cells,
    not_python,
    notebook_cells,
    other_languages,
)
from lineagepilot_core.readers.databricks.sql_variables import HOLE, Executed, Session, placed
from lineagepilot_core.readers.databricks.task_python import TaskLoader, TaskSource, Widget
from lineagepilot_core.readers.databricks.values import MergeError, Value, merge

# ``{{job.parameters.x}}``, ``{{tasks.t.values.y}}``: Databricks fills these in when a task runs
DYNAMIC_VALUE = TemplateSyntax(
    "Databricks dynamic value reference",
    re.compile(r"\{\{.*?\}\}", re.S),
    ("{{",),
    UnknownCategory.JINJA,
    (("{{", "}}"),),
)
TEMPLATES = (BUNDLE_REFERENCE, DYNAMIC_VALUE)
# A dbt command's flags that name a folder
FOLDER_FLAGS = {"project_dir": "--project-dir", "profiles_dir": "--profiles-dir"}

# The task types of the pinned schema: ``jobs.Task`` in the CLI's ``bundle/schema/jsonschema.json``
# at ``v1.28.0``
TASK_TYPES = frozenset(
    {
        "ai_function_task",
        "ai_runtime_task",
        "alert_task",
        "clean_rooms_notebook_task",
        "condition_task",
        "dashboard_task",
        "dbt_cloud_task",
        "dbt_platform_task",
        "dbt_task",
        "for_each_task",
        "gen_ai_compute_task",
        "notebook_task",
        "pipeline_task",
        "power_bi_task",
        "python_operator_task",
        "python_wheel_task",
        "run_job_task",
        "spark_jar_task",
        "spark_python_task",
        "spark_submit_task",
        "sql_task",
    }
)
# The types that run dbt, whatever else is known of them
DBT_TASKS = frozenset({"dbt_task", "dbt_cloud_task", "dbt_platform_task"})
# The types the reader reads, and one with no code to read
_READ = DBT_TASKS | {"sql_task", "notebook_task", "pipeline_task", "run_job_task", "for_each_task"}
_NO_CODE = frozenset({"condition_task"})
# What names a file a task runs
_PATHS = frozenset({"jar_uri", "notebook_path", "path", "python_file"})
# The types that run Python
_PYTHON = frozenset({"python_operator_task", "python_wheel_task", "spark_python_task"})
# A line of a notebook or a script that is a comment, and not a cell's magic, such as
# ``# MAGIC %sh dbt run``
_COMMENT = re.compile(r"^[ \t]*(?:#|--)(?! MAGIC\b).*$", re.M)
# A notebook's header, the marks between its cells, and a Markdown cell, which holds no code
_HEADER = re.compile(r"\A(?:#|--) Databricks notebook source[ \t\r]*$", re.M)
_CELL_MARK = re.compile(r"^(?:#|--) COMMAND -{10}[ \t\r]*$", re.M)
_MARKDOWN = re.compile(r"\A\s*(?:#|--) MAGIC %md")
# A reference to a resource's ID, which Databricks sets when it deploys the bundle
_RESOURCE_ID = re.compile(r"\A\$\{resources\.(jobs|pipelines)\.([^.}\[]+)\.id\}\Z")
# What a ``run_job_task`` gives the job it runs, in place of the job's own parameters:
# ``jobs.RunJobTask`` in the pinned schema, but ``pipeline_params``, which only says whether to
# refresh in full, and ``dbt_commands``, which is an unknown of its own
_GIVEN = (
    "job_parameters",
    "notebook_params",
    "python_params",
    "python_named_params",
    "jar_params",
    "spark_submit_params",
    "sql_params",
)
# What a ``git_source`` checks out: one of these is given
_GIT_REFS = (("git_branch", "branch"), ("git_tag", "tag"), ("git_commit", "commit"))
# What a dbt command builds a table for (LP-uf2r)
_BUILT = frozenset({"model", "seed", "snapshot"})
# A Python notebook's cells that are read (LP-e9bc): SQL, and %run, which runs another notebook
# in the notebook's own context; and those that hold no code of their own
_READ_MAGICS = frozenset({"sql", "run"})
_NO_CODE_MAGICS = frozenset({"md", "python", "pip"})
# How many notebooks deep %run is followed: one that runs one that runs one, and so on
MAX_RUN_DEPTH = 4
# A %run's widget: ``$name=value``
_RUN_WIDGET = re.compile(r"\A\$(\w+)=(.*)\Z", re.S)
# How much notebook text a task's %runs are followed for, in all: a bound on what notebooks
# that run each other many times can cost
MAX_RUN_TEXT = 8 * 2**20
# The inputs of a for_each_task read, each a run of its task (LP-1r8j): Databricks runs at most 100
# at a time, and a list longer than this is rarely written out by hand
MAX_FOR_EACH_INPUTS = 100
# Where a for_each_task's task takes its input: ``{{input}}``, or a key of it, ``{{input.name}}``
_INPUT = re.compile(r"\{\{\s*input(?:\.(\w+))?\s*\}\}")
# Delta's RESTORE, which sqlglot does not parse: it writes the table it restores. Its tail is
# ``[^;]*(?:;\s*)?$``: written ``[^;]*;?\s*$``, the spaces either could take backtracked in time
# quadratic in them (12.3)
_RESTORE = re.compile(
    r"^\s*RESTORE\s+(?:TABLE\s+)?((?:`[^`]+`|[\w$]+)(?:\.(?:`[^`]+`|[\w$]+)){0,2})\s+TO\s+"
    r"(?:VERSION|TIMESTAMP)\s+AS\s+OF\b[^;]*(?:;\s*)?$",
    re.I,
)
# A table's name, as a key: ``(database, schema, table)``
_Name = tuple[str | None, ...]
# A cell of a SQL notebook in another language
_SQL_MAGIC = re.compile(r"^-- MAGIC %", re.M)
# A widget a %sql cell names, ``${name}``, and any variable it names, ``$name`` included
_SQL_WIDGET = re.compile(r"\$\{(\w+)\}")
_SQL_VARIABLE = re.compile(r"\$\{?\w")


@dataclass(frozen=True)
class _Here:
    """A job's Git source, when it is the repository the bundle is in: the repository's root,
    relative to the workspace, and the note each task read from it has."""

    root: str
    note: str


@dataclass
class _PythonRead:
    """What a file's Python reads and writes, and its unknowns, each at a line of the file or, with
    None, at the path that names it."""

    reads: list[dict[str, Any]] = field(default_factory=list)
    writes: list[dict[str, Any]] = field(default_factory=list)
    # Each with the file its line is in, when that is another notebook, one that %run runs
    unknowns: list[tuple[UnknownCategory, str, int | None, str | None]] = field(
        default_factory=list
    )
    notes: list[str] = field(default_factory=list)
    # The other files of the workspace its code reads in: each module it imports, and each
    # notebook it %runs. A change to one is a change to the task (LP-k2yn)
    files: list[str] = field(default_factory=list)


@dataclass
class _Inlined:
    """A Python notebook with each notebook its %runs run put in their place, as Databricks runs
    them, in the notebook's own context (LP-e9bc). ``lines`` is, for each of its lines, the file
    and line it comes from; ``widgets`` what the %runs give; ``sql`` each SQL notebook a %run
    runs, read on its own; and ``cells`` each SQL cell of a Jupyter notebook (LP-ux23)."""

    text: str
    lines: list[tuple[str, int]]
    unknowns: list[tuple[UnknownCategory, str, int | None, str | None]] = field(
        default_factory=list
    )
    widgets: dict[str, Widget] = field(default_factory=dict)
    sql: list[tuple[str, str]] = field(default_factory=list)  # each SQL notebook, and its text
    # Each SQL cell of a Jupyter notebook (LP-ux23): its file, its SQL and its line
    cells: list[tuple[str, str, int]] = field(default_factory=list)
    size: int = 0

    def add(self, ran: _Inlined, relative: str, line: int) -> None:
        """What a %run at ``line`` of ``relative`` runs, in its place. An unknown at the path
        that names the notebook it runs is at the %run."""
        for category, reason, at, file in ran.unknowns:
            placed = (at, file) if at is not None else (line, relative)
            self.unknowns.append((category, reason, *placed))
        self.widgets = {**ran.widgets, **self.widgets}
        self.sql += ran.sql
        self.cells += ran.cells
        self.size += ran.size
        # Its text is one line at the least, as an empty one is in its place
        self.lines += ran.lines or [(relative, line)]


@dataclass
class JobsRead:
    """The jobs of the workspace's bundles, as records, with the task files they read."""

    jobs: list[dict[str, Any]] = field(default_factory=list)
    hashes: dict[str, str] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)


def read_jobs(space: str, bundles: list[Bundle], index: ProjectIndex) -> JobsRead:
    """Every job of ``bundles``, read from the workspace ``space``, a real path; the dbt projects
    and their manifests are ``index``'s."""
    out = JobsRead()
    budget = Budget(MAX_TOTAL)
    for bundle in bundles:
        if bundle.config is None:
            continue
        reader = _Jobs(space, bundle, index, budget, out)
        jobs = bundle.config.get("resources", "jobs")
        for key, job in sorted(jobs.mapping.items()) if jobs is not None else ():
            if not isinstance(job.value, dict):
                continue
            try:
                out.jobs.append(reader.job(key, job))
            except Exception as exc:  # a bug here must cost one job, and say so (12.3)
                out.problems.append(
                    f"{job.file}: the reader failed on the job {key[:200]!r}: {type(exc).__name__}"
                )
    if budget.left_out:
        out.problems.append(
            f"{budget.left_out} task file{'s were' if budget.left_out > 1 else ' was'} not read: "
            f"over {budget.megabytes} MB was read first"
        )
    return out


class _Jobs(ResourceReader):
    """One bundle's jobs."""

    files = "task files"

    def __init__(
        self, space: str, bundle: Bundle, index: ProjectIndex, budget: Budget, out: JobsRead
    ) -> None:
        super().__init__(space, bundle, budget, out.hashes)
        self.index = index
        config = bundle.config
        assert config is not None
        self.jobs = config.get("resources", "jobs")
        self.pipelines = config.get("resources", "pipelines")
        self.git = False  # whether the job being read has a Git source
        self.here: _Here | None = None  # and whether that is the bundle's repository
        self._checkout: Checkout | None = None
        self._looked = False  # for the bundle's repository
        self.searched: dict[str, bool] = {}  # whether each file searched names dbt
        self.parameters: dict[str, Widget] = {}  # the job's, which its notebooks have as widgets
        self.filling = Work()
        # The Python files and notebooks read, and what each says with the widgets it was given:
        # many tasks may run one
        self.code: dict[str, str] = {}
        self.python: dict[tuple[Any, ...], _PythonRead] = {}

    def job(self, key: str, job: Value) -> dict[str, Any]:
        bundle = self.bundle
        record: dict[str, Any] = {
            "bundle": bundle.id_name,
            "folder": bundle.folder,
            "key": key,
            "name": self._literal(job.get("name")),
            "file": job.file,
            "line": job.line,
            "target": bundle.target,
            "no_target": bundle.no_target,
            "named_by_folder": bundle.named_by_folder,
            "tasks": [],
            "unknowns": [],
            **_schedule(job, self._literal),
        }
        git = job.get("git_source")
        self.git = git is not None and isinstance(git.value, dict)
        self.here = self._here(git) if git is not None and self.git else None
        self.parameters = self._widgets(job.get("parameters"), "name", "default")
        tasks, unknowns = _merged_tasks(job.get("tasks"))
        record["unknowns"] += unknowns
        for task in tasks:
            record["tasks"].append(self.task(task))
        return record

    # Tasks

    def task(self, task: Value) -> dict[str, Any]:
        key = task.get("task_key")
        record: dict[str, Any] = {
            "key": key.value if key is not None and isinstance(key.value, str) else "",
            "type": None,
            "file": task.file,
            "line": task.line,
            "depends_on": _depends_on(task),
            "dbt": False,
            "runs": [],
            "code": None,  # the SQL file or notebook it runs, when that is a path in the bundle
            "sql": None,
            "job": None,
            "pipeline": None,
            "python": None,  # the tables its Python reads and writes, when it was read
            "opaque": False,
            "unknowns": [],
            "notes": [],
        }
        types = [k for k in task.mapping if k.endswith("_task")]
        known = [k for k in types if k in TASK_TYPES]
        if not known:
            if types:
                self._unknown(
                    record,
                    UnknownCategory.FORMAT_VERSION,
                    f"{types[0]} is not a task type the Databricks CLI 1.28.0 knows",
                    task.mapping[types[0]],
                )
            else:
                self._unknown(record, UnknownCategory.NOT_LITERAL, "it names no task type", task)
            return record
        kind = record["type"] = known[0]
        spec = task.mapping[kind]
        record["dbt"] = kind in DBT_TASKS
        if kind == "dbt_task":
            self._dbt_task(record, spec)
        elif kind == "sql_task":
            self._sql_task(record, spec)
        elif kind == "notebook_task":
            self._notebook_task(record, spec)
        elif kind in ("pipeline_task", "run_job_task"):
            self._runs(record, kind, spec)
        elif kind == "for_each_task":
            self._for_each(record, spec)
        elif kind in ("dbt_cloud_task", "dbt_platform_task"):
            job_id = self._literal(spec.get("dbt_cloud_job_id") or spec.get("dbt_platform_job_id"))
            self._unknown(
                record,
                UnknownCategory.SERVICE_OBJECT,
                f"it runs the dbt job {job_id or '(not named)'} in dbt's own service",
                spec,
            )
        elif kind not in _NO_CODE:
            record["opaque"] = True
            if kind == "spark_python_task":
                self._python_task(record, spec)
        read = record["python"] is not None
        if not record["dbt"] and (record["opaque"] or record["unknowns"] or read):
            self._names_dbt(record, spec)
        return record

    # A for_each_task

    def _for_each(self, record: dict[str, Any], spec: Value) -> None:
        """The task a ``for_each_task`` runs, read once for each of its inputs when they are a
        literal list, as Databricks runs it, with ``{{input}}`` filled in each time (LP-1r8j):
        what each run reads, writes and runs is the for_each_task's. Inputs that a task value or
        a job parameter gives are known only when the job runs, an unknown."""
        body = spec.get("task")
        inner = [k for k in body.mapping if k in TASK_TYPES] if body is not None else []
        what = inner[0] if inner else "task"
        record["dbt"] = what in DBT_TASKS
        inputs = self._inputs(spec.get("inputs"))
        if body is None or not inner or what == "for_each_task" or inputs is None:
            why = f"it runs its {what} once for each of its inputs, known only when the job runs"
            self._unknown(record, UnknownCategory.LOOP_OR_FACTORY, why, spec)
            return
        if len(inputs) > MAX_FOR_EACH_INPUTS:
            why = (
                f"it runs its {what} once for each of its {len(inputs)} inputs, more than the "
                f"{MAX_FOR_EACH_INPUTS} the reader reads"
            )
            self._unknown(record, UnknownCategory.LIMIT, why, spec.mapping["inputs"])
            return
        runs = [self.task(_with_input(body, item)) for item in inputs]
        for run in runs:
            _add_run(record, run)
        record["opaque"] = bool(runs) and all(run["opaque"] for run in runs)
        count = f"{len(inputs)} input{'s' if len(inputs) != 1 else ''}"
        record["notes"].append(f"its {what} is read once for each of its {count}")

    def _inputs(self, value: Value | None) -> list[Any] | None:
        """A for_each_task's inputs, when they are known: a JSON list, as Databricks takes them,
        written out or given by a variable of the bundle. None when the job gives them."""
        if value is None:
            return None
        filled = self.references.fill(value.value)
        if filled.unfilled:
            return None
        found = filled.value
        try:
            if isinstance(found, str):
                if "{{" in found:
                    return None
                found = json.loads(found)
            # A list written in YAML holds the bundle's values: each is filled in as JSON (12.3)
            found = _data(found)
        except (ValueError, RecursionError):  # nested too deeply to decode (12.3)
            return None
        return found if isinstance(found, list) else None

    # What a task that was not read says of dbt

    def _names_dbt(self, record: dict[str, Any], spec: Value) -> None:
        """Whether a task that was not read, or not whole, names dbt. It may then run dbt, so its
        job is in the graph, and a task that nothing is yet said of is an unknown."""
        named = self._named(record, spec)
        if named is None:
            return
        record["dbt"] = True
        read = record["python"] is not None
        # A cell that was not read, such as ``%sh dbt build``, says so already
        unread = UnknownCategory.SHELL_SCRIPT.value in {u["category"] for u in record["unknowns"]}
        if not (record["opaque"] or read) or (read and unread):
            return
        record["opaque"] = False
        python = record["type"] in _PYTHON or read
        how = (
            "how its Python runs dbt is not read"
            if read
            else f"the code a {record['type']} runs is not analysed"
        )
        self._unknown(
            record,
            UnknownCategory.PYTHON_DBT if python else UnknownCategory.OTHER_OPERATOR,
            f"{named[0]} names dbt, and {how}",
            named[1],
        )

    def _named(self, record: dict[str, Any], spec: Value) -> tuple[str, Value] | None:
        """What of a task names dbt, and where: its key, what it is given, or the file it runs."""
        body = spec.get("task")
        if record["type"] == "for_each_task" and body is not None:
            spec = next((v for k, v in body.mapping.items() if k in TASK_TYPES), spec)
        if DBT_NAME.search(record["key"]):
            return f"the task {record['key']}", spec
        given = [(at.line, at, text) for at, text in _texts(spec) if DBT_NAME.search(text)]
        if given:
            _, at, text = min(given, key=lambda found: found[0])
            return f"what it is given ({text[:120]})", at
        file = spec.get("python_file") or spec.get("notebook_path")
        code = record["code"]
        checked_out = False
        if code is None:
            code, checked_out = self._code_file(spec)
        if code is not None and self._file_names_dbt(code):
            if checked_out and self.here is not None:
                record["notes"].append(self.here.note)
            return f"the file {code}", file or spec
        return None

    def _code_file(self, spec: Value) -> tuple[str | None, bool]:
        """The file here that a task's ``python_file`` or ``notebook_path`` names, relative to the
        workspace, and whether it is read from the job's Git checkout; None when it is not here."""
        file = spec.get("python_file") or spec.get("notebook_path")
        if file is None:
            return None, False
        if not self._from_git(spec):
            path = self._own_file(file, "notebook_path" in spec.mapping) or self._literal(file)
            return (self._relative(path, file) if path and not is_remote(path) else None), False
        if self.here is None:
            return None, False
        text = self._literal(file)
        code = _inside(self.here.root, text) if text else None
        if code is not None and "notebook_path" in spec.mapping:
            code = self._notebook_file(code)
        return code, True

    def _file_names_dbt(self, relative: str) -> bool:
        """Whether a file's code names dbt. The file is searched for the word and not analysed,
        once, however many tasks run it, and nothing is said of one that cannot be read."""
        if relative not in self.searched:
            # A SQL file was read before, unless it could not be
            unreadable = relative.lower().endswith(".sql") and relative not in self.hashes
            at = Value(None, relative, 1)
            text = self.code.get(relative)
            if text is None and not unreadable:
                text = self._read({"unknowns": []}, relative, at)
            code = _code_of(text) if text else ""
            self.searched[relative] = bool(DBT_NAME.search(_COMMENT.sub("", code)))
        return self.searched[relative]

    def _dbt_task(self, record: dict[str, Any], spec: Value) -> None:
        git = self._from_git(spec)
        if git and self.here is None:
            self._unknown(
                record,
                UnknownCategory.REMOTE_MANIFEST,
                "the dbt project is checked out from the job's Git source when the job runs",
                spec.get("source") or spec,
            )
            return
        if git:
            folder = self._in_checkout(record, spec.get("project_directory"), "project_directory")
            known, cwd = folder is not None, self._on_disk(folder) if folder else None
        else:
            known, cwd = self._directory(record, spec.get("project_directory"))
        if not known:
            return
        commands = spec.get("commands")
        items = commands.items if commands is not None else []
        if not items:
            self._unknown(record, UnknownCategory.NOT_LITERAL, "it has no dbt commands", spec)
        elsewhere = 0
        ran: set[str] = set()
        for command in items:
            for link in self._command(record, command, cwd, ran):
                if link.get("other_project"):
                    elsewhere += 1
                else:
                    if git:  # what runs is checked out when the job runs
                        link["confidence"] = weakest(link["confidence"], "inferred")
                    record["runs"].append(link)
        if elsewhere and not record["runs"] and not record["unknowns"]:
            record["dbt"] = False  # it runs another dbt project, which its own server reads
            record["other_project"] = elsewhere
        profile = self._profile(spec)
        if profile is not None:
            for link in record["runs"]:
                self._builds(link, *profile)

    def _profile(self, spec: Value) -> tuple[str, str] | None:
        """The catalog and schema of the profile Databricks makes for a ``dbt_task`` with a
        ``warehouse_id``, when both are written and known (LP-uf2r). Without one, the workspace's
        default is used, which the bundle does not say."""
        if spec.get("warehouse_id") is None:
            return None
        found = []
        for key in ("catalog", "schema"):
            value = spec.get(key)
            filled = self.references.fill(value.value) if value is not None else None
            if filled is None or filled.unfilled or not isinstance(filled.value, str):
                return None
            if not filled.value.strip():
                return None
            found.append(filled.value.strip())
        return found[0], found[1]

    def _builds(self, link: dict[str, Any], catalog: str, schema: str) -> None:
        """The table each model, seed and snapshot a command runs builds in the task's catalog
        and schema, as dbt's own macros name it: its custom database, or the catalog; the schema,
        or ``<schema>_<custom schema>``; and its alias. The linker says when the project names its
        own (LP-uf2r)."""
        path = link.get("project_path")
        if link.get("status") != "resolved" or not isinstance(path, str):
            return
        project = os.path.normpath(os.path.join(self.index.workspace, path))
        manifest = self.index.manifest_for(project).manifest
        if manifest is None:
            return
        builds = []
        for uid in link.get("resolved_nodes") or []:
            node = manifest.nodes.get(uid)
            if node is None or node.resource_type not in _BUILT:
                continue
            if node.config.get("materialized") == "ephemeral":
                continue
            database, custom = node.config.get("database"), node.config.get("schema")
            database = database if isinstance(database, str) and database.strip() else catalog
            custom = custom.strip() if isinstance(custom, str) else ""
            table = [database, f"{schema}_{custom}" if custom else schema, node.alias or node.name]
            builds.append({"node": uid, "table": table})
        if builds:
            link["builds"] = builds
            link["profile"] = {"catalog": catalog, "schema": schema}

    def _command(
        self, record: dict[str, Any], command: Value, cwd: str | None, ran: set[str]
    ) -> list[dict]:
        """The links of one dbt command, each a record as ``dbt_commands`` writes one. ``ran`` is
        what the task's commands have run so far (``command_link``)."""
        filled = self.references.fill(command.value)
        text = self._filled(record, command, "the command", filled)
        if text is None:
            return []
        found, error = find_dbt_in_shell(text, cwd, TEMPLATES)
        if error or not found:
            reason = error or f"the command does not run dbt: {text[:120]}"
            self._unknown(record, UnknownCategory.NOT_LITERAL, reason, command)
            return []
        unfilled = {left.reference: left for left in filled.unfilled}
        links = []
        for invocation in found:
            self._folders(invocation, unfilled)
            aside = invocation.set_aside("the job runs")
            link = command_link(
                invocation,
                self.index,
                file=command.file,
                line=command.line,
                text=text,
                label="project_directory",
                ran=ran,
            )
            if aside:
                link["confidence"] = weakest(link["confidence"], "heuristic")
            links.append(link)
        return links

    def _folders(self, invocation: DbtInvocation, unfilled: dict[str, Unfilled]) -> None:
        """The folders a dbt command's flags name where the bundle's own files are copied to, as
        paths on this machine (LP-ve9j), or why one is not known. ``unfilled`` are the references
        left in the command."""
        for key, flag in FOLDER_FLAGS.items():
            written = invocation.templated.get(key)
            if written is None:
                continue
            rest = CLI_REFERENCE.sub("", written)
            if SHELL_VARIABLE.search(rest) or DYNAMIC_VALUE.search(rest):
                continue  # part of it is known only when the job runs
            left = [unfilled[r.text] for r in find_references(written) if r.text in unfilled]
            found = self.deployed.find(Filled(written, left))
            if found is None:
                continue
            if found.path is not None:
                invocation.known(key, to_posix(found.path))
            else:
                category, reason = self._not_found(found)
                invocation.unknown(key, category, f"{flag} {written[:120]}: {reason}")

    def _directory(self, record: dict[str, Any], value: Value | None) -> tuple[bool, str | None]:
        """Where a ``dbt_task``'s commands start: its ``project_directory``, as a path on this
        machine for one in the bundle, or as written for one in the Databricks workspace; None
        when it is not given. False first, with an unknown, when it cannot be known."""
        if value is None or value.value in (None, ""):
            return True, None
        text = self._path(record, value, "project_directory")
        if text is None:
            return False, None
        return True, self._local(text, value)

    def _local(self, text: str, value: Value) -> str:
        """A path written in ``value``'s file, as the CLI reads it: relative to the file's folder,
        made a path on this machine; or a path in the Databricks workspace, as written."""
        if is_remote(text):
            return text
        return to_posix(os.path.join(self.space, *self._relative(text, value).split("/")))

    def _on_disk(self, relative: str) -> str:
        """A path relative to the workspace, as a path on this machine."""
        return to_posix(os.path.join(self.space, *([] if relative == "." else relative.split("/"))))

    # SQL

    def _sql_task(self, record: dict[str, Any], spec: Value) -> None:
        file = spec.get("file")
        if file is not None:
            path = file.get("path")
            if self._from_git(file) and self.here is not None:
                relative = self._in_checkout(record, path, "the SQL file's path") if path else None
                if relative is not None and path is not None:
                    record["code"] = relative
                    sql = self._read(record, relative, path)
                    if sql is not None:
                        self._tables(record, [sql], relative, path)
                return
            if self._from_git(file):
                self._unknown(
                    record,
                    UnknownCategory.REMOTE_MANIFEST,
                    "the SQL file is checked out from the job's Git source when the job runs",
                    file.get("source") or file,
                )
                return
            text = self._path(record, path, "the SQL file's path") if path is not None else None
            if text is not None and path is not None:
                self._sql_file(record, text, path)
            return
        for key, field_name, what in (
            ("query", "query_id", "the query"),
            ("dashboard", "dashboard_id", "the dashboard"),
            ("alert", "alert_id", "the alert"),
        ):
            saved = spec.get(key)
            if saved is not None:
                name = self._literal(saved.get(field_name)) or "(not named)"
                self._unknown(
                    record,
                    UnknownCategory.SERVICE_OBJECT,
                    f"it runs {what} {name}, saved in the Databricks workspace",
                    saved,
                )
                return
        self._unknown(record, UnknownCategory.NOT_LITERAL, "it names no SQL to run", spec)

    def _sql_file(self, record: dict[str, Any], text: str, path: Value) -> None:
        if is_remote(text):
            self._unknown(
                record,
                UnknownCategory.SERVICE_OBJECT,
                f"the SQL file {text} is in the Databricks workspace, not in the bundle's files",
                path,
            )
            return
        relative = record["code"] = self._relative(text, path)
        sql = self._read(record, relative, path)
        if sql is not None:
            self._tables(record, [sql], relative, path)

    def _notebook_task(self, record: dict[str, Any], spec: Value) -> None:
        git = self._from_git(spec)
        if git and self.here is None:
            self._unknown(
                record,
                UnknownCategory.REMOTE_MANIFEST,
                "the notebook is checked out from the job's Git source when the job runs",
                spec.get("source") or spec,
            )
            return
        path = spec.get("notebook_path")
        if git:
            if path is None:
                self._unknown(record, UnknownCategory.NOT_LITERAL, "it names no notebook", spec)
                return
            relative = self._in_checkout(record, path, "notebook_path")
            found = self._notebook_file(relative) if relative is not None else None
            if found is not None:
                self._notebook(record, found, path, spec)
            elif relative is not None:
                reason = f"the notebook {relative} is not in the workspace"
                self._unknown(record, UnknownCategory.NOT_LITERAL, reason, path)
            return
        text = self._path(record, path, "notebook_path", True) if path is not None else None
        if text is None or path is None:
            if path is None:
                self._unknown(record, UnknownCategory.NOT_LITERAL, "it names no notebook", spec)
            return
        if is_remote(text):
            self._unknown(
                record,
                UnknownCategory.SERVICE_OBJECT,
                f"the notebook {text} is in the Databricks workspace, not in the bundle's files",
                path,
            )
            return
        self._notebook(record, self._relative(text, path), path, spec)

    def _notebook(
        self, record: dict[str, Any], relative: str, path: Value, spec: Value | None = None
    ) -> None:
        """A notebook in the bundle, relative to the workspace: its tables, in SQL or Python."""
        record["code"] = relative
        lower = relative.lower()
        if lower.endswith(".py"):
            self._python_notebook(record, relative, path, spec)
            return
        if not lower.endswith(".sql"):
            on_disk = self._on_disk(relative)
            here = resolve_inside(on_disk, self.space) is not None and is_regular_file(on_disk)
            if here and lower.endswith(".ipynb"):
                self._jupyter_notebook(record, relative, path, spec)
                return
            if not here:
                why = "is not in the workspace"
            else:
                why = "is not in SQL or Python, and only those are read"
            category = UnknownCategory.SHELL_SCRIPT if here else UnknownCategory.NOT_LITERAL
            self._unknown(record, category, f"the notebook {relative} {why}", path)
            return
        sql = self._read(record, relative, path)
        if sql is None:
            return
        cells = notebook_cells(sql)
        other = other_languages(cells)
        if other:
            magics = ", ".join(f"%{m}" for m in other)
            self._unknown(
                record,
                UnknownCategory.SHELL_SCRIPT,
                f"the notebook {relative} has cells in another language ({magics}), not read",
                path,
            )
        texts, lines = [text for text, _ in cells], [line for _, line in cells]
        self._tables(record, texts, relative, path, lines)

    def _python_notebook(
        self, record: dict[str, Any], relative: str, path: Value, spec: Value | None
    ) -> None:
        """A Python notebook, in Databricks' source format, or a Jupyter one in Python."""
        text = self._code_text(record, relative, path)
        if text is None:
            return
        given = spec.get("base_parameters") if spec is not None else None
        widgets = {**self._widgets(given), **self.parameters}
        self._python(record, relative, text, path, widgets)

    def _jupyter_notebook(
        self, record: dict[str, Any], relative: str, path: Value, spec: Value | None
    ) -> None:
        """A Jupyter notebook (LP-ux23), as its language says: one in Python as a Python
        notebook, its SQL cells at their lines; one in SQL cell by cell, as a SQL notebook."""
        text = self._code_text(record, relative, path)
        if text is None:
            return
        try:
            notebook = read_notebook(text)
        except NotNotebook as error:
            why = f"the notebook {relative} {error.reason}"
            self._unknown(record, UnknownCategory.SYNTAX_ERROR, why, path)
            return
        if notebook.language == "python":
            self._python_notebook(record, relative, path, spec)
            return
        if notebook.language != "sql":
            why = (
                f"the notebook {relative} is in {notebook.language[:40]}, and only SQL and Python "
                "are read"
            )
            self._unknown(record, UnknownCategory.SHELL_SCRIPT, why, path)
            return
        other = notebook.other()
        if other:
            magics = ", ".join(f"%{m}" for m, _ in other)
            why = f"the notebook {relative} has cells in another language ({magics}), not read"
            at = Value(None, relative, min(line for _, line in other))
            self._unknown(record, UnknownCategory.SHELL_SCRIPT, why, at)
        code = notebook.code()
        lines = [cell.line for cell in code]
        self._tables(record, [sql_text(cell) for cell in code], relative, path, lines)

    # Python

    def _python_task(self, record: dict[str, Any], spec: Value) -> None:
        """A ``spark_python_task``'s file, when it is in the bundle: the tables it reads and
        writes. One that is not, or cannot be read, is counted as before."""
        code, checked_out = self._code_file(spec)
        file = spec.get("python_file")
        if code is None or file is None or not code.lower().endswith(".py"):
            return
        on_disk = resolve_inside(self._on_disk(code), self.space)  # never through a link out
        if on_disk is None or not is_regular_file(on_disk):
            return
        text = self._code_text({"unknowns": []}, code, file)
        if text is None:
            return
        record["code"] = code
        if checked_out and self.here is not None:
            record["notes"].append(self.here.note)
        self._python(record, code, text, file, {})

    def _python(
        self,
        record: dict[str, Any],
        relative: str,
        text: str,
        at: Value,
        widgets: Mapping[str, Widget],
    ) -> None:
        """The tables some Python reads and writes, into the record, with what is not known."""
        key = (relative, *sorted((k, w.value, w.why) for k, w in widgets.items()))
        found = self.python.get(key)
        if found is None:
            found = self.python[key] = self._read_python(relative, text, widgets)
        for category, reason, line, file in found.unknowns:
            where = at if line is None else Value(None, file or relative, line)
            self._unknown(record, category, reason, where)
        record["notes"] += [n for n in found.notes if n not in record["notes"]]
        if found.files:
            record["files"] = list(found.files)
        # Code that names no table, and in which nothing is unknown, may still reach one in a way
        # the reader does not follow, such as a library's SQL: it is counted, as unread code is
        record["opaque"] = not (found.reads or found.writes or record["unknowns"])
        record["python"] = {
            "file": relative,
            "reads": [dict(r) for r in found.reads],
            "writes": [dict(w) for w in found.writes],
        }

    def _code_text(self, record: dict[str, Any], relative: str, at: Value) -> str | None:
        """A Python file or notebook, read once however many tasks run it."""
        if relative not in self.code:
            text = self._read(record, relative, at)
            if text is None:
                return None
            self.code[relative] = text
        return self.code[relative]

    def _read_python(self, relative: str, text: str, widgets: Mapping[str, Widget]) -> _PythonRead:
        """What some Python reads and writes. A notebook is read with what its %runs run in their
        place, and its %sql cells' tables too (LP-e9bc)."""
        if relative.lower().endswith(".ipynb"):
            inlined = self._jupyter(relative, text, (relative,))
        elif text.startswith(PYTHON_NOTEBOOK_HEADER):
            inlined = self._inline(relative, text, (relative,))
        else:
            inlined = _Inlined(text, [(relative, n) for n in range(1, text.count("\n") + 2)])
        widgets = {**widgets, **inlined.widgets}

        def placed(line: int | None) -> tuple[int | None, str | None]:
            if line is None or not 1 <= line <= len(inlined.lines):
                return line, None
            file, at = inlined.lines[line - 1]
            return at, file

        def settings() -> SqlSource:
            return SqlSource(None, None, False, {}, {}, self.filling.spend)

        loader = TaskLoader(self.space, self.index, settings, self.budget, widgets)
        source = TaskSource(os.path.join(self.space, *relative.split("/")), self.index, loader)
        found = _PythonRead()
        try:
            source.evaluate(inlined.text.encode("utf-8"))
        except TooMuchWork:
            why = f"{relative}: reading it would take more than the reader's limit"
            found.unknowns.append((UnknownCategory.LIMIT, why, None, None))
        except Exception as error:  # a bug here must cost one file, and say so
            why = f"{relative}: the reader failed on this file: {type(error).__name__}"
            found.unknowns.append((UnknownCategory.LIMIT, why, None, None))
        modules = [module.rel for module in loader.modules() if module.sha256]
        for module in loader.modules():
            if module.sha256:
                self.hashes[module.rel] = module.sha256
        ran = [file for file, _ in inlined.lines] + [file for file, _ in inlined.sql]
        found.files = [f for f in dict.fromkeys([*ran, *modules]) if f != relative]

        def where(found: re.Match[str], own: str | None) -> str:
            at, file = placed(int(found[2]))
            if at is None or file is None:
                return found[0]
            return f"{found[1]}{at}" if file == (own or relative) else f"{found[1]}{at} of {file}"

        for unread in source.unknowns:
            category = unread[2] if len(unread) > 2 else UnknownCategory.NOT_LITERAL  # type: ignore[misc]
            line, file = placed(unread[1])
            # A line it names is the inlined text's: it is said as the file's
            reason = LINE_IN_REASON.sub(lambda m, own=file: where(m, own), unread[0])
            found.unknowns.append((category, reason, line, file))
        found.unknowns[:0] = inlined.unknowns  # the notebook's own first, as before
        found.notes = list(source.notes)
        for mine, theirs in ((found.reads, source.reads), (found.writes, source.writes)):
            for entry in _python_tables(theirs):
                line, file = placed(entry["line"])
                entry["line"] = line
                if file is not None and file != relative:
                    entry["file"] = file
                if entry not in mine:
                    mine.append(entry)
        for magic, code, line in magic_cells(inlined.text):
            if magic == "sql":
                at, file = placed(line)
                here = file if file is not None and file != relative else None
                self._sql_cell(found, code, file or relative, at or line, here, widgets)
        for file, sql in inlined.sql:
            for cell, at in notebook_cells(sql):
                if not _SQL_MAGIC.search(cell):
                    self._sql_cell(found, cell, file, at, file)
        for file, code, at in inlined.cells:
            here = file if file != relative else None
            self._sql_cell(found, code, file, at, here, widgets)
        return found

    def _jupyter(self, relative: str, text: str, chain: tuple[str, ...]) -> _Inlined:
        """A Jupyter notebook: its Python, as one module, each line mapped to its line in the
        file, with what a ``%run`` cell runs in its place, as in a notebook in Databricks' source
        format; and its SQL cells. One in SQL is its SQL cells. Any other cell, a line magic or a
        shell command included, is one unknown at the first of them."""
        try:
            notebook = read_notebook(text)
        except NotNotebook as error:
            why = f"the notebook {relative} {error.reason}"
            return _Inlined("", [], [(UnknownCategory.SYNTAX_ERROR, why, None, None)])
        out = _Inlined("", [], size=len(text))
        if notebook.language not in ("python", "sql"):
            why = (
                f"the notebook {relative} is in {notebook.language[:40]}, and only SQL and Python "
                "are read"
            )
            out.unknowns.append((UnknownCategory.SHELL_SCRIPT, why, None, None))
            return out
        texts: list[str] = []
        other: dict[str, int] = {}
        for cell in notebook.cells:
            for magic in cell.magics:
                if magic not in _NO_CODE_MAGICS:
                    other.setdefault(magic, cell.line)
            if cell.language == "sql":
                code = "\n".join([cell.first, *(line for line, _ in cell.lines)])
                out.cells.append((relative, code, cell.line))
                continue
            if cell.language == "run" and notebook.language == "python":
                ran = self._run(out, cell.first, relative, cell.line, chain)
                if ran is not None:
                    out.add(ran, relative, cell.line)
                    texts.append(ran.text)
                continue
            if cell.language != notebook.language:
                if cell.language not in _NO_CODE_MAGICS:
                    other.setdefault(cell.language, cell.line)
                continue
            for line, at in cell.lines:
                texts.append(line)
                out.lines.append((relative, at))
        out.text = "\n".join(texts)
        if other:
            shown = ", ".join(f"%{m}" for m in sorted(other))
            why = f"the notebook {relative} has cells in another language ({shown}), not read"
            out.unknowns.append((UnknownCategory.SHELL_SCRIPT, why, min(other.values()), None))
        return out

    def _inline(self, relative: str, text: str, chain: tuple[str, ...]) -> _Inlined:
        """A Python notebook with what each of its %runs runs in its place: a Python notebook of
        the bundle, which may name its own; or a SQL one, whose tables are read on their own.
        One that cannot be followed is an unknown at the %run's line. ``chain`` is the notebooks
        that ran this one, itself the last."""
        out = _Inlined("", [], size=len(text))
        cells = magic_cells(text)
        runs = {line: code for magic, code, line in cells if magic == "run"}
        other = {m for m, _, _ in cells if m not in _READ_MAGICS | _NO_CODE_MAGICS}
        # A magic that is not a cell's first line, such as a second one in a cell, is not read
        other |= set(not_python(text)) - {m for m, _, _ in cells}
        if other:
            shown = ", ".join(f"%{m}" for m in sorted(other))
            why = f"the notebook {relative} has cells in another language ({shown}), not read"
            out.unknowns.append((UnknownCategory.SHELL_SCRIPT, why, None, None))
        texts: list[str] = []
        for n, written in enumerate(text.split("\n"), 1):
            if n == 1 and written.startswith(PYTHON_NOTEBOOK_HEADER.strip()) and len(chain) > 1:
                written = ""  # a notebook run in another is no notebook of its own there
            run = runs.get(n)
            ran = self._run(out, run, relative, n, chain) if run is not None else None
            if ran is None:
                texts.append(written)
                out.lines.append((relative, n))
                continue
            out.add(ran, relative, n)
            texts.append(ran.text)
        out.text = "\n".join(texts)
        return out

    def _run(
        self, out: _Inlined, code: str, relative: str, line: int, chain: tuple[str, ...]
    ) -> _Inlined | None:
        """What a %run at ``line`` of ``relative`` runs, read; None, with an unknown in ``out``,
        when it is not followed. A SQL notebook's tables are read on their own."""

        def unknown(category: UnknownCategory, why: str) -> None:
            out.unknowns.append((category, why, line, relative))

        try:
            words = shlex.split(code.split("\n", 1)[0])
        except ValueError:
            words = []
        if not words:
            unknown(UnknownCategory.NOT_LITERAL, f"a %run in {relative} names no notebook it runs")
            return None
        target, given = words[0], words[1:]
        if "$" in target or "{{" in target:
            why = f"the notebook a %run in {relative} runs, {target[:120]}, is known when it runs"
            unknown(UnknownCategory.NOT_LITERAL, why)
            return None
        if is_remote(target):
            why = (
                f"a %run in {relative} runs {target[:120]}, a notebook in the Databricks "
                "workspace, not in the bundle's files"
            )
            unknown(UnknownCategory.SERVICE_OBJECT, why)
            return None
        written = posixpath.normpath(posixpath.join(posixpath.dirname(relative), target))
        file = self._run_file(written)
        if file is None:
            why = f"a %run in {relative} runs {written}, which is not in the workspace"
            unknown(UnknownCategory.NOT_LITERAL, why)
            return None
        if file in chain:
            why = f"a %run in {relative} runs {file}, which ran it: not followed again"
            unknown(UnknownCategory.NOT_FOLLOWED, why)
            return None
        if len(chain) > MAX_RUN_DEPTH:
            why = (
                f"a %run in {relative} runs {file}, more than {MAX_RUN_DEPTH} notebooks deep: "
                "not followed"
            )
            unknown(UnknownCategory.LIMIT, why)
            return None
        lower = file.lower()
        if not lower.endswith((".py", ".sql", ".ipynb")):
            what = "not in SQL or Python, and only those are read"
            unknown(UnknownCategory.SHELL_SCRIPT, f"a %run in {relative} runs {file}, {what}")
            return None
        held: dict[str, Any] = {"unknowns": []}
        text = self._read(held, file, Value(None, relative, line))
        for entry in held["unknowns"]:
            unknown(UnknownCategory(entry["category"]), entry["reason"])
        if text is None:
            return None
        if out.size + len(text) > MAX_RUN_TEXT:
            why = (
                f"a %run in {relative} runs {file}, past {MAX_RUN_TEXT // 2**20} MB of notebooks "
                "that its task runs: not followed"
            )
            unknown(UnknownCategory.LIMIT, why)
            return None
        widgets: dict[str, Widget] = {}
        for word in given:
            pair = _RUN_WIDGET.match(word)
            if pair is None:
                why = f"a %run in {relative} gives {word[:80]}, which is not $name=value"
                unknown(UnknownCategory.NOT_LITERAL, why)
                continue
            value = pair[2]
            widgets[pair[1]] = (
                Widget(None, f"is given {value[:80]}, filled in when the job runs")
                if "{{" in value or "$" in value
                else Widget(value)
            )
        if lower.endswith(".sql"):
            other = other_languages(notebook_cells(text))
            if other:
                shown = ", ".join(f"%{m}" for m in other)
                why = f"the notebook {file} has cells in another language ({shown}), not read"
                unknown(UnknownCategory.SHELL_SCRIPT, why)
            # In its place, a line that does nothing, as SQL runs nothing in Python's context
            return _Inlined("", [(relative, line)], widgets=widgets, sql=[(file, text)])
        if lower.endswith(".ipynb"):
            ran = self._jupyter(file, text, (*chain, file))
        else:
            ran = self._inline(file, text, (*chain, file))
        ran.widgets = {**ran.widgets, **widgets}
        return ran

    def _sql_cell(
        self,
        found: _PythonRead,
        code: str,
        relative: str,
        line: int,
        file: str | None = None,
        widgets: Mapping[str, Widget] | None = None,
    ) -> None:
        """The tables a cell of SQL reads and writes, at its line. A widget it names as
        ``${name}`` has the value the job gives it; with one that is not known, or a ``$name``,
        what it names is a guess."""
        if not code.strip() or not has_sql(code):
            return

        def filled(found: re.Match[str]) -> str:
            widget = (widgets or {}).get(found[1])
            return widget.value if widget is not None and widget.value is not None else found[0]

        code = _SQL_WIDGET.sub(filled, code)
        guessed = _SQL_VARIABLE.search(code) is not None
        tables = tables_of(code, DIALECT)
        if isinstance(tables, str):
            found.unknowns.append((UnknownCategory.SQL, f"{relative}: {tables}", line, file))
            return
        for mine, theirs in ((found.reads, tables[0]), (found.writes, tables[1])):
            for table in theirs:
                entry: dict[str, Any] = {"table": list(table), "line": line, "guessed": guessed}
                entry["sql"] = True
                if file is not None:
                    entry["file"] = file
                if entry not in mine:
                    mine.append(entry)

    def _run_file(self, written: str) -> str | None:
        """The notebook in the workspace that a %run names, which it names without its
        extension; None when there is none."""
        if written == ".." or written.startswith("../"):
            return None
        for name in (written, *(written + e for e in NOTEBOOK_EXTENSIONS)):
            real = resolve_inside(self._on_disk(name), self.space)
            if real is not None and is_regular_file(real):
                return name
        return None

    def _widgets(
        self, given: Value | None, name: str | None = None, value: str | None = None
    ) -> dict[str, Widget]:
        """The widgets a job's ``parameters``, or a task's ``base_parameters``, give a notebook:
        each value as the bundle fills it in, or why it is known only when the job runs."""
        pairs: list[tuple[Any, Value | None]] = []
        if given is not None and name is None and isinstance(given.value, dict):
            pairs = list(given.mapping.items())
        elif given is not None and name is not None:
            for item in given.items if isinstance(given.value, list) else ():
                key = item.get(name)
                pairs.append((key.value if key is not None else None, item.get(value or "")))
        widgets = {}
        for key, at in pairs:
            if not isinstance(key, str) or at is None:
                continue
            text = self._literal(at)
            if text is None:
                widgets[key] = Widget(None, "is given a value the bundle does not fill in")
            elif "{{" in text:
                widgets[key] = Widget(None, f"is given {text[:80]}, filled in when the job runs")
            else:
                widgets[key] = Widget(text)
        return widgets

    def _tables(
        self,
        record: dict[str, Any],
        texts: list[str],
        relative: str,
        at: Value,
        lines: list[int] | None = None,
    ) -> None:
        """The tables some SQL reads and writes, into the record; or an unknown that says why
        they cannot be known. ``lines`` has the line each text starts on, when it is a cell. What
        an ``EXECUTE IMMEDIATE`` may run is read too (LP-2yac): a table only some of the texts it
        may run name is ``guessed``."""
        reads: list[list[str | None]] = []
        writes: list[list[str | None]] = []
        sure: set[tuple[str | None, ...]] = (
            set()
        )  # what a statement, or every text it may run, names
        maybe: set[tuple[str | None, ...]] = set()  # what some of the texts it may run name
        session = Session(DIALECT)
        for number, text in enumerate(texts):
            if not text.strip() or not has_sql(text):
                continue
            found = tables_of(text, DIALECT)
            if isinstance(found, str):
                self._unknown(record, UnknownCategory.SQL, f"{relative}: {found}", at)
                return
            reads += found[0]
            writes += found[1]
            sure |= {tuple(t) for t in (*found[0], *found[1])}
            first = lines[number] if lines is not None else 1
            for executed in session.read(text, first):
                ran, always = self._executed(record, executed, relative)
                reads += [list(t) for t in ran[0]]
                writes += [list(t) for t in ran[1]]
                sure |= always
                maybe |= ran[0] | ran[1]
        record["sql"] = {
            "file": relative,
            "line": 1,
            "reads": sorted({tuple(r): r for r in reads}.values(), key=str),
            "writes": sorted({tuple(w): w for w in writes}.values(), key=str),
        }
        guessed = maybe - sure
        if guessed:
            record["sql"]["guessed"] = sorted((list(t) for t in guessed), key=str)

    def _executed(
        self, record: dict[str, Any], executed: Executed, relative: str
    ) -> tuple[tuple[set[_Name], set[_Name]], set[_Name]]:
        """The tables an ``EXECUTE IMMEDIATE`` may read and write, and those every text it may
        run names; with unknowns that say what is not read."""
        at = Value(None, relative, executed.line)
        if executed.why is not None:
            parsed = "parsed" not in executed.why
            category = UnknownCategory.NOT_LITERAL if parsed else UnknownCategory.SQL
            self._unknown(record, category, f"EXECUTE IMMEDIATE: {executed.why}", at)
            return (set(), set()), set()
        each: list[tuple[set[_Name], set[_Name]]] = []
        holes = False
        for text in executed.texts:
            found = _restored(placed(text)) or tables_of(placed(text), DIALECT)
            if isinstance(found, str):
                found = tables_of(placed(text, where_a_name_goes=False), DIALECT)
            if isinstance(found, str):
                why = f"EXECUTE IMMEDIATE: one of the texts it may run cannot be read: {found}"
                self._unknown(record, UnknownCategory.SQL, why, at)
                continue
            sides = []
            for tables in found:
                known = {tuple(t) for t in tables if not any(p and HOLE in p for p in t)}
                holes = holes or len(known) < len({tuple(t) for t in tables})
                sides.append(known)
            each.append((sides[0], sides[1]))
        if holes:
            why = "EXECUTE IMMEDIATE: a table the SQL it runs names is known only when the job runs"
            self._unknown(record, UnknownCategory.NOT_LITERAL, why, at)
        if not each:
            return (set(), set()), set()
        reads: set[_Name] = set().union(*(r for r, _ in each))
        writes: set[_Name] = set().union(*(w for _, w in each))
        always = set.intersection(*(r | w for r, w in each))
        return (reads, writes), always

    # What a task runs

    def _runs(self, record: dict[str, Any], kind: str, spec: Value) -> None:
        """The bundle's pipeline or job that a ``pipeline_task`` or ``run_job_task`` runs."""
        what, field_name, resources = (
            ("pipeline", "pipeline_id", self.pipelines)
            if kind == "pipeline_task"
            else ("job", "job_id", self.jobs)
        )
        value = spec.get(field_name)
        if value is None:
            self._unknown(record, UnknownCategory.NOT_LITERAL, f"it names no {what}", spec)
            return
        filled = self.references.fill(value.value)
        text = filled.value if isinstance(filled.value, str) else None
        found = _RESOURCE_ID.match(text) if text is not None else None
        if found is not None and found.group(1) == f"{what}s":
            key = found.group(2)
            if resources is None or key not in resources.mapping:
                self._unknown(
                    record,
                    UnknownCategory.NOT_LITERAL,
                    f"it runs the {what} {key}, which the bundle does not define",
                    value,
                )
            else:
                record[what] = key
                if kind == "run_job_task":
                    self._ran_job(record, spec, resources.mapping[key])
        else:
            shown = text if text is not None else str(filled.value)
            self._unknown(
                record,
                UnknownCategory.SERVICE_OBJECT,
                f"it runs the {what} {shown[:120]}, defined in the Databricks workspace rather "
                "than in the bundle",
                value,
            )
        if kind == "run_job_task" and spec.get("dbt_commands") is not None:
            self._unknown(
                record,
                UnknownCategory.OTHER_OPERATOR,
                "it gives the job it runs dbt commands of its own (dbt_commands), which are not "
                "read",
                spec.mapping["dbt_commands"],
            )

    def _ran_job(self, record: dict[str, Any], spec: Value, job: Value) -> None:
        """A ``run_job_task`` that runs a job of the bundle: the job's file is the file it runs, so
        a change there is a change to it, as a GitHub Actions job's reusable workflow is its own.
        What it gives the job in place of the job's parameters is named, and not read: the
        linker gives it what the job's tasks do with their own (LP-yn14)."""
        record["code"] = job.file
        given = [name for name in _GIVEN if (value := spec.get(name)) is not None and value.value]
        if given:
            record["parameters"] = given
            record["notes"].append(
                f"it gives the job it runs parameters of its own ({', '.join(given)}), and what "
                "the job does is read with the job's own"
            )

    # The job's Git source

    def _here(self, git: Value) -> _Here | None:
        """The job's Git source, when it is the repository the bundle is in (LP-oous)."""
        url = self._literal(git.get("git_url"))
        if url is None:
            return None
        if not self._looked:
            self._looked = True
            self._checkout = find_checkout(self.space, self.bundle.folder)
        if self._checkout is None or not self._checkout.has(url):
            return None
        ref = "a branch, tag or commit not known here"
        for key, what in _GIT_REFS:
            value = git.get(key)
            if value is not None:
                name = self._literal(value)
                ref = f"the {what} {name}" if name else f"a {what} not known here"
                break
        note = (
            f"read from this workspace, a checkout of {shown(url)}: the job checks out {ref} "
            "when it runs, which may not be what is checked out here"
        )
        return _Here(self._checkout.root, note)

    def _in_checkout(self, record: dict[str, Any], value: Value | None, what: str) -> str | None:
        """A path in the job's Git repository, the bundle's own, relative to the workspace; the
        repository's root when it is not given. None, with an unknown, when it cannot be read."""
        assert self.here is not None
        record["notes"].append(self.here.note)
        if value is None or value.value in (None, ""):
            return self.here.root
        text = self._filled(record, value, what)
        if text is None:
            return None
        relative = _inside(self.here.root, text)
        if relative is None:
            reason = (
                "a path in a job's Git source is relative to the repository's root"
                if is_remote(text)
                else "it is outside the workspace, and is not read"
            )
            reason = f"{what} {text[:120]}: {reason}"
            self._unknown(record, UnknownCategory.NOT_LITERAL, reason, value)
        return relative

    def _notebook_file(self, relative: str) -> str | None:
        """A notebook in the job's Git repository, which may be named without its extension; None
        when it has none and no notebook here has that name."""
        if relative.lower().endswith(NOTEBOOK_EXTENSIONS):
            return relative
        for extension in NOTEBOOK_EXTENSIONS:
            real = resolve_inside(self._on_disk(relative) + extension, self.space)
            if real is not None and is_regular_file(real):
                return relative + extension
        return None

    # Values

    def _from_git(self, spec: Value) -> bool:
        """Whether a task's file comes from Git: its ``source`` says so, or the job has a Git
        source and the task does not say ``WORKSPACE``."""
        source = self._literal(spec.get("source"))
        if source is not None:
            return source.upper() == "GIT"
        return self.git


def _code_of(text: str) -> str:
    """A file's text, without a notebook's header and its Markdown cells."""
    cells = _CELL_MARK.split(_HEADER.sub("", text, count=1))
    return "".join(cell for cell in cells if not _MARKDOWN.match(cell))


def _python_tables(found: list[TableRead]) -> list[dict[str, Any]]:
    """Tables Python reads or writes, each once at each line, in the order they are met."""
    out: dict[tuple[Any, ...], dict[str, Any]] = {}
    for table in found:
        key = (*table.table, table.line)
        if key not in out:
            out[key] = {"table": list(table.table), "line": table.line, "guessed": table.guessed}
    return list(out.values())


def _inside(root: str, text: str) -> str | None:
    """A path relative to a repository's root, ``root``, made relative to the workspace; None
    for one in the Databricks workspace, or outside this one."""
    if is_remote(text):
        return None
    relative = posixpath.normpath(posixpath.join(root, text))
    return None if relative == ".." or relative.startswith("../") else relative


def _texts(spec: Value) -> list[tuple[Value, str]]:
    """Every text a task is given, with the names it is given them by, each with where it is. Of a
    file's path only its name: its folders may be the dbt project's, whatever the file does."""
    paths = set()
    texts = []
    for value in spec.walk():
        for key, item in value.mapping.items():
            texts.append((item, str(key)))
            if key in _PATHS:
                paths.add(id(item))
        if value.text is not None:
            named = posixpath.basename(value.text) if id(value) in paths else value.text
            texts.append((value, named))
    return texts


def _merged_tasks(tasks: Value | None) -> tuple[list[Value], list[dict[str, Any]]]:
    """A job's tasks as the CLI deploys them: one for each ``task_key``, merged in the order they
    were written, sorted by key. A task the CLI cannot merge is an unknown, and its first
    definition is kept."""
    if tasks is None:
        return [], []
    seen: dict[str, Value] = {}
    unknowns: list[dict[str, Any]] = []
    for task in tasks.items:
        if not isinstance(task.value, dict):
            continue
        key = task.get("task_key")
        name = "" if key is None or key.value is None else key.value
        if not isinstance(name, str):
            unknowns.append(_refused("a task_key that is not text", key or task))
            continue
        if name not in seen:
            seen[name] = task
            continue
        try:
            merged = merge(seen[name], task)
        except MergeError as error:
            unknowns.append(_refused(error.reason, Value(None, error.file, error.line)))
            continue
        except RecursionError:
            unknowns.append(
                {
                    "category": UnknownCategory.LIMIT.value,
                    "reason": f"the task {name} is nested too deeply to merge",
                    "file": task.file,
                    "line": task.line,
                }
            )
            continue
        assert merged is not None  # two mappings merge into one
        seen[name] = merged
    return [seen[name] for name in sorted(seen)], unknowns


def _refused(reason: str, at: Value) -> dict[str, Any]:
    return {
        "category": UnknownCategory.SYNTAX_ERROR.value,
        "reason": f"the Databricks CLI refuses to load the bundle: {reason}",
        "file": at.file,
        "line": at.line,
    }


def _depends_on(task: Value) -> list[dict[str, Any]]:
    """The tasks a task runs after, each with where it says so."""
    found = task.get("depends_on")
    out = []
    for item in found.items if found is not None else []:
        key = item.get("task_key")
        if key is not None and isinstance(key.value, str) and key.value:
            out.append({"key": key.value, "file": key.file, "line": key.line})
    return out


def _schedule(job: Value, literal: Callable[[Value | None], str | None]) -> dict[str, Any]:
    """When a job runs: its schedule's cron (L2), time zone and pause, and what triggers it."""
    schedule = job.get("schedule")
    cron = literal(schedule.get("quartz_cron_expression")) if schedule is not None else None
    found: dict[str, Any] = {
        "cron": cron,
        "timezone": literal(schedule.get("timezone_id")) if schedule is not None else None,
        "paused": (literal(schedule.get("pause_status")) or "").upper() == "PAUSED"
        if schedule is not None
        else None,
        "trigger": None,
    }
    trigger = job.get("trigger")
    if trigger is not None and isinstance(trigger.value, dict):
        periodic = trigger.get("periodic")
        if periodic is not None:
            interval, unit = literal(periodic.get("interval")), literal(periodic.get("unit"))
            found["trigger"] = f"every {interval or '?'} {(unit or '').lower()}".strip()
        elif trigger.get("file_arrival") is not None:
            url = literal(trigger.get("file_arrival", "url"))
            found["trigger"] = f"when a file arrives in {url}" if url else "when a file arrives"
        elif trigger.get("table_update") is not None:
            names = trigger.get("table_update", "table_names")
            tables = [literal(n) for n in names.items] if names is not None else []
            shown = ", ".join(t for t in tables if t)
            found["trigger"] = f"when {shown} change" if shown else "when tables change"
        else:
            kinds = [k for k in trigger.mapping if k != "pause_status"]
            found["trigger"] = kinds[0].replace("_", " ") if kinds else None
    continuous = job.get("continuous")
    if continuous is not None and isinstance(continuous.value, dict):
        found["trigger"] = "continuously"
    return found


def _data(value: Any) -> Any:
    """``value`` as plain data: a value of the bundle as what it holds, in lists and mappings."""
    if isinstance(value, Value):
        return _data(value.value)
    if isinstance(value, dict):
        return {key: _data(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_data(item) for item in value]
    return value


def _with_input(value: Value, item: Any) -> Value:
    """A for_each_task's task, with ``{{input}}`` and ``{{input.<key>}}`` filled in from one of
    its inputs, as Databricks fills them: a string as it is, anything else as JSON. A key the
    input does not have is left, and is then known only when the job runs."""
    if isinstance(value.value, dict):
        mapping = {key: _with_input(inner, item) for key, inner in value.value.items()}
        return Value(mapping, value.file, value.line)
    if isinstance(value.value, list):
        return Value([_with_input(inner, item) for inner in value.value], value.file, value.line)
    if isinstance(value.value, str) and "{{" in value.value:

        def filled(found: re.Match[str]) -> str:
            key = found[1]
            if key is None:
                part = item
            elif isinstance(item, dict) and key in item:
                part = item[key]
            else:
                return found[0]
            return part if isinstance(part, str) else json.dumps(part)

        return Value(_INPUT.sub(filled, value.value), value.file, value.line)
    return value


def _add_run(record: dict[str, Any], run: dict[str, Any]) -> None:
    """What one run of a for_each_task's task reads, writes and runs, into the for_each_task's
    record, each thing once."""
    record["dbt"] = record["dbt"] or run["dbt"]
    for key in ("runs", "unknowns", "notes"):
        record[key] += [item for item in run[key] if item not in record[key]]
    for key in ("code", "job", "pipeline"):
        record[key] = record[key] or run[key]
    for key in ("sql", "python"):
        if run[key] is None:
            continue
        if record[key] is None:
            record[key] = {**run[key], "reads": [], "writes": []}
        for side in ("reads", "writes"):
            mine = record[key][side]
            mine += [item for item in run[key][side] if item not in mine]
    if run.get("files"):
        files = record.setdefault("files", [])
        files += [file for file in run["files"] if file not in files]


def _restored(text: str) -> tuple[list[list[str | None]], list[list[str | None]]] | None:
    """The table a ``RESTORE TABLE … TO VERSION AS OF …`` writes, as Delta restores it in
    place; None for any other text."""
    found = _RESTORE.match(text)
    if found is None:
        return None
    parts: list[str | None] = [p.strip("`") for p in found.group(1).split(".")]
    return [], [[None] * (3 - len(parts)) + parts]
