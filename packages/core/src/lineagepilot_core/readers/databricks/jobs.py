"""A bundle's jobs and their tasks, as JSON for the linker (task 10.5).

What the Databricks CLI 1.28.0 does to a job before it deploys it, and so what the reader does:

- **Tasks with one ``task_key`` are one task**, merged in the order they were written, the later
  winning, and the tasks are sorted by key (``resourcemutator/merge_job_tasks.go``): a target that
  changes a task writes that task alone.
- **A relative path is relative to the file that wrote it** (``mutator/normalize_paths.go``): a
  ``dbt_task``'s ``project_directory``, a ``sql_task``'s file and a ``notebook_task``'s notebook.
  A path that starts with ``/`` is in the Databricks workspace. In a job with a ``git_source``, and
  in a task whose ``source`` is ``GIT``, a path is in the Git repository the job checks out when it
  runs, so it is not read.
- **References** are filled in as ``bundle_references`` fills them. One left unfilled, and a
  ``{{ ... }}`` dynamic value reference, which Databricks fills in when the job runs, are named by
  the shell parser where a dbt command needs them.

What each task type gives:

- ``dbt_task``: each of its ``commands`` goes through the shared pieces (``dbt_commands``, the shell
  parser and the selector), starting in its ``project_directory``. ``source: GIT`` is
  ``remote_manifest``.
- ``sql_task``: a SQL file's tables, parsed by sqlglot in the Databricks dialect. A saved query,
  dashboard or alert is ``service_object``.
- ``notebook_task``: a SQL notebook's tables, as a SQL file's. Any other notebook, and a SQL
  notebook's cells in another language, are an unknown.
- ``pipeline_task`` and ``run_job_task``: the bundle's pipeline or job it runs. One that is not the
  bundle's is ``service_object``.
- ``for_each_task``: ``loop_or_factory``.
- ``dbt_cloud_task`` and ``dbt_platform_task``: dbt runs in dbt's service, ``service_object``.
- A task type the pinned schema does not have is an unknown that names it (D-r). The other types
  run code the reader does not analyse, such as a Python file or a wheel, and are counted as such,
  as Airflow's are.
- **A task that names dbt and was not read, or not whole,** may run dbt, so it is said to: one that
  would only be counted is an unknown (LP-4dz6). The word is looked for in the task's key, in what
  it is given, and in the Python file or notebook it runs, when that is in the bundle.

Whether a job is in the graph is the linker's to say: one that touches nothing of dbt is not.
"""

from __future__ import annotations

import os
import posixpath
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.dbt_commands import command_link
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.safe_io import Budget, to_posix
from lineagepilot_core.readers.common.shell import (
    BUNDLE_REFERENCE,
    DBT_NAME,
    TemplateSyntax,
    find_dbt_in_shell,
)
from lineagepilot_core.readers.common.sql_tables import tables_of
from lineagepilot_core.readers.databricks.bundle import MAX_TOTAL, Bundle
from lineagepilot_core.readers.databricks.resources import (
    DIALECT,
    ResourceReader,
    has_sql,
    is_remote,
    notebook_cells,
    other_languages,
)
from lineagepilot_core.readers.databricks.values import MergeError, Value, merge

# ``{{job.parameters.x}}``, ``{{tasks.t.values.y}}``: Databricks fills these in when a task runs
DYNAMIC_VALUE = TemplateSyntax(
    "Databricks dynamic value reference",
    re.compile(r"\{\{.*?\}\}", re.S),
    ("{{",),
    UnknownCategory.JINJA,
)
TEMPLATES = (BUNDLE_REFERENCE, DYNAMIC_VALUE)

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
# A reference to a resource's ID, which Databricks sets when it deploys the bundle
_RESOURCE_ID = re.compile(r"\A\$\{resources\.(jobs|pipelines)\.([^.}\[]+)\.id\}\Z")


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
            if isinstance(job.value, dict):
                out.jobs.append(reader.job(key, job))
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
        self.searched: dict[str, bool] = {}  # whether each file searched names dbt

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
            body = spec.get("task")
            inner = [k for k in body.mapping if k in TASK_TYPES] if body is not None else []
            what = inner[0] if inner else "task"
            record["dbt"] = what in DBT_TASKS
            self._unknown(
                record,
                UnknownCategory.LOOP_OR_FACTORY,
                f"it runs its {what} once for each of its inputs, known only when the job runs",
                spec,
            )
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
        if not record["dbt"] and (record["opaque"] or record["unknowns"]):
            self._names_dbt(record, spec)
        return record

    # What a task that was not read says of dbt

    def _names_dbt(self, record: dict[str, Any], spec: Value) -> None:
        """Whether a task that was not read, or not whole, names dbt. It may then run dbt, so its
        job is in the graph, and a task that nothing is yet said of is an unknown."""
        named = self._named(record, spec)
        if named is None:
            return
        record["dbt"] = True
        if not record["opaque"]:
            return
        record["opaque"] = False
        python = record["type"] in _PYTHON
        self._unknown(
            record,
            UnknownCategory.PYTHON_DBT if python else UnknownCategory.OTHER_OPERATOR,
            f"{named[0]} names dbt, and the code a {record['type']} runs is not analysed",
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
        if code is None and file is not None and not self._from_git(spec):
            path = self._literal(file)
            code = self._relative(path, file) if path and not is_remote(path) else None
        if code is not None and self._file_names_dbt(code):
            return f"the file {code}", file or spec
        return None

    def _file_names_dbt(self, relative: str) -> bool:
        """Whether a file's code names dbt. The file is searched for the word and not analysed,
        once, however many tasks run it, and nothing is said of one that cannot be read."""
        if relative not in self.searched:
            # A SQL file was read before, unless it could not be
            unreadable = relative.lower().endswith(".sql") and relative not in self.hashes
            at = Value(None, relative, 1)
            text = None if unreadable else self._read({"unknowns": []}, relative, at)
            self.searched[relative] = bool(text and DBT_NAME.search(_COMMENT.sub("", text)))
        return self.searched[relative]

    def _dbt_task(self, record: dict[str, Any], spec: Value) -> None:
        if self._from_git(spec):
            self._unknown(
                record,
                UnknownCategory.REMOTE_MANIFEST,
                "the dbt project is checked out from the job's Git source when the job runs",
                spec.get("source") or spec,
            )
            return
        known, cwd = self._directory(record, spec.get("project_directory"))
        if not known:
            return
        commands = spec.get("commands")
        items = commands.items if commands is not None else []
        if not items:
            self._unknown(record, UnknownCategory.NOT_LITERAL, "it has no dbt commands", spec)
        elsewhere = 0
        for command in items:
            for link in self._command(record, command, cwd):
                if link.get("other_project"):
                    elsewhere += 1
                else:
                    record["runs"].append(link)
        if elsewhere and not record["runs"] and not record["unknowns"]:
            record["dbt"] = False  # it runs another dbt project, which its own server reads
            record["other_project"] = elsewhere

    def _command(self, record: dict[str, Any], command: Value, cwd: str | None) -> list[dict]:
        """The links of one dbt command, each a record as ``dbt_commands`` writes one."""
        text = self._filled(record, command, "the command")
        if text is None:
            return []
        found, error = find_dbt_in_shell(text, cwd, TEMPLATES)
        if error or not found:
            reason = error or f"the command does not run dbt: {text[:120]}"
            self._unknown(record, UnknownCategory.NOT_LITERAL, reason, command)
            return []
        return [
            command_link(
                invocation,
                self.index,
                file=command.file,
                line=command.line,
                text=text,
                label="project_directory",
            )
            for invocation in found
        ]

    def _directory(self, record: dict[str, Any], value: Value | None) -> tuple[bool, str | None]:
        """Where a ``dbt_task``'s commands start: its ``project_directory``, as a path on this
        machine for one in the bundle, or as written for one in the Databricks workspace; None
        when it is not given. False first, with an unknown, when it cannot be known."""
        if value is None or value.value in (None, ""):
            return True, None
        text = self._filled(record, value, "project_directory")
        if text is None:
            return False, None
        return True, self._local(text, value)

    def _local(self, text: str, value: Value) -> str:
        """A path written in ``value``'s file, as the CLI reads it: relative to the file's folder,
        made a path on this machine; or a path in the Databricks workspace, as written."""
        if is_remote(text):
            return text
        return to_posix(os.path.join(self.space, *self._relative(text, value).split("/")))

    # SQL

    def _sql_task(self, record: dict[str, Any], spec: Value) -> None:
        file = spec.get("file")
        if file is not None:
            if self._from_git(file):
                self._unknown(
                    record,
                    UnknownCategory.REMOTE_MANIFEST,
                    "the SQL file is checked out from the job's Git source when the job runs",
                    file.get("source") or file,
                )
                return
            path = file.get("path")
            text = self._filled(record, path, "the SQL file's path") if path is not None else None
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
        if self._from_git(spec):
            self._unknown(
                record,
                UnknownCategory.REMOTE_MANIFEST,
                "the notebook is checked out from the job's Git source when the job runs",
                spec.get("source") or spec,
            )
            return
        path = spec.get("notebook_path")
        text = self._filled(record, path, "notebook_path") if path is not None else None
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
        relative = record["code"] = self._relative(text, path)
        if not relative.lower().endswith(".sql"):
            self._unknown(
                record,
                UnknownCategory.SHELL_SCRIPT,
                f"the notebook {relative} is not a SQL notebook, and only SQL notebooks are read",
                path,
            )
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
        self._tables(record, [text for text, _ in cells], relative, path)

    def _tables(self, record: dict[str, Any], texts: list[str], relative: str, at: Value) -> None:
        """The tables some SQL reads and writes, into the record; or an unknown that says why
        they cannot be known."""
        reads: list[list[str | None]] = []
        writes: list[list[str | None]] = []
        for text in texts:
            if not text.strip() or not has_sql(text):
                continue
            found = tables_of(text, DIALECT)
            if isinstance(found, str):
                self._unknown(record, UnknownCategory.SQL, f"{relative}: {found}", at)
                return
            reads += found[0]
            writes += found[1]
        record["sql"] = {
            "file": relative,
            "line": 1,
            "reads": sorted({tuple(r): r for r in reads}.values(), key=str),
            "writes": sorted({tuple(w): w for w in writes}.values(), key=str),
        }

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

    # Values

    def _from_git(self, spec: Value) -> bool:
        """Whether a task's file comes from Git: its ``source`` says so, or the job has a Git
        source and the task does not say ``WORKSPACE``."""
        source = self._literal(spec.get("source"))
        if source is not None:
            return source.upper() == "GIT"
        return self.git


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
