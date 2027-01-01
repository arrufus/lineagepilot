"""A workflow and its jobs, as records for the linker (task 10.8).

- **Triggers:** ``on:`` as GitHub reads it: one event, a list, or a mapping. ``on.schedule`` gives
  the crons. A workflow whose triggers are all pull-request events checks a change rather than
  runs in production, and is marked so (D-p). One that can also be called (``workflow_call``) is
  no different by that: what calls it is a job of its caller's.
- **A workflow only others call** has no record of its own: its steps are the evidence of the job
  that calls it, one level deep, and it counts as its caller does (D-p). One that runs dbt and
  that nothing here calls is said, in the read's problems.
- **A job** has its steps' dbt commands (``steps``), or those of the reusable workflow it
  ``uses``; what it ``needs``; and what is unknown about either. A workflow in another repository
  is ``call_not_followed`` when its name, or what it is given, says it runs dbt.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.yaml_values import Value
from lineagepilot_core.readers.github_actions.discovery import id_names
from lineagepilot_core.readers.github_actions.documents import Documents
from lineagepilot_core.readers.github_actions.steps import (
    DBT_NAME,
    Job,
    Scope,
    Steps,
    calls_dbt,
    local_path,
    never_runs,
)

# D-p's events: a workflow with no other runs on pull requests only
PULL_REQUEST_EVENTS = frozenset(
    {
        "pull_request",
        "pull_request_target",
        "pull_request_review",
        "pull_request_review_comment",
        "merge_group",
    }
)
CALLED = "workflow_call"


@dataclass
class WorkflowsRead:
    """The workflows of a read, as records, and what stopped any of them being read."""

    workflows: list[dict[str, Any]] = field(default_factory=list)
    unknowns: list[dict[str, Any]] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


def _failed(file: str, exc: Exception) -> str:
    return f"{file}: the reader failed on this file: {type(exc).__name__}"


def read_workflows(
    space: str, files: dict[str, str], index: ProjectIndex, documents: Documents
) -> WorkflowsRead:
    """Each of the workflow ``files``, given with the folder that holds its ``.github``."""
    return _Reader(space, files, index, documents).read()


class _Reader:
    def __init__(
        self, space: str, files: dict[str, str], index: ProjectIndex, documents: Documents
    ) -> None:
        self.files = files
        self.documents = documents
        self.steps = Steps(space, index, documents)
        self.called: set[str] = set()  # the reusable workflows a job here calls
        self.out = WorkflowsRead()

    def read(self) -> WorkflowsRead:
        names = id_names(self.files)
        for_others = []  # those only other workflows call, read once every caller has been
        for file, root in self.files.items():
            document = self.documents.read(file)
            if document.problem is not None:
                category, reason, line = document.problem
                self.out.unknowns.append(
                    {"category": category.value, "reason": reason, "file": file, "line": line}
                )
                continue
            workflow = document.value or Value({}, file, 1)
            triggers = _triggers(workflow.get("on"))
            if triggers == [CALLED]:
                for_others.append((file, root, workflow))
                continue
            try:
                record = self._workflow(workflow, root, triggers)
            except Exception as exc:  # a bug here must cost one file, and say so (12.3)
                self.out.problems.append(_failed(file, exc))
                continue
            record["id_name"] = names[file]
            record["named_by_path"] = names[file] == file
            self.out.workflows.append(record)
        for file, root, workflow in for_others:
            if file not in self.called:
                try:
                    record = self._workflow(workflow, root, [CALLED])
                except Exception as exc:  # as above
                    self.out.problems.append(_failed(file, exc))
                    continue
                if any(job["dbt"] for job in record["jobs"]):
                    self.out.problems.append(
                        f"{file} runs dbt and only runs when another workflow calls it, and no "
                        "workflow read here does"
                    )
                # Nothing in the workspace runs it, so it is counted with those that run no dbt
                self.out.workflows.append({**record, "id_name": names[file], "jobs": []})
        return self.out

    def _workflow(self, workflow: Value, root: str, triggers: list[str]) -> dict[str, Any]:
        own = [t for t in triggers if t != CALLED]
        schedule = workflow.get("on", "schedule")
        entries = schedule.items if schedule is not None else []
        name = workflow.get("name")
        record: dict[str, Any] = {
            "file": workflow.file,
            "line": 1,
            "name": name.text if name is not None and "${{" not in (name.text or "${{") else None,
            "triggers": triggers,
            "crons": _texts(entries, "cron"),
            "timezones": list(dict.fromkeys(_texts(entries, "timezone"))),
            "pull_request_only": bool(own) and PULL_REQUEST_EVENTS.issuperset(own),
            "jobs": [],
        }
        scope = Scope(root=root).within(workflow)
        jobs = workflow.get("jobs")
        for key, value in (jobs.mapping if jobs is not None else {}).items():
            if isinstance(value.value, dict):
                record["jobs"].append(self._job(key, value, scope))
        return record

    def _job(self, key: str, value: Value, scope: Scope) -> dict[str, Any]:
        job = Job(key, value)
        needs = value.get("needs")
        if needs is not None:
            job.record["needs"] = [
                {"key": need.text, "file": need.file, "line": need.line}
                for need in (needs.items if needs.text is None else [needs])
                if need.text
            ]
        if never_runs(value):
            job.note("its if: is false, so it never runs")
            return job.record
        condition = value.get("if")
        if condition is not None and condition.text:
            job.note(f"only if {' '.join(condition.text.split())[:200]}")
        uses = value.get("uses")
        if uses is not None and uses.text is not None:
            self._calls(job, value, uses.text.strip(), scope)
        else:
            self.steps.steps(job, value.get("steps"), scope.within(value))
        return job.record

    def _calls(self, job: Job, value: Value, uses: str, scope: Scope) -> None:
        """A job that runs a reusable workflow, followed one level inside the workspace. Its
        ``env:`` and defaults are its own: GitHub gives it none of the caller's."""
        at = (value.file, value.line)
        given = value.get("with")
        path = local_path(scope.root, uses) if uses.startswith("./") else None
        document = self.documents.read(path) if path is not None else None
        if path is None or document is None or document.missing:
            if calls_dbt(uses, given):
                where = "not in the workspace" if uses.startswith("./") else "in another repository"
                why = f"it runs the workflow {uses[:200]}, which is {where}"
                job.unknown(UnknownCategory.NOT_FOLLOWED, why, *at)
            return
        self.called.add(path)
        if document.problem is not None:
            if document.names_dbt or calls_dbt(uses, given):
                category, reason, line = document.problem
                job.unknown(category, reason, path, line)
                job.calls(path, 0)
            return
        called = document.value
        if called is None:
            return
        outer = replace(Scope(root=scope.root), followed=1).within(called)
        jobs = called.get("jobs")
        for inner in (jobs.mapping if jobs is not None else {}).values():
            if not isinstance(inner.value, dict) or never_runs(inner):
                continue
            nested = inner.get("uses")
            if nested is not None and nested.text is not None:
                self._nested(job, inner, nested.text.strip(), scope.root)
            else:
                self.steps.steps(job, inner.get("steps"), outer.within(inner))
        if job.found == 0 and calls_dbt("", given):
            why = f"the workflow {uses[:200]} is given a dbt command, and does not say how it runs "
            job.unknown(UnknownCategory.NOT_FOLLOWED, f"{why}it", *at)
        job.calls(path, 0)

    def _nested(self, job: Job, inner: Value, uses: str, root: str) -> None:
        """A reusable workflow that a reusable workflow calls: a second level, not followed."""
        path = local_path(root, uses) if uses.startswith("./") else None
        document = self.documents.read(path) if path is not None else None
        if path is not None:
            self.called.add(path)
        names_dbt = document is not None and document.names_dbt
        if names_dbt or calls_dbt(uses, inner.get("with")) or DBT_NAME.search(uses):
            why = f"the workflow {uses[:200]} is run by the one the job calls, and calls are "
            job.unknown(
                UnknownCategory.NOT_FOLLOWED, f"{why}followed one level", inner.file, inner.line
            )


def _triggers(on: Value | None) -> list[str]:
    """The events of ``on:``, in order: one, a list of them, or a mapping's keys."""
    if on is None:
        return []
    if on.text is not None:
        return [on.text]
    events = list(on.mapping) or [item.text for item in on.items]
    return list(dict.fromkeys(event for event in events if event))


def _texts(entries: list[Value], key: str) -> list[str]:
    found = (entry.get(key) for entry in entries)
    return [value.text for value in found if value is not None and value.text]
