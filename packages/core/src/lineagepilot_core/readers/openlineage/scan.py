"""One read of a workspace's OpenLineage files, as JSON for the linker (task 11.6).

What is read is the mapping note's (design_next_phase section 7.1, Phase 11):

- **The files** are those D-ah names (``discovery``), each read through ``safe_io`` with a cap on a
  file and a budget for all of them, and decoded through ``safe_json`` (``events``). A file is
  read only when its first event has an OpenLineage ``schemaURL``. One that is named as an
  OpenLineage file and is not read says why, in the summary's problems.
- **A run event** (``RunEvent``) and **a job event** (``JobEvent``) name a job, by its namespace
  and name, and the datasets it reads and writes. A run's ``parent`` facet names its parent and its
  root, and a job's ``jobType`` facet its integration and type: each is the newest event's.
- **A dataset event** (``DatasetEvent``) has no job, so it gives no edge. Its ``symlinks`` facet is
  applied to the same dataset in the file's job and run events, as a dataset's own is.
- **Each job's datasets** are the union of its events', in every file: each with, for each file
  and each kind of event, the newest ``eventTime`` that showed it, and the line of that event.
- **A job of OpenLineage's dbt integration** is counted, not read (D-ai): the manifest already
  says what dbt builds.
- **What is not read** is said: a line that is not JSON, an event of another major version of the
  spec, an object that is no event, a name over the length cap, and anything past a budget.

Facets other than ``parent``, ``symlinks`` and ``jobType`` are not read, nor is any URL in them
followed: nothing here opens a connection.
"""

from __future__ import annotations

import datetime
import hashlib
import os
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import OPENLINEAGE
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.safe_io import (
    MISSING,
    NOT_REGULAR,
    OUTSIDE,
    TOO_LARGE,
    Budget,
    read_small,
    to_posix,
)
from lineagepilot_core.readers.common.workspace import (
    annotated_tasks,
    project_and_workspace,
    scrubbed,
)
from lineagepilot_core.readers.openlineage.discovery import (
    DEFAULT_PATHS,
    Candidate,
    discover,
    is_json_lines,
)
from lineagepilot_core.readers.openlineage.events import (
    DATASET,
    READ_MAJORS,
    RUN,
    Decoded,
    Undecoded,
    event_time,
    kind_of,
    spec_version,
    stated,
    version_text,
)

# Bytes: one file, and all of them in one read (LP-3h5)
FILE_CAP = 16 * 2**20
TOTAL_BYTES = 128 * 2**20
# Events in one read, jobs, a job's datasets, and the tables a dataset's symlinks name: more than
# any repository commits, and a bound on what the linker is given
MAX_EVENTS = 100_000
MAX_JOBS = 10_000
MAX_DATASETS = 2_000
MAX_SYMLINKS = 20
# A namespace or a name longer than this cannot be shown (as ``records.MAX_NAME``)
MAX_NAME = 1000
# The integrations D-ai names, as jobType writes them
AIRFLOW_INTEGRATION = "AIRFLOW"
DBT_INTEGRATION = "DBT"
_TABLE = "TABLE"
_DIRECTIONS = (("input", "inputs"), ("output", "outputs"))
_WHY = {
    OUTSIDE: "it leads out of the workspace",
    NOT_REGULAR: "it is not a regular file",
    MISSING: "it is missing",
}


def file_unknown(
    category: UnknownCategory, reason: str, file: str, line: int = 1
) -> dict[str, Any]:
    """An unknown about a file: it is listed in every review, and ``lineage.yml`` answers it by its
    file."""
    return {"category": category.value, "reason": reason, "file": file, "line": max(line, 1)}


def scan_openlineage(
    project_root: str | Path,
    workspace: str | Path | None = None,
    paths: Iterable[Any] = DEFAULT_PATHS,
    manifest: str | Path | None = None,
) -> dict[str, Any]:
    """The OpenLineage files of this project's workspace, with what each job reads and writes, as
    JSON: read them with ``link_openlineage``. The manifest is not needed: datasets are matched to
    dbt's relations in the linker. Nothing in a file is ever run or fetched."""
    root, space = project_and_workspace(project_root, workspace)
    found = discover(space, paths)
    reading = _Reading(space)
    for candidate in found.files:
        try:
            reading.file(candidate)
        except Exception as exc:  # a bug here must cost one file, and say so
            reading.problems.append(
                f"{candidate.path}: the reader failed on this file: {type(exc).__name__}"
            )
    problems = [*found.problems, *reading.problems]
    left_out = reading.budget.left_out
    if left_out:
        problems.append(
            f"{left_out} OpenLineage file{'s were' if left_out > 1 else ' was'} not read: over "
            f"{reading.budget.megabytes} MB was read first"
        )
    if reading.events_left_out:
        problems.append(
            f"{reading.events_left_out} OpenLineage file"
            f"{'s were' if reading.events_left_out > 1 else ' was'} not read: over "
            f"{MAX_EVENTS} events were read first"
        )
    jobs, dbt_jobs = reading.jobs_json()
    if dbt_jobs:
        problems.append(
            f"{_counted(dbt_jobs, 'job')} of OpenLineage's dbt integration, counted, not read: "
            "the manifest says what dbt builds"
        )
    if reading.jobs_left_out:
        problems.append(
            f"more than {MAX_JOBS} OpenLineage jobs were found; {_more(reading.jobs_left_out)}"
        )
    result = {
        "tool": OPENLINEAGE,
        "project": to_posix(os.path.relpath(root, space)),
        "paths": found.paths,
        "files": {"candidates": len(found.files), "read": reading.read},
        "hashes": dict(sorted(reading.hashes.items())),
        "dates": dict(sorted(reading.dates.items())),
        "jobs": jobs,
        "dbt_jobs": dbt_jobs,
        "opaque": reading.opaque,
        "unknowns": reading.unknowns,
        "annotations": annotated_tasks(OPENLINEAGE, root, space),
        "problems": problems,
    }
    return scrubbed(result, to_posix(space))


def _later(time: datetime.datetime | None, than: datetime.datetime | None) -> bool:
    """Whether ``time`` is newer than ``than``; an event with no time is older than any."""
    return time is not None and (than is None or time > than)


@dataclass
class _Dated:
    """A value from the newest event that gave one."""

    value: Any = None
    time: datetime.datetime | None = None
    given: bool = False

    def offer(self, value: Any, time: datetime.datetime | None) -> None:
        if not self.given or _later(time, self.time):
            self.value, self.time, self.given = value, time, True


@dataclass
class _Dataset:
    direction: str
    namespace: str
    name: str
    symlinks: dict[tuple[str, str], None] = field(default_factory=dict)
    # (file, kind of event) -> (the newest time, its line)
    seen: dict[tuple[str, str], tuple[datetime.datetime | None, int]] = field(default_factory=dict)

    def link(self, namespace: str, name: str) -> None:
        if len(self.symlinks) < MAX_SYMLINKS:
            self.symlinks.setdefault((namespace, name), None)

    def show(self, file: str, kind: str, time: datetime.datetime | None, line: int) -> None:
        held = self.seen.get((file, kind))
        if held is None or _later(time, held[0]):
            self.seen[(file, kind)] = (time, line)


@dataclass
class _Job:
    namespace: str
    name: str
    file: str
    line: int
    root: _Dated = field(default_factory=_Dated)
    job_type: _Dated = field(default_factory=_Dated)
    files: dict[str, datetime.datetime | None] = field(default_factory=dict)
    datasets: dict[tuple[str, str, str], _Dataset] = field(default_factory=dict)
    long_names: int = 0
    malformed: int = 0
    over: int = 0
    first_long: tuple[str, int] | None = None

    def dated(self, file: str, time: datetime.datetime | None) -> None:
        if file not in self.files or _later(time, self.files[file]):
            self.files[file] = time


@dataclass
class _File:
    """What one file's events say beyond its jobs: the symlinks of its dataset events, and what it
    could not read."""

    path: str
    newest: datetime.datetime | None = None
    symlinks: dict[tuple[str, str], list[tuple[str, str]]] = field(default_factory=dict)
    touched: list[_Dataset] = field(default_factory=list)
    undecoded: list[Undecoded] = field(default_factory=list)
    unschema: list[int] = field(default_factory=list)
    shapeless: list[int] = field(default_factory=list)
    versions: dict[str, list[int]] = field(default_factory=dict)
    long_jobs: list[int] = field(default_factory=list)


class _Reading:
    """One read of every candidate file."""

    def __init__(self, space: str) -> None:
        self.space = space
        self.budget = Budget(TOTAL_BYTES)
        self.hashes: dict[str, str] = {}
        self.dates: dict[str, str | None] = {}
        self.jobs: dict[tuple[str, str], _Job] = {}
        self.unknowns: list[dict[str, Any]] = []
        self.problems: list[str] = []
        self.read = 0
        self.events = 0
        self.events_left_out = 0
        self.jobs_left_out = 0
        self.opaque = 0

    # Files

    def file(self, candidate: Candidate) -> None:
        path = candidate.path
        if self.events >= MAX_EVENTS:
            self.events_left_out += 1
            return
        if not self.budget.allows():
            return
        data, why = read_small(os.path.join(self.space, *path.split("/")), FILE_CAP, self.space)
        if data is None:
            reason = (
                f"it is over {FILE_CAP // 2**20} MB, the cap on one file"
                if why == TOO_LARGE
                else _WHY.get(why or "", "it cannot be read")
            )
            self.problems.append(f"{path}: not read: {reason}")
            return
        self.budget.spend(len(data))
        digest = hashlib.sha256(data).hexdigest()
        decoded = Decoded(data, is_json_lines(path), FILE_CAP)
        items = decoded.items()
        first = next(items, None)
        refused = _refused(decoded, first)
        if refused is not None:
            # Named as one, or over a limit, it is said; any other candidate may be any JSON file,
            # such as a client's settings
            reason, limit = refused
            if candidate.named or limit:
                self.hashes[path] = digest
                self.problems.append(f"{path}: not read: {reason}")
            return
        assert first is not None
        self.hashes[path] = digest
        self.read += 1
        file = _File(path)
        self._value(file, *first)
        for line, value in items:
            if self.events >= MAX_EVENTS:
                reason = f"more than {MAX_EVENTS} events were read; the rest of the file was not"
                self.unknowns.append(file_unknown(UnknownCategory.LIMIT, reason, path, line))
                break
            self._value(file, line, value)
        self._close(file)

    def _value(self, file: _File, line: int, value: Any) -> None:
        if isinstance(value, Undecoded):
            file.undecoded.append(value)
            return
        if not isinstance(value, dict):
            file.shapeless.append(line)
            return
        version = spec_version(value)
        if version is None:
            file.unschema.append(line)
            return
        if version[0] not in READ_MAJORS:
            file.versions.setdefault(version_text(version), []).append(line)
            return
        kind = kind_of(value)
        if kind is None:
            file.shapeless.append(line)
            return
        self.events += 1
        time = event_time(value.get("eventTime"))
        if _later(time, file.newest):
            file.newest = time
        if kind == DATASET:
            self._dataset_event(file, value["dataset"])
        else:
            self._job_event(file, line, value, kind, time)

    def _close(self, file: _File) -> None:
        """Apply the file's dataset events' symlinks, and say what it did not read."""
        for dataset in file.touched:
            for namespace, name in file.symlinks.get((dataset.namespace, dataset.name), ()):
                dataset.link(namespace, name)
        self.dates[file.path] = stated(file.newest)
        path = file.path
        if file.undecoded:
            first = file.undecoded[0]
            category = UnknownCategory.LIMIT if first.limit else UnknownCategory.SYNTAX_ERROR
            reason = (
                f"{_counted(len(file.undecoded), 'line')} not read, the first at line "
                f"{first.line}: {first.reason}"
            )
            self.unknowns.append(file_unknown(category, reason, path, first.line))
        if file.shapeless:
            reason = (
                f"{_counted(len(file.shapeless), 'object')} not a run, job or dataset event of "
                "OpenLineage's, so not read"
            )
            self.unknowns.append(
                file_unknown(UnknownCategory.SYNTAX_ERROR, reason, path, file.shapeless[0])
            )
        if file.unschema:
            reason = (
                f"{_counted(len(file.unschema), 'event', 'has', 'have')} no OpenLineage "
                "schemaURL, so not read"
            )
            self.unknowns.append(
                file_unknown(UnknownCategory.FORMAT_VERSION, reason, path, file.unschema[0])
            )
        for version, lines in sorted(file.versions.items()):
            major = version.split("-")[0]
            reason = (
                f"{_counted(len(lines), 'event')} of OpenLineage's spec {version}, of major "
                f"version {major}, which is not read: the reader reads major versions 1 and 2"
            )
            self.unknowns.append(
                file_unknown(UnknownCategory.FORMAT_VERSION, reason, path, lines[0])
            )
        if file.long_jobs:
            reason = (
                f"{_counted(len(file.long_jobs), 'event')} of a job whose namespace or name is "
                f"over {MAX_NAME} characters, so not read"
            )
            self.unknowns.append(
                file_unknown(UnknownCategory.LIMIT, reason, path, file.long_jobs[0])
            )

    # Events

    def _dataset_event(self, file: _File, dataset: dict[str, Any]) -> None:
        namespace, name = dataset.get("namespace"), dataset.get("name")
        if not (_named(namespace) and _named(name)):
            return
        found = file.symlinks.setdefault((namespace, name), [])
        for link in _symlinks(dataset):
            if link not in found and len(found) < MAX_SYMLINKS:
                found.append(link)

    def _job_event(
        self,
        file: _File,
        line: int,
        event: dict[str, Any],
        kind: str,
        time: datetime.datetime | None,
    ) -> None:
        job = event["job"]
        namespace, name = job.get("namespace"), job.get("name")
        if not (isinstance(namespace, str) and isinstance(name, str) and namespace and name):
            file.shapeless.append(line)
            return
        if not (_named(namespace) and _named(name)):
            file.long_jobs.append(line)
            self.opaque += (namespace, name) not in self.jobs
            return
        found = self.jobs.get((namespace, name))
        if found is None:
            if len(self.jobs) >= MAX_JOBS:
                self.jobs_left_out += 1
                return
            found = self.jobs[(namespace, name)] = _Job(namespace, name, file.path, line)
        found.dated(file.path, time)
        facets = job.get("facets")
        job_type = facets.get("jobType") if isinstance(facets, dict) else None
        if isinstance(job_type, dict):
            found.job_type.offer(
                (_text(job_type.get("integration")), _text(job_type.get("jobType"))), time
            )
        if kind == RUN:
            root = _root(event["run"])
            if root is not None:
                found.root.offer(root, time)
        for direction, key in _DIRECTIONS:
            datasets = event.get(key)
            if not isinstance(datasets, list):
                continue
            for dataset in datasets:
                self._dataset(found, file, line, kind, time, direction, dataset)

    def _dataset(
        self,
        job: _Job,
        file: _File,
        line: int,
        kind: str,
        time: datetime.datetime | None,
        direction: str,
        dataset: Any,
    ) -> None:
        if not isinstance(dataset, dict):
            job.malformed += 1
            return
        namespace, name = dataset.get("namespace"), dataset.get("name")
        if not (isinstance(namespace, str) and isinstance(name, str) and namespace and name):
            job.malformed += 1
            return
        if not (_named(namespace) and _named(name)):
            job.long_names += 1
            job.first_long = job.first_long or (file.path, line)
            return
        key = (direction, namespace, name)
        found = job.datasets.get(key)
        if found is None:
            if len(job.datasets) >= MAX_DATASETS:
                job.over += 1
                return
            found = job.datasets[key] = _Dataset(direction, namespace, name)
            file.touched.append(found)
        elif (file.path, "run") not in found.seen and (file.path, "job") not in found.seen:
            file.touched.append(found)
        for link in _symlinks(dataset):
            found.link(*link)
        found.show(file.path, kind, time, line)

    # What the linker is given

    def jobs_json(self) -> tuple[list[dict[str, Any]], int]:
        """Each job, but those of the dbt integration, which are counted (D-ai)."""
        jobs, dbt = [], 0
        for (namespace, name), job in sorted(self.jobs.items()):
            integration, job_type = job.job_type.value or (None, None)
            if isinstance(integration, str) and integration.upper() == DBT_INTEGRATION:
                dbt += 1
                continue
            root = job.root.value
            if root == (namespace, name):
                root = None
            jobs.append(
                {
                    "namespace": namespace,
                    "name": name,
                    "root": list(root) if root is not None else None,
                    "integration": integration,
                    "job_type": job_type,
                    "file": job.file,
                    "line": job.line,
                    "files": [{"file": f, "time": stated(t)} for f, t in sorted(job.files.items())],
                    "datasets": [_dataset_json(d) for d in job.datasets.values()],
                    "unknowns": _job_unknowns(job),
                }
            )
        return jobs, dbt


def _refused(decoded: Decoded, first: tuple[int, Any] | None) -> tuple[str, bool] | None:
    """Why a file is not read as an OpenLineage file (D-ah): its first event must have
    OpenLineage's ``schemaURL``. With whether that is a limit's doing, so it could be one. None
    when it is one."""
    if decoded.error is not None:
        return decoded.error.reason, decoded.error.limit
    if first is None:
        return "it holds no events", False
    value = first[1]
    if isinstance(value, Undecoded):
        return f"line {value.line}: {value.reason}", value.limit
    if not isinstance(value, dict) or spec_version(value) is None:
        return "its first event has no OpenLineage schemaURL", False
    return None


def _root(run: dict[str, Any]) -> tuple[str, str] | None:
    """The root a run's ``parent`` facet names (1-2-0): its ``root``'s job, or else its parent's
    job."""
    facets = run.get("facets")
    parent = facets.get("parent") if isinstance(facets, dict) else None
    if not isinstance(parent, dict):
        return None
    root = parent.get("root")
    for holder in (root, parent):
        job = holder.get("job") if isinstance(holder, dict) else None
        if isinstance(job, dict):
            namespace, name = job.get("namespace"), job.get("name")
            if _named(namespace) and _named(name):
                return namespace, name
    return None


def _symlinks(dataset: dict[str, Any]) -> list[tuple[str, str]]:
    """The tables a dataset's ``symlinks`` facet (1-0-1) names: its identifiers of type
    ``TABLE``."""
    facets = dataset.get("facets")
    symlinks = facets.get("symlinks") if isinstance(facets, dict) else None
    identifiers = symlinks.get("identifiers") if isinstance(symlinks, dict) else None
    if not isinstance(identifiers, list):
        return []
    found: list[tuple[str, str]] = []
    for identifier in identifiers[: MAX_SYMLINKS * 5]:
        if not isinstance(identifier, dict):
            continue
        kind, namespace, name = (identifier.get(k) for k in ("type", "namespace", "name"))
        if isinstance(kind, str) and kind.strip().upper() == _TABLE:
            if _named(namespace) and _named(name) and (namespace, name) not in found:
                found.append((namespace, name))
    return found[:MAX_SYMLINKS]


def _dataset_json(dataset: _Dataset) -> dict[str, Any]:
    return {
        "direction": dataset.direction,
        "namespace": dataset.namespace,
        "name": dataset.name,
        "symlinks": [list(link) for link in dataset.symlinks],
        "evidence": [
            {"file": file, "kind": kind, "line": line, "time": stated(time)}
            for (file, kind), (time, line) in sorted(dataset.seen.items())
        ],
    }


def _job_unknowns(job: _Job) -> list[dict[str, Any]]:
    """What a job's events name that is not read: as unknowns on its task, when it is in the
    graph."""
    found = []
    if job.long_names:
        file, line = job.first_long or (job.file, job.line)
        reason = (
            f"{_counted(job.long_names, 'dataset', 'has', 'have')} a namespace or name over "
            f"{MAX_NAME} characters, so not read"
        )
        found.append(file_unknown(UnknownCategory.LIMIT, reason, file, line))
    if job.over:
        reason = f"the job names more than {MAX_DATASETS} datasets; {_more(job.over)}"
        found.append(file_unknown(UnknownCategory.LIMIT, reason, job.file, job.line))
    if job.malformed:
        reason = (
            f"{_counted(job.malformed, 'dataset', 'has', 'have')} no namespace or name, so not read"
        )
        found.append(file_unknown(UnknownCategory.SYNTAX_ERROR, reason, job.file, job.line))
    return found


def _named(value: Any) -> bool:
    return isinstance(value, str) and 0 < len(value) <= MAX_NAME


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) and 0 < len(value) <= MAX_NAME else None


def _more(count: int) -> str:
    return f"{count} more {'was' if count == 1 else 'were'} not read"


def _counted(count: int, what: str, one: str = "is", many: str = "are") -> str:
    """``1 line is`` or ``3 lines are``, to begin a reason."""
    return f"1 {what} {one}" if count == 1 else f"{count} {what}s {many}"
