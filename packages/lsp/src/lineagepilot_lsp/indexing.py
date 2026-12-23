"""Indexing one dbt project: run the indexer process, load the graph it produces, and
re-index when the artifacts change (task 2.1, design section 11).

The indexer runs in a child process (``worker.py``) and hands the graph over as a
snapshot file. It is stopped past its memory limit, and past its time limit
(``index_timeout``). The model-level graph arrives first and the full graph, with column
lineage, after it. While a re-index runs, the previous graph keeps answering. When the
artifacts cannot be trusted the graph is dropped and the state is ``unknown``, with the
reasons: never an empty or partial graph.
"""

from __future__ import annotations

import asyncio
import gc
import json
import logging
import os
import time
from collections import Counter, deque
from collections.abc import Awaitable, Callable, Iterable
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

from lineagepilot_core import children, limits
from lineagepilot_core.children import ChildExit
from lineagepilot_core.graph.model import MetadataGraph
from lineagepilot_core.indexer import DEFAULT_MAX_ARTIFACT_BYTES
from lineagepilot_core.snapshot import (
    SnapshotCache,
    SnapshotError,
    file_sha256,
    load_snapshot,
    snapshot_key,
)

from lineagepilot_lsp import worker
from lineagepilot_lsp.project import DbtProject

logger = logging.getLogger(__name__)

# An indexer event is one line of JSON; a project with many warnings makes long ones
EVENT_LINE_LIMIT = 32 * 2**20
# Clock skew and coarse file-system timestamps: a source file must be newer than the
# manifest by more than this to count as stale
STALE_TOLERANCE_S = 2.0
MAX_STALE_SCAN = 100_000
# The indexer's time limit (LP-16z): 10 minutes, or 2 s a megabyte of the manifest and catalog
# when that is longer. At 5,000 models, a 60 MB manifest, the whole index, column lineage
# included, takes about 30 s on Python 3.10 (design section 11)
INDEX_TIMEOUT_S = 600.0
INDEX_TIMEOUT_S_PER_MB = 2.0


def index_timeout(paths: Iterable[Path | None]) -> float:
    """How long the indexer may take for artifacts at ``paths``; a missing one counts nothing."""
    size = 0
    for path in paths:
        try:
            size += path.stat().st_size if path is not None else 0
        except OSError:
            pass
    return max(INDEX_TIMEOUT_S, INDEX_TIMEOUT_S_PER_MB * size / 2**20)


class IndexState(str, Enum):
    STARTING = "starting"  # nothing has finished yet
    READY = "ready"  # a graph is loaded
    UNKNOWN = "unknown"  # the artifacts are missing or cannot be trusted; no graph
    FAILED = "failed"  # the indexer or the snapshot failed; no graph


class ColumnStage(str, Enum):
    PENDING = "pending"  # the model-level graph is not loaded yet
    COMPUTING = "computing"  # the model-level graph is loaded; column lineage is being added
    DONE = "done"
    OFF = "off"  # column lineage is turned off


async def _watch_memory(
    pid: int,
    limit: int,
    kill: Callable[[], None],
    exceeded: list[int],
    running: Callable[[], bool],
) -> None:
    """Kill the child once its memory passes ``limit``, as ``limits.MemoryWatch`` reads it."""
    watch = limits.MemoryWatch(pid, limit, running)
    while (reading := watch.read()) is limits.Reading.AGAIN:
        await asyncio.sleep(limits.MEMORY_POLL_S)
    if reading is limits.Reading.OVER:
        exceeded.append(limit)
        kill()


async def run_worker(
    cmd: list[str],
    on_event: Callable[[dict[str, Any]], Awaitable[None]],
    on_stderr: Callable[[str], None] | None = None,
) -> ChildExit:
    """Run a child and pass each event to ``on_event`` as it arrives.

    Cancelling the caller kills the process. So does using more memory than the limit the
    command carries (``children.command``).
    """
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        limit=EVENT_LINE_LIMIT,
    )
    tail: deque[str] = deque(maxlen=children.STDERR_KEPT)
    exceeded: list[int] = []
    limit = children.memory_limit_of(cmd)
    watch = (
        asyncio.create_task(
            _watch_memory(proc.pid, limit, proc.kill, exceeded, lambda: proc.returncode is None)
        )
        if limit
        else None
    )

    async def drain() -> None:
        assert proc.stderr is not None
        async for raw in proc.stderr:
            line = raw.decode("utf-8", errors="replace").rstrip()
            tail.append(line)
            if on_stderr:
                on_stderr(line)

    stderr_task = asyncio.create_task(drain())
    try:
        assert proc.stdout is not None
        async for raw in proc.stdout:
            try:
                event = json.loads(raw)
            except ValueError:
                logger.warning("Ignoring indexer output that is not JSON: %.200r", raw)
                continue
            if isinstance(event, dict):
                await on_event(event)
        await stderr_task
        returncode = await proc.wait()
        return ChildExit(returncode, list(tail), exceeded[0] if exceeded else None)
    finally:
        if proc.returncode is None:
            proc.kill()
            await _reaped(proc)
        stderr_task.cancel()
        if watch is not None:
            watch.cancel()


async def _reaped(proc: asyncio.subprocess.Process) -> None:
    """Wait for a killed child, but not past ``children.KILL_WAIT_S``. From Python 3.12,
    ``wait()`` returns only once the child's pipes have closed, and a process it started holds
    them open until it ends: on Windows, the real interpreter the uv launcher starts (LP-7t7)."""
    try:
        await asyncio.wait_for(proc.wait(), children.KILL_WAIT_S)
    except TimeoutError:
        logger.warning("A process the killed child started still holds its output; not waiting")
        # Our ends of its pipes, now, while the loop runs: left to the collector, they would be
        # closed after it has stopped
        transport = getattr(proc, "_transport", None)
        if transport is not None:
            transport.close()


def load_frozen(path: str | Path) -> MetadataGraph:
    """``load_snapshot``, with what it builds frozen before the collector runs again (LP-3ck).

    A load at 5,000 models makes 730,000 objects the collector tracks. Left young, the first
    collection after it went through all of them, 35 ms of a warm start. The graph is frozen
    once it is set anyway (``LineagePilotServer.graph_changed``), and the graph it replaces was
    collected as it was released.
    """
    was_enabled = gc.isenabled()
    gc.disable()  # so that load_snapshot leaves it off
    try:
        graph = load_snapshot(path)
        gc.freeze()
        return graph
    finally:
        if was_enabled:
            gc.enable()


def freeze_heap() -> None:
    """Collect, then move every object to the permanent generation (design section 11).

    The graph holds most of the heap. Without this, Python 3.10's full collections over
    a 5,000-model graph paused queries for 200-285 ms. Unfreezing first lets cycles left
    by the previous graph be collected.
    """
    gc.unfreeze()
    gc.collect()
    gc.freeze()


def stale_files(project: DbtProject, since: float, limit: int = MAX_STALE_SCAN) -> list[str]:
    """Source files modified after ``since`` (an mtime), relative to the project root."""
    found: list[str] = []
    seen = 0
    for source in project.source_paths:
        top = project.root / source
        for directory, dirnames, filenames in os.walk(top):
            dirnames[:] = sorted(d for d in dirnames if not d.startswith("."))
            for name in sorted(filenames):
                seen += 1
                if seen > limit:
                    return found
                path = Path(directory) / name
                if _newer(path, since):
                    relative = project.relative(path)
                    if relative:
                        found.append(relative)
    project_file = project.root / "dbt_project.yml"
    if _newer(project_file, since):
        found.append("dbt_project.yml")
    return sorted(set(found))


def _newer(path: Path, since: float) -> bool:
    try:
        return path.stat().st_mtime > since + STALE_TOLERANCE_S
    except OSError:
        return False


def _mtime(path: Path) -> float | None:
    try:
        return path.stat().st_mtime
    except OSError:
        return None


def iso_time(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, timezone.utc).isoformat(timespec="seconds")


class ProjectIndex:
    """The graph of one project and the index runs that produce it."""

    def __init__(
        self,
        project: DbtProject,
        cache_dir: Path,
        *,
        column_lineage: bool = True,
        max_artifact_bytes: int = DEFAULT_MAX_ARTIFACT_BYTES,
        debounce_s: float = 1.0,
        python: str | None = None,
        on_status: Callable[[], None] = lambda: None,
        on_graph: Callable[[], None] = lambda: None,
        on_release: Callable[[], None] = lambda: None,
    ) -> None:
        self.project = project
        self.cache_dir = cache_dir
        self.column_lineage = column_lineage
        self.max_artifact_bytes = max_artifact_bytes
        self.debounce_s = debounce_s
        self.python = python or children.interpreter()
        self.on_status = on_status  # the state, the counts or the staleness changed
        self.on_graph = on_graph  # a different graph is loaded, or none is
        self.on_release = on_release  # the graph is dropped while the next one loads

        self.graph: MetadataGraph | None = None
        self.state = IndexState.STARTING
        self.columns = ColumnStage.OFF if not column_lineage else ColumnStage.PENDING
        self.indexing = False
        self.generation = 0  # one per index run started
        self.message: str | None = None
        self.errors: list[dict[str, Any]] = []
        self.result: dict[str, Any] = {}  # the latest indexer event's description
        self.indexed_at: str | None = None
        self.manifest_mtime: float | None = None
        self.stale: set[str] = set()

        self._task: asyncio.Task[None] | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._finished = 0  # the latest generation that reported its outcome

    # Running

    def request(self) -> None:
        """Re-index after ``debounce_s`` without further requests."""
        if self._timer is not None:
            self._timer.cancel()
        self._timer = asyncio.get_running_loop().call_later(self.debounce_s, self.start)

    def start(self) -> None:
        """Start an index run now, cancelling any run in progress."""
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        if self._task is not None and not self._task.done():
            self._task.cancel()
        self.generation += 1
        self.indexing = True
        self.columns = ColumnStage.PENDING if self.column_lineage else ColumnStage.OFF
        self._task = asyncio.create_task(self._run(self.generation))
        self.on_status()

    async def stop(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def wait(self) -> None:
        """Until the current run, if any, has finished (for tests)."""
        if self._task is not None:
            await asyncio.shield(self._task)

    def request_body(self) -> dict[str, Any]:
        return {
            "projectDir": str(self.project.root),
            "manifest": str(self.project.manifest_path),
            "catalog": str(self.project.catalog_path)
            if self.project.catalog_path.is_file()
            else None,
            "cacheDir": str(self.cache_dir),
            "columnLineage": self.column_lineage,
            "maxArtifactBytes": self.max_artifact_bytes,
        }

    async def _run(self, generation: int) -> None:
        started = time.perf_counter()
        if await self._from_cache(generation):
            logger.info(
                "Index run %d loaded the cached graph in %.2f s",
                generation,
                time.perf_counter() - started,
            )
            return
        cmd = worker.command(self.python, self.request_body())
        timeout = index_timeout((self.project.manifest_path, self.project.catalog_path))
        try:
            exit_ = await asyncio.wait_for(
                run_worker(
                    cmd,
                    lambda event: self._on_event(generation, event),
                    lambda line: logger.info("indexer: %s", line),
                ),
                timeout,
            )
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:  # run_worker killed it on the way out
            logger.warning(
                "Index run %d took longer than %.0f s and was stopped", generation, timeout
            )
            self._fail(
                generation, f"the indexer took longer than {timeout:.0f} s and was stopped", []
            )
            return
        except Exception as e:  # the interpreter could not start, or the output broke
            logger.exception("The indexer could not run")
            self._fail(generation, f"the indexer could not run: {type(e).__name__}: {e}", [])
            return
        if generation == self.generation and self._finished != generation:
            self._fail(generation, exit_.stopped("the indexer"), exit_.stderr_tail)
        logger.info("Index run %d took %.2f s", generation, time.perf_counter() - started)

    def _cached_snapshot(self) -> Path | None:
        """The full graph's snapshot for the current artifacts, if the cache has it."""
        manifest, catalog = self.project.manifest_path, self.project.catalog_path
        try:
            if not manifest.is_file():
                return None
            sizes = [p.stat().st_size for p in (manifest, catalog) if p.is_file()]
            if any(size > self.max_artifact_bytes for size in sizes):
                return None  # the indexer reports it
            key = snapshot_key(
                file_sha256(manifest),
                file_sha256(catalog) if catalog.is_file() else None,
                self.column_lineage,
            )
        except OSError:
            return None
        path = SnapshotCache(self.cache_dir).path(key)
        return path if path.is_file() else None

    async def _from_cache(self, generation: int) -> bool:
        """Load the full graph straight from the cache, without starting the indexer.

        The indexer would load the snapshot only to find it is current, and the server
        would then load it again: at 5,000 models that doubled the warm start.
        """
        path = await asyncio.to_thread(self._cached_snapshot)
        if path is None or generation != self.generation:
            return False
        self._release()
        try:
            graph = await asyncio.to_thread(load_frozen, path)
        except SnapshotError as e:
            logger.warning("Ignoring the cached snapshot %s: %s", path.name, e)
            path.unlink(missing_ok=True)
            return False
        if generation != self.generation:
            return True
        os.utime(path)  # most recently used, as SnapshotCache.get does
        self._finished = generation
        self.indexing = False
        self.columns = ColumnStage.DONE if self.column_lineage else ColumnStage.OFF
        event = {
            "status": "ok",
            "snapshot": str(path),
            "fromCache": True,
            "projectName": graph.project_name,
            "dbtVersion": graph.manifest.dbt_version if graph.manifest else None,
            "schemaVersion": graph.schema_version,
        }
        self._set(graph, IndexState.READY, event, None)
        return True

    def _release(self) -> None:
        """Drop the loaded graph before loading the next one. Python keeps the memory a
        process has used, so holding both would make their sum the server's size for the
        rest of the session (632 MB instead of 457 MB at 5,000 models). Requests made in
        the meantime are told the index is being updated."""
        if self.graph is not None:
            self.graph = None
            self.on_release()

    async def _on_event(self, generation: int, event: dict[str, Any]) -> None:
        if generation != self.generation:
            return
        kind = event.get("event")
        if kind == "failed":
            self._finished = generation
            self._fail(generation, f"the indexer failed: {event.get('message')}", [])
        elif kind == "model":
            await self._load(generation, event, ColumnStage.COMPUTING)
        elif kind == "done":
            self._finished = generation
            if event.get("status") == "ok":
                stage = ColumnStage.DONE if self.column_lineage else ColumnStage.OFF
                await self._load(generation, event, stage, final=True)
            else:
                self.indexing = False
                self._set(None, IndexState.UNKNOWN, event, _unknown_message(event))
        else:
            logger.warning("Ignoring unknown indexer event %.80r", kind)

    async def _load(
        self, generation: int, event: dict[str, Any], stage: ColumnStage, final: bool = False
    ) -> None:
        path = event.get("snapshot")
        try:
            if not isinstance(path, str):
                raise SnapshotError("the indexer reported no snapshot")
            self._release()
            graph = await asyncio.to_thread(load_frozen, path)
        except SnapshotError as e:
            self._fail(generation, f"the index could not be loaded: {e}", [])
            return
        if generation != self.generation:
            return
        if final:
            self.indexing = False
        self.columns = stage
        self._set(graph, IndexState.READY, event, None)

    def _fail(self, generation: int, message: str, details: list[str]) -> None:
        if generation != self.generation:
            return
        self._finished = generation
        self.indexing = False
        errors = [{"severity": "error", "message": line, "location": None} for line in details]
        self._set(None, IndexState.FAILED, {"errors": errors}, message)

    def _set(
        self,
        graph: MetadataGraph | None,
        state: IndexState,
        event: dict[str, Any],
        message: str | None,
    ) -> None:
        changed = graph is not self.graph
        self.graph = graph
        self.state = state
        self.message = message
        self.result = {k: v for k, v in event.items() if k not in ("event", "errors")}
        self.errors = list(event.get("errors") or [])
        self.indexed_at = iso_time(time.time())
        self.manifest_mtime = _mtime(self.project.manifest_path) if graph is not None else None
        if graph is None:
            self.columns = ColumnStage.OFF if not self.column_lineage else ColumnStage.PENDING
        if changed:
            self.on_graph()
        self.on_status()

    # Staleness

    async def refresh_staleness(self) -> None:
        """Rescan the source files against the manifest's modification time."""
        since = self.manifest_mtime
        if since is None:
            stale: set[str] = set()
        else:
            stale = set(await asyncio.to_thread(stale_files, self.project, since))
        if stale != self.stale:
            self.stale = stale
            self.on_status()

    def update_staleness(self, relatives: Iterable[str]) -> None:
        """Re-check the given source files, after file events."""
        stale = set(self.stale)
        for relative in relatives:
            if self.manifest_mtime is not None and _newer(
                self.project.root / relative, self.manifest_mtime
            ):
                stale.add(relative)
            else:
                stale.discard(relative)
        if stale != self.stale:
            self.stale = stale
            self.on_status()

    # Reporting

    def column_states(self) -> dict[str, int] | None:
        if self.graph is None:
            return None
        counts = Counter(s.state.value for s in self.graph.column_lineage.values())
        return {state: counts.get(state, 0) for state in ("resolved", "partial", "unknown")}


def _unknown_message(event: dict[str, Any]) -> str:
    errors = [
        e.get("message", "") for e in event.get("errors") or [] if e.get("severity") == "error"
    ]
    return errors[0] if errors else "the dbt artifacts cannot be trusted"
