"""Running a reader, in a child process like the index (tasks 5.3 and 7.3, design section 11).

One runner per reader (``lineagepilot_core.readers.registry``), the same for every tool. A read
depends on the manifest, whose selectors it may evaluate, and on the tool's files, so it has its
own lifecycle. It is applied on top of whichever graph is loaded: a DAG file changes far more often
than the manifest, and re-indexing column lineage for it would take seconds at best. A read has
no budget of its own on the event loop: at 5,000 models reading the manifest takes a second or two,
which is why it is a child process, with a time limit and a memory limit, and the graph answers
meanwhile, saying the files are still being read. The child is the CLI's too
(``lineagepilot_core.readers.child``, LP-id8): only how it is waited for is the server's.

The readers share a limit on how many of their child processes run at once (LP-aua): each walks
the workspace, and Airflow's and Dagster's each decode the manifest, about 750 MB at 5,000 models.
A reader waiting for its turn is still reading, as the status says. Their children share a folder
of the manifest's views, so it is decoded once for all of them (``common.manifest_views``).

A scan is kept between starts when the server has a storage folder (LP-dbg): under a name made
from what it was read from, the request, the manifest, the readers' code and the workspace's stamp
(``common.stamp``), taken before it was read. A reader starting finds the scan kept under the name
it would read now, and takes it, without a child. Files that change make the name another. A
reader's files changing or **Re-index Lineage** delete it, and a scan that cannot be linked is
deleted, or read again once if it was taken as it was kept.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import time
from collections.abc import Awaitable, Callable
from enum import Enum
from pathlib import Path
from typing import Any

from lineagepilot_core import children
from lineagepilot_core.indexer import DEFAULT_MAX_ARTIFACT_BYTES
from lineagepilot_core.readers import child
from lineagepilot_core.readers.common.stamp import Stamps, code_stamp
from lineagepilot_core.readers.contract import Reader

from lineagepilot_lsp import indexing
from lineagepilot_lsp.project import DbtProject

logger = logging.getLogger(__name__)

# A scan kept between starts is named after what it was read from (LP-dbg)
KEPT = "kept-"


class ReaderStage(str, Enum):
    PENDING = "pending"  # no scan has started
    SCANNING = "scanning"
    DONE = "done"
    FAILED = "failed"


class ReaderRunner:
    """Reads one tool's files for one project, and holds the result until it is linked.

    The result is held as the file the reader wrote, and the server decodes it as it links it,
    a batch at a time (``read_scan``): decoded, a scan takes 4 to 6 times its size, and the
    readers finish together, while the server links one scan at a time (LP-8as, LP-ey9).
    """

    def __init__(
        self,
        reader: Reader,
        project: DbtProject,
        workspace: Path,
        paths: list[str],
        directory: Path,
        on_change: Callable[[], None],
        python: str | None = None,
        settings: dict[str, str] | None = None,
        max_artifact_bytes: int = DEFAULT_MAX_ARTIFACT_BYTES,
        turns: asyncio.Semaphore | None = None,
        stamp: Callable[[], Awaitable[Stamps | None]] | None = None,
        views: Path | None = None,
    ) -> None:
        self.reader = reader
        # The reader's other settings, sent to its child process as they came (task 9.3)
        self.settings = dict(settings or {})
        self.project = project
        self.workspace = workspace
        self.paths = paths
        self.directory = directory
        self.on_change = on_change
        self.python = python or children.interpreter()
        # The user's artifact size limit, from which the child's memory limit is set, as the
        # indexer's is (limits.memory_limit)
        self.max_artifact_bytes = max_artifact_bytes
        # Shared by the readers: a child process starts only with a turn (LP-aua)
        self.turns = turns
        # The workspace's stamps, when scans are kept between starts, and the folder where the
        # children decode each manifest once (LP-dbg)
        self.stamp = stamp
        self.views = views
        self.stage = ReaderStage.PENDING
        self.message: str | None = None
        self.generation = 0
        self.scan: Path | None = None  # the scan's file
        # Whether it was taken as it was kept from an earlier read, with no child (LP-dbg)
        self.taken = False
        # The folders that hold the files its last scan linked read, and the folders above them
        self.folders: frozenset[str] = frozenset()
        self.manifest_key: str | None = None
        # When the last scan kept was read, and when a scan was last stopped (for the log)
        self.read_at: float | None = None
        self._stopped_at: float | None = None
        self._task: asyncio.Task[None] | None = None

    def current_for(self, key: str | None) -> bool:
        """Whether the last scan is finished and read this manifest."""
        return self.stage is ReaderStage.DONE and self.manifest_key == key

    def scanning_for(self, key: str | None) -> bool:
        return self.stage is ReaderStage.SCANNING and self.manifest_key == key

    def release(self) -> None:
        """Nothing more is coming that needs this scan: its file is deleted, unless it is kept
        for the next start. If the graph is replaced, a new scan takes a second or two."""
        if not _is_kept(self.scan):
            _delete(self.scan)
        self.scan = None
        self.manifest_key = None
        self.taken = False

    def fail(self, message: str) -> None:
        """The scan was read, but linking it failed: hold nothing more, keep nothing, and say
        why. A scan taken as it was kept is read again instead, once."""
        if self.taken:
            key = self.manifest_key
            logger.warning(
                "%s: the scan kept could not be used: %s", sentence(self.reader.files), message
            )
            self.invalidate()
            self.start(key)
            return
        self.stage, self.message = ReaderStage.FAILED, message
        self._drop()

    def invalidate(self) -> None:
        """The reader's files may have changed: neither the scan held nor the one kept counts."""
        self._drop()
        self._forget_kept()

    def _drop(self) -> None:
        _delete(self.scan)
        self.scan = None
        self.manifest_key = None
        self.taken = False

    def _forget_kept(self, but: Path | None = None) -> None:
        with contextlib.suppress(OSError):
            for path in self.directory.glob(f"{KEPT}*.json"):
                if path != but:
                    _delete(path)

    def start(self, key: str | None) -> None:
        """Start a scan now, cancelling any in progress."""
        if self._task is not None and not self._task.done():
            self._stopped_at = time.perf_counter()
            self._task.cancel()
        self.generation += 1
        self.stage = ReaderStage.SCANNING
        self.message = None
        self.manifest_key = key
        self._task = asyncio.create_task(self._run(self.generation))

    async def stop(self) -> None:
        """Stop a scan in progress, and delete the scan's file (the server is stopping)."""
        if self._task is not None and not self._task.done():
            self._stopped_at = time.perf_counter()
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            except Exception:  # the scan's own failure must not keep the server from stopping
                logger.exception("A reader failed as it was stopped")
        if not _is_kept(self.scan):
            _delete(self.scan)
        self.scan = None
        self.taken = False

    async def wait(self) -> None:
        """Until the current scan, if any, has finished (for tests)."""
        if self._task is not None:
            await asyncio.shield(self._task)

    def request_body(self, output: Path) -> dict[str, Any]:
        return child.request(
            self.reader,
            self.project.root,
            self.workspace,
            self.paths,
            self.project.manifest_path,
            output,
            self.max_artifact_bytes,
            self.settings,
            self.views,
        )

    async def kept_name(self, manifest_key: str | None) -> Path | None:
        """Where the scan read now is kept between starts: a name made from what it is read
        from. None if scans are not kept, or the workspace cannot be stamped."""
        if self.stamp is None:
            return None
        stamps = await self.stamp()
        if stamps is None:
            return None
        body = self.request_body(self.directory / "scan.json")
        for where in ("output", "manifestViews"):  # where it is written is not what it is of
            body.pop(where, None)
        what = {
            "code": await asyncio.to_thread(code_stamp),
            "python": self.python,
            "request": body,
            "manifest": manifest_key,
            "workspace": stamps.of(self.reader.tool),
        }
        digest = hashlib.sha256(json.dumps(what, sort_keys=True).encode()).hexdigest()
        return self.directory / f"{KEPT}{digest}.json"

    async def _run(self, generation: int) -> None:
        asked = time.perf_counter()
        name = await self.kept_name(self.manifest_key)
        if name is not None and await asyncio.to_thread(name.is_file):
            if generation != self.generation:
                return
            if self.scan != name:
                _delete(self.scan)
            self.stage, self.scan, self.taken = ReaderStage.DONE, name, True
            self.read_at = time.perf_counter()
            logger.info(
                "%s: read %d took the scan kept from an earlier read, in %.2f s",
                sentence(self.reader.files),
                generation,
                self.read_at - asked,
            )
            self.on_change()
            return
        # The stamp is the server's to log: what is said here is the read, and its turn
        await self._read(generation, time.perf_counter(), name)

    async def _read(self, generation: int, asked: float, name: Path | None) -> None:
        output = self.directory / f"scan-{generation}.json"
        found: dict[str, Any] = {}

        async def on_event(event: dict[str, Any]) -> None:
            found.update(event)

        problem = None
        command = child.command(self.python, self.request_body(output))
        kept = stopped = False
        began: float | None = None  # when its child started, once it had a turn
        try:
            try:
                # The time limit is the child's own: waiting for a turn does not count
                async with self.turns or contextlib.nullcontext():
                    began = time.perf_counter()
                    exit_ = await asyncio.wait_for(
                        indexing.run_worker(command, on_event), child.SCAN_TIMEOUT_S
                    )
            except asyncio.TimeoutError:
                problem = child.timed_out(child.SCAN_TIMEOUT_S)
            except OSError as e:
                problem = child.not_started(e)
            else:
                problem = child.problem(exit_, found, output)
            if generation != self.generation:
                return
            if problem is not None:
                logger.warning("%s could not be read: %s", sentence(self.reader.files), problem)
                self._drop()  # the last scan is out of date too
                self.stage, self.message = ReaderStage.FAILED, problem
            else:
                scan = output if name is None else _kept_as(output, name)
                if self.scan != scan:
                    _delete(self.scan)
                if scan == name:
                    self._forget_kept(but=name)  # the files changed since those were read
                self.stage, self.scan, kept = ReaderStage.DONE, scan, True
                self.taken = False
                self.read_at = time.perf_counter()
        except asyncio.CancelledError:
            stopped = True
            raise
        finally:
            if not kept:
                _delete(output)
            self._log_read(generation, asked, began, stopped)
        self.on_change()

    def _log_read(self, generation: int, asked: float, began: float | None, stopped: bool) -> None:
        """How long a read took, and how much of it was waiting for a turn (LP-l21)."""
        now = time.perf_counter()
        files = sentence(self.reader.files)
        waited = (began if began is not None else now) - asked
        if not stopped:
            logger.info(
                "%s: read %d took %.2f s, after %.2f s waiting for a turn",
                files,
                generation,
                now - asked - waited,
                waited,
            )
            return
        # A child is killed, and the process waited for, before its turn is given up
        stopping = now - self._stopped_at if self._stopped_at is not None else 0.0
        logger.info(
            "%s: read %d was stopped %s, and took %.2f s to stop",
            files,
            generation,
            "as it waited for a turn"
            if began is None
            else f"after {now - began - stopping:.2f} s, and {waited:.2f} s waiting for a turn",
            stopping,
        )


def sentence(text: str) -> str:
    """``text`` to begin a sentence. ``str.capitalize`` lowercases the rest: "The dag files"."""
    return text[:1].upper() + text[1:]


def _is_kept(path: Path | None) -> bool:
    return path is not None and path.name.startswith(KEPT)


def _kept_as(output: Path, name: Path) -> Path:
    """The scan, renamed to be kept: where it is if that fails, for this start only."""
    try:
        os.replace(output, name)
    except OSError as e:
        logger.warning("A scan could not be kept: %s", e.strerror or type(e).__name__)
        return output
    return name


def _delete(path: Path | None) -> None:
    # On Windows a file still open cannot be deleted: an error here would escape stop() and
    # stall shutdown
    if path is not None:
        with contextlib.suppress(OSError):
            path.unlink(missing_ok=True)
