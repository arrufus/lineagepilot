"""Child processes that read the workspace (design section 11; LP-SEC-05, LP-id8).

What the workspace holds is untrusted, and reading it can cost a lot: parsing 5,000 models peaks
near 1 GB (spike S2). So the language server indexes the project, reads each reader's files and
reads a baseline manifest in child processes, and the CLI reads each reader's files in one too.
Each child is started the same way:

    python -I -c BOOTSTRAP <the parent's sys.path as JSON> <request as JSON>

``-I`` keeps the workspace, the user site-packages and PYTHON* variables off the path, and the
parent's own path (bundled/libs first) is then restored exactly. The request carries the child's
memory limit (``limits``): the child applies it to itself where it can, and the parent watches the
child's memory everywhere. The child reports on stdout, one JSON object a line, and logs to stderr.

The language server runs children on its event loop (``lineagepilot_lsp.indexing``); the CLI
runs them here, with ``run``.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import threading
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core import limits
from lineagepilot_core.indexer import DEFAULT_MAX_ARTIFACT_BYTES

logger = logging.getLogger(__name__)

# The lines of a child's stderr kept, to say why it failed
STDERR_KEPT = 20
# How long to wait, after killing a child, for its output to close. A process the child started
# holds it open until it ends, and the uv launcher on Windows starts the real interpreter as one
# (``interpreter``): a kill must not wait for it (LP-7t7)
KILL_WAIT_S = 5.0


def bootstrap(module: str) -> str:
    """The code a child runs: ``module``'s ``main``, given the request, on the parent's path."""
    return (
        "import json, sys; sys.path[:] = json.loads(sys.argv[1]); "
        f"from {module} import main; sys.exit(main(json.loads(sys.argv[2])))"
    )


def interpreter() -> str:
    """The interpreter to run a child with.

    On Windows a virtual environment's python.exe is a launcher that starts the real interpreter
    as a child, so killing it (when a re-index cancels a run, or a child goes past its limit)
    would leave the real one running. A child is given its import path explicitly, so it can run
    on the base interpreter directly.
    """
    base = getattr(sys, "_base_executable", None)
    if sys.platform == "win32" and base and base != sys.executable and os.path.isfile(base):
        return base
    return sys.executable


def command(python: str, code: str, request: dict[str, Any]) -> list[str]:
    """How to start a child that runs ``code`` (``bootstrap``) for ``request``, with the memory
    limit for the artifact size it carries (``limits.memory_limit``)."""
    size = request.get("maxArtifactBytes", DEFAULT_MAX_ARTIFACT_BYTES)
    request = {"memoryLimit": limits.memory_limit(size), **request}
    return [python, "-I", "-c", code, json.dumps(sys.path), json.dumps(request)]


def memory_limit_of(cmd: list[str]) -> int | None:
    """The memory limit ``command`` put in a command line, for the parent to watch."""
    if len(cmd) != 6 or cmd[1:3] != ["-I", "-c"]:
        return None
    try:
        limit = json.loads(cmd[5]).get("memoryLimit")
    except (ValueError, AttributeError):
        return None
    return limit if isinstance(limit, int) and limit > 0 else None


@dataclass
class ChildExit:
    returncode: int | None
    stderr_tail: list[str] = field(default_factory=list)
    # The parent stopped it for using more memory than its limit
    over_memory: int | None = None

    def stopped(self, what: str) -> str:
        """Why a child gave no result, for a message."""
        if self.over_memory:
            return (
                f"{what} used more than {self.over_memory / 2**30:.1f} GB of memory and was stopped"
            )
        detail = f" (exit code {self.returncode})" if self.returncode else ""
        return f"{what} stopped without a result{detail}"


def run(
    cmd: list[str], timeout: float, on_stderr: Callable[[str], None] | None = None
) -> tuple[ChildExit, list[dict[str, Any]]]:
    """Run a child to its end, and return how it ended with the events it reported.

    It is stopped past the memory limit its command carries (``command``), and past ``timeout``
    seconds, when ``TimeoutError`` is raised. ``OSError`` if it cannot start.
    """
    proc = subprocess.Popen(
        cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    limit = memory_limit_of(cmd)
    exceeded: list[int] = []
    done = threading.Event()
    watch = None
    if limit:
        watch = threading.Thread(
            target=_watch_memory, args=(proc, limit, exceeded, done), daemon=True
        )
        watch.start()
    try:
        out, err = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        raise TimeoutError(f"the child took longer than {timeout:.0f} s") from None
    finally:
        done.set()
        if proc.poll() is None:
            proc.kill()
            reap(proc)
        if watch is not None:
            watch.join()
    tail: deque[str] = deque(maxlen=STDERR_KEPT)
    for line in err.decode("utf-8", errors="replace").splitlines():
        tail.append(line.rstrip())
        if on_stderr:
            on_stderr(line.rstrip())
    events = []
    for raw in out.splitlines():
        try:
            event = json.loads(raw)
        except ValueError:
            logger.warning("Ignoring child output that is not JSON: %.200r", raw)
            continue
        if isinstance(event, dict):
            events.append(event)
    return ChildExit(proc.returncode, list(tail), exceeded[0] if exceeded else None), events


def reap(proc: subprocess.Popen[bytes]) -> None:
    """Wait for a killed child, but not past ``KILL_WAIT_S`` for its output to close, which a
    process it started may hold open (LP-7t7)."""
    try:
        proc.communicate(timeout=KILL_WAIT_S)
    except subprocess.TimeoutExpired:
        logger.warning("A process the killed child started still holds its output; not waiting")
        if os.name == "nt":
            # On Windows communicate reads each pipe on a thread of its own, and closing a pipe
            # that a thread is reading waits for the read to end, which is when the process
            # that holds it ends. Those threads close the pipes then (LP-lsvo)
            return
        for pipe in (proc.stdout, proc.stderr):
            if pipe is not None:
                pipe.close()


def _watch_memory(
    proc: subprocess.Popen[bytes], limit: int, exceeded: list[int], done: threading.Event
) -> None:
    watch = limits.MemoryWatch(proc.pid, limit, lambda: proc.poll() is None)
    while (reading := watch.read()) is limits.Reading.AGAIN:
        if done.wait(limits.MEMORY_POLL_S):
            return
    if reading is limits.Reading.OVER:
        exceeded.append(limit)
        proc.kill()
