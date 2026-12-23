"""A reader, run in a child process with a time limit and a memory limit (design section 11,
``readers.contract``; LP-id8).

The language server and the CLI both run readers here, so they read alike. The child is started
with ``command`` and runs ``main``: it looks the reader up by its tool in the registry, never by
module, so a request can only choose among the readers that exist; it writes what the reader read
to ``output``, in batches (``scan_file``), and reports, one JSON object a line,

    {"event": "read", "tool": ..., "path": ...}   or   {"event": "failed", "message": ...}

The parent reads the scan back with ``read_scan``, which keeps to ``MAX_SCAN_BYTES``. Why a read
gave nothing is said in the same words in both (``problem``, ``timed_out``, ``not_started``).
"""

from __future__ import annotations

import json
import logging
import os
import sys
import tempfile
import traceback
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, TextIO

from lineagepilot_core import children, limits
from lineagepilot_core.indexer import DEFAULT_MAX_ARTIFACT_BYTES
from lineagepilot_core.readers.common.scan_file import ScanError, ScanFile, write_scan
from lineagepilot_core.readers.contract import Reader

BOOTSTRAP = children.bootstrap(__name__)
# Beyond this a read is stopped, and the review says the files could not be read
SCAN_TIMEOUT_S = 120.0
# The scan is read into the parent, which has a memory budget: about 30 MB at 5,000 models
MAX_SCAN_BYTES = 128 * 2**20
# How many readers' child processes run at once (LP-aua). With every reader on at 5,000 models,
# three take no longer than all at once, as Dagster's read is the longest; two take a second
# longer (design section 11)
READS_AT_ONCE = 3


class ScanTooLarge(ValueError):
    pass


class ReadFailed(Exception):
    """A reader gave nothing, for the reason given: its words follow "<the files> could not be
    read: "."""

    def __init__(self, problem: str) -> None:
        super().__init__(problem)
        self.problem = problem


def request(
    reader: Reader,
    project_dir: str | Path,
    workspace: str | Path,
    paths: Sequence[str],
    manifest: str | Path | None,
    output: str | Path,
    max_artifact_bytes: int = DEFAULT_MAX_ARTIFACT_BYTES,
    settings: Mapping[str, str] | None = None,
    views: str | Path | None = None,
) -> dict[str, Any]:
    """What the child is asked: ``max_artifact_bytes`` sets its memory limit, as the indexer's,
    and ``settings`` are the reader's other settings, sent as they came (task 9.3). ``views`` is
    a folder the readers' children share, where each manifest is decoded once
    (``common.manifest_views``, LP-dbg)."""
    return {
        "tool": reader.tool,
        "projectDir": str(project_dir),
        "workspace": str(workspace),
        "paths": list(paths),
        "manifest": str(manifest) if manifest is not None else None,
        "output": str(output),
        "maxArtifactBytes": max_artifact_bytes,
        **({"settings": dict(settings)} if settings else {}),
        **({"manifestViews": str(views)} if views is not None else {}),
    }


def command(python: str, body: dict[str, Any]) -> list[str]:
    """How to start the child for a ``request``, with its memory limit."""
    return children.command(python, BOOTSTRAP, body)


# In the child ------------------------------------------------------------------------------


def main(body: dict[str, Any], out: TextIO | None = None) -> int:
    """Run the reader ``body`` names (``request``), and say how it went on ``out``."""
    out = out or sys.stdout
    logging.basicConfig(
        stream=sys.stderr, level=logging.INFO, format="%(levelname)s %(name)s: %(message)s"
    )

    def emit(event: dict[str, Any]) -> None:
        out.write(json.dumps(event) + "\n")
        out.flush()

    if body.get("memoryLimit"):
        how = limits.apply_in_child(int(body["memoryLimit"]))
        if how:
            logging.getLogger(__name__).info(
                "Memory limited to %.1f GB by %s", body["memoryLimit"] / 2**30, how
            )
    try:
        write_scan_for(body)
    except Exception as e:
        traceback.print_exc(file=sys.stderr)
        emit({"event": "failed", "message": f"{type(e).__name__}: {e}"})
        return 1
    emit({"event": "read", "tool": body["tool"], "path": body["output"]})
    return 0


def write_scan_for(body: dict[str, Any]) -> None:
    """Read, and write the scan to the request's ``output``."""
    from lineagepilot_core.readers.common import manifest_views
    from lineagepilot_core.readers.registry import reader  # the registry imports the readers

    manifest_views.keep_in(body.get("manifestViews"))
    chosen = reader(body["tool"])
    arguments = (body["projectDir"], body["workspace"], body["paths"])
    settings = body.get("settings")
    # Only a reader that declares settings takes them (readers.contract)
    if getattr(chosen, "settings", ()) and isinstance(settings, dict):
        scan = chosen.read(*arguments, body.get("manifest"), settings=settings)
    else:
        scan = chosen.read(*arguments, body.get("manifest"))
    output = Path(body["output"])
    output.parent.mkdir(parents=True, exist_ok=True)
    # In batches, which the parent decodes one at a time as it links them (LP-ey9)
    write_scan(scan, output)


# In the parent -----------------------------------------------------------------------------


def timed_out(seconds: float) -> str:
    return f"reading them took longer than {seconds:.0f} s"


def not_started(error: OSError) -> str:
    return f"the reader could not start: {error}"


def problem(ended: children.ChildExit, found: Mapping[str, Any], output: Path) -> str | None:
    """Why a child that ended gave no scan, from how it ended and what it last reported; None
    when its scan is there to be read."""
    if ended.over_memory:
        return ended.stopped("the reader")
    if found.get("event") != "read":
        return str(found.get("message") or f"the reader stopped ({ended.returncode})")
    try:
        _check_size(output)
    except (ScanTooLarge, OSError) as e:
        return f"the scan could not be read: {unreadable(e)}"
    return None


def unreadable(error: BaseException) -> str:
    """Why a scan could not be read: what a scan's own error says, or what the operating
    system's says, without the path. Anything else is a bug, logged where it is caught, and this
    gives only its type (LP-q9h)."""
    if isinstance(error, (ScanTooLarge, ScanError)):
        return str(error)
    if isinstance(error, OSError) and error.strerror:
        return error.strerror
    return type(error).__name__


def read_scan(path: Path) -> ScanFile:
    """A scan, from its file: ``ScanTooLarge``, ``OSError`` or ``ScanError`` if it cannot be
    read. Only its header is decoded here; each list is decoded a batch at a time, as the linker
    takes its records, and a batch that cannot be is a ``ScanError`` then (LP-ey9)."""
    with path.open("rb") as f:
        size = os.fstat(f.fileno()).st_size
        if size > MAX_SCAN_BYTES:
            raise ScanTooLarge(f"it is over {MAX_SCAN_BYTES // 2**20} MB")
        # What fstat said, and one more to see it grew: a read of the cap would allocate it
        data = f.read(size + 1)
    if len(data) > size:
        raise ScanTooLarge("it changed while it was read")
    return ScanFile(data)


def _check_size(path: Path) -> None:
    if path.stat().st_size > MAX_SCAN_BYTES:
        raise ScanTooLarge(f"it is over {MAX_SCAN_BYTES // 2**20} MB")


def read(
    reader: Reader,
    project_dir: str | Path,
    workspace: str | Path,
    paths: Sequence[str],
    manifest: str | Path | None,
    *,
    max_artifact_bytes: int = DEFAULT_MAX_ARTIFACT_BYTES,
    settings: Mapping[str, str] | None = None,
    python: str | None = None,
    on_stderr: Callable[[str], None] | None = None,
    views: str | Path | None = None,
) -> ScanFile:
    """Run a reader in a child and return its scan, for the CLI: ``ReadFailed`` if it gave none.
    The language server runs the same child on its event loop (``lineagepilot_lsp.readers``).
    ``views``, shared by the readers read together, has each manifest decoded once."""
    # On Windows a child just killed may still hold its scan for a moment: what is left is the
    # system's to clean, and the read's failure is said, not an error deleting it
    with tempfile.TemporaryDirectory(
        prefix="lineagepilot-", ignore_cleanup_errors=True
    ) as directory:
        output = Path(directory) / "scan.json"
        body = request(
            reader,
            project_dir,
            workspace,
            paths,
            manifest,
            output,
            max_artifact_bytes,
            settings,
            views,
        )
        try:
            ended, events = children.run(
                command(python or children.interpreter(), body), SCAN_TIMEOUT_S, on_stderr
            )
        except TimeoutError:
            raise ReadFailed(timed_out(SCAN_TIMEOUT_S)) from None
        except OSError as e:
            raise ReadFailed(not_started(e)) from None
        found: dict[str, Any] = {}
        for event in events:
            found.update(event)
        why = problem(ended, found, output)
        if why is not None:
            raise ReadFailed(why)
        try:
            return read_scan(output)
        except (ScanTooLarge, ScanError, OSError) as e:
            raise ReadFailed(f"the scan could not be read: {unreadable(e)}") from None
