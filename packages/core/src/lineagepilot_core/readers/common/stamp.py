"""What a reader's scan was read from, so that a scan kept between the language server's starts is
used only while it still is (LP-dbg).

A reader reads more than its own files: the modules a DAG file imports, the SQL a task runs, each
dbt project's files and manifest, the annotation file, and whether a folder has a ``.git``. The
editor reports changes to only some of these, and only while the server runs. So a stamp is
conservative. One walk of the workspace gives each reader's: its own files (those it ``owns``),
and every file no reader owns, by path, size and modification time. A file a reader owns counts
for that reader alone, so a DAG file edited makes Airflow's stamp another and leaves Looker's, as
the server reads only the readers that own a changed file again (LP-3wq).

Left out:

- the folders no reader walks (``SKIP_SCAN_DIRS`` and hidden folders, but for ``READ_HIDDEN``,
  which readers read by name). Each is still stamped as being there, and a ``target`` folder's
  ``manifest.json`` with it;
- in ``own_only``, the dbt project's models, seeds, tests and the like, a file that no reader
  owns: readers take the project from its manifest, which a stamp is kept with, and the server
  reads no reader again for them;
- files the system writes as a folder is looked at.

A scan is kept with the stamp taken before it was read, so a file changed while it was read makes
it someone else's.
"""

from __future__ import annotations

import functools
import hashlib
import os
import stat
import sys
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from lineagepilot_core import __version__
from lineagepilot_core.readers.common.folders import SKIP_SCAN_DIRS, in_folders
from lineagepilot_core.readers.common.safe_io import walk_inside

# The stamp's layout: a change to it makes every scan kept before it someone else's
FORMAT = 1
# Hidden folders a reader reads by name: GitHub Actions' workflows and actions, and the
# annotation file
READ_HIDDEN = frozenset({".github", ".lineagepilot"})
# Files no reader reads that the system writes as a folder is looked at
IGNORED_FILES = frozenset({".DS_Store", "Thumbs.db", "desktop.ini"})
# Past this many files and folders, a workspace is not stamped and no scan of it is kept: the
# walk would take a second or more, before every read. 12,463 files take 0.13-0.17 s
MAX_ENTRIES = 100_000


@dataclass(frozen=True)
class Stamps:
    """One walk's stamps: what no reader owns, and each reader's own files."""

    shared: str
    own: Mapping[str, str]

    def of(self, tool: str) -> str:
        """The stamp of what ``tool``'s reader may read."""
        return hashlib.sha256(f"{self.shared}\0{self.own.get(tool, '')}".encode()).hexdigest()


def workspace_stamps(
    workspace: str | Path,
    owners: Callable[[str], Iterable[str]] = lambda relative: (),
    files: Iterable[str | Path] = (),
    leave_out: Iterable[str | Path] = (),
    own_only: Iterable[str] = (),
) -> Stamps | None:
    """The stamps of ``workspace``: ``owners`` gives the tools whose readers own a file, by its
    path relative to the workspace. ``files`` outside it (the manifest the server chose) count
    for every reader, the folders in ``leave_out`` (where scans are kept) for none, and a file in
    the folders of ``own_only``, relative to the workspace, only for the readers that own it.
    None if the workspace is too large to stamp, or cannot be read."""
    root = os.path.realpath(workspace)
    skipped = {os.path.realpath(p) for p in leave_out}
    owned_only = [f for f in own_only if f]
    shared = hashlib.sha256(f"{FORMAT}\0{root}\0".encode("utf-8", "surrogatepass"))
    own: dict[str, Any] = {}  # each tool's digest
    entries = 0
    try:
        for dirpath, dirnames, filenames in walk_inside(root, root):
            entries += len(dirnames) + len(filenames)
            if entries > MAX_ENTRIES:
                return None
            relative = os.path.relpath(dirpath, root).replace(os.sep, "/")
            prefix = "" if relative == "." else f"{relative}/"
            walked = []
            for name in sorted(dirnames):
                full = os.path.join(dirpath, name)
                if full in skipped:
                    continue
                if name in SKIP_SCAN_DIRS or (name.startswith(".") and name not in READ_HIDDEN):
                    _add(shared, f"D\0{prefix}{name}\n")
                    if name == "target":
                        _add(shared, _file(os.path.join(full, "manifest.json"), f"{prefix}{name}/"))
                    continue
                walked.append(name)
            dirnames[:] = walked
            for name in sorted(filenames):
                if name in IGNORED_FILES:
                    continue
                path = f"{prefix}{name}"
                tools = sorted(set(owners(path)))
                if not tools and owned_only and in_folders(path, owned_only):
                    continue
                line = _file(os.path.join(dirpath, name), prefix)
                if not tools:
                    _add(shared, line)
                for tool in tools:
                    _add(own.setdefault(tool, hashlib.sha256()), line)
    except (OSError, ValueError):
        return None
    for path in sorted(str(p) for p in files):
        _add(shared, _file(path, "\0outside\0"))
    return Stamps(shared.hexdigest(), {tool: h.hexdigest() for tool, h in own.items()})


def _add(digest: Any, line: str) -> None:
    digest.update(line.encode("utf-8", "surrogatepass"))


def _file(path: str, prefix: str) -> str:
    """A file's line: its name, size and modification time, or that it is not there. A link is
    stamped by where it leads, never followed: on Windows, following one to ``//host/share``
    opens a connection to that host with the user's credentials (LP-SEC-03). What it leads to in
    the workspace is stamped as itself."""
    name = os.path.basename(path)
    try:
        st = os.lstat(path)
    except (OSError, ValueError):
        return f"N\0{prefix}{name}\n"
    if stat.S_ISLNK(st.st_mode):
        try:
            return f"L\0{prefix}{name}\0{os.readlink(path)}\n"
        except (OSError, ValueError):
            return f"L\0{prefix}{name}\n"
    return f"F\0{prefix}{name}\0{st.st_size}\0{st.st_mtime_ns}\n"


@functools.lru_cache(maxsize=1)
def code_stamp() -> str:
    """The readers' code as it is installed: the core's version, and each of its files' size and
    modification time, so a scan kept by another build is not used. Taken once a process."""
    package = Path(__file__).resolve().parents[2]
    digest = hashlib.sha256(f"{FORMAT}\0{__version__}\0{sys.version}\0".encode())
    for path in sorted(package.rglob("*.py")):
        try:
            st = path.stat()
        except OSError:
            continue
        line = f"{path.relative_to(package).as_posix()}\0{st.st_size}\0{st.st_mtime_ns}\n"
        digest.update(line.encode("utf-8", "surrogatepass"))
    return digest.hexdigest()
