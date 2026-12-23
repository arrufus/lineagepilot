"""What the server watches, and what each change means (tasks 2.1 and 7.3).

The editor watches the files (``workspace/didChangeWatchedFiles``, registered by the
server), so the server holds no file-system watchers of its own. Changes are grouped
by kind and debounced, because dbt writes several artifacts in a row:

- **artifacts**: ``target/manifest.json`` and ``catalog.json``; re-index.
- **project**: ``dbt_project.yml``; re-read the project, re-index if its paths moved, and read
  every reader again, as they read its ``flags:`` (LP-qd5l).
- **sources**: files dbt reads to build the manifest; update the staleness warning.
- **rules**: ``.lineagepilot/rules.yml``; re-run the rules.
- **readers**: each reader's files, found by its globs (the Airflow DAG folders' Python files), and
  the annotation file, ``.lineagepilot/lineage.yml`` or ``.lineagepilot/airflow.yml``, which
  every reader reads; read them again. A file is read again by the readers that own it, and the
  annotation file by all of them. So is every project's ``selectors.yml``, by which the readers
  run its YAML selectors, and every other project's ``dbt_project.yml`` in the workspace
  (LP-qd5l). A module a DAG file imports from elsewhere is not watched:
  **Reindex** picks that up.
- **the folders read**: each folder that holds a file a reader read, each folder above it, and
  what is created or deleted in them and at the workspace's root. The editor reports a deleted
  or renamed folder as one event, for the folder alone, and only to a watcher whose glob matches
  the folder itself, so a reader's globs never see it (LP-3wq). On Linux it may report a new
  folder and miss the files written into it at once, as a checkout writes them (LP-4uf). A
  deleted folder is read again by the readers that read a file in it; a new one by the readers
  whose folders it is in, if it is in a folder they read files in, or at the root.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from enum import Enum
from pathlib import Path

from lineagepilot_core.parsers.data_flow_annotations import ANNOTATION_FILES
from lineagepilot_core.readers.common.folders import SKIP_SCAN_DIRS, in_folders
from lineagepilot_core.readers.registry import reader
from lsprotocol import types

from lineagepilot_lsp.project import PROJECT_FILE, DbtProject, relative_to

RULES_FILE = ".lineagepilot/rules.yml"
# Beside each dbt_project.yml: dbt runs a YAML selector by it, and so do the readers (LP-pwr6)
SELECTORS_FILE = "selectors.yml"
# A change that every reader reads again for: the annotation file
ALL_READERS = "*"
# The most folders read that are watched, the shallowest first: the editor matches every file
# event in the workspace against their pattern
MAX_WATCHED_FOLDERS = 2_000
# The editor's globs have no escape, so a folder with one of these in its name is not watched
GLOB_CHARACTERS = frozenset("*?[]{},")


class Change(str, Enum):
    ARTIFACTS = "artifacts"
    PROJECT = "project"
    SOURCES = "sources"
    RULES = "rules"
    READERS = "readers"


# The paths setting of each reader, by tool
ReaderPaths = Mapping[str, Sequence[str]]


def watchers(
    project: DbtProject, workspace: Path | None, readers: ReaderPaths
) -> list[types.FileSystemWatcher]:
    """File-system watchers to register with the client."""
    root = project.root.as_uri()
    patterns = [
        f"{project.target_path}/{{manifest,catalog}}.json",
        PROJECT_FILE,
        SELECTORS_FILE,
        RULES_FILE,
        *ANNOTATION_FILES,
        *(f"{p}/**" if p != "." else "**/*.{sql,yml,yaml,py,csv,md}" for p in project.source_paths),
    ]
    found = [
        types.FileSystemWatcher(glob_pattern=types.RelativePattern(base_uri=root, pattern=p))
        for p in patterns
    ]
    if workspace is not None:
        # Every project's files that the readers read, wherever it is in the workspace (LP-qd5l)
        project_files = f"**/{{{PROJECT_FILE},{SELECTORS_FILE}}}"
        found += [
            types.FileSystemWatcher(
                glob_pattern=types.RelativePattern(base_uri=workspace.as_uri(), pattern=pattern)
            )
            for pattern in [
                project_files,
                *(p for tool, paths in readers.items() for p in reader(tool).watch_globs(paths)),
            ]
        ]
    return found


def folders_of(files: Iterable[str]) -> frozenset[str]:
    """Each folder that holds one of these files, relative to the workspace, and each folder
    above it: deleting any of them deletes the file."""
    found: set[str] = set()
    for relative in files:
        folder = relative.rpartition("/")[0]
        while folder and folder not in found:  # a folder found already has its parents
            found.add(folder)
            folder = folder.rpartition("/")[0]
    return frozenset(found)


def folder_watchers(workspace: Path, folders: Iterable[str]) -> list[types.FileSystemWatcher]:
    """One watcher for what is created or deleted in the folders the readers read files in, and
    at the workspace's root: each folder read is in the one above it, or at the root. Not for
    changes: a folder's own are not its files'. One pattern of them all, since the editor watches
    the workspace again for each pattern with a ``/`` in it."""
    wanted = sorted(
        (f for f in folders if f and not GLOB_CHARACTERS.intersection(f)),
        key=lambda f: (f.count("/"), f),
    )[:MAX_WATCHED_FOLDERS]
    if not wanted:
        return []
    pattern = "{" + ",".join(["*", *(f"{f}/*" for f in wanted)]) + "}"
    return [
        types.FileSystemWatcher(
            glob_pattern=types.RelativePattern(base_uri=workspace.as_uri(), pattern=pattern),
            kind=types.WatchKind.Create | types.WatchKind.Delete,
        )
    ]


def classify(
    project: DbtProject,
    workspace: Path | None,
    readers: ReaderPaths,
    path: Path,
    folders: Mapping[str, Collection[str]] | None = None,
    created: bool = False,
) -> tuple[Change, list[str]] | None:
    """The kind of a changed file, and what the debouncer collects for it: its path relative to
    the project, or for a reader's file, the tools of the readers to read again.

    A file is read again by every reader that owns it, and the annotation file by all of them
    (``ALL_READERS``). ``folders``, given when the path was created or deleted, are the folders
    each reader read files in: such a path is read again by the readers that read a file in it.
    A new folder in one of them, or at the root, is read again by the readers whose folders it
    is in, since its files may not be reported.
    """
    if _a_projects_file(project, workspace, path):
        return (Change.READERS, sorted(readers)) if readers else None
    relative = project.relative(path)
    if relative is not None:
        if relative in (
            f"{project.target_path}/manifest.json",
            f"{project.target_path}/catalog.json",
        ):
            return Change.ARTIFACTS, [relative]
        if relative == RULES_FILE:
            return Change.RULES, [relative]
        if relative in ANNOTATION_FILES:
            return Change.READERS, [ALL_READERS]
        if relative == PROJECT_FILE:
            return Change.PROJECT, [relative]
        if project.is_source_file(relative) and not relative.startswith(f"{project.target_path}/"):
            return Change.SOURCES, [relative]
    if workspace is not None:
        in_workspace = relative_to(path, workspace)
        if in_workspace is None:
            return None
        read = folders or {}
        owners = [
            tool
            for tool, paths in readers.items()
            if reader(tool).owns(in_workspace, paths) or in_workspace in read.get(tool, ())
        ]
        if not owners and created and folders is not None:
            owners = _new_folder_owners(workspace, readers, read, in_workspace)
        if owners:
            return Change.READERS, owners
    return None


def _a_projects_file(project: DbtProject, workspace: Path | None, path: Path) -> bool:
    """Whether ``path`` is a dbt project's file that every reader reads, and that is not the
    project's own ``dbt_project.yml``: its ``selectors.yml``, or another project's
    ``dbt_project.yml`` in the workspace, out of the folders no reader walks (LP-qd5l)."""
    if path.name not in (PROJECT_FILE, SELECTORS_FILE):
        return False
    if project.relative(path) == SELECTORS_FILE:
        return True
    inside = relative_to(path, workspace) if workspace is not None else None
    if inside is None or project.relative(path) == PROJECT_FILE:
        return False
    if any(part in SKIP_SCAN_DIRS or part.startswith(".") for part in inside.split("/")[:-1]):
        return False
    return path.name == PROJECT_FILE or (path.parent / PROJECT_FILE).is_file()


def _new_folder_owners(
    workspace: Path, readers: ReaderPaths, read: Mapping[str, Collection[str]], relative: str
) -> list[str]:
    """The readers to read a new folder: those whose folders it is in, if it is in a folder they
    read files in, or at the root. ``relative`` is inside the workspace, its links read."""
    parent, _, name = relative.rpartition("/")
    if name in SKIP_SCAN_DIRS or not (workspace / relative).is_dir():
        return []
    return [
        tool
        for tool, paths in readers.items()
        if (not parent or parent in read.get(tool, ()))
        and in_folders(f"{relative}/-", reader(tool).clean_paths(paths))
    ]


class Debouncer:
    """Collects items and runs ``action`` once with all of them, ``delay_s`` after the last."""

    def __init__(self, delay_s: float, action: Callable[[set[str]], None]) -> None:
        self.delay_s = delay_s
        self.action = action
        self.pending: set[str] = set()
        self._handle: asyncio.TimerHandle | None = None

    def push(self, items: Iterable[str] = ()) -> None:
        self.pending.update(items)
        if self._handle is not None:
            self._handle.cancel()
        self._handle = asyncio.get_running_loop().call_later(self.delay_s, self._fire)

    def cancel(self) -> None:
        if self._handle is not None:
            self._handle.cancel()
            self._handle = None
        self.pending.clear()

    def _fire(self) -> None:
        self._handle = None
        items, self.pending = self.pending, set()
        self.action(items)
