"""Which of a bundle's own files a path in the Databricks workspace names (LP-t8tc).

``databricks bundle deploy`` copies the bundle's files to ``workspace.file_path``, so
``${workspace.file_path}/dbt`` is the bundle's own ``dbt`` folder, as ``../dbt`` is. What the CLI
1.28.0 does, and so what the reader does:

- **The files go to ``workspace.file_path``, whatever it is set to** (``deploy/files/sync.go``). Not
  set, it is ``files`` in ``workspace.root_path`` (``mutator/default_workspace_paths.go``), so
  ``${workspace.root_path}/files`` names them too. It does not when the bundle sets another
  ``file_path``, or when ``workspace.sync_mode`` is ``immutable``, which puts them in a snapshot.
  ``in-place``, which copies nothing, is only for a bundle deployed from the Databricks workspace.
- **What is copied there is the sync root** (``mutator/sync_infer_root.go``): the bundle's folder,
  or the folder above it that holds every one of ``sync.paths``. These are relative to the file
  that wrote them, and are taken as written, before any reference is filled in. A path that none
  of them covers is not copied, unless ``sync.include`` says so, which the reader does not match.
- **``/Workspace`` before either reference** is dropped (``mutator/rewrite_workspace_prefix.go``).
- **A notebook loses its extension** when it is copied (``libs/notebook/ext.go``): the notebook
  ``${workspace.file_path}/src/report`` is ``src/report.sql`` here.

What ``sync.exclude`` and ``.gitignore`` leave out is not looked at, as it is not for a path
relative to the bundle's files. When the CLI would pick no target (D-o), what the targets alone
say of where the files go is not known.
"""

from __future__ import annotations

import os
import posixpath
import re
from dataclasses import dataclass

from lineagepilot_core.readers.common.bundle_references import (
    BundleReferences,
    Filled,
    Unfilled,
    find_references,
)
from lineagepilot_core.readers.common.safe_io import is_regular_file, resolve_inside
from lineagepilot_core.readers.databricks.bundle import Bundle
from lineagepilot_core.readers.databricks.values import Value

FILE_PATH = "${workspace.file_path}"
DEFAULT_FILE_PATH = "${workspace.root_path}/files"
# The extensions a notebook loses when it is copied, in the CLI's order
NOTEBOOK_EXTENSIONS = (".py", ".r", ".scala", ".sql", ".ipynb")
# ``sync.paths`` a path is looked for in: far more than any real bundle has
MAX_SYNC_PATHS = 100
_WORKSPACE_PREFIX = re.compile(r"\A/Workspace/?(?=\$\{workspace\.(?:root|file)_path\})")


@dataclass(frozen=True, slots=True)
class Deployed:
    """A path where the bundle's files are copied to: the file or folder here that is copied
    there, or what keeps it from being known. ``why`` is a reference in the rest of the path, or
    the reason in words."""

    path: str | None = None
    why: Unfilled | str | None = None


class DeployedFiles:
    """Where one bundle's files are copied to, and from."""

    def __init__(self, space: str, bundle: Bundle, references: BundleReferences) -> None:
        self._space = space
        self._bundle = bundle
        self._config = bundle.config if bundle.config is not None else Value({}, bundle.file, 1)
        self._file_path = self._set_file_path(references)
        self._root, self._paths = self._synced()

    def find(self, filled: Filled, notebook: bool = False) -> Deployed | None:
        """What a path names, when it is where the bundle's files are copied to; None when it is
        not, or is not known to be."""
        if not isinstance(filled.value, str):
            return None
        text = _path(filled.value)
        unfilled = {u.reference: u for u in filled.unfilled}
        for start in dict.fromkeys((FILE_PATH, self._file_path)):
            if start is None or not (text == start or text.startswith(f"{start}/")):
                continue
            if any(r.text not in unfilled for r in find_references(start)):
                continue  # written ``$${...}``: Databricks gets it as it is
            rest = text[len(start) + 1 :]
            settings = ["sync.paths"]
            if start != FILE_PATH:
                settings += ["workspace.file_path", "workspace.sync_mode"]
            return self._found(rest, unfilled, settings, notebook)
        return None

    def _found(
        self, rest: str, unfilled: dict[str, Unfilled], settings: list[str], notebook: bool
    ) -> Deployed:
        for reference in find_references(rest):
            if reference.text in unfilled:
                return Deployed(why=unfilled[reference.text])
        for setting in settings:
            targets = self._bundle.set_by_targets.get(setting)
            if targets:
                return Deployed(
                    why=f"the bundle's {setting} is set by the targets {', '.join(targets)}, and "
                    f"the Databricks CLI picks none of them: {self._bundle.no_target}"
                )
        path = _under(self._root, rest)
        if notebook:
            path = self._notebook(path)
        if not self._copied(path):
            return Deployed(why="the bundle's sync.paths does not copy it to the workspace")
        return Deployed(path)

    def _notebook(self, path: str) -> str:
        """The file here that a notebook with no extension is copied from, if there is one."""
        if path.lower().endswith(NOTEBOOK_EXTENSIONS):
            return path
        for extension in NOTEBOOK_EXTENSIONS:
            real = resolve_inside(path + extension, self._space)
            if real is not None and is_regular_file(real):
                return path + extension
        return path

    def _copied(self, path: str) -> bool:
        """Whether one of ``sync.paths`` covers a path, or is inside it."""
        if self._paths is None:
            return True
        path = path.removesuffix(f"{os.sep}**")
        return any(_holds(p, path) or _holds(path, p) for p in self._paths)

    # The bundle's settings

    def _set_file_path(self, references: BundleReferences) -> str | None:
        """Where the files are copied to, with what is known of it filled in; None when that is
        a snapshot's folder, which Databricks names."""
        if self._immutable():
            return None
        given = self._config.get("workspace", "file_path")
        if given is None or given.value in (None, ""):
            return DEFAULT_FILE_PATH
        text = references.fill(given.value).value
        return _path(text) if isinstance(text, str) else None

    def _immutable(self) -> bool:
        """``bundle.go``'s ``SyncMode``: ``experimental.immutable_folder`` is its old name."""
        mode = self._config.get("workspace", "sync_mode")
        if mode is not None and mode.value not in (None, ""):
            return mode.value == "immutable"
        old = self._config.get("experimental", "immutable_folder")
        return old is not None and old.value is True

    def _synced(self) -> tuple[str, list[str] | None]:
        """The folder here whose files are copied, and the paths in it that are; None for all of
        them, or when which are cannot be told."""
        home = os.path.join(self._space, *self._bundle.folder.split("/"))
        sync = self._config.get("sync")
        paths = sync.get("paths") if sync is not None else None
        if paths is None or not isinstance(paths.value, list | None):
            return os.path.normpath(home), None
        given = [(p, p.text) for p in paths.items if p.text is not None]
        relative = [self._from_bundle(value, text) for value, text in given]
        up = max((_climbs(path) for path in relative), default=0)
        root = os.path.normpath(os.path.join(home, *[os.pardir] * up))
        include = sync.get("include") if sync is not None else None
        if (
            (include is not None and include.items)
            or len(relative) > MAX_SYNC_PATHS
            or any("${" in path for path in relative)
        ):
            return root, None
        return root, [_under(home, path) for path in relative]

    def _from_bundle(self, value: Value, text: str) -> str:
        """One of ``sync.paths`` relative to the bundle's folder, as ``rewrite_sync_paths.go``
        makes it: one that starts with ``/`` is relative too."""
        folder = posixpath.dirname(value.file)
        here = posixpath.relpath(f"/{folder}", posixpath.normpath(f"/{self._bundle.folder}"))
        return posixpath.normpath(f"{here}/{text}")


def _path(text: str) -> str:
    """A path in the workspace, as the CLI has it once ``/Workspace`` is dropped."""
    return posixpath.normpath(_WORKSPACE_PREFIX.sub("", text))


def _under(folder: str, path: str) -> str:
    """A path on this machine. The two are joined as text: for ``os.path.join``, a part such as
    ``D:`` would lead to another drive."""
    return os.path.normpath(folder + os.sep + path.replace("/", os.sep))


def _climbs(path: str) -> int:
    """How many folders up a normal relative path starts."""
    parts = path.split("/")
    return next((i for i, part in enumerate(parts) if part != ".."), len(parts))


def _holds(folder: str, path: str) -> bool:
    return path == folder or path.startswith(folder.rstrip(os.sep) + os.sep)
