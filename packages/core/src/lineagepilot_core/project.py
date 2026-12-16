"""A dbt project: where its artifacts and source files are.

Read from ``dbt_project.yml``, which is untrusted input (design section 10): the file is read
only if it is a regular file inside the project, it is size-capped, it is parsed with
``safe_yaml.load`` (no alias bombs, no deep nesting), and every
path in it must stay inside the project. A value that cannot be used falls back to dbt's
default and is reported, cut short.
"""

from __future__ import annotations

import os
import posixpath
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.parsers.safe_yaml import shown
from lineagepilot_core.readers.common import safe_io

PROJECT_FILE = "dbt_project.yml"
MAX_PROJECT_FILE_BYTES = 1_000_000

# dbt's defaults. Each names directories whose files feed the manifest, so a change to
# one of them makes the manifest stale.
SOURCE_PATH_KEYS = {
    "model-paths": ["models"],
    "seed-paths": ["seeds"],
    "snapshot-paths": ["snapshots"],
    "macro-paths": ["macros"],
    "analysis-paths": ["analyses"],
    "test-paths": ["tests"],
}
DEFAULT_TARGET_PATH = "target"
DEFAULT_PACKAGES_PATH = "dbt_packages"


@dataclass(frozen=True)
class DbtProject:
    root: Path
    name: str | None
    target_path: str  # relative to the root, with forward slashes
    source_paths: tuple[str, ...]  # likewise
    problems: tuple[str, ...] = ()
    packages_path: str = DEFAULT_PACKAGES_PATH  # where dbt deps installs packages
    # The folders of each SOURCE_PATH_KEYS key, relative to the root
    paths: dict[str, tuple[str, ...]] = field(default_factory=dict, hash=False)

    @property
    def manifest_path(self) -> Path:
        return self.root / self.target_path / "manifest.json"

    @property
    def catalog_path(self) -> Path:
        return self.root / self.target_path / "catalog.json"

    def relative(self, path: Path) -> str | None:
        """The path relative to the root with forward slashes, or None if outside it."""
        return relative_to(path, self.root)

    def is_source_file(self, relative: str) -> bool:
        """Whether a file (relative to the root) is one dbt reads to build the manifest."""
        if relative == PROJECT_FILE:
            return True
        return any(_under(relative, p) for p in self.source_paths)

    def is_under(self, relative: str, key: str) -> bool:
        """Whether a file is in the folders of a ``dbt_project.yml`` key, say ``macro-paths``."""
        return any(_under(relative, p) for p in self.paths.get(key, ()))


def _under(relative: str, folder: str) -> bool:
    return folder == "." or relative.startswith(f"{folder}/")


def relative_to(path: Path, root: Path) -> str | None:
    """Where ``path`` leads, relative to ``root`` with forward slashes, or None if it is outside.

    ``path`` comes from git, the editor or the manifest, and a repository's links can lead it
    anywhere, so the system is never asked to resolve it: on Windows, resolving a link to
    ``//host/share`` opens an SMB connection to that host with the user's credentials (LP-SEC-03,
    LP-j5h). ``safe_io.resolve_as_opened`` reads and checks each link before following it, as
    opening ``path`` would follow it. ``root`` is trusted.

    Compared with the platform's case rules: on Windows a URI from the editor may spell
    the drive letter differently, and a deleted file does not resolve to canonical case.
    """
    full = safe_io.resolve_as_opened(os.fspath(path), os.fspath(root))
    if full is None:
        return None
    base = os.path.realpath(root)
    if os.path.normcase(full) == os.path.normcase(base):
        return "."
    return Path(full[len(base.rstrip("\\/")) + 1 :]).as_posix()


def relative_to_project(path: Path, root: Path, workspace: Path | None) -> str | None:
    """Where ``path`` leads, relative to the project at ``root``, as the graph writes a reader's
    files: one beside the project starts with ``../``. None if it is outside ``workspace``, the
    folder the readers read, which holds the project; or outside the project without one.

    A path inside the project is ``relative_to``'s. One beside it is placed in the workspace the
    same way, so a link anywhere on the way is read, never resolved (LP-SEC-03)."""
    inside = relative_to(path, root)
    if inside is not None or workspace is None:
        return inside
    there = relative_to(path, workspace)
    project = relative_to(root, workspace)
    if there is None or project is None:
        return None
    return there if project == "." else posixpath.relpath(there, project)


def read_project(root: Path) -> DbtProject:
    # Absolute, but spelled as the client gave it: paths the server reports (diagnostics,
    # navigation) must match the editor's, and on macOS /var is a symlink to /private/var.
    # Containment checks resolve symlinks on both sides.
    root = Path(os.path.abspath(root))
    problems: list[str] = []
    data: dict[str, Any] = {}
    # A repository can make the file a link to a FIFO, which blocks for ever, to a device, which
    # never ends, or to a file outside it: only a regular file inside the project is read
    text, refused = safe_io.read_small(str(root / PROJECT_FILE), MAX_PROJECT_FILE_BYTES, str(root))
    if refused == safe_io.MISSING:
        problems.append(f"no {PROJECT_FILE} in {root}")
    elif refused == safe_io.TOO_LARGE:
        problems.append(f"{PROJECT_FILE} is larger than 1 MB; using dbt's defaults")
    elif refused == safe_io.OUTSIDE:
        problems.append(f"{PROJECT_FILE} leads outside the project; using dbt's defaults")
    elif refused == safe_io.NOT_REGULAR:
        problems.append(f"{PROJECT_FILE} is not a regular file; using dbt's defaults")
    elif text is None:
        problems.append(f"{PROJECT_FILE} cannot be read; using dbt's defaults")
    else:
        try:
            loaded = safe_yaml.load(text.decode("utf-8"))
        except (UnicodeDecodeError, yaml.YAMLError) as e:
            problems.append(f"{PROJECT_FILE} cannot be read ({' '.join(str(e).split())[:200]})")
        else:
            if isinstance(loaded, dict):
                data = loaded
            else:
                problems.append(f"{PROJECT_FILE} is not a mapping; using dbt's defaults")

    name = data.get("name") if isinstance(data.get("name"), str) else None
    target = _inside(root, data.get("target-path", DEFAULT_TARGET_PATH), "target-path", problems)
    sources: list[str] = []
    paths: dict[str, tuple[str, ...]] = {}
    for key, default in SOURCE_PATH_KEYS.items():
        value = data.get(key, default)
        if not isinstance(value, list):
            problems.append(f"{key} is not a list; using {default}")
            value = default
        inside = [_inside(root, item, key, problems, fallback=None) for item in value]
        paths[key] = tuple(relative for relative in inside if relative is not None)
        for relative in paths[key]:
            if relative not in sources:
                sources.append(relative)
    packages = _inside(
        root,
        data.get("packages-install-path", DEFAULT_PACKAGES_PATH),
        "packages-install-path",
        problems,
        fallback=DEFAULT_PACKAGES_PATH,
    )
    return DbtProject(
        root,
        name,
        target or DEFAULT_TARGET_PATH,
        tuple(sources),
        tuple(problems),
        packages or DEFAULT_PACKAGES_PATH,
        paths,
    )


def _inside(
    root: Path,
    value: Any,
    key: str,
    problems: list[str],
    fallback: str | None = DEFAULT_TARGET_PATH,
) -> str | None:
    """``value`` as a relative path inside ``root``, or ``fallback`` with a problem noted."""
    if not isinstance(value, str) or not value.strip() or "{{" in value or "{%" in value:
        problems.append(f"{key} {shown(value)} is not a plain relative path; ignored")
        return fallback
    relative = PurePosixPath(value.strip().replace("\\", "/"))
    if relative.is_absolute() or (relative.parts and ":" in relative.parts[0]):
        problems.append(f"{key} {shown(value)} is absolute; ignored")
        return fallback
    inside = relative_to(root / relative, root)  # through any link the repository holds
    if inside is None:
        problems.append(f"{key} {shown(value)} leaves the project; ignored")
        return fallback
    return inside
