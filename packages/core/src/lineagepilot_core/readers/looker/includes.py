"""``include:`` (task 9.2), as Looker's reference describes it (26 November 2026).

- ``/PATH`` starts at the project's root; ``PATH``, ``./PATH`` and ``../PATH`` at the including
  file's folder. ``//PROJECT/PATH`` starts at the root of a project the manifest imports.
- The end of an extension may be left out: ``orders.view`` is ``orders.view.lkml``, and
  ``shop.dashboard`` is ``shop.dashboard.lookml``.
- ``*`` matches any part of one name, and ``**`` any number of folders, none included. Matching is
  case-sensitive, as Looker's is.

Only files the reader found are matched (``lineagePilot.looker.paths``), and only in the project
the path names: a path that climbs out of its project is not followed. A path with no wildcard
that matches nothing is an unknown, as Looker warns about it; a wildcard that matches nothing is
not. Each component is matched with ``fnmatch``, which does not backtrack, and the work is counted
so that no workspace can make it unbounded.
"""

from __future__ import annotations

import posixpath
from dataclasses import dataclass
from fnmatch import fnmatchcase

from lineagepilot_core.readers.looker.discovery import LOOKML_SUFFIX
from lineagepilot_core.readers.looker.projects import Project

# Component matches across every include of one read: far beyond any real project
MAX_MATCH_WORK = 5_000_000
_LEFT_OUT = (LOOKML_SUFFIX, ".lookml")


class TooMuchWork(Exception):
    """The includes would take more matching than ``MAX_MATCH_WORK``."""


@dataclass(frozen=True, slots=True)
class Match:
    """What an include names: ``files``, or why it names none. ``how`` is ``files``;
    ``remote`` (a ``remote_dependency``); ``project`` (a project not imported, or not found);
    ``outside`` (a path out of its project); or ``none`` (a path with no wildcard, matching
    nothing)."""

    how: str
    files: tuple[str, ...] = ()
    project: str | None = None


class Includes:
    """Each project's files, by their path in it, to match includes against."""

    def __init__(self, files: dict[str, list[str]], projects: dict[str, Project]) -> None:
        # By project root: each file's path relative to it, and the file, in a stable order
        self._files = {
            root: sorted((_inside(root, f), f) for f in members) for root, members in files.items()
        }
        self._names = {root: dict(pairs) for root, pairs in self._files.items()}
        self._projects = projects
        self._by_name = {p.name: p for p in projects.values() if p.name}
        self._cache: dict[tuple[str, str], Match] = {}
        self.work = 0

    def match(self, pattern: str, file: str, project: Project) -> Match:
        """The files ``include: "<pattern>"`` names in ``file``, of ``project``."""
        if pattern.startswith("//"):
            name, _, rest = pattern[2:].partition("/")
            if name in project.remote:
                return Match("remote", project=name)
            target = self._by_name.get(name) if name in project.local else None
            if target is None:
                return Match("project", project=name)
            return self._match_in(target, rest)
        if pattern.startswith("/"):
            return self._match_in(project, pattern[1:])
        folder = posixpath.dirname(_inside(project.root, file))
        return self._match_in(project, posixpath.join(folder, pattern))

    def _match_in(self, project: Project, path: str) -> Match:
        normal = posixpath.normpath(path) if path else "."
        if normal == ".." or normal.startswith("../") or normal.startswith("/"):
            return Match("outside")
        key = (project.root, normal)
        if key not in self._cache:
            self._cache[key] = self._find(project.root, normal)
        return self._cache[key]

    def _find(self, root: str, path: str) -> Match:
        names = self._names.get(root, {})
        if "*" not in path:
            for candidate in (path, *(path + end for end in _LEFT_OUT)):
                if candidate in names:
                    return Match("files", (names[candidate],))
            return Match("none")
        wanted = tuple(_literal(part) for part in path.split("/"))
        found = []
        for inside, file in self._files.get(root, []):
            parts = inside.split("/")
            if any(self._matches(wanted, (*parts[:-1], name)) for name in _names(parts[-1])):
                found.append(file)
        return Match("files", tuple(found))

    def _matches(self, wanted: tuple[str, ...], parts: tuple[str, ...]) -> bool:
        """Whether the path's components match the pattern's, ``**`` matching any number of them."""
        reach = {0}
        for want in wanted:
            if want == "**":
                reach = set(range(min(reach), len(parts) + 1))
                continue
            self.work += len(reach)
            if self.work > MAX_MATCH_WORK:
                raise TooMuchWork
            reach = {j + 1 for j in reach if j < len(parts) and fnmatchcase(parts[j], want)}
            if not reach:
                return False
        return len(parts) in reach


def _inside(root: str, file: str) -> str:
    """A file's path in its project: relative to the project's root."""
    return file[len(root) + 1 :] if root else file


def _names(name: str) -> tuple[str, ...]:
    """A file's name, and the name an include may use for it, with the end of its extension left
    out: ``orders.view.lkml`` and ``orders.view``."""
    for end in _LEFT_OUT:
        if name.endswith(end):
            return (name, name[: -len(end)])
    return (name,)  # pragma: no cover - every file discovery finds ends in one of them


def _literal(part: str) -> str:
    """A component of an include as an ``fnmatch`` pattern: only ``*`` is a wildcard in LookML."""
    return part.replace("[", "[[]").replace("?", "[?]")
