"""Patterns that name files, for the readers whose files name other files (LP-96p).

Two kinds, as the tools have them:

- **Across folders** (``match_across_folders``), as Looker's ``include:`` has it, and a Spark
  Declarative Pipeline's ``glob``, a folder that ends ``/**``: a ``**`` component is any number of
  folders, none included, and every other component is matched with ``fnmatch``, which does not
  backtrack. The caller makes each component a pattern by its tool's rules: in LookML only ``*`` is
  a wildcard.
- **Go's** (``go_match``, ``go_glob``), as the Databricks CLI 1.28.0 expands a bundle's
  ``include:``, with Go's ``path/filepath.Glob`` (``bundle/config/loader/process_root_includes.go``
  at ``v1.28.0``). ``*`` and ``?`` match within one name, ``[...]`` and ``[^...]`` one character,
  and ``\\`` takes the next character as written, as on Linux and macOS. There is no ``**``: it is
  two ``*``, so ``resources/**/*.yml`` names the files one folder down, never deeper.

  An include is matched so on every OS, with ``/`` between names, so a review is the same on every
  machine; the CLI on Windows would take a ``\\`` as a separator. The bundle's folder is never part
  of the pattern (LP-1tq): the CLI joins it into one, so its own include breaks where the folder's
  path holds ``[`` or, on Windows, any ``\\``.

The work is counted through ``spend``, so no workspace can make it unbounded. Go's matching, as
here, tries each part of a pattern after a ``*`` once at each place in a name, so one match costs
at most the product of their lengths.
"""

from __future__ import annotations

import os
import posixpath
from collections.abc import Callable, Sequence
from fnmatch import fnmatchcase

from lineagepilot_core.readers.common.safe_io import resolve_inside

# Component matches for one reader's read: far beyond any real project
MAX_MATCH_WORK = 5_000_000
# What Go's filepath.Glob treats as a pattern, on Linux and macOS, and here on every OS
_GO_META = frozenset("*?[\\")


class TooMuchWork(Exception):
    """Matching would take more work than its budget."""


class Work:
    """The work of one read's matching, against ``MAX_MATCH_WORK``."""

    def __init__(self) -> None:
        self.spent = 0

    def spend(self, n: int) -> None:
        self.spent += n
        if self.spent > MAX_MATCH_WORK:
            raise TooMuchWork


class BadPattern(ValueError):
    """A pattern Go's ``filepath.Match`` refuses (``ErrBadPattern``), as the CLI refuses a bundle
    whose include is one."""


def _free(n: int) -> None:
    return None


def match_across_folders(
    wanted: Sequence[str], parts: Sequence[str], spend: Callable[[int], None] = _free
) -> bool:
    """Whether a path's components match a pattern's, ``**`` matching any number of them and each
    other one an ``fnmatch`` pattern for one component."""
    reach = {0}
    for want in wanted:
        if want == "**":
            reach = set(range(min(reach), len(parts) + 1))
            continue
        spend(len(reach))
        reach = {j + 1 for j in reach if j < len(parts) and fnmatchcase(parts[j], want)}
        if not reach:
            return False
    return len(parts) in reach


# Go's path/filepath.Match


def go_match(pattern: str, name: str) -> bool:
    """Whether all of ``name`` matches ``pattern``, as Go's ``filepath.Match`` has it on Linux and
    macOS. Raises ``BadPattern`` for a malformed pattern, as Go returns ``ErrBadPattern``: even when
    the name has failed to match before the malformed part."""
    while pattern:
        star, chunk, pattern = _scan_chunk(pattern)
        if star and not chunk:
            return "/" not in name  # a trailing * matches the rest of a name
        rest = _match_chunk(chunk, name)
        # The last chunk must take the rest of the name, or a * before it may still match
        if rest is not None and (not rest or pattern):
            name = rest
            continue
        rest = _after_a_star(chunk, name, pattern) if star else None
        if rest is not None:
            name = rest
            continue
        while pattern:  # the rest is checked before the name fails, as Go does
            _, chunk, pattern = _scan_chunk(pattern)
            _match_chunk(chunk, "")
        return False
    return not name


def _after_a_star(chunk: str, name: str, pattern: str) -> str | None:
    """What is left of ``name`` after ``chunk`` matches past its first place, the star before it
    taking what it passes over: never a ``/``. None if it matches nowhere."""
    for i, char in enumerate(name):
        if char == "/":
            return None
        rest = _match_chunk(chunk, name[i + 1 :])
        if rest is not None and (pattern or not rest):
            return rest
    return None


def _scan_chunk(pattern: str) -> tuple[bool, str, str]:
    """The pattern's leading ``*`` (any number of them), and what follows up to the next ``*``
    outside a ``[...]``: a chunk."""
    stripped = pattern.lstrip("*")
    star = len(stripped) != len(pattern)
    in_range = False
    i = 0
    while i < len(stripped):
        char = stripped[i]
        if char == "\\":
            if i + 1 < len(stripped):
                i += 1
        elif char == "[":
            in_range = True
        elif char == "]":
            in_range = False
        elif char == "*" and not in_range:
            break
        i += 1
    return star, stripped[:i], stripped[i:]


def _match_chunk(chunk: str, text: str) -> str | None:
    """What is left of ``text`` after ``chunk`` matches its start, or None. The whole chunk is read
    even once it has failed, so a malformed one raises ``BadPattern`` either way."""
    failed = False
    i = 0
    while i < len(chunk):
        if not failed and not text:
            failed = True
        char = chunk[i]
        if char == "[":
            got = ""
            if not failed:
                got, text = text[0], text[1:]
            i += 1
            negated = i < len(chunk) and chunk[i] == "^"
            if negated:
                i += 1
            matched, ranges = False, 0
            while True:
                if i < len(chunk) and chunk[i] == "]" and ranges > 0:
                    i += 1
                    break
                low, i = _class_char(chunk, i)
                high = low
                if chunk[i] == "-":
                    high, i = _class_char(chunk, i + 1)
                if not failed and low <= got <= high:
                    matched = True
                ranges += 1
            if matched == negated:
                failed = True
        elif char == "?":
            if not failed:
                failed = text[0] == "/"
                text = text[1:]
            i += 1
        else:
            if char == "\\":
                i += 1
                if i == len(chunk):
                    raise BadPattern("a pattern ends in \\")
            if not failed:
                failed = chunk[i] != text[0]
                text = text[1:]
            i += 1
    return None if failed else text


def _class_char(chunk: str, i: int) -> tuple[str, int]:
    """One character of a ``[...]``, maybe after a ``\\``, and where the class goes on."""
    if i >= len(chunk) or chunk[i] in "-]":
        raise BadPattern("a [...] in a pattern is empty, or has a range with no end")
    if chunk[i] == "\\":
        i += 1
        if i >= len(chunk):
            raise BadPattern("a [...] in a pattern is not closed")
    char, i = chunk[i], i + 1
    if i >= len(chunk):
        raise BadPattern("a [...] in a pattern is not closed")
    return char, i


# Go's path/filepath.Glob


def go_glob(
    root: str, pattern: str, workspace: str, spend: Callable[[int], None] = _free
) -> list[str]:
    """The paths Go's ``filepath.Glob`` returns for ``pattern`` joined to ``root``, in its order,
    relative to ``root`` and with ``/`` between names, as the CLI's ``filepath.Rel`` gives them on
    Linux and macOS. Only inside ``workspace``: a folder that leads out of it is not looked in.

    ``root`` is a folder, taken as written: never a pattern. ``pattern`` is relative, with ``/``
    between names, and is cleaned first, as ``filepath.Join`` cleans it. Like Go's, this names
    folders and hidden files as well as files, and a path with no pattern in it is returned if it
    exists. Raises ``ValueError`` for an absolute pattern, which the CLI refuses as an include;
    ``BadPattern`` for a malformed one; and ``TooMuchWork`` through ``spend``."""
    if pattern.startswith("/"):
        raise ValueError("an include is a path relative to the bundle")
    pattern = posixpath.normpath(pattern)
    go_match(pattern, "")  # Glob checks the whole pattern first
    return _glob(pattern, root, workspace, spend)


def _on_disk(root: str, relative: str) -> str:
    return os.path.join(root, *relative.split("/"))


def _glob(pattern: str, root: str, workspace: str, spend: Callable[[int], None]) -> list[str]:
    if not _GO_META.intersection(pattern):
        path = _on_disk(root, pattern)
        there = resolve_inside(path, workspace) is not None and os.path.lexists(path)
        return [pattern] if there else []
    folder, name = posixpath.split(pattern)
    if not _GO_META.intersection(folder):
        return _glob_in(folder, name, root, workspace, spend)
    found: list[str] = []  # each folder is shorter than its pattern, so this ends
    for each in _glob(folder, root, workspace, spend):
        found += _glob_in(each, name, root, workspace, spend)
    return found


def _glob_in(
    folder: str, pattern: str, root: str, workspace: str, spend: Callable[[int], None]
) -> list[str]:
    real = resolve_inside(_on_disk(root, folder), workspace)
    if real is None or not os.path.isdir(real):
        return []
    try:
        names = sorted(os.listdir(real))
    except OSError:
        return []
    found = []
    for name in names:
        spend(len(pattern) * (len(name) + 1))
        if go_match(pattern, name):
            found.append(posixpath.join(folder, name))
    return found
