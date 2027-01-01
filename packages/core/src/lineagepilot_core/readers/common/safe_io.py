"""Reading workspace files that may be anything.

A repository can hold a symlink to a device, which reports size 0 and never ends, or to a FIFO,
which blocks forever on open. So only a regular file inside the workspace is read, and never more
than a cap.

Paths come from the repository too: a DAG file, an annotation file or a symlink names them. A path
outside the workspace is refused before the filesystem sees it, not after: on Windows
``//host/share/x`` is a UNC path, and even a ``stat`` of one can open an SMB connection to that
host, sending the user's credentials (audit LP-SEC-03). So ``resolve_inside`` checks a path as a
string first, then follows its symlinks one at a time, reading each target as a string before
following it. Nothing outside the root is passed to ``stat``, ``lstat`` or ``open``.
"""

from __future__ import annotations

import os
import re
import stat
from collections.abc import Iterator

_DRIVE = re.compile(r"^[A-Za-z]:/")
# Two separators at the start: a UNC path (//host/share), or a Windows device or long path
# (\\.\pipe\x, \\?\UNC\host). Or a drive with no separator after it (C:x), which is relative to
# that drive's current folder.
_REMOTE = re.compile(r"^(?:[\\/]{2}|\\\?\?\\|[A-Za-z]:(?![\\/]))")
# How Windows reports a symlink to a local absolute path
_LOCAL_LONG = re.compile(r"^(?:\\\\\?\\|\\\?\?\\)(?=[A-Za-z]:\\)")
# As the operating systems do: a cycle of links ends here
_MAX_LINKS = 40
# IO_REPARSE_TAG_SYMLINK and IO_REPARSE_TAG_MOUNT_POINT (a directory junction). The stat module
# defines them only on Windows.
_LINK_TAGS = (0xA000000C, 0xA0000003)
_SEPARATORS = os.sep + (os.altsep or "")


def is_inside(path: str, root: str) -> bool:
    """Whether a real path is ``root`` or below it, by the platform's case rules."""
    full, base = os.path.normcase(path), os.path.normcase(root)
    return full == base or full.startswith(base.rstrip(os.sep) + os.sep)


def is_remote(path: str) -> bool:
    """Whether a path could name another machine, a device, or a drive's current folder."""
    return _REMOTE.match(path) is not None


def is_regular_file(path: str) -> bool:
    """For a path already known to be safe to touch: see ``resolve_inside``."""
    try:
        return stat.S_ISREG(os.stat(path).st_mode)
    except (OSError, ValueError):
        return False


def _is_link(st: os.stat_result) -> bool:
    # On Windows a directory junction is not S_IFLNK, but it leads elsewhere all the same
    return stat.S_ISLNK(st.st_mode) or getattr(st, "st_reparse_tag", 0) in _LINK_TAGS


def _below(path: str, base: str) -> list[str]:
    """The components of ``path`` below ``base``, for a path inside it."""
    return [p for p in path[len(base) :].split(os.sep) if p]


def _parts(path: str) -> list[str]:
    """A path's components, with ``.`` left out and ``..`` kept where it is."""
    return [p for p in re.split(f"[{re.escape(_SEPARATORS)}]", path) if p and p != "."]


def _starts_with(parts: list[str], prefix: list[str]) -> bool:
    return len(parts) >= len(prefix) and all(
        os.path.normcase(a) == os.path.normcase(b)
        for a, b in zip(parts[: len(prefix)], prefix, strict=True)
    )


def resolve_inside(path: str, root: str) -> str | None:
    """``path`` with its symlinks resolved, if it and every link it passes through stay inside
    ``root``; otherwise None. ``path`` is untrusted and absolute; ``root`` is trusted.

    A path that does not exist resolves as written, as ``os.path.realpath`` does, so a caller
    still has to check what is there.
    """
    if not isinstance(path, str) or not path or "\0" in path or is_remote(path):
        return None
    base = os.path.realpath(root)
    full = os.path.normpath(path)
    if not os.path.isabs(full) or is_remote(full) or not is_inside(full, base):
        return None
    return _follow(base, _below(full, base), base)


def resolve_as_opened(path: str, root: str) -> str | None:
    """Where opening ``path`` leads, with its symlinks resolved, if that and every link on the way
    are inside ``root``; otherwise None. ``path`` is untrusted; ``root`` is trusted.

    For a caller that goes on to open ``path`` itself, not what this returns. So, unlike
    ``resolve_inside``, a ``..`` is not taken away first: after a link it goes up from where the
    link leads, as POSIX systems go. Windows takes a ``..`` away before it follows links, so there
    this can refuse a path that would open inside: the safe way to be wrong.

    ``path`` may be spelled under ``root`` or under its real path, as the editor and git spell a
    folder under macOS's ``/var`` differently. A path spelled under neither is followed the same way
    from the top of its drive, where a link may lead anywhere on this machine but not to another,
    and then compared with ``root``.
    """
    if not isinstance(path, str) or not path or "\0" in path or is_remote(path):
        return None
    if not os.path.isabs(path):
        path = os.path.join(os.getcwd(), path)
    drive, rest = os.path.splitdrive(path)
    parts = _parts(rest)
    base = os.path.realpath(root)
    for spelling in (os.path.abspath(root), base):
        spelled_drive, spelled_rest = os.path.splitdrive(spelling)
        prefix = _parts(spelled_rest)
        if os.path.normcase(drive) == os.path.normcase(spelled_drive) and _starts_with(
            parts, prefix
        ):
            found = _follow(base, parts[len(prefix) :], base)
            break
    else:
        top = drive + os.sep
        found = _follow(top, parts, top)
    if found is None:
        return None
    # Every link on the way has been read and followed, so this touches nothing new: it gives
    # each name the case it has on disk, and on Windows a short name (RUNNER~1) its long one
    real = os.path.realpath(found)
    return real if is_inside(real, base) else None


def _follow(current: str, pending: list[str], base: str) -> str | None:
    """``current`` with the components ``pending`` followed from it one at a time, as the system
    follows them, if that stays inside ``base``; otherwise None. A link is read as a string, and
    checked, before its target takes its place. ``current`` is ``base`` or a real folder in it."""
    base_drive, base_rest = os.path.splitdrive(base)
    base_parts = _parts(base_rest)
    links = 0
    while pending:
        name = pending.pop(0)
        if name == ".":
            continue
        if name == "..":
            current = os.path.dirname(current)
            if not is_inside(current, base):
                return None
            continue
        candidate = os.path.join(current, name)
        try:
            st = os.lstat(candidate)
        except (OSError, ValueError):
            rest = os.path.normpath(os.path.join(candidate, *pending))
            return rest if is_inside(rest, base) else None
        if not _is_link(st):
            current = candidate
            continue
        links += 1
        if links > _MAX_LINKS:
            return None
        try:
            target = _LOCAL_LONG.sub("", os.readlink(candidate))
        except (OSError, ValueError):
            return None
        if not target or "\0" in target or is_remote(target):
            return None
        drive, rest = os.path.splitdrive(target)
        if drive or (rest and rest[0] in _SEPARATORS):
            # Absolute; on Windows a link to \x is on the link's own drive. Its components are
            # followed from the root as written: a .. in it goes up from where any link leads
            parts = _parts(rest)
            same_drive = os.path.normcase(drive or base_drive) == os.path.normcase(base_drive)
            if not same_drive or not _starts_with(parts, base_parts):
                return None
            current, pending = base, parts[len(base_parts) :] + pending
        else:
            pending = _parts(target) + pending
    return current


def read_capped(path: str, cap: int, root: str) -> bytes | None:
    """The file's bytes, or None if it is not a regular file inside ``root``, or is over ``cap``."""
    real = resolve_inside(path, root)
    if real is None:
        return None
    # Opened without blocking (a FIFO), and without following a link put there since
    flags = (
        os.O_RDONLY
        | getattr(os, "O_BINARY", 0)
        | getattr(os, "O_NONBLOCK", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    try:
        if not is_regular_file(real):
            return None
        fd = os.open(real, flags)
        with os.fdopen(fd, "rb") as f:
            st = os.fstat(f.fileno())
            if not stat.S_ISREG(st.st_mode) or st.st_size > cap:
                return None
            # The size fstat gave, and one more to see the file grew; reading the cap itself
            # would allocate it for every file
            data = f.read(st.st_size + 1)
    except (OSError, ValueError):
        return None
    return None if len(data) > st.st_size else data  # it grew while it was read


class Budget:
    """What one scan may read for one purpose, in bytes (LP-3h5). A file is read while no more
    than ``limit`` bytes have been, so the one that crosses it is read whole, and each after it is
    left out and counted: the scan ends with what it read, and says what it did not, rather than
    being stopped for time or memory with nothing."""

    def __init__(self, limit: int) -> None:
        self.limit = limit
        self.spent = 0
        self.left_out = 0

    def allows(self) -> bool:
        """Whether another file may be read; one that may not is counted as left out."""
        if self.spent > self.limit:
            self.left_out += 1
            return False
        return True

    def spend(self, size: int) -> None:
        self.spent += size

    @property
    def megabytes(self) -> int:
        """The limit, in whole megabytes, as messages give it."""
        return self.limit // 2**20


# Why ``read_small`` read nothing
MISSING = "missing"
OUTSIDE = "outside"  # the path, or a link on the way, leads out of the root
NOT_REGULAR = "not regular"  # a FIFO, a device, a folder
TOO_LARGE = "too large"
UNREADABLE = "unreadable"


def read_small(path: str, cap: int, root: str) -> tuple[bytes | None, str | None]:
    """A file the workspace names, read as ``read_capped`` reads it, or why it was not read.

    ``path`` and ``root`` are absolute and spelled alike: both as the editor gave them, say.
    ``root`` is trusted, and resolved here, so a root under a symlink (macOS's ``/var``) is fine.
    ``path`` is placed under it as a string first, so nothing outside is touched.
    """
    base = os.path.realpath(root)
    try:
        relative = os.path.relpath(os.path.abspath(path), os.path.abspath(root))
    except ValueError:  # on another drive
        return None, OUTSIDE
    if relative == os.pardir or relative.startswith(os.pardir + os.sep) or os.path.isabs(relative):
        return None, OUTSIDE
    real = resolve_inside(os.path.join(base, relative), base)
    if real is None:
        return None, OUTSIDE
    try:
        st = os.stat(real)  # inside the root with its links resolved, so safe to touch
    except FileNotFoundError:
        return None, MISSING
    except (OSError, ValueError):
        return None, UNREADABLE
    if not stat.S_ISREG(st.st_mode):
        return None, NOT_REGULAR
    if st.st_size > cap:
        return None, TOO_LARGE
    data = read_capped(real, cap, base)
    return (data, None) if data is not None else (None, UNREADABLE)


def walk_inside(top: str, root: str) -> Iterator[tuple[str, list[str], list[str]]]:
    """``os.walk(top)``, top down, never going into a folder that leads out of ``root``, and never
    following a link that does. os.walk sorts a link into ``dirnames`` or ``filenames`` by what
    it leads to, which on Windows connects to a share a link names, with the user's credentials
    (12.3). Here an entry is looked at without following it: a link that leads out is listed in
    ``filenames``, unfollowed, for the caller to say it was not read, and a link inside is
    sorted by what it leads to. As with os.walk, a link to a folder is listed but not gone into,
    a junction inside is gone into, a folder that cannot be listed is passed over, and a caller
    may prune ``dirnames`` further."""
    base = os.path.realpath(root)
    waiting = [top]
    while waiting:
        dirpath = waiting.pop()
        listed = _listed(dirpath, base)
        if listed is None:
            continue
        dirnames, filenames, links = listed
        yield dirpath, dirnames, filenames
        waiting.extend(os.path.join(dirpath, d) for d in reversed(dirnames) if d not in links)


def _listed(dirpath: str, base: str) -> tuple[list[str], list[str], set[str]] | None:
    """The folders and files in ``dirpath``, as ``walk_inside`` sorts them, and which are links
    not to be gone into."""
    dirnames: list[str] = []
    filenames: list[str] = []
    links: set[str] = set()
    try:
        with os.scandir(dirpath) as entries:
            found = list(entries)
    except (OSError, ValueError):
        return None
    for entry in found:
        try:
            st = entry.stat(follow_symlinks=False)
            if not _is_link(st):
                folder = stat.S_ISDIR(st.st_mode)
            elif resolve_inside(entry.path, base) is None:
                folder = False  # it leads out: listed, never followed
            else:
                if entry.is_symlink():
                    links.add(entry.name)
                folder = entry.is_dir()
        except (OSError, ValueError):
            folder = False
        (dirnames if folder else filenames).append(entry.name)
    return dirnames, filenames, links


def regular_file_inside(path: str, root: str) -> str | None:
    """The real path of a regular file inside ``root``, or None (see ``resolve_inside``)."""
    real = resolve_inside(path, root)
    return real if real is not None and is_regular_file(real) else None


def to_posix(path: str) -> str:
    return path.replace(os.sep, "/")


class Workspace:
    """A workspace's root, and paths relative to it: what a reader of Python needs whether or not
    the workspace holds a dbt project (LP-0v2). ``ProjectIndex`` is one, with the dbt projects
    found in it."""

    def __init__(self, workspace: str) -> None:
        self.workspace = os.path.realpath(workspace)

    def relative(self, path: str) -> str:
        """A path inside the workspace, relative to it with forward slashes."""
        return to_posix(os.path.relpath(path, self.workspace))


def is_absolute(path: str) -> bool:
    """A POSIX path, or a Windows one in forward slashes such as ``C:/dags/x.py``."""
    return path.startswith("/") or _DRIVE.match(path) is not None


# An environment variable, then a literal path: ``${AIRFLOW_HOME}/dags/dbt`` or ``$HOME/x``. What
# follows the variable has no ``$`` or backquote, so the variable found is the last one.
_ENV_PATH = re.compile(
    r"^(?P<head>.*?)\$(?:\{(?P<braced>[A-Za-z_]\w*)\}|(?P<bare>[A-Za-z_]\w*))(?P<tail>/[^$`]*)$",
    re.S,
)


def env_tail(path: str) -> tuple[str, str] | None:
    """For a path that runs through an environment variable with no known value, the variable's
    name and the literal path after it: ``("AIRFLOW_HOME", "dags/dbt")``. None when there is no
    such variable, when nothing but slashes follows it, or when the path holds command
    substitution, whose output could be anything (LP-0o1)."""
    found = _ENV_PATH.match(path)
    if found is None or "`" in found["head"] or "$(" in found["head"]:
        return None
    tail = found["tail"].strip("/")
    if not tail:
        return None
    return found["braced"] or found["bare"], tail
