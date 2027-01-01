"""Whether a job's Git source is the repository the bundle is in (LP-oous).

A job with a ``git_source`` checks its repository out when it runs, and its tasks' paths are in that
checkout. When the repository is the one the workspace is a checkout of, the files are here, at the
commit the workspace has checked out, which may not be the one the job checks out. They are read
from the repository's root.

- **The repository** is the nearest folder at or above the bundle's, up to the workspace, that has a
  ``.git`` folder. Its remotes are read from ``.git/config``, as text. A ``.git`` file, as a
  worktree or a submodule has, names a folder elsewhere, which is not read: the job stays unknown.
- **A remote is the job's repository** when the two URLs name one host and one path, whatever the
  scheme (``https``, ``ssh``, ``git``, or scp's ``git@host:owner/repo``), the user in them, a
  trailing ``.git`` or ``/``, and case. A path on this machine is no remote here.
- The config's URLs are compared and never shown: one can hold a password. A ``git_url`` is shown
  without its user and password.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from urllib.parse import urlsplit

from lineagepilot_core.readers.common.safe_io import read_small, resolve_inside

# A ``.git/config`` is a few hundred bytes; one over this is not read
CONFIG_CAP = 64 * 1024
# ``[remote "origin"]``, and the older ``[remote.origin]``
_SECTION = re.compile(r'\A\[\s*([A-Za-z0-9.-]+)(?:\s+"((?:[^"\\\n]|\\.)*)")?\s*\]')
_KEY = re.compile(r"\A([A-Za-z][A-Za-z0-9-]*)\s*(?:=(.*))?\Z")
# scp's form, ``[user@]host:path``, which has no ``/`` before its ``:``; a host of one letter is
# a Windows drive's, as it is for Git
_SCP = re.compile(r"\A(?:[^@/]+@)?([^:/\\]{2,}):(?!//)(.+)\Z")
_REMOTE_URLS = frozenset({"url", "pushurl"})


@dataclass(frozen=True)
class Checkout:
    """The Git repository a bundle is in: its root, relative to the workspace (``.`` is the
    workspace), and the repositories its remotes name, as ``repository`` gives them."""

    root: str
    remotes: frozenset[tuple[str, str]]

    def has(self, url: str) -> bool:
        """Whether ``url`` names one of the repository's remotes."""
        found = repository(url)
        return found is not None and found in self.remotes


def find_checkout(space: str, folder: str) -> Checkout | None:
    """The repository the bundle in ``folder`` is in, when its root is in the workspace ``space``;
    None when it is in none, or in one whose config is elsewhere or cannot be read."""
    parts = [] if folder in ("", ".") else folder.split("/")
    while True:
        dot_git = os.path.join(space, *parts, ".git")
        if resolve_inside(dot_git, space) is None:
            return None  # a link out, not looked at: on Windows a link to a share connects (12.3)
        if os.path.isdir(dot_git):
            data, _ = read_small(os.path.join(dot_git, "config"), CONFIG_CAP, space)
            if data is None:
                return None
            remotes = remote_urls(data.decode("utf-8", "replace"))
            found = {r for r in map(repository, remotes) if r is not None}
            return Checkout("/".join(parts) or ".", frozenset(found))
        if os.path.lexists(dot_git):
            return None  # a worktree's or a submodule's: its config is elsewhere
        if not parts:
            return None
        parts.pop()


def remote_urls(text: str) -> list[str]:
    """The ``url`` and ``pushurl`` of each ``[remote "..."]`` section of a Git config."""
    urls = []
    in_remote = False
    for raw in text.splitlines():
        line = raw.strip()
        header = _SECTION.match(line)
        if header is not None:
            section, subsection = header.group(1), header.group(2)
            in_remote = section.lower() == "remote" and subsection is not None
            in_remote = in_remote or section.lower().startswith("remote.")
            line = line[header.end() :].strip()  # ``[remote "o"] url = x`` is allowed
        if not in_remote or not line or line[0] in "#;":
            continue
        found = _KEY.match(line)
        if found is not None and found.group(1).lower() in _REMOTE_URLS:
            value = _value(found.group(2) or "")
            if value:
                urls.append(value)
    return urls


def _value(text: str) -> str:
    """A config value: its quotes taken off and a comment after it left out."""
    out = []
    quoted = False
    escaped = False
    for char in text:
        if escaped:
            out.append(char)
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == '"':
            quoted = not quoted
        elif char in "#;" and not quoted:
            break
        else:
            out.append(char)
    return "".join(out).strip()


def repository(url: str) -> tuple[str, str] | None:
    """The host and path a Git URL names, lower case, without a trailing ``.git`` or ``/``; None
    for a path on this machine, or a URL that names no host."""
    url = url.strip()
    if "://" in url:
        try:
            parts = urlsplit(url)
            host = parts.hostname
        except ValueError:
            return None
        if parts.scheme.lower() == "file" or not host:
            return None
        path = parts.path
    else:
        scp = _SCP.match(url)
        if scp is None:
            return None
        host, path = scp.group(1), scp.group(2)
    path = path.strip("/")
    path = path.removesuffix(".git").rstrip("/")
    if not path:
        return None
    return host.lower(), path.lower()


def shown(url: str) -> str:
    """A Git URL as it can be shown: without the user and password it may hold."""
    if "://" not in url:
        return url.split("@", 1)[-1] if _SCP.match(url) else url
    try:
        parts = urlsplit(url)
        netloc = parts.netloc.rsplit("@", 1)[-1]
        return parts._replace(netloc=netloc).geturl()
    except ValueError:
        return "(a URL that cannot be read)"
