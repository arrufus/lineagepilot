"""Each manifest decoded once for every reader's child process (LP-dbg).

Airflow's and Dagster's readers each decode the manifest whole to evaluate selectors: about 665 MB
at 5,000 models for a 138 MB file, of which their view (``manifest.Manifest``) keeps a fraction. A
child given a folder of views (``keep_in``) writes the view of each manifest it decodes there, and
reads the view in place of a manifest it was made from: so do the other readers' children, and
every later read. A child that finds another decoding the same manifest waits for its view, so
two never decode it at once.

A view is a manifest's while the file's path, size, times and file ID are those it was made from.
It is written only if they did not change while the manifest was decoded, and it is replaced as a
whole, so a child never reads half of one. The lock is the operating system's, which lets go when
its process ends: a child stopped while it decodes, for its memory or its time, leaves nothing
held, and one that waits stops waiting after ``WAIT_S`` and decodes the manifest itself.
"""

from __future__ import annotations

import contextlib
import dataclasses
import hashlib
import logging
import os
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

from lineagepilot_core.parsers import _json

logger = logging.getLogger(__name__)

# The view's layout, with the fields of a node (``manifest.Node``): a change to either makes the
# views written before it someone else's
FORMAT = 1
# How long a child waits for another's view of the same manifest: decoding one takes 0.45 s at
# 5,000 models, and a child has 120 s in all
WAIT_S = 30.0
POLL_S = 0.05
# The views kept in a folder, the most recently used: one per dbt project the readers read
KEEP = 8
SUFFIX = ".view.json"

_folder: Path | None = None


def keep_in(folder: str | Path | None) -> None:
    """Keep each manifest's view in ``folder``, in this process; None, to keep none."""
    global _folder
    _folder = Path(folder) if folder else None


def folder() -> Path | None:
    return _folder


def load(path: str, decode: Callable[[], Any], size_cap: int) -> Any:
    """The manifest at ``path``: its view if one is kept, or ``decode()``, whose result's view is
    then kept. Without a folder, ``decode()``."""
    from lineagepilot_core.readers.common import manifest as m  # it imports this module

    where = _folder
    key = _key(path)
    if where is None or key is None:
        return decode()
    view = where / f"{key}{SUFFIX}"
    found = _read(view, path, size_cap, m)
    if found is not None:
        return found
    try:
        where.mkdir(parents=True, exist_ok=True)
    except OSError:
        return decode()
    with _locked(where / f"{key}.lock", time.monotonic() + WAIT_S) as held:
        if held:
            # Another child may have written it while this one waited
            found = _read(view, path, size_cap, m)
            if found is not None:
                return found
        manifest = decode()
        if held and _key(path) == key:
            try:
                data = _dump(manifest, m)
            except Exception:  # a view not kept costs the next child a decode, never this one
                logger.exception("The manifest's view could not be made")
            else:
                _write(where, view, data)
        return manifest


def _key(path: str) -> str | None:
    """What a view is of: the file as it is now, by its path, size, times and file ID. The path is
    the one ``load_manifest`` checked, a real path for a manifest in the workspace: it is not
    resolved again."""
    try:
        real = os.path.abspath(path)
        st = os.stat(real)
    except (OSError, ValueError):
        return None
    from lineagepilot_core.readers.common.manifest import Node

    fields = ",".join(f.name for f in dataclasses.fields(Node))
    stamp = f"{FORMAT}\0{fields}\0{real}\0{st.st_size}\0{st.st_mtime_ns}\0{st.st_ctime_ns}\0"
    return hashlib.sha256(f"{stamp}{st.st_ino}".encode("utf-8", "surrogatepass")).hexdigest()


def _dump(manifest: Any, m: Any) -> bytes:
    names = [f.name for f in dataclasses.fields(m.Node)]
    return _json.dumps(
        {
            "format": FORMAT,
            "fields": names,
            "nodes": [[getattr(n, name) for name in names] for n in manifest.nodes.values()],
            "selectors": manifest.selectors,
            "project_name": manifest.project_name,
            "metadata": manifest.metadata,
        }
    )


def _read(view: Path, path: str, size_cap: int, m: Any) -> Any:
    """The manifest from its view, or None if there is none to read. One that cannot be read is
    deleted, and the manifest decoded."""
    try:
        if view.stat().st_size > size_cap:
            return None
        data = _json.loads(view.read_bytes())
        names = [f.name for f in dataclasses.fields(m.Node)]
        if data.get("format") != FORMAT or data.get("fields") != names:
            raise ValueError("another layout")
        nodes = {row[0]: m.Node(*row) for row in data["nodes"]}
        manifest = m.Manifest(
            nodes=nodes,
            selectors=data["selectors"],
            project_name=data["project_name"],
            metadata=data["metadata"],
            path=path,
        )
    except FileNotFoundError:
        return None
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError) as e:
        logger.warning("Ignoring the manifest's view %s: %s", view.name, type(e).__name__)
        with contextlib.suppress(OSError):
            view.unlink()
        return None
    with contextlib.suppress(OSError):
        os.utime(view)  # the most recently used
    return manifest


def _write(where: Path, view: Path, data: bytes) -> None:
    """Write the view whole, then keep only the ``KEEP`` most recently used. A folder that cannot
    be written to costs the next child a decode, nothing more."""
    temporary = where / f"{view.name}.{os.getpid()}.tmp"
    try:
        temporary.write_bytes(data)
        os.replace(temporary, view)
    except OSError as e:
        logger.warning("The manifest's view could not be kept: %s", e.strerror or type(e).__name__)
        with contextlib.suppress(OSError):
            temporary.unlink()
        return
    try:
        views = sorted(where.glob(f"*{SUFFIX}"), key=lambda p: p.stat().st_mtime_ns, reverse=True)
    except OSError:
        return
    for old in views[KEEP:]:
        with contextlib.suppress(OSError):
            old.unlink()
        with contextlib.suppress(OSError):
            old.with_name(old.name.removesuffix(SUFFIX) + ".lock").unlink()


@contextlib.contextmanager
def _locked(path: Path, deadline: float) -> Iterator[bool]:
    """Hold the lock at ``path``, waiting for it until ``deadline``: whether it is held."""
    try:
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    except OSError:
        yield False
        return
    held = False
    try:
        while True:
            try:
                _lock(fd)
                held = True
                break
            except OSError:
                if time.monotonic() >= deadline:
                    logger.info("Another reader held the manifest past %.0f s", WAIT_S)
                    break
                time.sleep(POLL_S)
        yield held
    finally:
        if held:
            with contextlib.suppress(OSError):
                _unlock(fd)
        os.close(fd)


if os.name == "nt":  # pragma: no cover - Windows
    import msvcrt

    def _lock(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)

    def _unlock(fd: int) -> None:
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)

else:
    import fcntl

    def _lock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def _unlock(fd: int) -> None:
        fcntl.flock(fd, fcntl.LOCK_UN)
