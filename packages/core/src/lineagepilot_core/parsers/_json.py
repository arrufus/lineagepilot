"""JSON loading: orjson if it is already importable, the standard library otherwise.

orjson is never a dependency (design section 4.4). Spike S2 found stdlib ``json`` adds
0.1-0.4 s to a 5,000-model cold index and lowers peak memory, so it is a safe default.
"""

from __future__ import annotations

import json
import os
import stat
from pathlib import Path
from typing import Any

try:
    import orjson
except ImportError:  # pragma: no cover - depends on the environment
    orjson = None  # type: ignore[assignment]


class TooDeep(ValueError):
    """JSON nested deeper than the decoder can follow."""


def loads(data: bytes | str) -> Any:
    """Decode JSON. Raises ``ValueError`` (``json.JSONDecodeError``) on bad input.

    Whatever orjson refuses goes to the standard library, so both paths accept the same
    documents: orjson rejects lone surrogate escapes (``\\ud800``) that stdlib allows.
    """
    if orjson is not None:
        try:
            return orjson.loads(data)
        except ValueError:
            pass
    try:
        return json.loads(data)
    except RecursionError:
        # orjson refuses JSON nested past 1,024 levels, and the standard library then recurses
        # once a level: past its stack, a ValueError like any other bad JSON (12.3)
        raise TooDeep("the JSON is nested too deeply") from None


def load_file(path: str | Path) -> Any:
    """Read and decode a JSON file. Raises ``OSError`` or ``ValueError``.

    Opened without blocking, and read only if it is a regular file then: a FIFO put where a caller
    checked the file would block a plain ``open`` for ever (12.3)."""
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(path, flags), "rb") as f:
        if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
            raise OSError(f"not a regular file: {path}")
        return loads(f.read())


def dumps(value: Any) -> bytes:
    """Encode compact JSON as bytes.

    Falls back to ASCII-escaped stdlib output when orjson refuses a value: manifest
    strings can hold lone surrogates (from ``\\ud800`` escapes), which orjson and UTF-8
    cannot encode.
    """
    if orjson is not None:
        try:
            return orjson.dumps(value)
        except TypeError:  # orjson.JSONEncodeError is a TypeError
            pass
    return json.dumps(value, separators=(",", ":")).encode("ascii")
