"""A reader's scan as a file, decoded a batch at a time as it is linked (LP-ey9).

A reader's child process writes what it read to a file, and the language server links it in its
own process, one scan at a time (LP-8as). Decoded whole, a scan takes 4 to 6 times its size, and
``json.loads`` of a scan of 6 to 9 MB held the GIL for 26 to 44 ms, which every request waited
for. So the file is JSON lines, as a snapshot is (snapshot format 3, LP-dtt): a header, with each
of the scan's lists named and counted and everything else in it, then each list's records in
batches of about ``BATCH_BYTES``, one JSON array a line.

``ScanFile`` is the scan as a mapping, as a linker takes it. Each list is ``Records``, which
decodes a batch only as it is iterated, and lets each record go once it has been taken: a linker
that takes a list's records one at a time holds one batch of them, and what it keeps. Iterating
again decodes again. A linker takes a scan's lists through ``each`` and ``strings``, which take
them from a scan file or from a scan that was never written, as the CLI links it.

Lists inside a record are plain lists: only the scan's own lists are in batches. A linker takes
them through ``objects`` and ``strings``.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from lineagepilot_core.parsers import _json

# About half a millisecond to decode, so a link's step stays short. A record larger than this is
# a batch of its own.
BATCH_BYTES = 64 * 2**10
# What a header says it is, and the version of this format
FORMAT = ["lineagepilot-scan", 1]
# The standard library's decoder, as the server used before: orjson, where it can be imported,
# takes several times a document's size while it decodes it (a scan of 4 MB peaked at 60 MB),
# and one record can be more than a megabyte, as Airflow's for a Cosmos DAG over every model is
_decode = json.loads


class ScanError(ValueError):
    """A scan file that cannot be read."""


# Writing


def write_scan(scan: Mapping[str, Any], path: Path, batch_bytes: int | None = None) -> None:
    """Write ``scan`` to ``path``, atomically: each list that is not empty in batches of about
    ``batch_bytes`` (``BATCH_BYTES``), and the rest of the scan in the header."""
    batch_bytes = BATCH_BYTES if batch_bytes is None else batch_bytes
    head: dict[str, Any] = {}
    sections: list[list[Any]] = []
    lines: list[bytes] = []
    for key, value in scan.items():
        if isinstance(value, list) and value:
            batches = _batches(value, batch_bytes)
            sections.append([key, len(value), len(batches)])
            lines += batches
        else:
            head[key] = value
    temporary = path.with_name(f"{path.name}.tmp")
    try:
        with temporary.open("wb") as f:
            # Compact JSON has no line breaks
            f.write(_json.dumps({"format": FORMAT, "head": head, "sections": sections}) + b"\n")
            for line in lines:
                f.write(line + b"\n")
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _batches(records: list[Any], batch_bytes: int) -> list[bytes]:
    batches: list[bytes] = []
    batch: list[bytes] = []
    size = 0
    for record in records:
        encoded = _json.dumps(record)
        if batch and size + len(encoded) > batch_bytes:
            batches.append(b"[" + b",".join(batch) + b"]")
            batch, size = [], 0
        batch.append(encoded)
        size += len(encoded) + 1
    batches.append(b"[" + b",".join(batch) + b"]")
    return batches


# Reading


class Records:
    """One of a scan file's lists, decoded a batch at a time as it is iterated."""

    def __init__(self, key: str, data: bytes, lines: list[tuple[int, int]], count: int) -> None:
        self.key = key
        self._data = data
        self._lines = lines
        self._count = count

    def __len__(self) -> int:
        return self._count

    def __iter__(self) -> Iterator[Any]:
        left = self._count
        for start, end in self._lines:
            try:
                batch = _decode(self._data[start:end])
            except ValueError:
                raise ScanError(f"a batch of '{self.key}' is not JSON") from None
            if not isinstance(batch, list) or not batch or len(batch) > left:
                raise ScanError(f"a batch of '{self.key}' is not one")
            left -= len(batch)
            for index in range(len(batch)):
                yield batch[index]
                batch[index] = None  # once taken, the record is the linker's to keep or let go
        if left:
            raise ScanError(f"'{self.key}' has fewer records than its count")

    def __repr__(self) -> str:
        return f"Records({self.key!r}, {self._count})"


class ScanFile(Mapping[str, Any]):
    """A scan, from the bytes of its file: its lists are ``Records``. ``ScanError`` if the
    header or the file's lines are not what the header says; a batch is only checked as it is
    decoded."""

    def __init__(self, data: bytes) -> None:
        end = data.find(b"\n")
        if end < 0:
            raise ScanError("it has no header")
        try:
            header = _decode(data[:end])
        except ValueError:
            raise ScanError("its header is not JSON") from None
        if not isinstance(header, dict) or header.get("format") != FORMAT:
            raise ScanError("it is not a scan file of this version")
        head, sections = header.get("head"), header.get("sections")
        if not isinstance(head, dict) or not isinstance(sections, list):
            raise ScanError("its header is not one")
        lines = _lines(data, end + 1)
        self._head = head
        self._lists: dict[str, Records] = {}
        taken = 0
        for section in sections:
            if not (
                isinstance(section, list)
                and len(section) == 3
                and isinstance(section[0], str)
                and section[0] not in head
                and section[0] not in self._lists
                and all(isinstance(n, int) and n > 0 for n in section[1:])
                and section[2] <= section[1]
            ):
                raise ScanError("a list in its header is not one")
            key, count, batches = section
            self._lists[key] = Records(key, data, lines[taken : taken + batches], count)
            taken += batches
        if taken != len(lines):
            raise ScanError("its lines are not the batches its header counts")

    def __getitem__(self, key: str) -> Any:
        if key in self._lists:
            return self._lists[key]
        return self._head[key]

    def __iter__(self) -> Iterator[str]:
        yield from self._head
        yield from self._lists

    def __len__(self) -> int:
        return len(self._head) + len(self._lists)


def _lines(data: bytes, start: int) -> list[tuple[int, int]]:
    """Where each line after the header starts and ends. Every line ends with a line break."""
    lines = []
    while start < len(data):
        end = data.find(b"\n", start)
        if end < 0:
            raise ScanError("it ends inside a line")
        lines.append((start, end))
        start = end + 1
    return lines


# Taking a scan's lists, from a file or not


def each(value: Any) -> Iterator[dict[str, Any]]:
    """The objects in one of a scan's lists, one at a time; from a scan file, decoded as they
    come. Anything but a list gives none."""
    if isinstance(value, (list, Records)):
        for item in value:
            if isinstance(item, dict):
                yield item


def strings(value: Any) -> list[str]:
    """The strings in one of a scan's lists, or in a list in one of its records; anything but a
    list gives none."""
    if isinstance(value, (list, Records)):
        return [item for item in value if isinstance(item, str)]
    return []


def objects(value: Any) -> list[dict[str, Any]]:
    """The objects in a list in one of a scan's records; anything but a list gives none. One of
    the scan's own lists is taken a batch at a time, with ``each``."""
    return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []


def keys(value: Any) -> list[str]:
    """The string keys of one of a scan's objects, such as its files' hashes; anything but an
    object gives none."""
    if isinstance(value, dict):
        return [key for key in value if isinstance(key, str)]
    return []
