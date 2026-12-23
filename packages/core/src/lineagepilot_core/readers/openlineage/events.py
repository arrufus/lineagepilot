"""One OpenLineage file's events, decoded as data (task 11.6).

A file holds one event or a list of events in JSON, or one event to a line in JSON Lines (the
mapping note). The OpenLineage client's file transport appends one event a line to a file of any
name, so a ``.json`` file that is not one JSON document is read as JSON Lines when its first line is
an event.
Everything is decoded through ``safe_json``: a document within the cap on a file, and in JSON Lines
each line alone, within a cap of its own, so one huge line costs that line only.

An event is read when its ``schemaURL`` names OpenLineage's spec of major version 1 or 2, as
``https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent`` does. A key that a newer
version adds is ignored. Any other major version is an unknown that names it. A URL in an event is
data: nothing here, or anywhere in the reader, opens a connection.
"""

from __future__ import annotations

import datetime
import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

from lineagepilot_core.parsers import safe_json

# The spec at the pin is 2-0-2 (the mapping note's Versions): 1 and 2 are read
SCHEMA_URL = re.compile(
    r"https?://openlineage\.io/spec/(\d{1,4})-(\d{1,4})-(\d{1,4})/OpenLineage\.json(?:#.*)?",
    re.IGNORECASE | re.DOTALL,
)
READ_MAJORS = frozenset({1, 2})
# A line of JSON Lines: an event with large facets, such as a column lineage facet over hundreds
# of columns, is well under it
LINE_CAP = 4 * 2**20
RUN, JOB, DATASET = "run", "job", "dataset"
_TIME = re.compile(
    r"(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2})(?::(\d{2})(?:[.,](\d+))?)?"
    r"\s*(?:([Zz])|([+-])(\d{2}):?(\d{2}))?"
)


@dataclass(frozen=True)
class Undecoded:
    """A part of a file that is not JSON, or is over a limit (``limit``): why, at a line."""

    line: int
    reason: str
    limit: bool = False


def spec_version(event: Any) -> tuple[int, int, int] | None:
    """The OpenLineage spec an event's ``schemaURL`` names; None for any other URL or none."""
    url = event.get("schemaURL") if isinstance(event, dict) else None
    if not isinstance(url, str) or len(url) > 1000:
        return None
    found = SCHEMA_URL.fullmatch(url.strip())
    if found is None:
        return None
    major, minor, patch = (int(part) for part in found.groups())
    return major, minor, patch


def version_text(version: tuple[int, int, int]) -> str:
    return "-".join(str(part) for part in version)


def kind_of(event: dict[str, Any]) -> str | None:
    """``run``, ``job`` or ``dataset``, by the keys the spec's ``oneOf`` tells them apart by; None
    for an object that is none of them."""
    has_job = isinstance(event.get("job"), dict)
    if has_job and isinstance(event.get("run"), dict):
        return RUN
    if has_job and "run" not in event:
        return JOB
    if isinstance(event.get("dataset"), dict) and "job" not in event and "run" not in event:
        return DATASET
    return None


def event_time(value: Any) -> datetime.datetime | None:
    """An ``eventTime`` in ISO 8601, as an aware time; one with no offset is UTC. None for anything
    else. Parsed here, not by ``fromisoformat``, which before Python 3.11 refuses a ``Z`` and more
    than six digits of a second, as the Java client writes them."""
    if not isinstance(value, str) or len(value) > 64:
        return None
    found = _TIME.fullmatch(value.strip())
    if found is None:
        return None
    year, month, day, hour, minute, second, fraction, _, sign, hours, minutes = found.groups()
    micro = int((fraction or "0")[:6].ljust(6, "0"))
    offset = datetime.timedelta(0)
    if sign:
        offset = datetime.timedelta(hours=int(hours), minutes=int(minutes))
        offset = -offset if sign == "-" else offset
    try:
        zone = datetime.timezone(offset)
        return datetime.datetime(
            int(year), int(month), int(day), int(hour), int(minute), int(second or 0), micro, zone
        )
    except ValueError:  # out of range: month 13, an offset of a day
        return None


def stated(time: datetime.datetime | None) -> str | None:
    """A time as the review states it: in ISO 8601, in UTC, to the second."""
    if time is None:
        return None
    return time.astimezone(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Decoded:
    """A file's values, each with its line: ``items`` gives ``(line, value)``, where a value that
    could not be decoded is an ``Undecoded``. ``error`` says why nothing could be, for a document
    that is not JSON, or is over a budget."""

    def __init__(self, data: bytes, json_lines: bool, cap: int) -> None:
        self.data = data
        self.cap = cap
        self.error: Undecoded | None = None
        self.lines = json_lines
        self._document: list[tuple[int, Any]] | None = None
        if not json_lines:
            self._decode_document()

    def _decode_document(self) -> None:
        try:
            value = safe_json.loads(self.data, max_bytes=self.cap)
        except safe_json.JSONError as e:  # too large or too deep: never JSON Lines either
            self.error = Undecoded(safe_json.error_line(e), str(e), True)
            return
        except ValueError as e:
            # The file transport's appended events: JSON Lines in a file of any name
            first = next(self._lines(), None)
            if first is not None and isinstance(first[1], dict):
                self.lines = True
                return
            self.error = Undecoded(safe_json.error_line(e), _decoding(e))
            return
        if isinstance(value, dict):
            self._document = [(self._lines_of([value])[0], value)]
        elif isinstance(value, list):
            lines = self._lines_of(value)
            self._document = list(zip(lines, value, strict=True))
        else:
            self.error = Undecoded(1, "it is not an event, or a list of events")

    def _lines_of(self, values: list[Any]) -> list[int]:
        """The line each event of a document starts near: that of its ``eventTime``, found in
        order. JSON keeps no lines, so the text is searched, as ``safe_json.ValueLines`` does."""
        text = self.data.decode("utf-8", "replace")
        found = safe_json.ValueLines(text, ("eventTime",))
        lines, last = [], 1
        for value in values:
            time = value.get("eventTime") if isinstance(value, dict) else None
            if isinstance(time, str):
                last = found.find(time, last)
            lines.append(last)
        return lines

    def items(self) -> Iterator[tuple[int, Any]]:
        if self.error is not None:
            return
        if self._document is not None:
            yield from self._document
        else:
            yield from self._lines()

    def _lines(self) -> Iterator[tuple[int, Any]]:
        """Each line that is not blank, decoded alone, a line at a time."""
        data, start, line = self.data, 0, 0
        while start < len(data):
            end = data.find(b"\n", start)
            end = len(data) if end < 0 else end
            line += 1
            text = data[start:end]
            start = end + 1
            if not text.strip():
                continue
            if len(text) > LINE_CAP:
                yield line, Undecoded(line, f"the line is over {LINE_CAP // 2**20} MB", True)
                continue
            try:
                yield line, safe_json.loads(text, max_bytes=LINE_CAP)
            except safe_json.JSONError as e:  # too large or too deep
                yield line, Undecoded(line, str(e), True)
            except ValueError as e:
                yield line, Undecoded(line, _decoding(e))


def _decoding(error: ValueError) -> str:
    """Why a text is not JSON, in a few words: never the text itself."""
    if isinstance(error, UnicodeDecodeError):
        return "it is not UTF-8"
    message = getattr(error, "msg", None)
    if isinstance(message, str) and len(message) <= 100:
        return f"it is not JSON: {message}"
    return "it is not JSON"
