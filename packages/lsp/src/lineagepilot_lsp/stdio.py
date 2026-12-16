"""Reading the client's messages from stdin a whole message at a time (LP-qji), and writing the
server's a piece at a time (LP-8as)."""

from __future__ import annotations

import asyncio
import inspect
import json
import re
from collections.abc import Callable
from concurrent.futures import Executor
from json.encoder import encode_basestring_ascii
from typing import Any, BinaryIO

# As pygls reads it (pygls.io_.run_async)
CONTENT_LENGTH = re.compile(rb"^Content-Length: (\d+)\r\n$")
# A message is written in pieces of this many characters, and a string in a reply's result
# longer than this is escaped a piece at a time
PIECE = 2**20


class MessageReader:
    """pygls's reader for stdin, but reading a whole message on the thread at once: its header
    and its body. pygls's own reader reads each line of the header, and then the body, on the
    thread, one read at a time.

    Each read on the thread comes back to the event loop, which then takes a turn or two, and
    while work runs a slice at a time (``slices``), each turn holds a slice. At 5,000 models a
    message read a line at a time waited eight turns, about 90 ms of CodeLens's 100. Read whole,
    it waits two.

    pygls reads the same lines and bytes as before, from what was read ahead. The reading stops
    at the end of the body the header gave the length of, or at the end of a header that gave
    none, so it never waits for a message the client sends only once this one is answered.
    """

    def __init__(self, stdin: BinaryIO, executor: Executor | None = None) -> None:
        self.stdin = stdin
        self.executor = executor
        self._read: bytearray = bytearray()  # read ahead, and not yet taken

    async def readline(self) -> bytes:
        """The next line, with its end; at the end of input, what is left, or nothing."""
        if b"\n" not in self._read:
            self._read += await self._on_thread(self._message)
        end = self._read.find(b"\n") + 1 or len(self._read)
        return self._take(end)

    async def readexactly(self, n: int) -> bytes:
        """The next ``n`` bytes, or fewer at the end of input."""
        if len(self._read) < n:
            self._read += await self._on_thread(self.stdin.read, n - len(self._read))
        return self._take(min(n, len(self._read)))

    def _message(self) -> bytes:
        """A header, and the body it gives the length of (on the thread)."""
        read = bytearray()
        length = 0
        while True:
            line = self.stdin.readline()
            read += line
            match = CONTENT_LENGTH.fullmatch(line)
            if match and not length:
                length = int(match.group(1))
            if not line or not line.strip():  # the end of input, or of the header
                break
        if line and length:
            read += self.stdin.read(length)
        return bytes(read)

    def _on_thread(self, read, *args) -> asyncio.Future[bytes]:
        return asyncio.get_running_loop().run_in_executor(self.executor, read, *args)

    def _take(self, n: int) -> bytes:
        taken = bytes(self._read[:n])
        del self._read[:n]
        return taken


def message_pieces(message: dict[str, Any], default: Callable[[Any], Any]) -> list[str]:
    """``message`` as ``json.dumps`` writes it, in pieces.

    A string of a reply's result longer than ``PIECE``, a whole graph's export say, is escaped a
    piece at a time and its pieces are never joined. Escaped whole, then joined to the rest of
    the message, an export of 19 MB took 47 MB more at once, at 5,000 models (LP-8as).
    """
    result = message.get("result")
    big = []
    if isinstance(result, dict):
        big = [k for k, v in result.items() if isinstance(v, str) and len(v) > PIECE]
    if not big:
        return [json.dumps(message, default=default)]
    # Each long string is first written as a mark, then put in its place
    marks = {key: f"\x00lineagepilot {n}" for n, key in enumerate(big)}
    rest = json.dumps({**message, "result": {**result, **marks}}, default=default)
    escaped = [json.dumps(mark) for mark in marks.values()]
    if any(rest.count(mark) != 1 for mark in escaped):  # a string the same as a mark
        return [json.dumps(message, default=default)]
    pieces = []
    for key, mark in zip(big, escaped, strict=True):
        before, _, rest = rest.partition(mark)
        value = result[key]
        pieces += [before, '"']
        # Escaped a character at a time, so a piece escapes as it would within the whole
        pieces += (
            encode_basestring_ascii(value[at : at + PIECE])[1:-1]
            for at in range(0, len(value), PIECE)
        )
        pieces.append('"')
    pieces.append(rest)
    return pieces


def write_message(write: Callable[[bytes], Any], pieces: list[str], content_type: str) -> None:
    """Write a message, its header and then its body, a piece at a time.

    pygls joins the header to the body and then encodes the whole: two more copies of a body
    that can be 20 MB. The body is ASCII (``json.dumps`` escapes the rest), so its length in
    characters is its length in bytes.
    """
    length = sum(map(len, pieces))
    header = f"Content-Length: {length}\r\nContent-Type: {content_type}\r\n\r\n"
    if length <= PIECE:  # most messages: one write, as pygls does
        _write(write, header + "".join(pieces))
        return
    _write(write, header)
    for piece in pieces:
        for at in range(0, len(piece), PIECE):
            _write(write, piece[at : at + PIECE])


def _write(write: Callable[[bytes], Any], text: str) -> None:
    written = write(text.encode("ascii"))
    if inspect.isawaitable(written):  # as pygls does, for a writer that is a coroutine
        asyncio.ensure_future(written)
