"""Reading the client's messages a whole message at a time (LP-qji), and writing the server's a
piece at a time (LP-8as)."""

from __future__ import annotations

import io
import json
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from lsprotocol import types
from pygls.io_ import StdinAsyncReader, run_async
from pygls.protocol.json_rpc import JsonRPCProtocol

from lineagepilot_lsp import stdio
from lineagepilot_lsp.server import LineagePilotServer
from lineagepilot_lsp.stdio import Escaped, MessageReader, message_pieces, write_message


def message(body: dict, content_type: bool = True) -> bytes:
    data = json.dumps(body).encode()
    header = f"Content-Length: {len(data)}\r\n"
    if content_type:
        header += "Content-Type: application/vscode-jsonrpc; charset=utf-8\r\n"
    return header.encode() + b"\r\n" + data


class Counting(ThreadPoolExecutor):
    """Counts the reads done on the thread: each comes back to the event loop."""

    def __init__(self) -> None:
        super().__init__(max_workers=1)
        self.reads = 0

    def submit(self, fn, /, *args, **kwargs):
        self.reads += 1
        return super().submit(fn, *args, **kwargs)


async def read_all(reader, calls) -> list[bytes]:
    """What ``reader`` gives for each call in turn: a line, or a number of bytes."""
    found = []
    for call in calls:
        read = reader.readline() if call == "line" else reader.readexactly(call)
        found.append(await read)
    return found


async def test_it_reads_what_pyglss_reader_reads():
    stream = message({"id": 1}) + b"Content-Length: 99\r\n\r\npartial"
    # A body read short of its length, and one past it, as a malformed message would be
    calls = ["line", "line", "line", 5, 6, "line", "line", 99, "line"]
    ours = await read_all(MessageReader(io.BytesIO(stream)), calls)
    theirs = await read_all(StdinAsyncReader(io.BytesIO(stream)), calls)
    assert ours == theirs
    assert ours[3:5] == [b'{"id"', b": 1}Co"]
    assert ours[-2:] == [b"partial", b""]  # a body cut short, then the end of input


async def test_a_message_is_one_read_on_the_thread():
    stream = message({"id": 1, "method": "a"}) + message({"id": 2}, content_type=False)
    executor = Counting()
    reader = MessageReader(io.BytesIO(stream), executor)
    assert await reader.readline() == b"Content-Length: 24\r\n"
    assert executor.reads == 1
    assert await reader.readline() == b"Content-Type: application/vscode-jsonrpc; charset=utf-8\r\n"
    assert await reader.readline() == b"\r\n"
    assert await reader.readexactly(24) == b'{"id": 1, "method": "a"}'
    assert executor.reads == 1
    assert await reader.readline() == b"Content-Length: 9\r\n"
    assert await reader.readline() == b"\r\n"
    assert await reader.readexactly(9) == b'{"id": 2}'
    assert executor.reads == 2
    assert await reader.readline() == b""


async def test_it_reads_no_further_than_the_message():
    """The client sends the next message only once this one is answered: reading on would
    wait for ever."""

    class Pipe(io.RawIOBase):
        def __init__(self, data: bytes) -> None:
            self.data, self.asked_past_the_end = data, threading.Event()

        def readable(self) -> bool:
            return True

        def readinto(self, buffer) -> int:
            if not self.data:
                self.asked_past_the_end.set()
                return 0
            n = min(len(buffer), len(self.data))
            buffer[:n], self.data = self.data[:n], self.data[n:]
            return n

    pipe = Pipe(message({"id": 1}))
    reader = MessageReader(io.BufferedReader(pipe, buffer_size=1))
    await reader.readline()
    assert not pipe.asked_past_the_end.is_set()


async def test_a_header_without_a_length_reads_no_body():
    stream = b"X-Other: 1\r\n\r\n" + message({"id": 3})
    reader = MessageReader(io.BytesIO(stream))
    assert await reader.readline() == b"X-Other: 1\r\n"
    assert await reader.readline() == b"\r\n"
    assert reader._read == b""  # the next message is read when asked for
    assert await reader.readline() == b"Content-Length: 9\r\n"


async def test_pygls_handles_each_message_read_so():
    stream = message({"jsonrpc": "2.0", "method": "a", "params": {}})
    stream += message({"jsonrpc": "2.0", "method": "b", "params": {}}, content_type=False)
    handled = []

    class Protocol:
        def structure_message(self, data):
            return data

        def handle_message(self, data):
            handled.append(data["method"])

    await run_async(threading.Event(), MessageReader(io.BytesIO(stream)), Protocol())
    assert handled == ["a", "b"]


# Escapes every way there is: quotes, controls, beyond ASCII and the BMP, and a lone surrogate
AWKWARD = 'a"\\\n\t\x00é€\U0001f600\ud800z'
CONTENT_TYPE = "application/vscode-jsonrpc; charset=utf-8"


@pytest.fixture
def short_pieces(monkeypatch):
    monkeypatch.setattr(stdio, "PIECE", 5)


def reply(**result) -> dict:
    return {"id": 1, "jsonrpc": "2.0", "result": result}


class TestPieces:
    def test_a_message_without_a_long_string_is_one_piece(self):
        message = reply(content=AWKWARD * 1000, nodes=3)
        assert message_pieces(message, None) == [json.dumps(message)]

    def test_a_long_string_is_escaped_a_piece_at_a_time(self, short_pieces):
        message = reply(format="json", content=AWKWARD * 7, other=AWKWARD * 3, nodes=3)
        pieces = message_pieces(message, None)
        assert "".join(map(str, pieces)) == json.dumps(message)
        # What is before each string, its quotes and the string itself; then the rest
        assert len(pieces) == 4 + 4 + 1
        long = [p for p in pieces if isinstance(p, Escaped)]
        # Each is escaped in slices of 5 characters, only as it is written (LP-1uhu)
        assert [len(list(p.pieces())) for p in long] == [
            -(-len(AWKWARD) * 7 // 5),
            -(-len(AWKWARD) * 3 // 5),
        ]
        assert [len(p) for p in long] == [len(json.dumps(AWKWARD * n)) - 2 for n in (7, 3)]

    def test_a_long_string_is_kept_once_and_escaped_only_as_it_is_written(self, short_pieces):
        content = AWKWARD * 7
        pieces = message_pieces(reply(content=content), None)
        [piece] = [p for p in pieces if isinstance(p, Escaped)]
        assert piece.value is content and not hasattr(piece, "__dict__")

    def test_only_a_replys_result_is_split(self, short_pieces):
        for message in (
            {"jsonrpc": "2.0", "method": "m", "params": {"content": AWKWARD * 3}},
            {"id": 1, "jsonrpc": "2.0", "result": [AWKWARD * 3]},
            reply(nested={"content": AWKWARD * 3}),
        ):
            assert message_pieces(message, None) == [json.dumps(message)]

    def test_a_string_the_same_as_a_mark_is_sent_whole(self, monkeypatch):
        monkeypatch.setattr(stdio, "PIECE", 20)  # the content is longer, the mark is not
        message = reply(content=AWKWARD * 3, other="\x00lineagepilot 0")
        assert message_pieces(message, None) == [json.dumps(message)]

    def test_what_json_cannot_write_is_given_to_default(self, short_pieces):
        message = reply(content=AWKWARD * 3, when=object())
        pieces = message_pieces(message, lambda value: "then")
        assert "".join(map(str, pieces)) == json.dumps(message, default=lambda value: "then")


class TestWrite:
    def written(self, pieces) -> list[bytes]:
        writes: list[bytes] = []
        write_message(writes.append, pieces, CONTENT_TYPE)
        return writes

    def test_a_short_message_is_one_write_as_pygls_writes_it(self):
        body = json.dumps(reply(content=AWKWARD))
        header = f"Content-Length: {len(body)}\r\nContent-Type: {CONTENT_TYPE}\r\n\r\n"
        assert self.written([body]) == [(header + body).encode()]

    async def test_a_long_message_is_written_a_piece_at_a_time(self, short_pieces):
        message = reply(content=AWKWARD * 7, nodes=3)
        writes = self.written(message_pieces(message, None))
        assert writes[0].startswith(b"Content-Length: ") and writes[0].endswith(b"\r\n\r\n")
        assert all(len(w) <= 5 for w in writes[1:])
        reader = MessageReader(io.BytesIO(b"".join(writes)))
        length = int((await reader.readline()).split(b": ")[1])
        assert await reader.readline() == f"Content-Type: {CONTENT_TYPE}\r\n".encode()
        assert await reader.readline() == b"\r\n"
        assert json.loads(await reader.readexactly(length)) == message
        assert await reader.readexactly(1) == b""


class TestTheServerSends:
    """The server's protocol writes what pygls's would, a piece at a time."""

    def sent(self, protocol, send) -> bytes:
        writes: list[bytes] = []
        protocol.set_writer(type("Writer", (), {"write": staticmethod(writes.append)})())
        send()
        return b"".join(writes)

    @pytest.mark.parametrize("content", [AWKWARD, AWKWARD * 7])
    def test_a_reply(self, short_pieces, content):
        protocol = LineagePilotServer().protocol
        result = {"format": "json", "content": content, "nodes": 3}

        def reply_to(n):
            return lambda: protocol._send_response(n, result)

        ours = self.sent(protocol, reply_to(1))
        protocol._send_data = lambda data: JsonRPCProtocol._send_data(protocol, data)
        assert ours == self.sent(protocol, reply_to(1))

    @pytest.mark.parametrize(
        "result",
        [
            # One of this server's own: a mapping of JSON, written as it is
            {"impacted": [{"id": "model.p.a", "depth": 1, "via": None}], "truncated": False},
            # With what only the converter can write, met as json writes it
            {
                "range": types.Range(types.Position(1, 2), types.Position(3, 4)),
                "kind": types.MessageType.Warning,
                "lens": [
                    types.CodeLens(range=types.Range(types.Position(0, 0), types.Position(0, 1)))
                ],
            },
            None,
            [types.CodeLens(range=types.Range(types.Position(0, 0), types.Position(0, 1)))],
        ],
    )
    def test_any_reply(self, result):
        protocol = LineagePilotServer().protocol
        ours = self.sent(protocol, lambda: protocol._send_response(7, result))
        protocol._send_data = lambda data: JsonRPCProtocol._send_data(protocol, data)
        assert ours == self.sent(protocol, lambda: protocol._send_response(7, result))

    def test_a_notification(self, short_pieces):
        protocol = LineagePilotServer().protocol
        params = {"content": AWKWARD * 7}
        ours = self.sent(protocol, lambda: protocol.notify("lineage/indexUpdated", params))
        protocol._send_data = lambda data: JsonRPCProtocol._send_data(protocol, data)
        assert ours == self.sent(protocol, lambda: protocol.notify("lineage/indexUpdated", params))
