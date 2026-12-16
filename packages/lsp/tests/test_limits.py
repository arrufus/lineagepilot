"""The server's watch on its children's memory, on its event loop (audit LP-SEC-05, LP-q9h). The
limit itself, and the CLI's watch, are the core's: packages/core/tests/test_children.py."""

from __future__ import annotations

import asyncio
import logging

import pytest
from lineagepilot_core import children, limits

from lineagepilot_lsp import indexing, readers


@pytest.mark.skipif(
    limits.resident_bytes(__import__("os").getpid()) is None,
    reason="resident memory is not measured on this platform",
)
async def test_the_server_stops_a_child_that_uses_too_much_memory(monkeypatch):
    monkeypatch.setattr(children, "memory_limit_of", lambda cmd: 300 * 2**20)
    grow = (
        "import time\n"
        "blocks = []\n"
        "for _ in range(40):\n"
        "    blocks.append(bytearray(50 * 2**20))\n"  # zero-filled, so resident
        "    time.sleep(0.05)\n"
        'print(\'{"event": "done"}\')\n'
    )
    events = []

    async def on_event(event):
        events.append(event)

    # The interpreter the server starts its children with: on Windows a virtual environment's
    # python.exe is a launcher, whose memory says nothing about the child it starts (LP-qy0.10)
    exit_ = await indexing.run_worker([children.interpreter(), "-c", grow], on_event)
    assert exit_.over_memory == 300 * 2**20
    assert events == []
    assert "used more than 0.3 GB of memory" in exit_.stopped("the indexer")


async def test_the_watch_reads_a_childs_memory_again_while_it_runs(monkeypatch, caplog):
    """LP-q9h: on macOS and Windows the watch is the only limit, and one failed reading used to
    end it, with nothing said."""
    readings = iter([None, None, None, None, 10, 100])
    monkeypatch.setattr(limits, "resident_bytes", lambda pid: next(readings))
    monkeypatch.setattr(limits, "MEMORY_POLL_S", 0)
    killed: list[int] = []
    exceeded: list[int] = []
    with caplog.at_level(logging.WARNING, logger=indexing.__name__):
        watch = indexing._watch_memory(1, 50, lambda: killed.append(1), exceeded, lambda: True)
        await asyncio.wait_for(watch, 5)
    assert killed == [1] and exceeded == [50]
    said = [r.getMessage() for r in caplog.records]
    assert len([m for m in said if "could not be read 3 times in a row" in m]) == 1, said


async def test_the_watch_ends_quietly_once_the_child_has_exited(monkeypatch, caplog):
    monkeypatch.setattr(limits, "resident_bytes", lambda pid: None)
    with caplog.at_level(logging.WARNING, logger=indexing.__name__):
        watch = indexing._watch_memory(1, 50, lambda: None, [], lambda: False)
        await asyncio.wait_for(watch, 5)
    assert caplog.records == []


async def test_a_scan_that_fails_as_it_is_stopped_does_not_stop_the_shutdown():
    """On Windows a scan cancelled mid-read could not delete its open output file, and the
    PermissionError escaped stop(), so the server never finished shutting down."""
    import asyncio

    scanner = readers.ReaderRunner.__new__(readers.ReaderRunner)
    scanner.scan = None

    async def fails_in_cleanup():
        try:
            await asyncio.sleep(10)
        finally:
            raise PermissionError("the file is in use")

    scanner._task = asyncio.create_task(fails_in_cleanup())
    await asyncio.sleep(0)
    await scanner.stop()
    assert scanner._task.done()
