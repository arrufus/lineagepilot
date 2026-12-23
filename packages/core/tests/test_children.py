"""Child processes that read the workspace: their memory limit, how they are started, and how
the CLI runs and watches one (audit LP-SEC-05; LP-q9h, LP-id8). The language server's watch, on
its event loop, is tested in packages/lsp/tests/test_limits.py."""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import time

import pytest

from lineagepilot_core import children, limits
from lineagepilot_core.limits import MemoryWatch, Reading

MEASURED = limits.resident_bytes(os.getpid()) is not None


def python(code: str) -> list[str]:
    return [children.interpreter(), "-c", code]


class TestTheLimit:
    def test_it_scales_with_the_artifact_limit_within_the_machine(self):
        assert limits.memory_limit(1) >= min(limits.MIN_LIMIT, limits.physical_memory() or 1 << 62)
        total = limits.physical_memory()
        huge = limits.memory_limit(1 << 40)
        assert huge <= total * limits.MAX_SHARE if total else huge == 16 << 40

    def test_the_command_carries_it_for_the_parent_to_watch(self):
        cmd = children.command(
            sys.executable, children.bootstrap("x"), {"maxArtifactBytes": 1 << 30}
        )
        assert children.memory_limit_of(cmd) == limits.memory_limit(1 << 30)
        assert json.loads(cmd[5]) == {
            "memoryLimit": limits.memory_limit(1 << 30),
            "maxArtifactBytes": 1 << 30,
        }
        assert cmd[1:3] == ["-I", "-c"] and json.loads(cmd[4]) == sys.path
        assert children.memory_limit_of([sys.executable, "-c", "pass"]) is None

    @pytest.mark.skipif(
        not sys.platform.startswith("linux"),
        reason="only Linux limits the child itself; elsewhere the parent's watch applies",
    )
    def test_the_operating_system_stops_an_allocation_past_it(self):
        code = (
            "from lineagepilot_core import limits\n"
            "print(limits.apply_in_child(512 * 2**20))\n"
            "try:\n"
            "    bytearray(2 * 2**30)\n"
            "    print('allocated')\n"
            "except MemoryError:\n"
            "    print('MemoryError')\n"
        )
        out = subprocess.run(
            python(code), capture_output=True, text=True, timeout=60, check=True
        ).stdout.split()
        assert out[-1] == "MemoryError", out

    def test_a_windows_venv_launcher_is_skipped(self, monkeypatch, tmp_path):
        """Killing a launcher would leave the real interpreter running."""
        base = tmp_path / "python.exe"
        base.write_text("")
        monkeypatch.setattr(sys, "_base_executable", str(base), raising=False)
        monkeypatch.setattr(sys, "platform", "win32")
        assert children.interpreter() == str(base)
        monkeypatch.setattr(sys, "platform", "linux")
        assert children.interpreter() == sys.executable


class TestTheWatch:
    def test_it_reads_again_while_the_child_runs(self, monkeypatch, caplog):
        """LP-q9h: on macOS and Windows the watch is the only limit, and one failed reading used
        to end it, with nothing said."""
        readings = iter([None, None, None, None, 10, 100])
        monkeypatch.setattr(limits, "resident_bytes", lambda pid: next(readings))
        watch = MemoryWatch(1, 50, lambda: True)
        with caplog.at_level(logging.WARNING, logger=limits.__name__):
            seen = [watch.read() for _ in range(6)]
        assert seen == [Reading.AGAIN] * 5 + [Reading.OVER]
        said = [r.getMessage() for r in caplog.records]
        assert len([m for m in said if "could not be read 3 times in a row" in m]) == 1, said
        assert any("over its limit" in m for m in said)

    def test_it_ends_quietly_once_the_child_has_exited(self, monkeypatch, caplog):
        monkeypatch.setattr(limits, "resident_bytes", lambda pid: None)
        with caplog.at_level(logging.WARNING, logger=limits.__name__):
            assert MemoryWatch(1, 50, lambda: False).read() is Reading.GONE
        assert caplog.records == []


class TestRun:
    def test_a_child_reports_its_events_and_its_stderr(self):
        code = (
            "import sys\n"
            'print(\'{"event": "a"}\')\n'
            "print('not JSON')\n"
            "print('[1]')\n"
            "sys.stderr.write(''.join(f'line {n}\\n' for n in range(30)))\n"
            "sys.exit(3)\n"
        )
        lines: list[str] = []
        ended, events = children.run(python(code), 60, lines.append)
        assert ended.returncode == 3 and ended.over_memory is None
        assert events == [{"event": "a"}]
        assert len(lines) == 30 and ended.stderr_tail == lines[-children.STDERR_KEPT :]
        assert ended.stopped("the reader") == "the reader stopped without a result (exit code 3)"

    def test_a_child_past_its_time_is_stopped(self):
        began = time.monotonic()
        with pytest.raises(TimeoutError):
            children.run(python("import time; time.sleep(60)"), 0.5)
        assert time.monotonic() - began < 30

    def test_a_process_the_child_started_is_not_waited_for(self, monkeypatch, caplog):
        # It holds the child's output open until it ends, as the uv launcher's real interpreter
        # does on Windows: stopping the child does not wait for it (LP-7t7)
        monkeypatch.setattr(children, "KILL_WAIT_S", 0.5)
        code = (
            "import subprocess, sys, time; "
            "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']); "
            "time.sleep(60)"
        )
        began = time.monotonic()
        with caplog.at_level(logging.WARNING), pytest.raises(TimeoutError):
            children.run(python(code), 1.0)
        assert time.monotonic() - began < 15
        assert "still holds its output" in caplog.text

    @pytest.mark.parametrize(("system", "closed"), [("posix", True), ("nt", False)])
    def test_its_pipes_are_closed_only_where_that_does_not_wait(self, monkeypatch, system, closed):
        # On Windows closing a pipe that communicate's reader thread is reading waits for the
        # read to end, so the threads are left to close them (LP-lsvo)
        class Pipe:
            closed = False

            def close(self):
                self.closed = True

        class Child:
            stdout, stderr = Pipe(), Pipe()

            def communicate(self, timeout):
                raise subprocess.TimeoutExpired("child", timeout)

        monkeypatch.setattr(children.os, "name", system)
        child = Child()
        children.reap(child)  # type: ignore[arg-type]
        assert (child.stdout.closed, child.stderr.closed) == (closed, closed)

    def test_a_child_that_cannot_start_is_an_os_error(self, tmp_path):
        with pytest.raises(OSError):
            children.run([str(tmp_path / "no-python"), "-c", "pass"], 10)

    @pytest.mark.skipif(not MEASURED, reason="resident memory is not measured on this platform")
    def test_a_child_past_its_memory_limit_is_stopped(self, monkeypatch):
        monkeypatch.setattr(children, "memory_limit_of", lambda cmd: 300 * 2**20)
        grow = (
            "import time\n"
            "blocks = []\n"
            "for _ in range(40):\n"
            "    blocks.append(bytearray(50 * 2**20))\n"  # zero-filled, so resident
            "    time.sleep(0.05)\n"
            'print(\'{"event": "done"}\')\n'
        )
        ended, events = children.run(python(grow), 60)
        assert ended.over_memory == 300 * 2**20 and events == []
        assert "used more than 0.3 GB of memory" in ended.stopped("the reader")
