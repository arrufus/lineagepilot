"""The launcher the integration tests start VS Code through (scripts/vscode_launcher.mjs): it
stops a VS Code still up after the tests ended (LP-a6jz). Needs Node.

A fake VS Code, in Node, starts a child of its own, may write the reporter's END line to
$LP_TEST_LOG, and then exits or hangs.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "vscode_launcher.mjs"
NODE = shutil.which("node")
pytestmark = pytest.mark.skipif(NODE is None, reason="needs Node")

FAKE = """
const fs = require('fs');
const { spawn } = require('child_process');
const [log, end, exitCode, pids] = process.argv.slice(2);
const helper = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore' });
fs.writeFileSync(pids, JSON.stringify([process.pid, helper.pid]));
if (end) fs.appendFileSync(log, end + '\\n');
if (exitCode !== 'hang') process.exit(Number(exitCode));
setInterval(() => {}, 1000);
"""


def alive(pid: int) -> bool:
    if sys.platform == "win32":
        found = subprocess.run(["tasklist", "/FI", f"PID eq {pid}"], capture_output=True, text=True)
        return str(pid) in found.stdout
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def stop(pid: int) -> None:
    if not alive(pid):
        return
    if sys.platform == "win32":
        subprocess.run(["taskkill", "/F", "/PID", str(pid)], capture_output=True, check=False)
    else:
        os.kill(pid, signal.SIGKILL)


class Run:
    def __init__(self, tmp_path: Path) -> None:
        self.tmp = tmp_path
        self.log = tmp_path / "results.log"
        self.pids_file = tmp_path / "pids.json"
        self.process: subprocess.Popen | None = None

    def start(self, end: str, exit_code: str, before: str = "") -> subprocess.Popen:
        """Starts the fake through the launcher, with `before` already in the log."""
        self.log.write_text(before)
        fake = self.tmp / "fake.js"
        fake.write_text(FAKE)
        wrapper = self.tmp / "wrapper.mjs"
        wrapper.write_text(
            f"import {{ launch }} from {json.dumps(SCRIPT.as_uri())};\n"
            f"launch({json.dumps(NODE)}, [{json.dumps(str(fake))}, ...process.argv.slice(2)],"
            " { graceMs: 500, pollMs: 50 });\n"
        )
        self.process = subprocess.Popen(
            [NODE, str(wrapper), str(self.log), end, exit_code, str(self.pids_file)],
            env={**os.environ, "LP_TEST_LOG": str(self.log)},
        )
        return self.process

    def pids(self) -> list[int]:
        deadline = time.monotonic() + 10
        while not self.pids_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        return json.loads(self.pids_file.read_text())

    def gone(self) -> bool:
        """Whether the fake and its child have stopped, waiting a little for them."""
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if not any(alive(p) for p in self.pids()):
                return True
            time.sleep(0.1)
        return False

    def close(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.kill()
            self.process.wait()
        if self.pids_file.exists():
            for pid in self.pids():
                stop(pid)


@pytest.fixture
def run(tmp_path):
    started = Run(tmp_path)
    yield started
    started.close()


def test_a_vscode_still_up_after_the_tests_passed_is_stopped(run):
    started = time.monotonic()
    assert run.start("END 3 passed, 0 failed", "hang").wait(timeout=30) == 0
    assert time.monotonic() - started < 20
    assert run.gone()  # VS Code and what it started


def test_one_still_up_after_a_failure_gives_the_failure(run):
    assert run.start("END 2 passed, 1 failed", "hang").wait(timeout=30) == 1
    assert run.gone()


def test_one_that_exits_gives_its_own_code(run):
    assert run.start("END 3 passed, 0 failed", "5").wait(timeout=30) == 5


def test_one_that_has_not_ended_its_tests_is_left_alone(run):
    process = run.start("", "hang")
    with pytest.raises(subprocess.TimeoutExpired):
        process.wait(timeout=3)
    assert all(alive(p) for p in run.pids())


def test_an_end_from_an_earlier_run_in_the_log_does_not_count(run):
    """The job's labels may share one log: only an END written after the launch counts."""
    process = run.start("", "hang", before="END 9 passed, 0 failed\n")
    with pytest.raises(subprocess.TimeoutExpired):
        process.wait(timeout=3)
