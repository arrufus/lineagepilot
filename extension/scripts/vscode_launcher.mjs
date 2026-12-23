// Starts VS Code for an integration test run, as @vscode/test-electron would, and stops it if it
// has not stopped by itself a while after the tests ended (LP-a6jz). On a Mac runner VS Code's
// main process once stayed up after the extension host had exited, and the job sat until its
// time limit. The tests' end is the reporter's END line in $LP_TEST_LOG (src/test/reporter.ts),
// written after the last test: only one written after this launch counts, as a job may run
// several labels into one log. The extension host writes its coverage as it exits, so stopping
// the main process after it loses nothing. Exits with VS Code's code, or the END line's.
//
//   import { launch } from './vscode_launcher.mjs';
//   launch('/path/to/Code', process.argv.slice(2));
import { spawn, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

export const GRACE_MS = 60_000;
const POLL_MS = 1_000;
const END = /^END (\d+) passed, (\d+) failed$/m;

/** The exit code an END line written past `start` in `log` gives, or undefined if none is. */
export function ended(log, start) {
  let text;
  try {
    const fd = fs.openSync(log, 'r');
    try {
      const size = fs.fstatSync(fd).size;
      if (size <= start) {
        return undefined;
      }
      const buffer = Buffer.alloc(size - start);
      fs.readSync(fd, buffer, 0, buffer.length, start);
      text = buffer.toString('utf8');
    } finally {
      fs.closeSync(fd);
    }
  } catch {
    return undefined; // not written yet
  }
  const found = END.exec(text);
  return found ? (Number(found[2]) === 0 ? 0 : 1) : undefined;
}

function size(log) {
  try {
    return fs.statSync(log).size;
  } catch {
    return 0;
  }
}

/** Stops a process and everything it started. */
function stopTree(pid) {
  if (process.platform === 'win32') {
    const windir = process.env.WINDIR ?? 'C:\\Windows';
    spawnSync(path.join(windir, 'System32', 'taskkill.exe'), ['/F', '/T', '/PID', String(pid)], { stdio: 'ignore' });
    return;
  }
  try {
    process.kill(-pid, 'SIGKILL'); // its process group: it was started as the group's leader
  } catch {
    // gone already
  }
}

export function launch(executable, args, { log = process.env.LP_TEST_LOG, graceMs = GRACE_MS, pollMs = POLL_MS } = {}) {
  const windows = process.platform === 'win32';
  const start = log ? size(log) : 0;
  const child = spawn(executable, args, { stdio: 'inherit', detached: !windows });
  const forward = (signal) => () => {
    try {
      if (windows) {
        child.kill(signal);
      } else {
        process.kill(-child.pid, signal);
      }
    } catch {
      // gone already
    }
  };
  process.on('SIGINT', forward('SIGINT'));
  process.on('SIGTERM', forward('SIGTERM'));
  let timer;
  const poll = log
    ? setInterval(() => {
        const code = ended(log, start);
        if (code === undefined) {
          return;
        }
        clearInterval(poll);
        timer = setTimeout(() => {
          console.error(`VS Code had not exited ${graceMs / 1000} s after the tests ended, so it was stopped (LP-a6jz)`);
          stopTree(child.pid);
          process.exit(code);
        }, graceMs);
      }, pollMs)
    : undefined;
  child.on('exit', (code, signal) => {
    clearInterval(poll);
    clearTimeout(timer);
    process.exit(code ?? (signal ? 1 : 0));
  });
}
