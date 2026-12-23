// Interpreter choice and Workspace Trust (tasks 2.4 and 2.5; the Phase 2 exit's restricted-mode
// tests). Every workspace is hostile: its settings point the interpreter and dbt at planted
// scripts inside it that record if they ever run.
import { strict as assert } from 'assert';
import { execFileSync } from 'child_process';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import * as vscode from 'vscode';

import type { RefreshOutcome } from '../../dbt';
import { PROBE_SCRIPT, pathCandidates } from '../../interpreter';
import { inWorkspace } from '../../panel';
import {
  api, codeOf, expectTrusted, label, ran, readDone, readerOf, readersSettled, readyServer, root, until, uri,
} from './helpers';

const expectedSource = process.env.LP_EXPECT_SOURCE;
const expectedVersion = process.env.LP_EXPECT_PYTHON_VERSION;
const extensionDir = process.env.LP_EXTENSION_DIR ?? '';

function inside(file: string, directory: string): boolean {
  const relative = path.relative(fs.realpathSync(directory), fs.realpathSync(file));
  return !relative.startsWith('..') && !path.isAbsolute(relative);
}

// The extension's own PATH candidates, in its order, less any it tried and could not run. A probe
// has a time limit, and a Python that has never run can miss it: a fresh CI machine with a second
// Python (Windows, Python 3.15 beside the job's 3.13) made the extension move on to the next
// candidate, as it should, while this lookup, which has no limit, found the slow one.
function firstPythonOnPath(attempts: readonly string[]): string {
  const failed = (name: string) => attempts.includes(`path: ${name}: did not run as Python`);
  for (const { command, args } of pathCandidates(process.platform)) {
    if (failed([command, ...args].join(' '))) {
      continue;
    }
    try {
      return execFileSync(command, [...args, '-I', '-c', 'import sys; print(sys.executable)'],
        { encoding: 'utf8', windowsHide: true }).trim();
    } catch {
      // try the next one
    }
  }
  throw new Error('no Python on PATH in the extension host');
}

suite(`interpreter (${label})`, () => {
  test('the server runs on the expected interpreter, isolated, from the bundled libraries', async () => {
    const server = await readyServer();
    const { manager } = await api();
    const python = server.status.server;
    if (expectedSource) {
      assert.equal(manager.interpreter?.source, expectedSource);
    }
    if (expectedVersion) {
      assert.ok(python.python.startsWith(`${expectedVersion}.`), python.python);
    }
    if (process.env.LP_EXPECT_PATH_LOOKUP) {
      const attempts = manager.resolution?.attempts ?? [];
      assert.equal(fs.realpathSync(python.executable), fs.realpathSync(firstPythonOnPath(attempts)), attempts.join('\n'));
    }
    assert.equal(python.isolated, true);
    const libs = path.join(extensionDir, 'bundled', 'libs');
    for (const name of ['lineagepilot_lsp', 'lineagepilot_core', 'pygls', 'sqlglot', 'yaml']) {
      assert.ok(inside(python.modules[name], libs), `${name} was imported from ${python.modules[name]}`);
    }
  });

  test('workspace settings cannot choose the interpreter or dbt', async () => {
    const server = await readyServer();
    const config = vscode.workspace.getConfiguration('lineagePilot');
    // Machine-scoped: VS Code drops the workspace's values (S1, finding 6)
    assert.equal(config.inspect('python.interpreterPath')?.workspaceValue, undefined);
    assert.equal(config.inspect('dbt.executablePath')?.workspaceValue, undefined);
    assert.equal(config.inspect('trace.server')?.workspaceValue, undefined);
    assert.ok(!inside(server.status.server.executable, root()));
    // In a trusted workspace the Python extension runs the workspace's .venv to identify it;
    // what must never happen is LineagePilot probing it or starting its server with it.
    const ours = (ran('planted-python-ran') ?? '').split(/\r?\n/)
      .filter((line) => line.includes(PROBE_SCRIPT) || line.includes('lsp_server.py'));
    assert.deepEqual(ours, [], 'LineagePilot ran the planted interpreter');
  });
});

(expectTrusted ? suite : suite.skip)('a trusted workspace', () => {
  test('is trusted, and loads the project rule pack', async () => {
    assert.equal(vscode.workspace.isTrusted, true);
    const server = await readyServer();
    assert.equal(server.status.trusted, true);
    assert.equal(server.status.rules.packLoaded, true);
    // The pack turns DBT_009 off
    const customers = uri('models', 'marts', 'customers.yml');
    await until('diagnostics', 60_000, () => vscode.languages.getDiagnostics(customers).length > 0);
    const codes = vscode.languages.getDiagnostics(customers).map((d) => codeOf(d));
    assert.ok(!codes.includes('DBT_009'), codes.join());
  });

  test("Refresh dbt Artifacts runs the user's dbt, never the workspace's", async function () {
    if (!process.env.LP_USER_DBT) {
      this.skip();  // Windows: the fake dbt would be a .cmd file, which the extension refuses
    }
    const outcome = await vscode.commands.executeCommand<RefreshOutcome>('lineagePilot.refreshArtifacts', 'parse', root());
    assert.equal(outcome.status, 'done');
    assert.equal(ran('user-dbt-ran'), `parse --project-dir ${root()}`);
    assert.equal(ran('planted-dbt-ran'), undefined, 'the workspace dbt ran');
  });
});

suite('pipeline files', () => {
  test('a DAG file is read and never run, trusted or not', async function () {
    this.timeout(120_000);
    const server = await readyServer();
    // Done, and linked into a graph: while the server replaces its graph, a status can say a reader
    // is done with no graph to have counted its files in
    await until('the DAG files to be read', 100_000, () => readDone(server.status));
    assert.ok(readerOf(server.status)!.summary.files >= 1, 'no DAG file was read');
    assert.equal(ran('planted-dag-ran'), undefined, 'a DAG file was imported or run');
  });

  test('a Dagster definitions file is read and never run, trusted or not (task 8.9)', async function () {
    this.timeout(120_000);
    const server = await readyServer();
    await until('the Dagster files to be read', 100_000, () => readDone(server.status, 'dagster'));
    assert.ok(readerOf(server.status, 'dagster')!.summary.files >= 1, 'no Dagster file was read');
    assert.equal(ran('planted-dagster-ran'), undefined, 'a Dagster definitions file was imported or run');
  });
});

suite('reader paths', () => {
  // The workspace sets each reader's paths to its default and thousands of others outside it, or
  // not text, and the Databricks reader's to thousands of folders that are not there (LP-lny)
  test('a workspace cannot point a reader outside it, nor at thousands of folders', async function () {
    this.timeout(120_000);
    const server = await readyServer();
    await until('every reader to finish', 100_000, () => readDone(server.status) && readersSettled(server.status));
    const readers = server.status.readers ?? [];
    assert.ok(readers.length >= 7, `only ${readers.length} readers`);
    for (const { tool, summary } of readers) {
      assert.ok(summary.paths.length <= 50, `${tool} kept ${summary.paths.length} paths`);
      for (const folder of summary.paths) {
        const outside = folder.split(/[\\/]/).includes('..') || path.posix.isAbsolute(folder)
          || path.win32.isAbsolute(folder) || folder.includes(':');
        assert.ok(!outside, `${tool} kept ${folder}`);
      }
    }
    // What the readers read is their defaults'
    assert.deepEqual(readerOf(server.status)!.summary.paths, ['**/dags']);
    for (const tool of ['dagster', 'dlt', 'looker', 'lightdash', 'powerbi', 'github_actions', 'meltano',
      'openlineage']) {
      assert.deepEqual(readerOf(server.status, tool)?.summary.paths, ['.'], tool);
    }
    assert.deepEqual(readerOf(server.status, 'databricks')!.summary.paths,
      Array.from({ length: 50 }, (_, i) => `nowhere/${i}`));
    // And nothing beside the workspace, where those paths point: only the planted files
    assert.equal(readerOf(server.status)!.summary.files, 1, 'a DAG file outside the workspace was read');
    assert.equal(readerOf(server.status, 'dagster')!.summary.files, 1, 'a Dagster file outside the workspace was read');
  });
});

suite('opening files', () => {
  test('Open Node opens files in the workspace only (audit LP-SEC-04)', async () => {
    await readyServer();
    const outsideDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lp-outside-'));
    const outsideFile = path.join(outsideDir, 'secret.sql');
    fs.writeFileSync(outsideFile, 'select 1\n');
    const opened = (file: string) => vscode.workspace.textDocuments.some((d) => d.uri.fsPath === file);
    for (const location of [
      { uri: vscode.Uri.file(outsideFile).toString(), range: null },
      { uri: 'untitled:x', range: null },
      { uri: 42 },
      undefined,
    ]) {
      await vscode.commands.executeCommand('lineagePilot.openNode', location);
    }
    assert.equal(opened(outsideFile), false, 'a file outside the workspace was opened');
    // A file inside is allowed. Checked without opening it: later suites in this window (the
    // panel's) depend on which editors are open, and features.test.ts opens one this way.
    assert.equal(inWorkspace({ uri: uri('models', 'marts', 'customers.yml').toString(), range: null }), true);
    assert.equal(inWorkspace({ uri: vscode.Uri.file(outsideFile).toString(), range: null }), false);
    fs.rmSync(outsideDir, { recursive: true, force: true });
  });
});

(expectTrusted ? suite.skip : suite)('Restricted Mode', () => {
  test('the workspace is not trusted, and the lineage still works', async () => {
    assert.equal(vscode.workspace.isTrusted, false);
    const server = await readyServer();
    assert.equal(server.status.trusted, false);
    // The workspace tried to shrink the artifact limit to 1 KB; in Restricted Mode VS Code
    // ignores it (restrictedConfigurations), so the project was indexed.
    assert.equal(server.status.state, 'ready');
  });

  test('dbt cannot run', async () => {
    const outcome = await vscode.commands.executeCommand<RefreshOutcome>('lineagePilot.refreshArtifacts', 'parse', root());
    assert.deepEqual(outcome, { status: 'refused', reason: 'restricted' });
    assert.equal(ran('user-dbt-ran'), undefined, "the user's dbt ran");
    assert.equal(ran('planted-dbt-ran'), undefined, 'the workspace dbt ran');
  });

  test('only built-in rules run, and the rule pack file says so', async () => {
    const server = await readyServer();
    assert.deepEqual([server.status.rules.restricted, server.status.rules.packLoaded], [true, false]);
    const customers = uri('models', 'marts', 'customers.yml');
    await until('DBT_009, which the unloaded pack would turn off', 60_000, () =>
      vscode.languages.getDiagnostics(customers).some((d) => codeOf(d) === 'DBT_009'));
    const pack = uri('.lineagepilot', 'rules.yml');
    const [note] = await until('the note on the pack', 30_000, () => {
      const found = vscode.languages.getDiagnostics(pack);
      return found.length ? found : undefined;
    });
    assert.equal(codeOf(note), 'restricted-mode');
  });
});
