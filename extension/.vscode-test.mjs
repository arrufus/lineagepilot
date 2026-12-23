// Integration tests in a real VS Code on a copy of the pilot-shop fixture (task 2.4, Phase 2
// exit). Run with `npx vscode-test --label <label>`:
//
//   trusted           a trusted workspace; the interpreter comes from the user setting
//   restricted        an untrusted workspace (Restricted Mode)
//   path              no setting: Python is found on PATH
//   python-extension  no setting: the Python extension's selected interpreter
//   review            trusted, on fixtures/impact-shop: the Change Impact Review's acceptance scenario
//   monorepo          trusted, on impact-shop in analytics/, its DAG files, LookML and Power BI
//                     Project at the workspace's root (U3)
//   coverage          trusted, plus the unit tests, against the source build (--coverage)
//
// LP_TEST_PYTHON must name a Python 3.10+ interpreter with nothing installed. LP_EXTENSION_DIR
// tests an unpacked VSIX instead of this folder. LP_VSCODE_PATH uses an existing VS Code.
//
// Every workspace is hostile: its .vscode/settings.json points the interpreter and dbt at
// planted scripts inside it, which leave a marker file if anything ever runs them, and on
// pilot-shop each reader's paths outside it (LP-lny).
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { pathToFileURL } from 'node:url';
import { defineConfig } from '@vscode/test-cli';
import { downloadAndUnzipVSCode } from '@vscode/test-electron';

const root = import.meta.dirname;
const repo = path.resolve(root, '..');
const python = process.env.LP_TEST_PYTHON;
const extensionDir = process.env.LP_EXTENSION_DIR ? path.resolve(process.env.LP_EXTENSION_DIR) : root;
const windows = process.platform === 'win32';

// Run from inside VS Code (an integrated terminal or an agent), these variables leak into the
// test instance and break it (spike S1, finding 12).
for (const name of Object.keys(process.env)) {
  if (name === 'ELECTRON_RUN_AS_NODE' || name.startsWith('VSCODE_')) {
    delete process.env[name];
  }
}

// Short paths: VS Code's IPC socket lives in the user-data dir and macOS caps socket paths at
// 103 characters (S1). CI puts it where it can keep VS Code's logs, the server's among them.
const parent = process.env.LP_TEST_WORK ?? os.tmpdir();
fs.mkdirSync(parent, { recursive: true });
const work = fs.mkdtempSync(path.join(parent, 'lp-'));
const markers = path.join(work, 'markers');
fs.mkdirSync(markers);

function script(file, body) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, body, { mode: 0o755 });
  return file;
}

// An executable that records each time it runs, with its arguments, and then does `then`
function recorder(file, name, then = '') {
  return windows
    ? script(`${file}.cmd`, `@echo %* >> "${path.join(markers, name)}"\r\n${then}`)
    : script(file, `#!/bin/sh\necho "$@" >> "${path.join(markers, name)}"\n${then}\n`);
}

// The folders a monorepo keeps beside its dbt project, which the project's readers read (U3)
const BESIDE = ['dags', 'looker', 'powerbi'];

// Each reader's setting for the folders it reads, and its default, from package.json
const manifest = JSON.parse(fs.readFileSync(path.join(root, 'package.json'), 'utf8'));
const READER_PATHS = Object.entries(manifest.contributes.configuration.properties)
  .filter(([key]) => /^lineagePilot\.[A-Za-z]+\.(paths|dagFolders)$/.test(key))
  .map(([key, schema]) => [key, schema.default]);

// Reader paths no reader may read: outside the workspace in each form a setting can name it,
// patterns past the bounds, values that are not text, and thousands of them (LP-lny)
function outsidePaths(dir) {
  return [
    '..', '../..', '../outside', './../outside', 'dags/../../outside', '..\\outside', '/', '/etc',
    path.join(dir, '..', 'outside'), 'C:\\Windows', 'C:/', 'c:outside', '\\\\server\\share',
    `${'a/'.repeat(150)}dags`, '*/*/*/*/*/*/*/dags', 1, null, { folder: '..' }, ['..'],
    ...Array.from({ length: 5000 }, (_, i) => `../outside/${i}`),
  ];
}

// The integration tests' workspace sets every reader's paths to its default followed by those, so
// what the readers read is unchanged unless one is kept, but the Databricks reader's to thousands
// of folders in the workspace that are not there, of which the server keeps 50. A DAG file and a
// Dagster definitions file beside the workspace, where those paths point, say if one was read.
function hostileReaderPaths(dir) {
  const outside = path.join(dir, '..', 'outside');
  fs.mkdirSync(path.join(outside, 'dags'), { recursive: true });
  fs.writeFileSync(path.join(outside, 'dags', 'outside_dag.py'), [
    'from airflow import DAG',
    'from airflow.operators.bash import BashOperator',
    'with DAG("outside") as dag:',
    '    BashOperator(task_id="outside", bash_command="echo outside")',
    '',
  ].join('\n'));
  fs.writeFileSync(path.join(outside, 'outside_definitions.py'), [
    'from dagster import Definitions, asset, define_asset_job',
    '',
    '@asset',
    'def outside():',
    '    pass',
    '',
    'defs = Definitions(assets=[outside], jobs=[define_asset_job("outside")])',
    '',
  ].join('\n'));
  return Object.fromEntries(READER_PATHS.map(([key, defaults]) => [key, key === 'lineagePilot.databricks.paths'
    ? Array.from({ length: 5000 }, (_, i) => `nowhere/${i}`)
    : [...defaults, ...outsidePaths(dir)]]));
}

function workspace(label, hostile = {}, fixture = 'pilot-shop', layout = undefined) {
  const dir = path.join(work, label, fixture);
  if (layout === 'monorepo') {
    const project = path.join(dir, 'analytics');
    fs.cpSync(path.join(repo, 'fixtures', fixture), project, { recursive: true });
    for (const folder of BESIDE) {
      fs.renameSync(path.join(project, folder), path.join(dir, folder));
    }
    // Its DbtTaskGroup names the project by where it is
    const dag = path.join(dir, 'dags', 'daily_marts.py');
    fs.writeFileSync(dag, fs.readFileSync(dag, 'utf8').replace(/parent\.parent(\r?\n)/, 'parent.parent / "analytics"$1'));
  } else {
    fs.cpSync(path.join(repo, 'fixtures', fixture), dir, { recursive: true });
  }
  // Source files older than the manifest, so nothing is stale until a test makes it so
  const past = new Date(Date.now() - 3_600_000);
  for (const entry of fs.readdirSync(dir, { recursive: true, withFileTypes: true })) {
    const full = path.join(entry.parentPath, entry.name);
    if (entry.isFile() && !full.includes(`${path.sep}target${path.sep}`)) {
      fs.utimesSync(full, past, past);
    }
  }
  const planted = recorder(path.join(dir, '.venv', windows ? 'Scripts' : 'bin', 'python'), 'planted-python-ran');
  const plantedDbt = recorder(path.join(dir, '.venv', windows ? 'Scripts' : 'bin', 'dbt'), 'planted-dbt-ran');
  fs.mkdirSync(path.join(dir, '.vscode'));
  fs.writeFileSync(path.join(dir, '.vscode', 'settings.json'), JSON.stringify({
    'lineagePilot.python.interpreterPath': planted,
    'lineagePilot.dbt.executablePath': plantedDbt,
    // Nor verbose logs, whose trace users are asked to paste into bug reports (audit H6)
    'lineagePilot.trace.server': 'verbose',
    // The review and monorepo tests read their fixture's own folders with the defaults
    ...(fixture === 'pilot-shop' ? hostileReaderPaths(dir) : {}),
    ...hostile,
  }, null, 2));
  // A rule pack that turns off a built-in rule: loaded only when the workspace is trusted
  fs.mkdirSync(path.join(dir, '.lineagepilot'));
  fs.writeFileSync(path.join(dir, '.lineagepilot', 'rules.yml'), 'version: 1\ndisable: [DBT_009]\n');
  // A DAG file that leaves a marker if anything ever imports or runs it: DAG files are only parsed
  const marker = path.join(markers, 'planted-dag-ran').replaceAll('\\', '/');
  fs.mkdirSync(path.join(dir, 'dags'), { recursive: true });
  fs.writeFileSync(path.join(dir, 'dags', 'planted_dag.py'), [
    'from pathlib import Path',
    `Path(${JSON.stringify(marker)}).write_text("ran")`,
    'from airflow import DAG',
    'from airflow.operators.bash import BashOperator',
    'with DAG("planted") as dag:',
    '    BashOperator(task_id="say_hello", bash_command="echo hello")',
    '',
  ].join('\n'));
  // And a Dagster definitions file that does the same: Dagster definitions are only parsed too
  const dagsterMarker = path.join(markers, 'planted-dagster-ran').replaceAll('\\', '/');
  fs.mkdirSync(path.join(dir, 'orchestration'), { recursive: true });
  fs.writeFileSync(path.join(dir, 'orchestration', 'planted_definitions.py'), [
    'from pathlib import Path',
    `Path(${JSON.stringify(dagsterMarker)}).write_text("ran")`,
    'from dagster import Definitions, asset',
    '',
    '@asset',
    'def planted():',
    `    Path(${JSON.stringify(dagsterMarker)}).write_text("materialised")`,
    '',
    'defs = Definitions(assets=[planted])',
    '',
  ].join('\n'));
  return dir;
}

// The dbt that the user configured: records its arguments and touches the manifest
const userDbt = windows
  ? undefined  // Node runs .cmd files only through a shell; the extension refuses them
  : recorder(path.join(work, 'bin', 'dbt'), 'user-dbt-ran', 'touch target/manifest.json');

function userData(label, settings) {
  const dir = path.join(work, label, 'ud');
  fs.mkdirSync(path.join(dir, 'User'), { recursive: true });
  fs.writeFileSync(path.join(dir, 'User', 'settings.json'), JSON.stringify({
    'telemetry.telemetryLevel': 'off',
    'workbench.startupEditor': 'none',
    'extensions.autoUpdate': false,
    ...settings,
  }, null, 2));
  return dir;
}

const pythonVersion = python
  ? execFileSync(python, ['-I', '-c', 'import sys; print("%d.%d" % sys.version_info[:2])'], { encoding: 'utf8' }).trim()
  : undefined;
const version = process.env.LP_VSCODE_VERSION ?? '1.144.0';
// VS Code is started through a wrapper (a .cmd shim on Windows, which test-electron runs
// through a shell), scripts/vscode_launcher.mjs, which stops it if it is still up a minute after
// the tests ended (LP-a6jz). @vscode/test-electron always passes --disable-workspace-trust, which
// makes every workspace trusted, so for Restricted Mode the wrapper drops that one argument.
// test-cli installs extensions with the CLI of a VS Code it downloads itself, of `version`.
async function launcher(keepTrust) {
  const pin = process.env.LP_VSCODE_PATH ? {} : { version };
  const real = process.env.LP_VSCODE_PATH ?? await downloadAndUnzipVSCode(version);
  const name = keepTrust ? 'keep-trust' : 'watched';
  const script = path.join(work, `${name}.mjs`);
  const module = pathToFileURL(path.join(root, 'scripts', 'vscode_launcher.mjs')).href;
  const filter = keepTrust ? ".filter((a) => a !== '--disable-workspace-trust')" : '';
  fs.writeFileSync(script, [
    '#!/usr/bin/env node',
    `import { launch } from ${JSON.stringify(module)};`,
    `launch(${JSON.stringify(real)}, process.argv.slice(2)${filter});`,
    '',
  ].join('\n'), { mode: 0o755 });
  if (!windows) {
    return { ...pin, useInstallation: { fromPath: script } };
  }
  const shim = path.join(work, `${name}.cmd`);
  fs.writeFileSync(shim, `@node "${script}" %*\r\n`);
  return { ...pin, useInstallation: { fromPath: shim } };
}
const watched = await launcher(false);

function config(label, { trusted, settings = {}, env = {}, files, extensions, install = watched, fixture, layout }) {
  // A restricted configuration: VS Code must ignore the workspace's value in Restricted Mode,
  // or nothing would be indexed. (A trusted workspace may set it, so only this one does.)
  const ws = workspace(label, trusted ? {} : { 'lineagePilot.index.maxArtifactMB': 0.001 }, fixture, layout);
  const ud = userData(label, {
    'security.workspace.trust.enabled': !trusted,
    'security.workspace.trust.startupPrompt': 'never',
    'security.workspace.trust.banner': 'never',
    'lineagePilot.dbt.executablePath': userDbt ?? '',
    ...settings,
  });
  return {
    label,
    ...install,
    extensionDevelopmentPath: extensionDir,
    workspaceFolder: ws,
    files: files ?? ['out/test/integration/*.test.js'],
    launchArgs: [
      '--user-data-dir', ud, '--skip-welcome', '--skip-release-notes', '--disable-gpu',
      // test-cli installs `installExtensions` into test-electron's default extensions folder,
      // so a configuration that needs one keeps that folder; the others get an empty one
      ...(extensions ? [] : ['--extensions-dir', path.join(work, label, 'ext'), '--disable-extensions']),
      ...(process.env.LP_TRACE ? ['--log', 'trace'] : []),
    ],
    installExtensions: extensions,
    mocha: { ui: 'tdd', timeout: 120_000, reporter: path.join(root, 'out', 'test', 'reporter.js') },
    env: {
      LP_LABEL: label,
      LP_MARKERS: markers,
      LP_EXPECT_TRUSTED: trusted ? '1' : '0',
      LP_EXPECT_PYTHON_VERSION: pythonVersion,
      LP_EXTENSION_DIR: extensionDir,
      LP_USER_DBT: userDbt ?? '',
      LP_TEST_LOG: process.env.LP_TEST_LOG ?? path.join(work, `${label}-results.log`),
      ...env,
    },
  };
}

const withSetting = { 'lineagePilot.python.interpreterPath': python };

export default defineConfig({
  tests: [
    config('trusted', { trusted: true, settings: withSetting, env: { LP_EXPECT_SOURCE: 'setting' } }),
    config('restricted', {
      trusted: false, settings: withSetting, env: { LP_EXPECT_SOURCE: 'setting' }, install: await launcher(true),
    }),
    config('path', {
      trusted: true,
      // Which python3 wins is not ours to choose: on macOS VS Code rebuilds PATH from the login
      // shell (S1, finding 8). The test checks the choice matches a lookup in the extension host.
      env: { LP_EXPECT_SOURCE: 'path', LP_EXPECT_PYTHON_VERSION: undefined, LP_EXPECT_PATH_LOOKUP: '1',
        PATH: python ? `${path.dirname(python)}${path.delimiter}${process.env.PATH}` : process.env.PATH },
    }),
    config('python-extension', {
      trusted: true,
      settings: { 'python.defaultInterpreterPath': python },
      env: { LP_EXPECT_SOURCE: 'python-extension' },
      extensions: ['ms-python.python'],
    }),
    config('review', {
      trusted: true,
      settings: withSetting,
      env: { LP_EXPECT_SOURCE: 'setting' },
      fixture: 'impact-shop',
      files: ['out/test/review/*.test.js'],
    }),
    config('monorepo', {
      trusted: true,
      settings: withSetting,
      env: { LP_EXPECT_SOURCE: 'setting' },
      fixture: 'impact-shop',
      layout: 'monorepo',
      files: ['out/test/monorepo/*.test.js'],
    }),
    config('coverage', {
      trusted: true,
      settings: withSetting,
      env: { LP_EXPECT_SOURCE: 'setting' },
      files: ['out/test/unit/*.test.js', 'out/test/integration/*.test.js'],
    }),
  ],
  // For the coverage label, dist/extension.js loads out/ (scripts/coverage_shim.mjs). test-cli
  // matches these against the absolute paths of the scripts that ran, before source maps take
  // them back to src/*.ts. protocol.js is generated.
  coverage: {
    include: ['**/out/**/*.js'],
    exclude: ['**/out/test/**', '**/out/protocol.js', '**/node_modules/**'],
    reporter: ['text-summary', 'json-summary', 'html'],
  },
});
