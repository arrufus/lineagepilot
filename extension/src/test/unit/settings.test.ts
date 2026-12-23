// The settings the language servers start with, as the extension contributes them (tasks 5.1, 8.2
// and 9.3), from one table (LP-m5a): a reader's new setting is a row there and a setting in
// package.json, and these tests check every row the same way.
import { strict as assert } from 'assert';
import * as fs from 'fs';
import * as path from 'path';

import { restartsServers, SERVER_SECTIONS, SERVER_SETTINGS, serverOptions } from '../../settings';

const EXTENSION = path.resolve(__dirname, '..', '..', '..');
const manifest = JSON.parse(fs.readFileSync(path.join(EXTENSION, 'package.json'), 'utf8'));
const properties: Record<string, { [key: string]: any }> = manifest.contributes.configuration.properties;
const PATHS = SERVER_SETTINGS.filter((setting) => setting.paths);

suite('server settings', () => {
  test('each row is a setting the extension contributes, and each option and setting is one row', () => {
    for (const { key } of SERVER_SETTINGS) {
      assert.ok(properties[`lineagePilot.${key}`], `lineagePilot.${key} is not in package.json`);
    }
    assert.equal(new Set(SERVER_SETTINGS.map((s) => s.option)).size, SERVER_SETTINGS.length);
    assert.equal(new Set(SERVER_SETTINGS.map((s) => s.key)).size, SERVER_SETTINGS.length);
  });

  test('each setting of a section the servers start with is sent to them', () => {
    // One added to package.json under a reader's section, and not to the table, never reaches them
    for (const name of Object.keys(properties)) {
      const section = name.split('.').slice(0, 2).join('.');
      if (SERVER_SECTIONS.includes(section) && section !== 'lineagePilot.python') {
        assert.ok(SERVER_SETTINGS.some((s) => `lineagePilot.${s.key}` === name), `${name} is not sent to the servers`);
      }
    }
  });

  test('each reader\'s paths are per folder, and bounded as the server cleans them (LP-33j)', () => {
    assert.ok(PATHS.length >= 5);
    for (const name of Object.keys(properties).filter((n) => n.endsWith('.paths'))) {
      assert.ok(PATHS.some((s) => `lineagePilot.${s.key}` === name), `${name} is not marked as a reader's paths`);
    }
    for (const { key } of PATHS) {
      const paths = properties[`lineagePilot.${key}`];
      assert.equal(paths.type, 'array', key);
      assert.equal(paths.scope, 'resource', key);
      assert.equal(paths.items.type, 'string', key);
      // As the server cleans them: a pattern of at most 200 characters, and at most 50 of them
      assert.equal(paths.items.maxLength, 200, key);
      assert.equal(paths.maxItems, 50, key);
    }
  });

  test('Airflow looks in any folder called dags by default, and every other reader in the whole workspace', () => {
    for (const { key } of PATHS) {
      const expected = key === 'airflow.dagFolders' ? ['**/dags'] : ['.'];
      assert.deepEqual(properties[`lineagePilot.${key}`].default, expected, key);
    }
  });

  test('the Looker SQL dialect is the dbt adapter\'s by default, or one sqlglot knows', () => {
    const dialect = properties['lineagePilot.looker.sqlDialect'];
    assert.equal(dialect.type, 'string');
    assert.equal(dialect.default, '');
    assert.equal(dialect.scope, 'resource');
    assert.equal(dialect.enum[0], '');
    assert.ok(dialect.enum.includes('bigquery') && dialect.enum.includes('snowflake'));
    assert.equal(new Set(dialect.enum).size, dialect.enum.length);
  });

  test('each option is read from its setting', () => {
    const asked: string[] = [];
    const options = serverOptions((key) => {
      asked.push(key);
      return `value of ${key}`;
    });
    assert.deepEqual(asked, SERVER_SETTINGS.map((s) => s.key));
    assert.equal(options.dagFolders, 'value of airflow.dagFolders');
    assert.equal(options.lookerSqlDialect, 'value of looker.sqlDialect');
    assert.equal(options.maxArtifactMB, 'value of index.maxArtifactMB');
    assert.deepEqual(Object.keys(options), SERVER_SETTINGS.map((s) => s.option));
  });

  test('a change to any setting a server starts with restarts the servers (LP-wn6)', () => {
    assert.deepEqual(SERVER_SECTIONS, [
      'lineagePilot.python', 'lineagePilot.index', 'lineagePilot.airflow', 'lineagePilot.dagster',
      'lineagePilot.databricks', 'lineagePilot.dlt', 'lineagePilot.githubActions',
      'lineagePilot.meltano', 'lineagePilot.openlineage', 'lineagePilot.looker',
      'lineagePilot.lightdash', 'lineagePilot.powerbi',
    ]);
    assert.ok(restartsServers((section) => section === 'lineagePilot.looker'));
    assert.ok(restartsServers((section) => section === 'lineagePilot.python'));
    assert.ok(!restartsServers((section) => section === 'lineagePilot.baseline'));
    assert.ok(!restartsServers((section) => section === 'lineagePilot.trace'));
  });

  test('the server reads its options from the table, and nothing else', () => {
    const server = fs.readFileSync(path.join(EXTENSION, 'src', 'server.ts'), 'utf8');
    assert.match(server, /return serverOptions\(\(key\) => config\.get\(key\)\);/);
    assert.doesNotMatch(server, /config\.get<[^>]+>\('/);
  });

  // The store listing, extension/README.md, links to the user guide for the settings
  test('the user guide lists every setting, with its default', () => {
    const readme = fs.readFileSync(path.join(EXTENSION, '..', 'docs', 'guide.md'), 'utf8');
    for (const [name, setting] of Object.entries(properties)) {
      const value = setting.default;
      const shown = value === '' ? 'empty' : `\`${typeof value === 'string' ? value : JSON.stringify(value)}\``;
      const row = readme.split('\n').find((line) => line.startsWith(`| \`${name}\` |`));
      assert.ok(row, `${name} is not in the user guide's settings`);
      assert.ok(row.split(' | ')[1].startsWith(shown), `the user guide gives ${name} another default`);
    }
  });
});
