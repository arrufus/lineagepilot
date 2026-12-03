// The readers' settings, as the extension contributes them (tasks 5.1, 8.2 and 9.3)
import { strict as assert } from 'assert';
import * as fs from 'fs';
import * as path from 'path';

import { restartsServers, SERVER_SECTIONS } from '../../settings';

const EXTENSION = path.resolve(__dirname, '..', '..', '..');
const manifest = JSON.parse(fs.readFileSync(path.join(EXTENSION, 'package.json'), 'utf8'));
const properties = manifest.contributes.configuration.properties;

suite('reader settings', () => {
  test('the DAG folders are per folder, and bounded as every reader\'s are (LP-33j)', () => {
    const paths = properties['lineagePilot.airflow.dagFolders'];
    assert.deepEqual(paths.default, ['**/dags']);
    assert.equal(paths.scope, 'resource');
    assert.equal(paths.items.type, 'string');
    assert.equal(paths.items.maxLength, 200);
    assert.equal(paths.maxItems, 50);
  });

  test('the Dagster paths are the whole workspace by default, per folder, and bounded', () => {
    const paths = properties['lineagePilot.dagster.paths'];
    assert.deepEqual(paths.default, ['.']);
    assert.equal(paths.scope, 'resource');
    assert.equal(paths.items.type, 'string');
    // As the server cleans them: a pattern of at most 200 characters, and at most 50 of them
    assert.equal(paths.items.maxLength, 200);
    assert.equal(paths.maxItems, 50);
  });

  test('the Looker paths are the whole workspace by default, per folder, and bounded', () => {
    const paths = properties['lineagePilot.looker.paths'];
    assert.deepEqual(paths.default, ['.']);
    assert.equal(paths.scope, 'resource');
    assert.equal(paths.items.type, 'string');
    assert.equal(paths.items.maxLength, 200);
    assert.equal(paths.maxItems, 50);
  });

  test('the Lightdash paths are the whole workspace by default, per folder, and bounded', () => {
    const paths = properties['lineagePilot.lightdash.paths'];
    assert.deepEqual(paths.default, ['.']);
    assert.equal(paths.scope, 'resource');
    assert.equal(paths.items.type, 'string');
    assert.equal(paths.items.maxLength, 200);
    assert.equal(paths.maxItems, 50);
  });

  test('the Power BI paths are the whole workspace by default, per folder, and bounded', () => {
    const paths = properties['lineagePilot.powerbi.paths'];
    assert.deepEqual(paths.default, ['.']);
    assert.equal(paths.scope, 'resource');
    assert.equal(paths.items.type, 'string');
    assert.equal(paths.items.maxLength, 200);
    assert.equal(paths.maxItems, 50);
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

  test('each reader setting reaches the server under the option its reader declares', () => {
    const server = fs.readFileSync(path.join(EXTENSION, 'src', 'server.ts'), 'utf8');
    assert.match(server, /dagFolders: config\.get<string\[\]>\('airflow\.dagFolders', \['\*\*\/dags'\]\)/);
    assert.match(server, /dagsterPaths: config\.get<string\[\]>\('dagster\.paths', \['\.'\]\)/);
    assert.match(server, /lookerPaths: config\.get<string\[\]>\('looker\.paths', \['\.'\]\)/);
    assert.match(server, /lookerSqlDialect: config\.get<string>\('looker\.sqlDialect', ''\)/);
    assert.match(server, /lightdashPaths: config\.get<string\[\]>\('lightdash\.paths', \['\.'\]\)/);
    assert.match(server, /powerbiPaths: config\.get<string\[\]>\('powerbi\.paths', \['\.'\]\)/);
  });

  test('a change to any setting a server starts with restarts the servers (LP-wn6)', () => {
    const server = fs.readFileSync(path.join(EXTENSION, 'src', 'server.ts'), 'utf8');
    const read = [...server.matchAll(/config\.get<[^>]+>\('([A-Za-z]+)\./g)].map((m) => `lineagePilot.${m[1]}`);
    assert.ok(read.length >= 5);
    for (const section of read) {
      assert.ok(SERVER_SECTIONS.includes(section), `${section} does not restart the servers`);
    }
    assert.ok(restartsServers((section) => section === 'lineagePilot.looker'));
    assert.ok(restartsServers((section) => section === 'lineagePilot.dagster'));
    assert.ok(!restartsServers((section) => section === 'lineagePilot.baseline'));
  });
});
