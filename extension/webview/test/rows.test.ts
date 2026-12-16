// The rows of a tool's pipelines, ordered and counted as the review's Markdown does (LP-m5a). The
// core's tests check the Markdown against the same cases (tests/export/test_review_markdown.py).
import { strict as assert } from 'assert';
import * as fs from 'fs';
import * as path from 'path';

import { bundleTarget, fileWord, notListed, pullRequestOnly, wholeWord } from '../../src/kinds';
import type { ReviewImpacted } from '../../src/protocol';
import { compareRows, groupsOf, headings, labelled, listed, rowWord, whatRows } from '../src/review/rows';

interface Case {
  name: string; nodes: ReviewImpacted[]; order: string[]; what: string; in: string; headings: [string, string]; listed: string;
  labelled: boolean;
}

// From out/webview-test/webview/test, where the tests run, to the repository's root
const REPO = path.resolve(__dirname, '..', '..', '..', '..', '..');
interface Checks { tool: string | null; runs: number; mayRun: number; text: string | null }

interface Rows {
  cases: Case[];
  pullRequestOnly: Checks[];
  rowWords: (Pick<ReviewImpacted, 'kind' | 'tool' | 'subkind'> & { text: string | null })[];
  whole: { tool: string; subkind: string | null; text: string }[];
  files: { tool: string; text: string }[];
  notListed: { tool: string; count: number; text: string }[];
  bundleTargets: { name: string; target: string | null; reason: string | null; text: string }[];
}

const ROWS: Rows = JSON.parse(fs.readFileSync(
  path.join(REPO, 'packages', 'core', 'tests', 'fixtures', 'review', 'rows.json'), 'utf8'));

suite('review rows', () => {
  test('there are cases to check', () => {
    assert.ok(ROWS.cases.length >= 5);
  });

  for (const each of ROWS.cases) {
    test(each.name, () => {
      assert.deepEqual([...each.nodes].sort(compareRows).map((n) => n.name), each.order);
      assert.equal(whatRows(each.nodes), each.what);
      assert.equal(labelled(each.nodes), each.labelled);
      assert.equal(groupsOf(each.nodes), each.in);
      assert.deepEqual(Object.values(headings(each.nodes)), each.headings);
      assert.equal(listed(each.nodes), each.listed);
    });
  }

  test('what runs on pull requests only is counted in the same words (D-p)', () => {
    assert.ok(ROWS.pullRequestOnly.length >= 5);
    for (const { tool, runs, mayRun, text } of ROWS.pullRequestOnly) {
      assert.equal(pullRequestOnly(tool, { runs, mayRun }) ?? null, text);
    }
    assert.equal(pullRequestOnly('github_actions', undefined), undefined);
  });

  test("a tool's words for its rows, pipelines and files are the Markdown's (task 10.9)", () => {
    assert.ok(ROWS.rowWords.length >= 5 && ROWS.whole.length >= 5);
    for (const { text, ...node } of ROWS.rowWords) {
      assert.equal(rowWord(node as ReviewImpacted) ?? null, text);
    }
    assert.deepEqual(ROWS.whole.map(({ tool, subkind }) => wholeWord(tool, subkind)), ROWS.whole.map((c) => c.text));
    assert.deepEqual(ROWS.files.map(({ tool }) => fileWord(tool)), ROWS.files.map((c) => c.text));
    assert.deepEqual(ROWS.notListed.map(({ tool, count }) => notListed(tool, count)), ROWS.notListed.map((c) => c.text));
  });

  test("a Databricks bundle's target is said in the same words (D-o)", () => {
    assert.ok(ROWS.bundleTargets.length >= 3);
    for (const { name, target, reason, text } of ROWS.bundleTargets) {
      assert.equal(bundleTarget(name, target, reason), text);
    }
  });

  test('a labelled row says what it is, and another nothing', () => {
    const [job, task] = ROWS.cases[3].nodes;
    assert.equal(rowWord(job), 'job');
    assert.equal(rowWord(task), undefined);
    assert.equal(labelled([]), false);
    // Another tool's job is not Dagster's (LP-mwj)
    assert.equal(rowWord(ROWS.cases[4].nodes[0]), undefined);
  });
});
