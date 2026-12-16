// How the review page orders and counts a tool's pipeline rows, as the review's Markdown does
// (export/review_markdown.py, _row_order, _what and _groups). Both are checked against the same cases, in
// packages/core/tests/fixtures/review/rows.json, so the page and the Markdown cannot drift apart
// again (LP-m5a): the page sorted the rows of a tool without labelled rows by name alone, in the
// browser's collation, where the Markdown sorts by kind first and by code point.

import { inWords, rowsOf, rowWords, subkindLabel, type InWords } from '../../../src/kinds';
import type { ReviewImpacted } from '../../../src/protocol';

/** How a row is labelled, by its tool and subkind (LP-mwj), and its place among them. */
function rowOf(node: ReviewImpacted): readonly [number, string, string] | undefined {
  return rowWords(node.tool, node.subkind);
}

/** What a row is, for a tool whose rows are of several kinds, as Dagster's are, or as the datasets
 * of a Databricks pipeline are (design_next_phase section 7.1, D-n). */
export function rowWord(node: ReviewImpacted): string | undefined {
  return rowOf(node)?.[1]
    ?? (node.kind !== 'pipeline' && inWords(node.tool, node.subkind)[0] > 0 ? subkindLabel(node.subkind) : undefined);
}

/** What some rows are called, each with what those are in, in their tool's order. */
function wordsOf(nodes: readonly ReviewImpacted[]): InWords[] {
  const found = new Map(nodes.map((n) => inWords(n.tool, n.subkind)).map((words) => [JSON.stringify(words), words]));
  return [...found.values()].sort(([a], [b]) => a - b).map(([, row, group]) => [row, group]);
}

/** The headings of a table of rows: ``Job or pipeline`` and ``Task or dataset``. */
export function headings(nodes: readonly ReviewImpacted[]): { group: string; row: string } {
  const words = wordsOf(nodes);
  const of = (names: string[]) => capital([...new Set(names)].join(' or '));
  return { group: of(words.map(([, [one]]) => one)), row: labelled(nodes) ? 'Definition' : of(words.map(([[one]]) => one)) };
}

/** What a table of rows lists: ``tasks and datasets``. */
export function listed(nodes: readonly ReviewImpacted[]): string {
  return [...new Set(wordsOf(nodes).map(([[, many]]) => many))].join(' and ');
}

function capital(text: string): string {
  return text[0].toUpperCase() + text.slice(1);
}

function and(parts: readonly string[]): string {
  return parts.length === 1 ? parts[0] : `${parts.slice(0, -1).join(', ')} and ${parts[parts.length - 1]}`;
}

function count(found: number, one: string, many: string): string {
  return `${found} ${found === 1 ? one : many}`;
}

/** How many pipelines some rows are in: ``1 job and 1 pipeline``, ``2 DAGs``. */
export function groupsOf(nodes: readonly ReviewImpacted[]): string {
  const groups = new Map(wordsOf(nodes).map(([, group]) => [group[0], group]));
  return and([...groups.values()].map(([one, many]) => {
    const rows = nodes.filter((n) => inWords(n.tool, n.subkind)[2][0] === one);
    return count(new Set(rows.map((n) => n.pipeline?.pipeline)).size, one, many);
  }));
}

/** Whether every row is labelled with what it is, as Dagster's are. */
export function labelled(nodes: readonly ReviewImpacted[]): boolean {
  return nodes.length > 0 && nodes.every((n) => rowOf(n) !== undefined);
}

/** By pipeline; Dagster's by definitions, then each job with its schedules, then assets. */
function rowOrder(node: ReviewImpacted): [string, number, string, number, string] {
  const pipeline = node.pipeline?.pipeline ?? '';
  const row = rowOf(node);
  if (!row) {
    return [pipeline, 0, node.kind, 0, node.name];
  }
  const job = rowWords(node.tool, 'job');
  if (job && (node.subkind === 'job' || node.subkind === 'schedule')) {
    // A job, then each schedule that runs it
    const name = node.subkind === 'job' ? node.name : node.pipeline?.job ?? node.name;
    return [pipeline, job[0], name, row[0], node.name];
  }
  return [pipeline, row[0], '', 0, node.name];
}

/** For sorting a tool's rows: by ``rowOrder``, each part by code point, as Python sorts. */
export function compareRows(a: ReviewImpacted, b: ReviewImpacted): number {
  const [x, y] = [rowOrder(a), rowOrder(b)];
  for (let i = 0; i < x.length; i++) {
    if (x[i] !== y[i]) {
      return x[i] < y[i] ? -1 : 1;
    }
  }
  return 0;
}

/** How many rows there are, by what each is: ``2 tasks and 3 datasets``; by each one's label when
 * every one has one, as Dagster's do. */
export function whatRows(nodes: readonly ReviewImpacted[]): string {
  if (!labelled(nodes)) {
    const rows = new Map(wordsOf(nodes).map(([row]) => [row[0], row]));
    return and([...rows.values()].map(([one, many]) => (
      count(nodes.filter((n) => inWords(n.tool, n.subkind)[1][0] === one).length, one, many)
    )));
  }
  const counts = [...new Set(nodes.map((n) => n.tool))]
    .flatMap((tool) => rowsOf(tool).map(([subkind, one, many]) => {
      const found = nodes.filter((n) => n.tool === tool && n.subkind === subkind).length;
      return [found, one, many] as const;
    }))
    .filter(([found]) => found > 0)
    .map(([found, one, many]) => count(found, one, many));
  return and(counts);
}
