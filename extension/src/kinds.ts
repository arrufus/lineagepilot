// What node kinds and tools are called where people read them: the tree views, the graph and the
// review (task 7.6). Tools are named in plain text, never with a logo (design_next_phase section
// 7.4), and a tool missing here is shown by its own name. The core keeps the same tables of tools,
// for CodeLens and the review's Markdown, in lineagepilot_core/readers/tools.py; each phase that
// adds a reader adds its tool to both, and the core's tests/readers/test_tools.py fails when they
// differ (LP-m5a). Kept free of the vscode module, so the webviews use it too.

import type { NodeKind, Origin } from './protocol';

// Where a fact was read from, as the review page says it ("from the manifest"). The review's
// Markdown says it without the article (lineagepilot_core/export/review_markdown.py).
export const ORIGIN_LABELS: Readonly<Record<Origin, string>> = {
  manifest: 'the manifest', compiled_sql: 'compiled SQL', catalog: 'the catalog', dag_static: 'the DAG file', annotation: 'an annotation',
  dagster_defs: 'the Dagster definitions', lookml: 'the LookML files', lightdash: 'the Lightdash files',
  powerbi_project: 'the Power BI Project files', databricks_bundle: 'the Databricks bundle',
  github_workflow: 'the GitHub Actions workflow', dlt_static: 'the dlt pipeline code', meltano: 'the Meltano project',
  openlineage: 'the OpenLineage events', export: 'an export',
};

export const KIND_LABELS: Readonly<Record<NodeKind, string>> = {
  model: 'model',
  seed: 'seed',
  snapshot: 'snapshot',
  source: 'source',
  exposure: 'exposure',
  relation: 'table',
  pipeline: 'pipeline',
  task: 'task',
  consumer: 'consumer',
  column: 'column',
};

// A Map, so a tool named like an Object property (constructor, __proto__) is just unknown
const TOOL_LABELS: ReadonlyMap<string, string> = new Map([
  ['airflow', 'Airflow'],
  ['dagster', 'Dagster'],
  ['databricks', 'Databricks'],
  ['github_actions', 'GitHub Actions'],
  ['dlt', 'dlt'],
  ['meltano', 'Meltano'],
  ['openlineage', 'OpenLineage'],
  ['dbt_semantic', 'dbt semantic layer'],
  ['looker', 'Looker'],
  ['powerbi', 'Power BI'],
  ['lightdash', 'Lightdash'],
  ['tableau', 'Tableau'],
]);

// What a tool's files cannot show, said in its part of the review whenever it has rows. As
// BOUNDARIES in the core's readers/tools.py
const BOUNDARIES: ReadonlyMap<string, string> = new Map([
  ['looker', 'Looks and dashboards saved in the Looker instance are not in the files, so they are not listed.'],
  ['lightdash', 'Charts and dashboards not downloaded with lightdash download are not in the files, so they are not listed.'],
  ['powerbi', 'Reports in the Power BI service, and models published from .pbix files, are not in the files, so they are not listed.'],
]);

/** What a tool's files cannot show, for its part of the review; undefined for most tools. */
export function boundaryOf(tool: string | null | undefined): string | undefined {
  return BOUNDARIES.get(tool ?? '');
}

// What a tool calls its pipelines, where that is not "pipeline": [one, many]
const PIPELINE_WORDS: ReadonlyMap<string, readonly [string, string]> = new Map([
  ['airflow', ['DAG', 'DAGs']],
  ['github_actions', ['workflow', 'workflows']],
]);

// What the review groups a tool's rows by, where that is not its pipelines: Dagster's are grouped
// by code location, with its jobs and schedules among them (task 8.9). As GROUP_WORDS in the core.
const GROUP_WORDS: ReadonlyMap<string, readonly [string, string]> = new Map([['dagster', ['code location', 'code locations']]]);

// A tool's rows in the review that are one of these are each labelled with what it is, in this
// order within their pipeline: Dagster's definitions, its jobs each with its schedules, and the
// assets downstream (task 8.9). By tool, since a subkind is one thing in one tool and another in
// the next: a Databricks job or a GitHub Actions schedule is not Dagster's (LP-mwj). As ROW_WORDS
// in the core: [subkind, one, many], by tool.
const ROW_WORDS: ReadonlyMap<string, readonly (readonly [string, string, string])[]> = new Map([
  ['dagster', [
    ['dbt_assets', 'dbt asset definition', 'dbt asset definitions'],
    ['job', 'job', 'jobs'],
    ['schedule', 'schedule', 'schedules'],
    ['asset', 'asset', 'assets'],
  ]],
]);

/** How a row of a tool that is a subkind is labelled, with its place among the tool's rows:
 * [rank, one, many]; undefined for a row that is not labelled. */
export function rowWords(
  tool: string | null | undefined, subkind: string | null | undefined,
): readonly [number, string, string] | undefined {
  const rows = ROW_WORDS.get(tool ?? '') ?? [];
  const rank = rows.findIndex(([each]) => each === subkind);
  return rank < 0 ? undefined : [rank, rows[rank][1], rows[rank][2]];
}

/** The subkinds a tool's rows are labelled with, in their order: [subkind, one, many]. */
export function rowsOf(tool: string | null | undefined): readonly (readonly [string, string, string])[] {
  return ROW_WORDS.get(tool ?? '') ?? [];
}

/** What a tool's rows are called and counted as, and what they are in: each [one, many]. */
export type InWords = readonly [readonly [string, string], readonly [string, string]];

// What a tool's rows that are not labelled are called and counted as, and what each is in, where
// that is not a task in one of the tool's pipelines (task 10.9). The first is any row's, and each
// after it the rows' of the subkinds it names: a Databricks job has tasks, and a Databricks
// pipeline has the datasets it defines, each shown with what it is (design_next_phase section 7.1,
// D-n). As IN_WORDS in the core: [subkinds, [row, rows], [group, groups]], by tool.
const IN_WORDS: ReadonlyMap<string, readonly (readonly [readonly string[], ...InWords])[]> = new Map([
  ['databricks', [
    [[], ['task', 'tasks'], ['job', 'jobs']],
    [['table', 'materialized_view', 'streaming_table', 'view', 'declarative_pipeline'], ['dataset', 'datasets'], ['pipeline', 'pipelines']],
  ]],
  ['github_actions', [[[], ['job', 'jobs'], ['workflow', 'workflows']]]],
]);

/** What a row of a tool that is a subkind is called and counted as, and what it is in, with its
 * place among the tool's: above 0 for a row that is shown with its subkind. */
export function inWords(
  tool: string | null | undefined, subkind: string | null | undefined,
): readonly [number, ...InWords] {
  const found = IN_WORDS.get(tool ?? '');
  if (!found) {
    return [0, ['task', 'tasks'], [groupWord(tool, 1), groupWord(tool, 2)]];
  }
  const at = Math.max(0, found.findIndex(([subkinds]) => subkinds.includes(subkind ?? '')));
  return [at, found[at][1], found[at][2]];
}

/** What a row that is a pipeline itself is the whole of: a ``DAG``, or a Databricks ``job``. */
export function wholeWord(tool: string | null | undefined, subkind: string | null | undefined): string {
  return IN_WORDS.has(tool ?? '') ? inWords(tool, subkind)[2][0] : pipelineWord(tool, 1);
}

// What a tool's files are called, where that is not what its pipelines are. As FILE_WORDS in the core
const FILE_WORDS: ReadonlyMap<string, string> = new Map([['databricks', 'bundle']]);

/** What a file of a tool is called: a ``DAG`` file, a ``workflow`` file, a ``bundle`` file. */
export function fileWord(tool: string | null | undefined): string {
  return FILE_WORDS.get(tool ?? '') ?? pipelineWord(tool, 1);
}

/** A tool's tasks whose commands could not be read and do not mention dbt: counted, not listed. As
 * not_listed in the core's readers/tools.py. */
export function notListed(tool: string | null | undefined, count: number): string {
  const [, [one, many]] = inWords(tool, null);
  return count === 1
    ? `1 ${one} could not be read and does not mention dbt, so it is not listed.`
    : `${count} ${many} could not be read and do not mention dbt, so they are not listed.`;
}

/** Which of a Databricks bundle's targets it was read with, or why with none
 * (design_next_phase section 7.1, D-o). As bundle_target in the core's readers/tools.py. */
export function bundleTarget(name: string, target: string | null, reason: string | null): string {
  if (target !== null) {
    return `Bundle ${name} is read with its target ${target}, which the Databricks CLI picks when none is named.`;
  }
  return `Bundle ${name} is read with no target${reason ? `: ${reason}` : ''}.`;
}

/** What a task's derived task IDs are called: those Cosmos should render for the dbt nodes a
 * DbtDag or DbtTaskGroup runs, which only Airflow's reader derives. As DERIVED_TASKS in the core. */
export const DERIVED_TASKS = 'Tasks Cosmos should render';

// A subkind as people write it, where that is not the subkind with spaces for underscores
const SUBKIND_LABELS: ReadonlyMap<string, string> = new Map([
  ['dag', 'DAG'],
  ['dlt_tables', 'system tables'],
  ['extract_load', 'extract-load block'],
]);

/** What has a kind, and for a pipeline, task or consumer, a tool and what the tool calls it. */
export interface Kinded {
  kind: NodeKind;
  tool?: string | null;
  subkind?: string | null;
}

/** Whether this version names a tool: one that a reader reads, or that the design plans. */
export function isKnownTool(tool: string): boolean {
  return TOOL_LABELS.has(tool);
}

/** A tool's name as people write it: ``Power BI`` for ``powerbi``; ``other`` for none. */
export function toolLabel(tool: string | null | undefined): string {
  return tool ? TOOL_LABELS.get(tool) ?? tool : 'other';
}

/** What a tool calls ``count`` pipelines: ``DAGs`` for Airflow, ``pipelines`` otherwise. */
export function pipelineWord(tool: string | null | undefined, count: number): string {
  const [one, many] = PIPELINE_WORDS.get(tool ?? '') ?? ['pipeline', 'pipelines'];
  return count === 1 ? one : many;
}

/** How many of a tool's pipelines that run on pull requests only run something changed or
 * downstream, and how many may: they check a change, so they are counted, without rows
 * (design_next_phase section 7.1, D-p). As pull_request_only in the core's readers/tools.py. */
export function pullRequestOnly(tool: string | null, checks: { runs: number; mayRun: number } | undefined): string | undefined {
  const { runs, mayRun } = checks ?? { runs: 0, mayRun: 0 };
  const count = runs || mayRun;
  if (count === 0) {
    return undefined;
  }
  const run = count === 1 ? 'runs' : 'run';
  const which = `${count} ${pipelineWord(tool, count)} that ${run} on pull requests only`;
  if (runs === 0) {
    return `${which} may run a changed or downstream node: counted, not listed.`;
  }
  const more = mayRun > 0 ? `, and ${mayRun} more may` : '';
  return `${which} also ${run} a changed or downstream node${more}: counted, not listed.`;
}

/** What the review groups ``count`` of a tool's rows by: its pipelines, or Dagster's code locations. */
export function groupWord(tool: string | null | undefined, count: number): string {
  const words = GROUP_WORDS.get(tool ?? '');
  return words ? (count === 1 ? words[0] : words[1]) : pipelineWord(tool, count);
}

/** ``task group`` for ``task_group``, ``DAG`` for ``dag``. */
export function subkindLabel(subkind: string | null | undefined): string | undefined {
  return subkind ? SUBKIND_LABELS.get(subkind) ?? subkind.replace(/_/g, ' ') : undefined;
}

/** What a node is: ``model``; ``Airflow task``, ``Airflow DAG``, ``dbt semantic layer metric``.
 * Without a subkind, what its tool calls its kind, so tasks and task groups read alike. */
export function kindLabel(node: Kinded): string {
  if (!node.tool || !['pipeline', 'task', 'consumer'].includes(node.kind)) {
    return KIND_LABELS[node.kind] ?? node.kind;
  }
  const word = subkindLabel(node.subkind)
    ?? (node.kind === 'pipeline' ? pipelineWord(node.tool, 1) : KIND_LABELS[node.kind]);
  return `${toolLabel(node.tool)} ${word}`;
}

/** One key per kind and tool, for filters and groups: ``model``, ``task:airflow``. */
export function kindKey(node: Kinded): string {
  return node.tool ? `${node.kind}:${node.tool}` : node.kind;
}

/** The tool an ID starts with: ``airflow`` for ``airflow:daily.marts``; none for a dbt ID. */
export function toolOfId(id: string): string | undefined {
  return /^([a-z][a-z0-9_]*):/.exec(id)?.[1];
}

/** An ID without the tool in front: ``daily.marts`` for ``airflow:daily.marts``. */
export function withoutTool(id: string): string {
  const tool = toolOfId(id);
  return tool ? id.slice(tool.length + 1) : id;
}
