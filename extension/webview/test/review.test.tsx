// The Change Impact Review page against a fake extension (task 4.4): what it shows for a review,
// for each way of not having one, and what it asks the extension to do.
import { strict as assert } from 'assert';
import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react';

import type {
  ChangedNode, ColumnDiff, ImpactPipeline, ReaderSummary, ReviewImpacted, ReviewResult,
} from '../../src/protocol';
import { ReviewHostMessage, ReviewWebviewMessage } from '../../src/reviewMessages';
import ReviewApp, { BUNDLES_SHOWN, problemLines, shortRef, unknownGroups } from '../src/review/ReviewApp';
import { ReviewTransport } from '../src/review/transport';

class Host {
  readonly posted: ReviewWebviewMessage[] = [];
  readonly transport: ReviewTransport;
  private listener: ((event: MessageEvent) => void) | undefined;

  constructor() {
    this.transport = new ReviewTransport({
      // Every message the page sends must be one the extension accepts
      postMessage: (message) => { this.posted.push(ReviewWebviewMessage.parse(message)); },
      getState: () => undefined,
      setState: () => undefined,
    }, { addEventListener: (_type: string, listener: unknown) => { this.listener = listener as (event: MessageEvent) => void; } } as never);
  }

  async send(message: unknown): Promise<void> {
    await act(async () => {
      this.listener?.({ data: message } as MessageEvent);
      await Promise.resolve();
    });
  }
}

function diff(fields: Partial<ColumnDiff> = {}): ColumnDiff {
  return { state: 'known', baseline: 'catalog', added: [], removed: [], typeChanged: [], stale: false, reason: null, ...fields };
}

function changedNode(fields: Partial<ChangedNode> = {}): ChangedNode {
  return {
    id: 'model.shop.orders',
    kind: 'model',
    name: 'orders',
    owner: 'finance-data',
    status: 'modified',
    files: [{ path: 'models/marts/orders.sql', status: 'modified', role: 'definition' }],
    columns: diff({ removed: ['order_total'], added: ['total_usd'] }),
    tool: null,
    subkind: null,
    pipeline: null,
    ...fields,
  };
}

/** What a reader read: Airflow's, analysed, with one file, unless the fields say otherwise. */
function reader(fields: Partial<ReaderSummary> = {}): ReaderSummary {
  return {
    tool: 'airflow', analysed: true, reason: null, paths: ['**/dags'], files: 1, pipelines: 1, tasks: 1, consumers: 0, links: 1,
    unknowns: 0, opaqueTasks: 0, unlinked: 0, problems: [], export: null, ...fields,
  };
}

const NOT_ANALYSED = reader({ analysed: false, reason: 'the DAG files were not analysed', paths: [], files: 0, pipelines: 0, tasks: 0, links: 0 });

/** How a task relates to the change. */
function detail(fields: Partial<ImpactPipeline> = {}): ImpactPipeline {
  return {
    tool: 'airflow', pipeline: 'z', operator: 'BashOperator', how: ['dbt run'], runs: ['orders'], runsMore: 0, tasks: [], tasksMore: 0,
    after: [], notes: [], loads: [], loadsMore: 0, ...fields,
  };
}

function task(fields: Partial<ReviewImpacted> = {}): ReviewImpacted {
  const pipeline = detail(fields.pipeline ?? {});
  return impacted({
    id: 'airflow:z.t',
    kind: 'task',
    tool: 'airflow',
    subkind: 'task',
    name: 't',
    file: 'dags/z.py',
    reach: 'model',
    confidence: 'heuristic',
    origins: ['dag_static'],
    columns: [],
    reason: null,
    via: [],
    ...fields,
    pipeline,
  });
}

/** A task that loads a changed source: an upstream row (LP-b1i). */
function loader(fields: Partial<ReviewImpacted> = {}): ReviewImpacted {
  return task({
    id: 'airflow:ingest.load_orders', name: 'load_orders', owner: 'platform', file: 'dags/ingest.py', confidence: 'declared',
    origins: ['annotation'], pipeline: detail({ pipeline: 'ingest', how: [], runs: [], loads: ['raw_orders'] }), ...fields,
  });
}

function consumer(fields: Partial<ReviewImpacted> = {}): ReviewImpacted {
  return impacted({
    id: 'looker:view.orders', kind: 'consumer', tool: 'looker', subkind: 'view', name: 'orders', file: null, owner: 'bi',
    columns: ['total'], reach: 'column', origins: ['annotation'], via: [], ...fields,
  });
}

function impacted(fields: Partial<ReviewImpacted> = {}): ReviewImpacted {
  return {
    id: 'model.shop.customer_revenue',
    kind: 'model',
    name: 'customer_revenue',
    owner: 'growth',
    file: 'models/marts/customer_revenue.sql',
    depth: 1,
    reach: 'column',
    confidence: 'inferred',
    origins: ['compiled_sql'],
    columns: ['lifetime_value'],
    reason: null,
    via: [{ source: 'model.shop.orders#order_total', target: 'model.shop.customer_revenue#lifetime_value', confidence: 'inferred', origins: ['compiled_sql'] }],
    viaMore: 0,
    tool: null,
    subkind: null,
    pipeline: null,
    exports: [],
    sameAs: [],
    ...fields,
  };
}

function review(fields: Partial<ReviewResult> = {}): ReviewResult {
  return {
    project: 'shop',
    base: { ref: 'origin/main', commit: '0123456789abcdef0123' },
    artifacts: { manifestGeneratedAt: null, dbtVersion: null, baselineManifest: null },
    columnLineage: 'done',
    summary: { changedFiles: 1, changedNodes: 1, changedColumns: 2, staleNodes: 0, impacted: { model: 1 }, impactedByColumn: 1, unknowns: 0 },
    changedNodes: [changedNode()],
    impacted: [impacted()],
    owners: [{ owner: 'growth', nodes: ['model.shop.customer_revenue'] }],
    pipelines: [NOT_ANALYSED],
    consumers: [],
    upstream: [],
    unknowns: [],
    otherFiles: [],
    outsideWorkspace: 0,
    notes: [],
    markdown: '## Review',
    locations: {
      'model.shop.orders': { uri: 'file:///w/models/marts/orders.sql', range: null },
      'model.shop.customer_revenue': { uri: 'file:///w/models/marts/customer_revenue.sql', range: null },
    },
    ...fields,
  };
}

async function start(trusted = true): Promise<Host> {
  const host = new Host();
  render(<ReviewApp transport={host.transport} />);
  assert.deepEqual(host.posted, [{ type: 'ready' }]);
  await host.send({ type: 'init', project: { name: 'shop', root: '/w' }, trusted });
  return host;
}

async function shown(result: ReviewResult = review(), trusted = true): Promise<Host> {
  const host = await start(trusted);
  // The fixture must be something the extension could really send
  await host.send(ReviewHostMessage.parse({ type: 'reviewResult', result }));
  return host;
}

suite('review page', () => {
  test('a node or column ID is shortened, and nothing else is', () => {
    assert.equal(shortRef('model.shop.orders'), 'orders');
    assert.equal(shortRef('model.shop.orders#total'), 'orders.total');
    assert.equal(shortRef('source.shop.raw.orders#id'), 'orders.id');
    assert.equal(shortRef('models/marts/orders.sql'), 'models/marts/orders.sql');
    assert.equal(shortRef('manifest.json'), 'manifest.json');
  });

  test('it asks for a review, and says it is working on it', async () => {
    await start();
    assert.ok(screen.getByRole('heading', { level: 1, name: 'Change impact: shop' }));
    assert.match(screen.getByRole('status').textContent ?? '', /Working out what changed/);
    assert.equal((screen.getByRole('button', { name: 'Copy as Markdown' }) as HTMLButtonElement).disabled, true);
    assert.equal((screen.getByRole('button', { name: 'Refresh' }) as HTMLButtonElement).disabled, true);
  });

  test('it shows the base, the summary and every section', async () => {
    await shown();
    assert.match(document.body.textContent ?? '', /merge-base of HEAD and origin\/main \(0123456789ab\)/);
    assert.ok(screen.getByText('1 changed node, 2 changed columns, 1 impacted, 1 of them traced by column, 0 unknowns.'));
    for (const name of ['Changed', 'Downstream impact', 'Unknowns (0)']) {
      assert.ok(screen.getByRole('heading', { level: 2, name }));
    }
  });

  test('changed columns read as a diff, and say so to a screen reader', async () => {
    await shown();
    const changes = within(screen.getByRole('article', { name: 'model orders' })).getByRole('list', { name: 'Column changes' });
    const [removed, added] = within(changes).getAllByRole('listitem');
    assert.equal(removed.textContent, '−Removed order_total');
    assert.equal(removed.className, 'lp-diff-removed');
    assert.equal(added.textContent, '+Added total_usd');
    assert.ok(screen.getByText('Compared with catalog.json.'));
    assert.ok(screen.getByText('model, modified, owned by finance-data'));
    assert.ok(screen.getByText('models/marts/orders.sql'));
  });

  test('a changed type, the absence of a change, and each baseline are said', async () => {
    await shown(review({
      changedNodes: [
        changedNode({ columns: diff({ baseline: 'baseline_manifest', typeChanged: [{ name: 'id', before: 'int', after: 'text' }] }) }),
        changedNode({ id: 'model.shop.same', name: 'same', owner: null, columns: diff() }),
        changedNode({ id: 'model.shop.fresh', name: 'fresh', status: 'untracked', columns: diff({ baseline: 'none', added: ['a'], reason: 'a new file' }) }),
      ],
    }));
    assert.match(screen.getByText(/id: int to text/).textContent ?? '', /Type changed/);
    assert.ok(screen.getByText('Compared with the baseline manifest.'));
    assert.ok(screen.getByText('No column added, removed or retyped, compared with catalog.json.'));
    assert.ok(screen.getByText('Compared with no baseline. a new file'));
    assert.ok(screen.getByText('model, new, owned by finance-data'));
  });

  test('columns that could not be compared say why, and a properties change says so', async () => {
    await shown(review({
      changedNodes: [
        changedNode({ columns: diff({ state: 'unknown', baseline: 'none', reason: 'no baseline has it' }) }),
        changedNode({ id: 'model.shop.docs', name: 'docs', status: 'properties', columns: diff({ state: 'not_compared', baseline: 'none', reason: 'only its properties file changed' }) }),
        changedNode({ id: 'model.shop.none', name: 'none', columns: diff({ state: 'not_compared', baseline: 'none', reason: null }) }),
      ],
    }));
    assert.match(screen.getByText('Columns unknown.').parentElement?.textContent ?? '', /no baseline has it/);
    assert.ok(screen.getByText('Only its properties file changed.'));
    assert.ok(screen.getByText('model, properties changed, owned by finance-data'));
  });

  test('impact is a table with how far, how sure, what says so and whose it is', async () => {
    await shown();
    const table = screen.getByRole('table', { name: 'Impacted models' });
    const headers = within(table).getAllByRole('columnheader').map((h) => h.textContent);
    assert.deepEqual(headers, ['Name', 'Reached', 'Confidence', 'Evidence', 'Owner']);
    const row = within(table).getAllByRole('row')[1];
    assert.equal(row.className, 'lp-reach-column');
    const [reached, confidence, evidence, owner] = within(row).getAllByRole('cell');
    assert.equal(reached.textContent, 'Column lifetime_value');
    assert.equal(confidence.textContent, 'inferred');
    assert.ok(confidence.querySelector('.lp-legend-line.lp-edge-inferred'), 'the graph\'s line for how sure it is');
    assert.equal(evidence.textContent, 'compiled SQLfrom orders.order_total');
    assert.equal(owner.textContent, 'growth');
  });

  test('a model-level row gives its reason, and every kind has its own table', async () => {
    await shown(review({
      impacted: [
        impacted({ reach: 'model', columns: [], via: [], reason: 'depends on a changed model', owner: null, origins: ['manifest'] }),
        impacted({ id: 'model.shop.both', name: 'both', reach: 'model', columns: ['a', 'b'], reason: null, viaMore: 3 }),
        impacted({ id: 'exposure.shop.dash', kind: 'exposure', name: 'dash', reach: 'model', confidence: 'declared', reason: 'uses the whole node' }),
        task(),
        impacted({ id: 'snapshot.shop.s', kind: 'snapshot', name: 's', confidence: 'declared', origins: ['manifest', 'catalog', 'annotation'] }),
      ],
      owners: [],
      pipelines: [reader()],
    }));
    const models = screen.getByRole('table', { name: 'Impacted models' });
    const [first, second] = within(models).getAllByRole('row').slice(1);
    assert.equal(first.className, 'lp-reach-model');
    assert.equal(within(first).getAllByRole('cell')[0].textContent, 'Model level: depends on a changed model');
    assert.equal(within(first).getAllByRole('cell')[3].textContent, 'No owner');
    assert.equal(within(second).getAllByRole('cell')[0].textContent, 'Model levelColumns a, b');
    assert.match(within(second).getAllByRole('cell')[2].textContent ?? '', /and 3 more/);
    assert.ok(screen.getByRole('table', { name: 'Impacted exposures' }));
    const tasks = screen.getByRole('table', { name: 'Impacted Airflow tasks' });
    assert.ok(tasks.querySelector('.lp-edge-heuristic'));
    assert.match(screen.getByRole('table', { name: 'Impacted snapshots' }).textContent ?? '', /the manifest, the catalog, an annotation/);
    assert.equal(screen.queryByText(/Not analysed/), null);
  });

  test('without Airflow analysis it says so rather than listing none', async () => {
    await shown();
    assert.ok(screen.getByRole('heading', { level: 2, name: 'Pipelines' }));
    assert.ok(screen.getByRole('heading', { level: 3, name: 'Airflow' }));
    assert.ok(screen.getByText('Not analysed: the DAG files were not analysed.'));
  });

  test('tasks are shown by DAG, with what they run, how sure that is, and why', async () => {
    const host = await shown(review({
      impacted: [
        impacted(),
        task({ id: 'airflow:z.last', name: 'last', owner: null }),
        task({
          id: 'airflow:a.marts',
          name: 'marts',
          owner: 'platform',
          subkind: 'task_group',
          pipeline: detail({
            pipeline: 'a', how: ['dbt, through Cosmos'], runs: ['orders', 'revenue'], runsMore: 3, tasks: ['marts.orders.run'], tasksMore: 2,
            notes: ['environment variable assumed unset'],
          }),
        }),
        task({
          id: 'airflow:a.after',
          name: 'after',
          pipeline: detail({ pipeline: 'a', how: [], runs: [], after: ['marts'] }),
        }),
        task({ id: 'airflow:b', kind: 'pipeline', subkind: 'dag', name: 'b', pipeline: detail({ pipeline: 'b' }) }),
      ],
      pipelines: [reader({ opaqueTasks: 2 })],
      locations: { 'airflow:a.marts': { uri: 'file:///w/dags/a.py', range: { start: { line: 3, character: 0 }, end: { line: 3, character: 0 } } } },
    }));
    assert.ok(screen.getByRole('heading', { level: 3, name: 'Airflow (4 tasks in 3 DAGs)' }));
    const table = screen.getByRole('table', { name: 'Impacted Airflow tasks' });
    assert.equal(within(table).getAllByRole('columnheader')[0].textContent, 'DAG');
    const rows = within(table).getAllByRole('row').slice(1);
    assert.deepEqual(rows.map((row) => row.querySelector('td')?.textContent), ['a', 'a', 'b', 'z']);
    const marts = rows[1];
    assert.match(marts.textContent ?? '', /Tasks Cosmos should render: marts\.orders\.run and 2 more/);
    assert.match(marts.textContent ?? '', /dbt, through Cosmos: orders, revenue and 3 more/);
    assert.match(marts.textContent ?? '', /environment variable assumed unset/);
    assert.match(marts.textContent ?? '', /platform/);
    assert.ok(marts.querySelector('.lp-edge-heuristic'));
    assert.match(rows[0].textContent ?? '', /Runs after marts/);
    assert.match(rows[2].textContent ?? '', /The whole DAG/);
    assert.match(rows[3].textContent ?? '', /No owner/);
    assert.ok(screen.getByText(/2 tasks could not be read and do not mention dbt/));
    fireEvent.click(within(marts).getByRole('button', { name: 'marts' }));
    assert.ok(host.posted.some((m) => m.type === 'openFile' && m.location.uri === 'file:///w/dags/a.py'));
  });

  test("Dagster's rows by code location: definitions, each job with its schedules, then assets (task 8.9)", async () => {
    const dagster = (subkind: string, name: string, kind: 'task' | 'pipeline', extra: Partial<ImpactPipeline> = {}) => task({
      id: `dagster:loc.${name}`, kind, tool: 'dagster', subkind, name, origins: ['dagster_defs'], confidence: 'inferred',
      pipeline: detail({ tool: 'dagster', pipeline: 'loc', operator: null, how: ['dbt, through Dagster'], ...extra }),
    });
    await shown(review({
      impacted: [
        dagster('asset', 'features', 'task', { how: ['reads, as a Dagster asset'] }),
        dagster('schedule', 'daily', 'pipeline', { job: 'b_job', cron: '0 6 * * *' }),
        dagster('job', 'b_job', 'pipeline'),
        dagster('job', 'a_job', 'pipeline'),
        dagster('dbt_assets', 'shop', 'task'),
      ],
      pipelines: [reader({ tool: 'dagster', files: 2 })],
    }));
    assert.ok(screen.getByRole('heading', {
      level: 3, name: 'Dagster (1 dbt asset definition, 2 jobs, 1 schedule and 1 asset in 1 code location)',
    }));
    const table = screen.getByRole('table', { name: 'Impacted Dagster tasks' });
    const headers = within(table).getAllByRole('columnheader').map((h) => h.textContent);
    assert.deepEqual(headers.slice(0, 2), ['Code location', 'Definition']);
    const rows = within(table).getAllByRole('row').slice(1).map((row) => within(row).getAllByRole('rowheader')[0].textContent);
    assert.deepEqual(rows, ['dbt asset definition shop', 'job a_job', 'job b_job', 'schedule daily', 'asset features']);
    const schedule = within(table).getAllByRole('row')[4];
    assert.match(schedule.textContent ?? '', /Job b_job, 0 6 \* \* \*/);
  });

  test("a cron shows whatever the row's subkind, as a workflow's job has its workflow's (L2, LP-1wo)", async () => {
    const job = (name: string, extra: Partial<ImpactPipeline> = {}) => task({
      id: `github_actions:dbt.yml.${name}`, tool: 'github_actions', subkind: 'job', name, origins: ['github_workflow'],
      pipeline: detail({ tool: 'github_actions', pipeline: 'dbt.yml', operator: null, ...extra }),
    });
    await shown(review({
      impacted: [job('build', { cron: '0 6 * * *; 30 1 * * 1' }), job('lint')],
      pipelines: [reader({ tool: 'github_actions', paths: ['.github/workflows'] })],
    }));
    const table = screen.getByRole('table', { name: 'Impacted GitHub Actions jobs' });
    const [build, lint] = within(table).getAllByRole('row').slice(1);
    assert.match(build.textContent ?? '', /Cron 0 6 \* \* \*; 30 1 \* \* 1/);
    assert.doesNotMatch(build.textContent ?? '', /Job/);
    assert.doesNotMatch(lint.textContent ?? '', /Cron/);
  });

  test("Databricks' rows are by bundle and job, each dataset says what it is, and the target is named (task 10.9)", async () => {
    const row = (pipeline: string, name: string, subkind: string) => task({
      id: `databricks:${pipeline}.${name}`, tool: 'databricks', subkind, name, origins: ['databricks_bundle'],
      pipeline: detail({ tool: 'databricks', pipeline, operator: null }),
    });
    const rows = [
      row('shop/pipeline/landing', 'orders', 'streaming_table'), row('shop/job/nightly', 'report', 'sql_task'),
      row('shop/job/nightly', 'build', 'dbt_task'),
    ];
    const why = 'none of its targets (dev, prod) is marked default: true';
    const bundles = [{ name: 'shop', target: 'dev', reason: null }, { name: 'till', target: null, reason: why }];
    await shown(review({ impacted: rows, pipelines: [reader({ tool: 'databricks', files: 4, bundles })] }));
    assert.ok(screen.getByRole('heading', { level: 3, name: 'Databricks (2 tasks and 1 dataset in 1 job and 1 pipeline)' }));
    const table = screen.getByRole('table', { name: 'Impacted Databricks tasks and datasets' });
    const headers = within(table).getAllByRole('columnheader').map((h) => h.textContent);
    assert.deepEqual(headers.slice(0, 2), ['Job or pipeline', 'Task or dataset']);
    const names = within(table).getAllByRole('row').slice(1).map((r) => within(r).getAllByRole('rowheader')[0].textContent);
    assert.deepEqual(names, ['build', 'report', 'streaming table orders']);
    assert.ok(screen.getByText('Bundle shop is read with its target dev, which the Databricks CLI picks when none is named.'));
    assert.ok(screen.getByText(`Bundle till is read with no target: ${why}.`));
    cleanup();
    // The target is named with no rows too, and only the first bundles are
    const many = (count: number) => Array.from({ length: count }, (_, i) => ({ name: `b${i}`, target: 'dev', reason: null }));
    await shown(review({ pipelines: [reader({ tool: 'databricks', files: 4, bundles: many(BUNDLES_SHOWN + 2) })] }));
    assert.ok(screen.getByText(/No task in the 4 bundle files read runs a changed or downstream node/));
    assert.equal(screen.getAllByText(/^Bundle b\d is read with its target dev/).length, BUNDLES_SHOWN);
    assert.ok(screen.getByText('...and 2 more bundles.'));
    cleanup();
    await shown(review({ pipelines: [reader({ tool: 'databricks', bundles: many(BUNDLES_SHOWN + 1) })] }));
    assert.ok(screen.getByText('...and 1 more bundle.'));
  });

  test('workflows that run on pull requests only are counted, without rows (D-p)', async () => {
    const github = (pullRequestOnly?: ReaderSummary['pullRequestOnly']) => reader({ tool: 'github_actions', files: 3, pullRequestOnly });
    await shown(review({ pipelines: [github({ runs: 2, mayRun: 1 })] }));
    assert.ok(screen.getByText(/^2 workflows that run on pull requests only also run a changed or downstream node, and 1 more may:/));
    // Something runs it, so it does not say that nothing does
    assert.equal(screen.queryByText(/No job in the 3 workflow files/), null);
    cleanup();
    await shown(review({ pipelines: [github({ runs: 0, mayRun: 1 })] }));
    assert.ok(screen.getByText(/^1 workflow that runs on pull requests only may run a changed or downstream node:/));
    assert.ok(screen.getByText(/No job in the 3 workflow files read runs a changed or downstream node/));
    cleanup();
    await shown(review({ pipelines: [github()] }));
    assert.equal(screen.queryByText(/on pull requests only/), null);
  });

  test('DAG files that were read and touch nothing are said to', async () => {
    await shown(review({ pipelines: [reader({ files: 3 })] }));
    assert.ok(screen.getByText(/No task in the 3 DAG files read runs a changed or downstream node/));
  });

  test("a changed DAG file's tasks are changed nodes, each with what it runs, follows and loads (U3, LP-o59)", async () => {
    const file = [{ path: '../dags/daily.py', status: 'modified' as const, role: 'definition' as const }];
    const changed = (fields: Partial<ChangedNode>) => changedNode({
      tool: 'airflow', owner: null, files: file, columns: diff({ state: 'not_compared', reason: "a change to Airflow's files is followed as a whole" }),
      ...fields,
    });
    await shown(review({
      changedNodes: [
        changed({
          id: 'airflow:daily.marts', kind: 'task', subkind: 'task_group', name: 'marts',
          pipeline: detail({ pipeline: 'daily', how: ['dbt, through Cosmos'], runs: ['orders'], tasks: ['marts.orders.run'] }),
        }),
        changed({ id: 'airflow:daily.load', kind: 'task', subkind: 'task', name: 'load', pipeline: detail({ pipeline: 'daily', how: [], runs: [], after: ['marts'], loads: ['raw_orders'] }) }),
        changed({ id: 'airflow:daily', kind: 'pipeline', subkind: 'dag', name: 'daily', pipeline: detail({ pipeline: 'daily', how: [], runs: [] }) }),
        changedNode({ id: 'looker:view.orders', kind: 'consumer', tool: 'looker', subkind: 'view', name: 'orders', files: [] }),
        changedNode({
          id: 'dagster:loc/job/nightly', kind: 'pipeline', tool: 'dagster', subkind: 'job', name: 'nightly', files: [],
          pipeline: detail({ tool: 'dagster', pipeline: 'loc', how: [], runs: [] }),
        }),
        changedNode({ id: 'metric.shop.revenue', kind: 'consumer', tool: 'dbt_semantic', subkind: 'metric', name: 'revenue', files: [] }),
      ],
      impacted: [],
      pipelines: [reader({ files: 3 })],
      consumers: [reader({ tool: 'looker', files: 2 })],
    }));
    const marts = screen.getByRole('article', { name: 'Airflow task group marts' });
    assert.match(marts.textContent ?? '', /\.\.\/dags\/daily\.py/);
    assert.match(marts.textContent ?? '', /DAG daily/);
    assert.match(marts.textContent ?? '', /dbt, through Cosmos: orders/);
    assert.match(marts.textContent ?? '', /Tasks Cosmos should render: marts\.orders\.run/);
    const load = screen.getByRole('article', { name: 'Airflow task load' });
    assert.match(load.textContent ?? '', /Runs after marts/);
    assert.match(load.textContent ?? '', /Loads raw_orders/);
    // A DAG is not said to be in itself, and has nothing else to say
    const dag = screen.getByRole('article', { name: 'Airflow DAG daily' });
    assert.equal(dag.querySelector('.lp-changed-task')?.textContent, '');
    assert.ok(screen.getByRole('article', { name: 'Looker view orders' }));
    // Dagster's rows are grouped by code location, and a job is in one too
    const job = screen.getByRole('article', { name: 'Dagster job nightly' });
    assert.equal(job.querySelector('.lp-changed-task')?.textContent, 'code location loc');
    // The semantic layer's are dbt's own
    assert.ok(screen.getByRole('article', { name: 'consumer revenue' }));
    // Its part does not say that no task touches the change, when its own did
    assert.ok(screen.getByText(/No other task in the 3 DAG files read runs a changed or downstream node/));
    assert.ok(screen.getByText(/No other consumer in the 2 files read uses a changed or downstream node/));
  });

  test('what loads a changed source is upstream, by tool, with what it loads (LP-b1i)', async () => {
    const source = changedNode({ id: 'source.shop.raw.orders', kind: 'source', name: 'orders', status: 'properties', columns: diff({ state: 'not_compared' }) });
    const host = await shown(review({
      changedNodes: [source],
      impacted: [],
      upstream: [loader(), loader({ id: 'airflow:ingest.load_more', name: 'load_more', pipeline: detail({ pipeline: 'ingest', how: [], runs: [], loads: ['a', 'b'], loadsMore: 4 }) })],
      locations: { 'airflow:ingest.load_orders': { uri: 'file:///w/dags/ingest.py', range: null } },
    }));
    assert.ok(screen.getByText('1 changed node, 2 changed columns, 1 impacted, 1 of them traced by column, 2 upstream, 0 unknowns.'));
    const section = screen.getByRole('region', { name: 'Upstream' });
    assert.ok(within(section).getByRole('heading', { level: 3, name: 'Airflow (2 tasks in 1 DAG)' }));
    const table = within(section).getByRole('table', { name: 'Airflow tasks that load a changed source' });
    const rows = within(table).getAllByRole('row').slice(1);
    assert.deepEqual(rows.map((row) => row.querySelector('th')?.textContent), ['load_more', 'load_orders']);
    assert.match(rows[0].textContent ?? '', /Loads a, b and 4 more/);
    assert.match(rows[1].textContent ?? '', /Loads raw_orders/);
    assert.match(rows[1].textContent ?? '', /declared/);
    assert.match(rows[1].textContent ?? '', /platform/);
    assert.doesNotMatch(rows[1].textContent ?? '', /Runs/);
    fireEvent.click(within(rows[1]).getByRole('button', { name: 'load_orders' }));
    assert.ok(host.posted.some((m) => m.type === 'openFile' && m.location.uri === 'file:///w/dags/ingest.py'));
  });

  test('a changed source that nothing read loads says so, and no changed source means no section', async () => {
    const source = changedNode({ id: 'source.shop.raw.orders', kind: 'source', name: 'orders', status: 'properties', columns: diff({ state: 'not_compared' }) });
    await shown(review({ changedNodes: [source], impacted: [] }));
    const section = screen.getByRole('region', { name: 'Upstream' });
    assert.ok(within(section).getByText('No task read loads a changed source.'));
    cleanup();
    await shown(review());
    assert.equal(screen.queryByRole('heading', { level: 2, name: 'Upstream' }), null);
  });

  test('a downstream task says what it loads that the change reaches', async () => {
    await shown(review({ impacted: [impacted(), task({ pipeline: detail({ loads: ['raw_orders'] }) })], pipelines: [reader()] }));
    const table = screen.getByRole('table', { name: 'Impacted Airflow tasks' });
    assert.match(within(table).getAllByRole('row')[1].textContent ?? '', /dbt run: orders.*Loads raw_orders/);
  });

  test('an upstream row\'s tool names its unknowns, as a downstream row\'s does', () => {
    assert.deepEqual(unknownGroups(review({
      upstream: [loader({ id: 'stitch:tap.orders', tool: 'stitch' })],
      unknowns: [{ subject: 'stitch:tap.orders', reference: 'r', reason: 'x' }],
    })).map(([name]) => name), ['stitch']);
  });

  test("a reference to a task or consumer reads without its tool", () => {
    assert.equal(shortRef('airflow:d.t'), 'd.t');
    assert.equal(shortRef('looker:view.orders'), 'view.orders');
  });

  test("the sections in the design's order, each tool's pipelines apart (task 7.6)", async () => {
    await shown(review({
      impacted: [
        impacted(),
        task(),
        task({ id: 'dagster:nightly.load', tool: 'dagster', subkind: 'asset', name: 'load', pipeline: detail({ tool: 'dagster', pipeline: 'nightly', operator: null }) }),
        consumer(),
      ],
      pipelines: [reader(), reader({ tool: 'dagster', files: 2 })],
      consumers: [reader({ tool: 'looker', consumers: 1, pipelines: 0, tasks: 0 })],
      upstream: [loader()],
      owners: [{ owner: 'growth', nodes: ['model.shop.customer_revenue'] }],
    }));
    const sections = screen.getAllByRole('heading', { level: 2 }).map((h) => h.textContent);
    assert.deepEqual(sections, ['Changed', 'Downstream impact', 'Pipelines', 'Consumers', 'Upstream', 'Owners', 'Unknowns (0)']);
    const pipelines = screen.getByRole('region', { name: 'Pipelines' });
    assert.ok(within(pipelines).getByRole('heading', { level: 3, name: 'Airflow (1 task in 1 DAG)' }));
    assert.ok(within(pipelines).getByRole('heading', { level: 3, name: 'Dagster (1 asset in 1 code location)' }));
    const dagster = screen.getByRole('table', { name: 'Impacted Dagster tasks' });
    assert.equal(within(dagster).getAllByRole('columnheader')[0].textContent, 'Code location');
    assert.equal(within(dagster).getAllByRole('row')[1].querySelector('td')?.textContent, 'nightly');
  });

  test('consumers by tool, with the fields that break and how sure that is', async () => {
    await shown(review({
      impacted: [
        consumer(),
        consumer({ id: 'looker:explore.sales', name: 'sales', subkind: 'explore', columns: [], reach: 'model', reason: 'reads the whole model' }),
        consumer({ id: 'tableau:finance/gl', tool: 'tableau', subkind: null, name: 'gl', confidence: 'declared', owner: null }),
      ],
      consumers: [reader({ tool: 'looker', consumers: 2 }), reader({ tool: 'powerbi', analysed: false, reason: 'no .SemanticModel folder was found' })],
    }));
    assert.deepEqual(
      within(screen.getByRole('region', { name: 'Consumers' })).getAllByRole('heading', { level: 3 }).map((h) => h.textContent),
      ['Looker (2)', 'Power BI', 'Tableau (1)']);
    const looker = screen.getByRole('table', { name: 'Impacted Looker consumers' });
    const [view, explore] = within(looker).getAllByRole('row').slice(1);
    assert.match(within(view).getByRole('rowheader').textContent ?? '', /orders.*view/);
    assert.equal(within(view).getAllByRole('cell')[0].textContent, 'Field total');
    assert.equal(within(explore).getAllByRole('cell')[0].textContent, 'Model level: reads the whole model');
    assert.ok(screen.getByText('Not analysed: no .SemanticModel folder was found.'));
    assert.ok(screen.getByRole('table', { name: 'Impacted Tableau consumers' }));
  });

  test("Looker's part says what its files cannot show, whenever it has rows (task 9.4)", async () => {
    const boundary = 'Looks and dashboards saved in the Looker instance are not in the files, so they are not listed.';
    await shown(review({ impacted: [consumer()], consumers: [reader({ tool: 'looker', consumers: 1 })] }));
    assert.ok(screen.getByText(boundary));
    cleanup();
    await shown(review({ consumers: [reader({ tool: 'looker', files: 4 })] }));
    assert.equal(screen.queryByText(boundary), null);
  });

  test('the consumers a reader found that read nothing of this dbt project are counted (task 9.3)', async () => {
    await shown(review({ consumers: [reader({ tool: 'looker', files: 4, unlinked: 3 })] }));
    assert.ok(screen.getByText('No consumer in the 4 files read uses a changed or downstream node.'));
    assert.ok(screen.getByText('3 consumers read only tables outside this dbt project, so they are not listed.'));
    cleanup();
    await shown(review({ impacted: [consumer()], consumers: [reader({ tool: 'looker', consumers: 1, unlinked: 1 })] }));
    assert.ok(screen.getByRole('table', { name: 'Impacted Looker consumers' }));
    assert.ok(screen.getByText('1 consumer reads only tables outside this dbt project, so it is not listed.'));
  });

  test("a tool's reader that found nothing says so, and no reader of consumers means no section", async () => {
    await shown(review({ consumers: [reader({ tool: 'looker', files: 4 })] }));
    assert.ok(screen.getByText('No consumer in the 4 files read uses a changed or downstream node.'));
    cleanup();
    await shown(review({ consumers: [] }));
    assert.equal(screen.queryByRole('heading', { level: 2, name: 'Consumers' }), null);
  });

  test("the semantic layer is dbt's, listed with its models", async () => {
    await shown(review({
      impacted: [
        impacted(),
        consumer({ id: 'metric.shop.revenue', tool: 'dbt_semantic', subkind: 'metric', name: 'revenue' }),
        consumer({
          id: 'saved_query.shop.weekly', tool: 'dbt_semantic', subkind: 'saved_query', name: 'weekly',
          exports: ['exports.weekly', 'exports.weekly_by_region'],
        }),
      ],
      consumers: [reader({ tool: 'dbt_semantic', consumers: 1 })],
    }));
    const semantic = screen.getByRole('table', { name: 'Impacted semantic layer' });
    const [metric, query] = within(semantic).getAllByRole('rowheader');
    assert.match(metric.textContent ?? '', /revenue.*metric/);
    // A saved query's exports are the tables it writes (task 7.8)
    assert.match(query.textContent ?? '', /weekly.*saved query.*exports exports\.weekly, exports\.weekly_by_region/);
    assert.equal(screen.queryByRole('heading', { level: 2, name: 'Consumers' }), null);
  });

  test('a dbt exposure and the dashboard it names are one row (task 9.8)', async () => {
    const exposure = { id: 'exposure.shop.sales', name: 'sales', kind: 'exposure', tool: null, subkind: null };
    await shown(review({
      impacted: [
        consumer({ sameAs: [exposure] }),
        impacted({
          id: 'exposure.shop.stale', kind: 'exposure', name: 'stale',
          sameAs: [{ id: 'looker:dashboard.old', name: 'old', kind: 'consumer', tool: 'looker', subkind: 'dashboard' }],
        }),
      ],
      consumers: [reader({ tool: 'looker', consumers: 1 })],
    }));
    const [row] = within(screen.getByRole('table', { name: 'Impacted Looker consumers' })).getAllByRole('rowheader');
    assert.match(row.textContent ?? '', /the dbt exposure sales/);
    const [stale] = within(screen.getByRole('table', { name: 'Impacted exposures' })).getAllByRole('rowheader');
    assert.match(stale.textContent ?? '', /stale.*the Looker dashboard old/);
  });

  test('unknowns by tool, dbt first', async () => {
    const unknowns = [
      { subject: 'looker:view.orders', reference: 'sql_table_name', reason: 'a Liquid template' },
      { subject: 'model.shop.broken', reference: 'column lineage', reason: 'SQL could not be parsed' },
      { subject: 'airflow:backfill', reference: 'not literal', reason: 'a loop' },
      { subject: 'macros/m.sql', reference: 'changed file', reason: 'a macro' },
      // A path with a colon names no tool, unless a reader or a row has that tool
      { subject: 'odd:name.sql', reference: 'changed file', reason: 'a file' },
      { subject: 'acme_bi:report', reference: 'x', reason: 'a tool this version does not know, but a row has' },
    ];
    const withAcme = review({ unknowns, impacted: [impacted(), consumer({ id: 'acme_bi:report', tool: 'acme_bi' })] });
    assert.deepEqual(unknownGroups(withAcme).map(([name, found]) => [name, found.length]),
      [['dbt', 3], ['acme_bi', 1], ['Airflow', 1], ['Looker', 1]]);
    await shown(review({ unknowns: unknowns.slice(0, 4), summary: { ...review().summary, unknowns: 4 } }));
    const section = within(screen.getByRole('region', { name: 'Unknowns (4)' }));
    assert.deepEqual(section.getAllByRole('heading', { level: 3 }).map((h) => h.textContent), ['dbt (2)', 'Airflow (1)', 'Looker (1)']);
    assert.ok(section.getByText('backfill'));
  });

  test('owners group what they own, by name, and nobody\'s nodes are shown', async () => {
    await shown(review({
      impacted: [impacted(), impacted({ id: 'model.shop.x', name: 'x', owner: null })],
      owners: [{ owner: 'growth', nodes: ['model.shop.customer_revenue'] }, { owner: null, nodes: ['model.shop.x', 'model.shop.gone'] }],
    }));
    const list = screen.getByRole('heading', { level: 2, name: 'Owners' }).nextElementSibling as HTMLElement;
    assert.match(list.textContent ?? '', /growthcustomer_revenue/);
    assert.match(list.textContent ?? '', /No ownerx, model\.shop\.gone/);
  });

  test('unknowns list what, and why', async () => {
    await shown(review({
      unknowns: [
        { subject: 'model.shop.broken', reference: 'column lineage', reason: 'SQL could not be parsed' },
        { subject: 'macros/m.sql', reference: 'changed file', reason: 'a macro' },
      ],
      summary: { changedFiles: 1, changedNodes: 1, changedColumns: 2, staleNodes: 0, impacted: {}, impactedByColumn: 0, unknowns: 2 },
      impacted: [],
      owners: [],
    }));
    assert.ok(screen.getByRole('heading', { level: 2, name: 'Unknowns (2)' }));
    assert.ok(screen.getByText('SQL could not be parsed'));
    assert.ok(screen.getByText('broken'));
    assert.ok(screen.getByText('macros/m.sql'), 'a path is shown whole, not cut at its last dot');
    assert.ok(screen.getByText('1 changed node, 2 changed columns, nothing downstream, 2 unknowns.'));
    assert.ok(screen.getByText('Nothing is known to be downstream of the changed nodes.'));
  });

  test('other files are out of the way, and files outside the workspace are counted', async () => {
    await shown(review({ otherFiles: [{ path: '../README.md', status: 'added' }], outsideWorkspace: 2 }));
    assert.ok(screen.getByText('Other changed files (3)'));
    assert.ok(screen.getByText('../README.md'));
    assert.ok(screen.getByText('2 files outside the workspace'));
  });

  test('notes are shown', async () => {
    await shown(review({ notes: ['catalog.json lists what the warehouse held.'] }));
    assert.ok(screen.getByText('catalog.json lists what the warehouse held.'));
  });

  test('copying asks the extension, which holds the text, and says when it is done', async () => {
    const host = await shown();
    fireEvent.click(screen.getByRole('button', { name: 'Copy as Markdown' }));
    assert.deepEqual(host.posted.at(-1), { type: 'copyMarkdown' });
    await host.send({ type: 'copied', characters: 9 });
    assert.ok(screen.getByRole('button', { name: 'Copied' }));
    assert.equal(document.querySelector('[aria-live]')?.textContent, 'Copied the review as Markdown');
    await act(async () => { await new Promise((resolve) => setTimeout(resolve, 2100)); });
    assert.ok(screen.getByRole('button', { name: 'Copy as Markdown' }));
  });

  test('names open their file, and the graph is one more click away', async () => {
    const host = await shown();
    fireEvent.click(screen.getByRole('button', { name: 'customer_revenue' }));
    assert.deepEqual(host.posted.at(-1), { type: 'openFile', location: { uri: 'file:///w/models/marts/customer_revenue.sql', range: null } });
    fireEvent.click(screen.getByRole('button', { name: 'Show orders in the lineage graph' }));
    assert.deepEqual(host.posted.at(-1), { type: 'showInGraph', id: 'model.shop.orders' });
  });

  test('a node with nowhere to open is only named', async () => {
    await shown(review({ locations: {} }));
    assert.equal(screen.queryByRole('button', { name: 'orders' }), null);
    assert.equal(screen.queryByRole('button', { name: 'Show orders in the lineage graph' }), null);
    assert.ok(screen.getByText('orders'));
  });

  test('Refresh and Change base ask the extension', async () => {
    const host = await shown();
    fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
    assert.deepEqual(host.posted.at(-1), { type: 'refresh' });
    fireEvent.click(screen.getByRole('button', { name: 'Change base' }));
    assert.deepEqual(host.posted.at(-1), { type: 'pickBase' });
  });

  test('while a new review runs the last one stays on screen', async () => {
    const host = await shown();
    await host.send({ type: 'reviewStarted' });
    assert.ok(screen.getByRole('heading', { level: 2, name: 'Changed' }));
    assert.equal((screen.getByRole('button', { name: 'Refresh' }) as HTMLButtonElement).disabled, true);
    assert.equal((screen.getByRole('button', { name: 'Copy as Markdown' }) as HTMLButtonElement).disabled, false);
  });

  test('a model newer than the manifest offers dbt compile, only in a trusted workspace', async () => {
    const stale = review({ summary: { ...review().summary, staleNodes: 1 }, changedNodes: [changedNode({ columns: diff({ state: 'unknown', baseline: 'none', stale: true, reason: 'run dbt compile' }) })] });
    const host = await shown(stale);
    assert.match(screen.getAllByRole('status')[0].textContent ?? '', /A changed model is newer than the manifest/);
    fireEvent.click(screen.getByRole('button', { name: 'Run dbt compile' }));
    assert.deepEqual(host.posted.at(-1), { type: 'runCompile' });
  });

  test('without trust there is no button that runs dbt', async () => {
    const stale = review({ summary: { ...review().summary, staleNodes: 2 } });
    await shown(stale, false);
    assert.match(screen.getAllByRole('status')[0].textContent ?? '', /2 changed models are newer/);
    assert.equal(screen.queryByRole('button', { name: 'Run dbt compile' }), null);
  });

  test('nothing changed says what to do next', async () => {
    await shown(review({
      summary: { changedFiles: 0, changedNodes: 0, changedColumns: 0, staleNodes: 0, impacted: {}, impactedByColumn: 0, unknowns: 0 },
      changedNodes: [],
      impacted: [],
      owners: [],
    }));
    assert.ok(screen.getByText(/Nothing differs from this base/));
    assert.equal(screen.queryByRole('heading', { name: 'Changed' }), null);
  });

  test('changed files that map to no node still get their sections', async () => {
    await shown(review({
      summary: { changedFiles: 1, changedNodes: 0, changedColumns: 0, staleNodes: 0, impacted: {}, impactedByColumn: 0, unknowns: 0 },
      changedNodes: [],
      impacted: [],
      owners: [],
    }));
    assert.ok(screen.getByText('No changed file maps to a node.'));
  });

  test('Restricted Mode explains itself and offers the way out, and no review', async () => {
    const host = await start(false);
    await host.send({ type: 'reviewFailed', problem: 'restricted', message: 'VS Code turns Git off in Restricted Mode.' });
    assert.match(screen.getByRole('alert').textContent ?? '', /turns Git off/);
    assert.equal((screen.getByRole('button', { name: 'Copy as Markdown' }) as HTMLButtonElement).disabled, true);
    fireEvent.click(screen.getByRole('button', { name: 'Manage Workspace Trust' }));
    assert.deepEqual(host.posted.at(-1), { type: 'manageTrust' });
  });

  test('no base offers to choose one', async () => {
    const host = await start();
    await host.send({ type: 'reviewFailed', problem: 'no_base', message: 'None of those exists.' });
    fireEvent.click(screen.getByRole('button', { name: 'Choose a base' }));
    assert.deepEqual(host.posted.at(-1), { type: 'pickBase' });
  });

  test('any other failure is said, Refresh is offered, and a later result replaces it', async () => {
    const host = await start();
    await host.send({ type: 'reviewFailed', problem: 'not_ready', message: 'lineage is not available' });
    assert.equal(screen.getByRole('alert').textContent, 'lineage is not available');
    assert.equal((screen.getByRole('button', { name: 'Refresh' }) as HTMLButtonElement).disabled, false);
    await host.send({ type: 'reviewResult', result: review() });
    assert.equal(screen.queryByRole('alert'), null);
    assert.ok(screen.getByRole('heading', { level: 2, name: 'Changed' }));
  });

  test('a failure replaces a review that is no longer true', async () => {
    const host = await shown();
    await host.send({ type: 'reviewFailed', problem: 'failed', message: 'the server stopped' });
    assert.equal(screen.queryByRole('heading', { level: 2, name: 'Changed' }), null);
  });

  test('workspace text stays text', async () => {
    const hostile = '<img src=x onerror=alert(1)>';
    await shown(review({
      changedNodes: [changedNode({ name: hostile, owner: hostile, columns: diff({ removed: [hostile] }) })],
      unknowns: [{ subject: hostile, reference: hostile, reason: hostile }],
    }));
    assert.equal(document.querySelector('img'), null);
    assert.ok(screen.getAllByText(hostile).length > 1);
  });

  test('a malformed message is dropped', async () => {
    const warned: unknown[] = [];
    const original = console.warn;
    console.warn = (...args) => warned.push(args);
    try {
      const host = await start();
      await host.send({ type: 'reviewResult', result: { project: 'not a review' } });
      assert.match(screen.getByRole('status').textContent ?? '', /Working out what changed/);
      assert.equal(warned.length, 1);
    } finally {
      console.warn = original;
    }
  });

  test('the transport listens to the window by default, and a listener can be removed', () => {
    let attached = false;
    const original = window.addEventListener;
    window.addEventListener = ((type: string) => { attached = type === 'message'; }) as typeof window.addEventListener;
    try {
      const transport = new ReviewTransport({ postMessage() {}, getState: () => undefined, setState() {} });
      assert.equal(attached, true);
      let received = 0;
      const stop = transport.onMessage(() => { received += 1; });
      transport.receive({ type: 'reviewStarted' });
      stop();
      transport.receive({ type: 'reviewStarted' });
      assert.equal(received, 1);
    } finally {
      window.addEventListener = original;
    }
  });
});

suite('review: what a reader could not use (LP-gi7)', () => {
  teardown(cleanup);

  test('the first five of a reader\'s problems, then how many more, as the Markdown has them', () => {
    const problems = ['p0', 'p1', 'p2', 'p3', 'p4', 'p5', 'p6'];
    assert.deepEqual(problemLines(reader({ problems })), ['p0', 'p1', 'p2', 'p3', 'p4', 'and 2 more']);
    assert.deepEqual(problemLines(reader()), []);
    assert.deepEqual(problemLines(undefined), []);
  });

  test('each tool\'s part lists them, read or not', async () => {
    await shown(review({
      pipelines: [
        reader({ problems: ['1 task with tool looker: Looker runs no pipelines; ignored'] }),
        reader({ tool: 'dagster', analysed: false, reason: 'the files could not be read', problems: ['defs.yaml cannot be read'] }),
      ],
      consumers: [reader({ tool: 'looker', problems: ['<b>not</b> markup'] })],
    }));
    assert.ok(screen.getByText('1 task with tool looker: Looker runs no pipelines; ignored'));
    assert.ok(screen.getByText('defs.yaml cannot be read'));
    assert.ok(screen.getByText('<b>not</b> markup'));
    assert.equal(screen.getAllByText('Problems:').length, 3);
  });
});
