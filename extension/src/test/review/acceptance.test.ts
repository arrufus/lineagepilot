// The full acceptance scenario (design section 14, the Phase 5 exit), in a real VS Code on
// fixtures/impact-shop, with real dbt's artifacts from before and after the rename. Every
// workspace is hostile, this one too, so the review also runs next to planted settings and scripts.
import { strict as assert } from 'assert';
import { execFileSync } from 'child_process';
import * as fs from 'fs';
import * as path from 'path';
import * as vscode from 'vscode';

import type { ReviewResult } from '../../protocol';
import type { ReviewPanel } from '../../reviewPanel';
import type { PipelineItem, TaskItem } from '../../views/pipelinesTree';
import {
  api, clipboardHolds, keepingClipboard, ran, readDone, readerOf, readersSettled, readyServer, root, until,
} from '../integration/helpers';

const S = 'model.impact_shop';

// How long to wait for VS Code's file watcher, and the reads and the review that a change starts. On
// runners of our own these took up to 30 s where hosted runners took 4 s, while the machine's file
// events came late (LP-f7ry). A wait ends as soon as what it waits for holds, so a green run is no slower
const AFTER_A_CHANGE = 60_000;
// How long the server must go without a new index for a reindex the test asked for to be the last
const QUIET = 10_000;
// The longest test here waits four times
const CHANGE_TEST_TIMEOUT = 300_000;

function git(...args: string[]): void {
  execFileSync('git', ['-c', 'user.name=t', '-c', 'user.email=t@example.com', ...args], { cwd: root(), stdio: 'pipe' });
}

/** What a status says, for a wait that times out: which of the server's stages it is still in. */
function describe(server: Awaited<ReturnType<typeof readyServer>>, generation: number): string {
  const status = server.status;
  const readers = (status.readers ?? []).map((reader) => `${reader.tool}=${reader.stage}`).join(' ');
  return `generation ${generation} -> ${status.generation}, indexing ${status.indexing}, column lineage ${status.columnLineage}, ${readers}`;
}

function overlay(from: string, to: string): void {
  for (const entry of fs.readdirSync(from, { withFileTypes: true })) {
    const source = path.join(from, entry.name);
    const target = path.join(to, entry.name);
    if (entry.isDirectory()) {
      overlay(source, target);
    } else {
      fs.copyFileSync(source, target);
    }
  }
}

suite('acceptance: rename a mart column', () => {
  let panel: ReviewPanel;
  let review: ReviewResult;
  const before = new Map<string, string>();

  suiteSetup(async function () {
    this.timeout(390_000);
    const server = await readyServer();
    const generation = server.status.generation;
    fs.writeFileSync(path.join(root(), '.gitignore'), 'target/\n.venv/\n.vscode/\n.lineagepilot/\nchanges/\nmake_fixture.py\nPROVENANCE.json\n');
    git('init', '-q', '-b', 'main');
    git('add', '-A');
    git('commit', '-q', '-m', 'the project as deployed');

    // The developer renames orders.order_total and runs dbt compile: the manifest dbt wrote then
    overlay(path.join(root(), 'changes', 'rename-order-total'), root());
    // The server learns of the new manifest only from VS Code's file watcher. On a runner of our own
    // whose fseventsd is saturated, the event can come minutes late or not at all, while the same
    // test elsewhere on that machine sees it in 5 s (LP-tx2z). So past AFTER_A_CHANGE with no new
    // index, the test asks for one, as the Reindex command does, and says so. The watcher's own
    // events are tested by the integration suite's file-change tests.
    const indexed = () => {
      const status = server.status;
      return status.generation > generation && !status.indexing && status.columnLineage === 'done' && readerOf(status)?.stage === 'done' && readersSettled(status) ? status : undefined;
    };
    const event = await until('the file event of the new manifest', AFTER_A_CHANGE, () => server.status.generation > generation).catch(() => false);
    if (!event) {
      console.log(`[LP-tx2z] no file event for the new manifest in ${AFTER_A_CHANGE} ms: reindexing (${describe(server, generation)})`);
      await vscode.commands.executeCommand('lineagePilot.reindex');
    }
    await until('the server to index the new manifest', 120_000, indexed).catch((error: Error) => {
      throw new Error(`${error.message}; at ${describe(server, generation)}`);
    });
    if (!event) {
      // The late events, if they come, index or read again, and the review below would run again
      // with them. So wait for the server to be quiet: indexed, and the index and every reader as
      // they were, as the review panel's key of the index (readersKey) gives them, for QUIET ms
      const key = () => [server.status.generation, ...(server.status.readers ?? []).map((r) => `${r.tool}:${r.generation}:${r.stage}`)].join(',');
      let seen = key();
      let since = Date.now();
      await until('the server to be quiet after the reindex', AFTER_A_CHANGE, () => {
        if (key() !== seen || !indexed()) {
          seen = key();
          since = Date.now();
          return undefined;
        }
        return Date.now() - since >= QUIET;
      });
    }

    panel = (await vscode.commands.executeCommand<ReviewPanel>('lineagePilot.reviewChanges', root()))!;
    review = await until('the review of the rename', 90_000, async () => {
      const latest = panel.latest;
      // Every reader analysed: a review taken while one is still reading says it was not
      const read = (summaries: ReviewResult['pipelines'] | undefined) => !!summaries?.length && summaries.every((r) => r.analysed);
      if (read(latest?.pipelines) && read(latest?.consumers) && latest!.changedNodes.some((n) => n.columns.removed.length > 0)) {
        return latest;
      }
      await panel.run();
      return undefined;
    });
    for (const node of review.impacted) {
      before.set(node.id, node.reach);
    }
  });

  suiteTeardown(() => panel?.dispose());

  test('a review left alone does not run again by itself', async () => {
    // Each review brings Git's status up to date, and every status run fires the repository's
    // change event: the panel reviewed again a second later, for ever (LP-l21)
    await new Promise((resolve) => setTimeout(resolve, 2000)); // a review still going ends
    const started = panel.reviewsStarted;
    await new Promise((resolve) => setTimeout(resolve, 5000));
    assert.equal(panel.reviewsStarted - started, 0);
  });

  test('the rename is found by comparing the compiled SQL with the catalog', () => {
    assert.deepEqual(review.changedNodes.map((n) => n.id), [`${S}.orders`]);
    const { columns } = review.changedNodes[0];
    assert.deepEqual([columns.state, columns.baseline, columns.removed, columns.added],
      ['known', 'catalog', ['order_total'], ['total_usd']]);
    assert.equal(review.changedNodes[0].owner, 'finance-data');
    assert.equal(review.base?.ref, 'main');
  });

  test('the review lists the affected downstream models', () => {
    const revenue = review.impacted.find((n) => n.id === `${S}.customer_revenue`);
    assert.equal(revenue?.reach, 'column');
    assert.deepEqual(revenue?.columns, ['lifetime_value']);
    assert.equal(before.get(`${S}.revenue_tiers`), 'column');
    assert.equal(before.get(`${S}.order_counts`), 'model');
  });

  test('the review lists the exposure and the owners', () => {
    const exposure = review.impacted.find((n) => n.id === 'exposure.impact_shop.revenue_dashboard');
    assert.equal(exposure?.kind, 'exposure');
    assert.equal(exposure?.owner, 'Revenue Analytics');
    const owners = new Map(review.owners.map((o) => [o.owner, o.nodes]));
    assert.deepEqual(owners.get('growth-analytics'), [`${S}.customer_revenue`]);
    // A dbt group owns a model and the semantic layer's saved query
    assert.deepEqual(owners.get('operations'), [`${S}.order_counts`, 'saved_query.impact_shop.weekly_revenue']);
  });

  test('the review lists the metric and the saved query that use the column, with their owners', () => {
    const revenue = review.impacted.find((n) => n.id === 'metric.impact_shop.revenue');
    assert.deepEqual([revenue?.kind, revenue?.tool, revenue?.subkind], ['consumer', 'dbt_semantic', 'metric']);
    // Reached through the measure it reads
    assert.deepEqual([revenue?.reach, revenue?.columns], ['column', ['order_total']]);
    assert.equal(revenue?.owner, 'finance-analytics');
    const query = review.impacted.find((n) => n.id === 'saved_query.impact_shop.weekly_revenue');
    assert.equal(query?.owner, 'operations');
    assert.deepEqual(query?.exports, ['exports.weekly_revenue']);
    // The metric that only counts orders reads no renamed column
    assert.equal(review.impacted.find((n) => n.id === 'metric.impact_shop.order_count')?.reach, 'model');
    assert.match(review.markdown, /#### Semantic layer \(6\)/);
    assert.match(review.markdown, /\| `revenue` \(metric\) \| Field `order_total` \|/);
  });

  test('a deliberately unparseable model appears under Unknowns', () => {
    const unknown = review.unknowns.find((u) => u.subject === `${S}.broken_report`);
    assert.match(unknown?.reason ?? '', /could not be parsed/);
    assert.equal(before.get(`${S}.broken_report`), 'model');
  });

  test('the review lists the Airflow task and its owner', () => {
    assert.deepEqual(review.pipelines?.map((r) => [r.tool, r.analysed]),
      // Each reader of pipelines that read the workspace, by tool
      [['airflow', true], ['dagster', true], ['databricks', true], ['dlt', true], ['github_actions', true],
        ['meltano', true], ['openlineage', true]]);
    const group = review.impacted.find((n) => n.id === 'airflow:daily_marts.marts');
    // Protocol 2's words (D-9): a task, of Airflow, that Airflow calls a task group
    assert.deepEqual([group?.kind, group?.tool, group?.subkind], ['task', 'airflow', 'task_group']);
    assert.equal(group?.owner, 'data-platform');
    assert.equal(group?.pipeline?.pipeline, 'daily_marts');
    assert.deepEqual(group?.pipeline?.how, ['dbt, through Cosmos']);
    assert.ok(group?.pipeline?.tasks.includes('marts.orders.run'));
    const owners = new Map(review.owners.map((o) => [o.owner, o.nodes]));
    assert.ok(owners.get('data-platform')?.includes('airflow:daily_marts.marts'));
    assert.match(review.markdown, /\| `daily_marts` \| `marts`\. Tasks Cosmos should render: /);
  });

  test('heuristic links are shown, and labelled', () => {
    const shell = review.impacted.find((n) => n.id === 'airflow:operations.export_orders');
    assert.equal(shell?.confidence, 'heuristic');
    // It runs after refresh_counts, which the change reaches at model level (LP-60p)
    assert.match(review.markdown, /\| `operations` \| `export_orders` \| reads: `orders`; runs after `refresh_counts` \| heuristic \|/);
  });

  test('a task that runs after the changed one is listed too', () => {
    const after = review.impacted.find((n) => n.id === 'airflow:daily_marts.notify_finance');
    assert.deepEqual(after?.pipeline?.after, ['marts']);
  });

  test('a task created in a loop is an unknown at its call site', () => {
    const unknown = review.unknowns.find((u) => u.subject === 'airflow:backfill');
    assert.equal(unknown?.reference, 'loop or factory');
    assert.match(unknown?.reason ?? '', /^dags\/backfill\.py:12: /);
  });

  // The Phase 8 exit: a Dagster component and a Python definitions file (task 8.9)
  test('the review lists the Dagster definitions, the job and its schedule, and the assets that read the models', () => {
    const rows = new Map(review.impacted.filter((n) => n.tool === 'dagster').map((n) => [n.id, n]));
    const component = rows.get('dagster:shop-analytics.marts');
    assert.deepEqual([component?.kind, component?.subkind, component?.pipeline?.pipeline], ['task', 'dbt_assets', 'shop-analytics']);
    assert.deepEqual(component?.pipeline?.runs, ['customer_revenue', 'orders', 'revenue_tiers']);
    assert.equal(rows.get('dagster:operations.operations_dbt')?.pipeline?.operator, '@dbt_assets');
    assert.equal(rows.get('dagster:operations/job/hourly_counts')?.subkind, 'job');
    const schedule = rows.get('dagster:operations/schedule/hourly_counts_schedule');
    assert.deepEqual([schedule?.kind, schedule?.pipeline?.job, schedule?.pipeline?.cron], ['pipeline', 'hourly_counts', '0 * * * *']);
    // An asset in one code location reads a dbt asset in the other
    const forecast = rows.get('dagster:operations.revenue_forecast');
    assert.deepEqual([forecast?.subkind, forecast?.pipeline?.how, forecast?.pipeline?.runs], ['asset', ['reads, as a Dagster asset'], ['customer_revenue']]);
    assert.match(review.markdown, /#### Dagster \(2 dbt asset definitions, 1 job, 1 schedule and 2 assets in 2 code locations\)/);
    assert.match(review.markdown, /\| `operations` \| schedule `hourly_counts_schedule` \| dbt, through Dagster: `order_counts`; job `hourly_counts`, `0 \* \* \* \*` \|/);
  });

  test('Python that runs dbt in a Dagster asset is an unknown at its line', () => {
    const unknown = review.unknowns.find((u) => u.subject === 'dagster:operations.snapshots');
    assert.equal(unknown?.reference, 'dbt from Python');
    assert.match(unknown?.reason ?? '', /^dagster\/operations\/definitions\.py:42: snapshots\(\) runs dbt from Python/);
  });

  // The Phase 10 exit: a Databricks job, a declarative pipeline and a GitHub workflow (task 10.9)
  test('the review lists the Databricks tasks and datasets by bundle, and names the target', () => {
    const rows = new Map(review.impacted.filter((n) => n.tool === 'databricks').map((n) => [n.id, n]));
    const build = rows.get('databricks:impact_shop/job/nightly.build');
    assert.deepEqual([build?.kind, build?.subkind, build?.pipeline?.pipeline], ['task', 'dbt_task', 'impact_shop/job/nightly']);
    assert.ok(build?.pipeline?.runs.includes('customer_revenue'));
    assert.equal(rows.get('databricks:impact_shop/job/nightly.revenue_report')?.subkind, 'sql_task');
    // A dataset of the pipeline that reads a table dbt builds, in SQL and in Python
    const best = rows.get('databricks:impact_shop/pipeline/landing.best_customers');
    assert.deepEqual([best?.subkind, best?.pipeline?.runs], ['materialized_view', ['customer_revenue']]);
    assert.deepEqual(rows.get('databricks:impact_shop/pipeline/landing.open_orders')?.pipeline?.runs, ['orders']);
    assert.deepEqual(review.pipelines?.find((r) => r.tool === 'databricks')?.bundles, [{ name: 'impact_shop', target: 'dev', reason: null }]);
    assert.match(review.markdown, /#### Databricks \(3 tasks and 3 datasets in 1 job and 1 pipeline\)/);
    assert.match(review.markdown, /\| `impact_shop\/pipeline\/landing` \| materialized view `best_customers` \| reads, in Databricks SQL: `customer_revenue` \|/);
    assert.match(review.markdown, /\nBundle `impact_shop` is read with its target `dev`, which the Databricks CLI picks when none is named\.\n/);
  });

  test('the review lists the jobs of the GitHub workflow on a schedule, and counts the one that checks pull requests', () => {
    const rows = review.impacted.filter((n) => n.tool === 'github_actions');
    assert.deepEqual(rows.map((n) => [n.pipeline?.pipeline, n.name]).sort(),
      [['nightly.yml', 'build'], ['nightly.yml', 'customer_revenue'], ['nightly.yml', 'report']]);
    assert.ok(rows.every((n) => n.pipeline?.cron === '0 5 * * *'));
    assert.match(review.markdown, /#### GitHub Actions \(3 jobs in 1 workflow\)\n\n\| Workflow \| Job \|/);
    assert.match(review.markdown, /\n1 workflow that runs on pull requests only also runs a changed or downstream node: counted, not listed\.\n/);
  });

  // Phase 11's tools in the shop (task 11.7): the dbt that a dlt pipeline and a Meltano job run, and
  // a job whose OpenLineage events show it reading the mart
  test('the review lists the dbt runs of the dlt pipeline and the Meltano job, and the OpenLineage job that reads the mart', () => {
    const rows = new Map(review.impacted.filter((n) => ['dlt', 'meltano', 'openlineage'].includes(n.tool ?? '')).map((n) => [n.id, n]));
    assert.deepEqual([...rows.keys()].sort(),
      ['dlt:shop.dbt:impact_shop', 'meltano:meltano/job/daily.dbt-duckdb:build', 'openlineage:finance/export_orders.export_orders']);
    assert.deepEqual(rows.get('dlt:shop.dbt:impact_shop')?.pipeline?.how, ['dbt, through dlt']);
    assert.ok(rows.get('meltano:meltano/job/daily.dbt-duckdb:build')?.pipeline?.runs.includes('customer_revenue'));
    assert.deepEqual(rows.get('openlineage:finance/export_orders.export_orders')?.pipeline?.runs, ['orders']);
    assert.match(review.markdown, /#### dlt \(1 task in 1 pipeline\)\n/);
    assert.match(review.markdown, /#### Meltano \(1 task in 1 pipeline\)\n/);
    assert.match(review.markdown, /\| `finance\/export_orders` \| `export_orders` \| reads, as its OpenLineage events show: `orders` \|/);
  });

  test('a Python notebook reads the mart, and models typed in when a workflow is started are unknowns', () => {
    // What the notebook reads is read (LP-p38q), so it is downstream of the mart and no unknown
    assert.equal(review.unknowns.some((u) => u.subject === 'databricks:impact_shop/job/nightly.customer_scores'), false);
    assert.match(review.markdown, /\| `customer_scores` \| reads, in Databricks Python: `customer_revenue`; runs after `build`/);
    const typed = review.unknowns.find((u) => u.subject === 'github_actions:rebuild.yml.rebuild');
    assert.match(typed?.reason ?? '', /^\.github\/workflows\/rebuild\.yml:\d+: GitHub Actions expression in --select/);
  });

  // The Phase 9 exit: a LookML view and explore, a Power BI Project model and report, and a
  // Lightdash chart, all on the mart. Renaming its column lists the dimension, the Power BI column
  // and page, and the chart (task 9.9)
  test('the review lists the BI consumers that read the renamed column, field by field', () => {
    assert.deepEqual(review.consumers?.map((r) => [r.tool, r.analysed]), [['lightdash', true], ['looker', true], ['powerbi', true]]);
    const rows = new Map(review.impacted.filter((n) => n.kind === 'consumer').map((n) => [n.id, n]));
    const view = rows.get('looker:view.orders');
    assert.deepEqual([view?.subkind, view?.reach, view?.columns], ['view', 'column', ['order_total', 'revenue']]);
    assert.equal(rows.get('looker:explore.shop.orders')?.subkind, 'explore');
    const table = rows.get('powerbi:table.Shop/Orders');
    assert.deepEqual([table?.reach, table?.columns], ['column', ['Order Total', 'Revenue']]);
    const page = rows.get('powerbi:page.Shop/a1b2c3d4e5f6a7b8c9d0');
    assert.deepEqual([page?.name, page?.subkind, page?.reach, page?.columns], ['Revenue', 'page', 'column', ['Revenue']]);
    const chart = rows.get('lightdash:chart.revenue-by-customer');
    assert.deepEqual([chart?.reach, chart?.columns], ['column', ['order_total']]);
    assert.match(review.markdown, /#### Looker \(2\)/);
    assert.match(review.markdown, /\| `Revenue` \(page\) \| Field `Revenue` \| inferred \|/);
    assert.match(review.markdown, /Reports in the Power BI service, and models published from \.pbix files/);
  });

  test('a Liquid-templated view and a parameterised M query are unknowns', () => {
    const liquid = review.unknowns.find((u) => u.subject === 'looker:view.regional_orders');
    assert.equal(liquid?.reference, 'Liquid');
    assert.match(liquid?.reason ?? '', /^looker\/regional_orders\.view\.lkml:5: /);
    const query = review.unknowns.find((u) => u.subject === 'powerbi:table.Shop/Targets');
    assert.equal(query?.reference, 'value not known');
    assert.match(query?.reason ?? '', /Targets\.tmdl:16: the step calls Text\.Lower/);
  });

  test('the Consumers view lists what reads the mart, by tool', async () => {
    const { consumersTree } = await api();
    // Without showing the file: an editor in the review's column would hide the review, and a
    // hidden review does not run again, which the tests after this one need
    await consumersTree.showFile(vscode.Uri.file(path.join(root(), 'models', 'marts', 'orders.sql')));
    const tools = await until('the tools that read the mart', 30_000, () => {
      const labels = consumersTree.items.filter((item) => item.type === 'tool').map((item) => consumersTree.getTreeItem(item).label);
      return labels.length >= 4 ? labels : undefined;
    });
    assert.deepEqual(tools, ['dbt semantic layer', 'Lightdash', 'Looker', 'Power BI']);
  });

  test('the task opens in its DAG file, at its line', async () => {
    const location = review.locations['airflow:daily_marts.marts'];
    await panel.handle({ type: 'openFile', location });
    await until('the DAG file to open', 10_000, () => vscode.window.visibleTextEditors.find(
      (editor) => editor.document.uri.fsPath.endsWith('daily_marts.py')));
    const editor = vscode.window.visibleTextEditors.find((e) => e.document.uri.fsPath.endsWith('daily_marts.py'));
    assert.equal(editor?.selection.active.line, 21);
  });

  test('the Pipelines view shows the DAGs and tasks of the open model, under Airflow', async () => {
    const { pipelinesTree } = await api();
    await pipelinesTree.showFile(vscode.Uri.file(path.join(root(), 'models', 'marts', 'order_counts.sql')));
    // Type-only imports and .type: these tests load out/, and the extension runs from its bundle
    const [airflow] = pipelinesTree.items;
    assert.equal(pipelinesTree.getTreeItem(airflow).label, 'Airflow');
    const dags = await until('the DAGs that run the model', 30_000, () => {
      const found = pipelinesTree.getChildren(pipelinesTree.items[0]).filter((item) => item.type === 'pipeline');
      return found.length > 0 ? found : undefined;
    });
    assert.deepEqual(dags.map((item) => (item as PipelineItem).pipeline.name), ['daily_marts', 'operations']);
    const tasks = pipelinesTree.getChildren(dags[1]);
    assert.deepEqual(tasks.map((item) => (item as TaskItem).task.name), ['refresh_counts']);
    const tree = pipelinesTree.getTreeItem(tasks[0]);
    assert.equal(tree.description, 'dbt run · heuristic');
    assert.equal(tree.command?.command, 'lineagePilot.openNode');
    const unknowns = pipelinesTree.getChildren(pipelinesTree.items[0]).find((item) => item.type === 'unknowns');
    assert.ok(unknowns);
    assert.equal(pipelinesTree.getTreeItem(unknowns).label, 'Could not be read (1)');
    const [unknown] = pipelinesTree.getChildren(unknowns);
    assert.equal(pipelinesTree.getTreeItem(unknown).label, 'backfill');
    // Dagster's code location, job and schedule, and what it could not read (task 8.9)
    const dagster = await until('Dagster in the view', 30_000, () =>
      pipelinesTree.items.find((item) => pipelinesTree.getTreeItem(item).label === 'Dagster'));
    const located = pipelinesTree.getChildren(dagster).filter((item) => item.type === 'pipeline');
    assert.deepEqual(located.map((item) => (item as PipelineItem).pipeline.name).sort(), ['hourly_counts', 'hourly_counts_schedule', 'operations']);
    const operations = located.find((item) => (item as PipelineItem).pipeline.name === 'operations')!;
    assert.deepEqual(pipelinesTree.getChildren(operations).map((item) => (item as TaskItem).task.name), ['operations_dbt', 'order_counts_export']);
    const unread = pipelinesTree.getChildren(dagster).find((item) => item.type === 'unknowns');
    assert.equal(unread && pipelinesTree.getTreeItem(unread).label, 'Could not be read (1)');
  });

  test('CodeLens counts the tasks', async () => {
    const orders = vscode.Uri.file(path.join(root(), 'models', 'marts', 'orders.sql'));
    await vscode.workspace.openTextDocument(orders);
    const lenses = await until('the lens', 30_000, async () => {
      const found = await vscode.commands.executeCommand<vscode.CodeLens[]>('vscode.executeCodeLensProvider', orders);
      return found?.find((lens) => /Airflow \d+/.test(lens.command?.title ?? ''));
    });
    // Several tools' tasks are counted together, by tool (task 7.6), and so are consumers (task 9.9)
    assert.match(lenses.command?.title ?? '',
      /\d+ tasks \((?=[^)]*Airflow \d+)(?=[^)]*Dagster \d+)(?=[^)]*Databricks \d+)(?=[^)]*GitHub Actions \d+)[^)]*\)/);
    assert.match(lenses.command?.title ?? '', /\d+ consumers \((?=.*Looker \d+)(?=.*Lightdash \d+)(?=.*Power BI \d+)[^)]*\)/);
  });

  test('Copy as Markdown gives the review, ready for a pull request', async () => {
    // The clipboard may be the machine owner's: never show it, and put it back (LP-1b9a)
    await keepingClipboard(async () => {
      await panel.handle({ type: 'copyMarkdown' });
      await clipboardHolds(review.markdown, 'the copy is the review');
    });
    const text = review.markdown;
    assert.match(text, /Removed: `order_total`/);
    assert.match(text, /\| `customer_revenue` \| Column `lifetime_value` \| inferred \| compiled SQL, from `orders\.order_total` \| `growth-analytics` \|/);
    // The model that cannot be parsed, the DAG made in a loop, the Dagster asset that runs dbt,
    // the Liquid view and the M query (task 9.9), and the workflow's input. The Python notebook
    // is read (LP-p38q)
    assert.match(text, /### Unknowns \(6\)/);
  });

  // Through VS Code's own file watchers, not a simulated event: the demo script relies on these
  test('a changed DAG file is read again, and the view and the review follow', async function () {
    this.timeout(CHANGE_TEST_TIMEOUT);
    const server = await readyServer();
    const dag = path.join(root(), 'dags', 'operations.py');
    const before = fs.readFileSync(dag, 'utf8');
    const generation = readerOf(server.status)!.generation;
    fs.writeFileSync(dag, before.replace('--select order_counts', '--select nothing_called_this'));
    try {
      await until('the DAG file to be read again', AFTER_A_CHANGE, () =>
        readerOf(server.status)!.generation > generation && readerOf(server.status)!.stage === 'done');
      const edited = await until('the review to follow', AFTER_A_CHANGE, async () => {
        await panel.run();
        return panel.latest?.unknowns.some((u) => u.reference === 'selects nothing') ? panel.latest : undefined;
      });
      assert.match(edited.unknowns.find((u) => u.reference === 'selects nothing')?.reason ?? '', /nothing_called_this matches no node/);
      // The DAG file's tasks are changed nodes, not another file (U3, LP-o59)
      const task = edited.changedNodes.find((n) => n.id === 'airflow:operations.refresh_counts');
      assert.deepEqual(task?.files.map((f) => f.path), ['dags/operations.py']);
      assert.equal(task?.tool, 'airflow');
      assert.ok(!edited.otherFiles.some((f) => f.path === 'dags/operations.py'));
    } finally {
      fs.writeFileSync(dag, before);
    }
    await until('the DAG file to be restored', AFTER_A_CHANGE, async () => {
      await panel.run();
      return panel.latest?.unknowns.some((u) => u.reference === 'selects nothing') ? undefined : true;
    });
  });

  // 10.2's exit (LP-d1q): a reader's own loads edge, in a real VS Code. The ingest DAG's SQL task
  // fills the table the source raw_orders reads, so it is upstream of the source. So is a task of the
  // Databricks job, and the streaming table of its pipeline that raw_customers reads (task 10.9), and
  // the ingest DAG's Airflow 3 asset, the dlt pipeline, the Meltano job and a Spark job (task 11.7)
  test('a changed source lists the tasks that load it, under Upstream, and they open', async function () {
    this.timeout(CHANGE_TEST_TIMEOUT);
    const sources = path.join(root(), 'models', 'staging', '__sources.yml');
    const before = fs.readFileSync(sources, 'utf8');
    fs.writeFileSync(sources, before.replace('Orders as the shop writes them.', 'Orders as they land.'));
    try {
      const loaded = await until('the review to list the loader', AFTER_A_CHANGE, async () => {
        await panel.run();
        return panel.latest?.upstream.length ? panel.latest : undefined;
      });
      assert.ok(loaded.changedNodes.some((n) => n.id === 'source.impact_shop.shop.raw_orders'));
      const loader = loaded.upstream.find((n) => n.id === 'airflow:ingest.load_orders')!;
      assert.deepEqual([loader.tool, loader.owner], ['airflow', 'ingest-eng']);
      assert.deepEqual(loader.pipeline?.loads, ['raw_orders']);
      assert.match(loaded.markdown, /### Upstream\n\n#### Airflow \(2 tasks in 1 DAG\)/);
      // Its SQL is a heuristic match, and the shop's OpenLineage run of the task shows it (D-ai)
      assert.match(loaded.markdown, /\| `ingest` \| `load_orders` \| loads `raw_orders` \| observed \|/);
      assert.deepEqual(loader.origins, ['dag_static', 'openlineage']);
      // An Airflow 3 asset in a task's outlets
      assert.match(loaded.markdown, /\| `ingest` \| `load_customers` \| loads `raw_customers` \| inferred \|/);
      const loads = new Map(loaded.upstream.map((n) => [n.id, n.pipeline?.loads]));
      assert.deepEqual(loads.get('databricks:impact_shop/job/nightly.load_orders'), ['raw_orders']);
      assert.deepEqual(loads.get('databricks:impact_shop/pipeline/landing.raw_customers'), ['raw_customers']);
      assert.deepEqual(loads.get('dlt:shop.raw_orders'), ['raw_orders']);
      assert.deepEqual(loads.get('meltano:meltano/job/daily.tap-csv-to-target-duckdb'), ['raw_customers', 'raw_orders']);
      assert.deepEqual(loads.get('openlineage:spark/customer_load.execute_insert_into_hadoop_fs_relation_command'), ['raw_customers']);
      assert.equal(loaded.upstream.length, 8);
      await panel.handle({ type: 'openFile', location: loaded.locations[loader.id] });
      const editor = await until('the DAG file to open', 10_000, () => vscode.window.visibleTextEditors.find(
        (e) => e.document.uri.fsPath.endsWith('ingest.py')));
      assert.equal(editor.selection.active.line, 8);
    } finally {
      fs.writeFileSync(sources, before);
    }
    await until('the source to be as it was', AFTER_A_CHANGE, async () => {
      await panel.run();
      return panel.latest?.upstream.length === 0 ? true : undefined;
    });
  });

  // The Phase 10 exit, the other way round: the pipeline's file changes, and the review follows the
  // source it loads to the models below it (task 10.9)
  test('a change to a pipeline that loads a source is reviewed through to the models below it', async function () {
    this.timeout(CHANGE_TEST_TIMEOUT);
    const stream = path.join(root(), 'src', 'landing', 'customers.sql');
    const before = fs.readFileSync(stream, 'utf8');
    const staging = `${S}.stg_customers`;
    assert.ok(!review.impacted.some((n) => n.id === staging), 'only the pipeline reaches it');
    fs.writeFileSync(stream, `${before.trimEnd()}\n-- one more line\n`);
    try {
      const edited = await until('the review to follow the pipeline', AFTER_A_CHANGE, async () => {
        await panel.run();
        return panel.latest?.impacted.some((n) => n.id === staging) ? panel.latest : undefined;
      });
      const changed = edited.changedNodes.find((n) => n.id === 'databricks:impact_shop/pipeline/landing.raw_customers');
      assert.deepEqual([changed?.subkind, changed?.pipeline?.loads], ['streaming_table', ['raw_customers']]);
      assert.match(edited.markdown, /\n- `raw_customers` \(Databricks streaming table, modified\): `src\/landing\/customers\.sql`\n/);
      assert.ok(edited.impacted.some((n) => n.id === 'source.impact_shop.shop.raw_customers'));
      assert.ok(edited.impacted.some((n) => n.id === `${S}.customer_revenue`));
      // A changed loader is upstream of dbt, with what it loads (task 11.7)
      assert.deepEqual(edited.upstream.map((n) => n.id), ['databricks:impact_shop/pipeline/landing.raw_customers']);
      assert.match(edited.markdown, /\n### Upstream\n\n#### Databricks \(1 dataset in 1 pipeline\)\n/);
    } finally {
      fs.writeFileSync(stream, before);
    }
    await until('the pipeline to be as it was', AFTER_A_CHANGE, async () => {
      await panel.run();
      return panel.latest?.impacted.some((n) => n.id === staging) ? undefined : true;
    });
  });

  test('the annotation file answers an unknown, and the review follows', async function () {
    this.timeout(CHANGE_TEST_TIMEOUT);
    const server = await readyServer();
    const file = path.join(root(), '.lineagepilot', 'airflow.yml');
    const generation = readerOf(server.status)!.generation;
    fs.writeFileSync(file, [
      'acknowledged:',
      '  - file: dags/backfill.py',
      'pipelines:',
      '  - pipeline_id: backfill',
      '    owner: data-platform',
      '    tasks:',
      '      - task_id: backfill_all',
      `        consumes: [${S}.orders]`,
      '',
    ].join('\n'));
    try {
      await until('the annotation file to be read', AFTER_A_CHANGE, () =>
        readerOf(server.status)!.generation > generation && readerOf(server.status)!.stage === 'done');
      const answered = await until('the review to follow', AFTER_A_CHANGE, async () => {
        await panel.run();
        return panel.latest?.impacted.some((n) => n.id === 'airflow:backfill.backfill_all') ? panel.latest : undefined;
      });
      assert.equal(answered.unknowns.some((u) => u.subject === 'airflow:backfill'), false);
      assert.deepEqual(answered.impacted.find((n) => n.id === 'airflow:backfill.backfill_all')?.origins, ['annotation']);
    } finally {
      fs.rmSync(file, { force: true });
    }
    await until('the annotation file to be gone', AFTER_A_CHANGE, async () => {
      await panel.run();
      return panel.latest?.unknowns.some((u) => u.subject === 'airflow:backfill') ? true : undefined;
    });
  });

  // VS Code reports a deleted folder as one event, for the folder alone, and only to a watcher whose
  // glob matches the folder, so the server watches the folders its readers read files in (LP-3wq)
  test('a deleted folder of DAG files is read again, by the readers that read files in it', async function () {
    this.timeout(CHANGE_TEST_TIMEOUT);
    const server = await readyServer();
    const folder = path.join(root(), 'dags', 'extra');
    const files = () => readerOf(server.status)!.summary.files;
    const others = () => ['looker', 'lightdash', 'powerbi'].map((tool) => readerOf(server.status, tool)?.generation);
    await until('every reader to finish', AFTER_A_CHANGE, () => readersSettled(server.status));
    const before = files();
    fs.mkdirSync(folder);
    fs.writeFileSync(path.join(folder, 'extra_dag.py'), [
      'from airflow import DAG',
      'from airflow.operators.bash import BashOperator',
      '',
      'with DAG("extra_dag"):',
      '    BashOperator(task_id="run", bash_command="dbt run --select orders")',
      '',
    ].join('\n'));
    try {
      await until('the new DAG file to be read', AFTER_A_CHANGE, () => readDone(server.status) && files() === before + 1);
      // Its folder is watched once the server has linked the scan, and told VS Code
      await new Promise((resolve) => setTimeout(resolve, 1_000));
      await until('every reader to finish', AFTER_A_CHANGE, () => readersSettled(server.status));
      const generation = readerOf(server.status)!.generation;
      const unchanged = others();
      fs.rmSync(folder, { recursive: true, force: true });
      await until('the deleted folder to be read again', AFTER_A_CHANGE, () =>
        readerOf(server.status)!.generation > generation && readDone(server.status) && files() === before);
      assert.deepEqual(others(), unchanged, 'a reader that read no file in the folder read again');
    } finally {
      fs.rmSync(folder, { recursive: true, force: true });
    }
  });

  test('nothing planted in the workspace ran', () => {
    assert.equal(ran('planted-python-ran'), undefined);
    assert.equal(ran('planted-dbt-ran'), undefined);
    assert.equal(ran('planted-dag-ran'), undefined);
    assert.equal(ran('planted-dagster-ran'), undefined);
  });
});
