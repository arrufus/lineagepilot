// The Pipelines and Consumers views (task 7.6), on answers a language server could give: several
// tools, a reader that failed or was not analysed, unknowns, and consumers that read columns.
// A fake server answers, so each case is here whatever the workspace holds.
import { strict as assert } from 'assert';
import * as vscode from 'vscode';

import type {
  Consumer, ConsumersResult, GraphNode, NodesForFileResult, Pipeline, PipelinesResult, PipelineTask, ReaderStatus,
} from '../../protocol';
import type { ProjectServer } from '../../server';
import { ConsumersTree, itemsOf } from '../../views/consumersTree';
import { definedIn, PipelinesTree, type ToolItem } from '../../views/pipelinesTree';

const FILE = vscode.Uri.file('/w/shop/models/orders.sql');
const ORDERS = 'model.shop.orders';

function graphNode(id: string, fields: Partial<GraphNode> = {}): GraphNode {
  return {
    id, kind: 'model', name: id.split('.').pop()!, side: 'root', depth: 0, parent: null, location: null, layer: null,
    materialization: null, owner: null, description: null, columnLineage: null, columnLineageReason: null, pii: false,
    tool: null, subkind: null, ...fields,
  };
}

function reader(tool: string, fields: Partial<ReaderStatus> = {}, summary: Partial<ReaderStatus['summary']> = {}): ReaderStatus {
  return {
    tool, stage: 'done', generation: 1, message: null,
    summary: {
      tool, analysed: true, reason: null, paths: ['**/dags'], files: 2, pipelines: 1, tasks: 2, consumers: 0, links: 2,
      unknowns: 0, opaqueTasks: 0, unlinked: 0, problems: [], export: null, ...summary,
    },
    ...fields,
  };
}

function task(id: string, fields: Partial<PipelineTask> = {}): PipelineTask {
  return {
    id, kind: 'task', tool: 'airflow', subkind: 'task', name: id.split('.').pop()!, operator: 'BashOperator', owner: null,
    how: ['dbt run'], nodes: [ORDERS], derivedTasks: [], confidence: 'heuristic', origins: ['dag_static'], notes: [],
    location: null, ...fields,
  };
}

function pipeline(id: string, tasks: PipelineTask[], fields: Partial<Pipeline> = {}): Pipeline {
  const [tool, name] = id.split(':');
  return { id, tool, subkind: null, name, owner: null, location: null, tasks, ...fields };
}

/** A server that answers what it is given, and records what it was asked. */
function fakeServer(answers: { nodes?: GraphNode[]; pipelines?: PipelinesResult; consumers?: ConsumersResult | Error }) {
  const asked: [string, unknown][] = [];
  const server = {
    name: 'shop',
    async request(method: string, params: unknown): Promise<unknown> {
      asked.push([method, params]);
      if (method === 'lineage/nodesForFile') {
        return { nodes: answers.nodes ?? [] } satisfies NodesForFileResult;
      }
      const answer = method === 'lineage/pipelines' ? answers.pipelines : answers.consumers;
      if (answer instanceof Error || answer === undefined) {
        throw answer ?? new Error(`not answered: ${method}`);
      }
      return answer;
    },
  } as unknown as ProjectServer;
  return { server, asked };
}

suite('Pipelines view', () => {
  const result: PipelinesResult = {
    readers: [
      reader('dagster', {}, { paths: ['defs.yaml'] }),
      reader('airflow', {}, { opaqueTasks: 3, problems: ['dags/big.py is larger than the size limit'] }),
    ],
    pipelines: [
      pipeline('airflow:daily', [task('airflow:daily.marts', { subkind: 'task_group', derivedTasks: ['marts.orders.run'] })],
        { subkind: 'dag', owner: 'etl' }),
      pipeline('airflow:cosmos', [task('airflow:cosmos', { kind: 'pipeline', subkind: 'dag', how: ['dbt, through Cosmos'] })]),
      pipeline('dagster:nightly', [task('dagster:nightly.load', { tool: 'dagster', subkind: 'asset', operator: null })]),
    ],
    unknowns: [
      { subject: 'airflow:backfill', reference: 'not literal', reason: 'a loop' },
      { subject: 'dags/factory.py', reference: 'not literal', reason: 'a file of generated DAGs' },
    ],
  };

  test('each tool is a group, by name, with what its reader read', async () => {
    const { server, asked } = fakeServer({ nodes: [graphNode(ORDERS)], pipelines: result });
    const tree = new PipelinesTree(() => [server], () => [server]);
    await tree.showFile(FILE);
    assert.deepEqual(asked.map(([method]) => method), ['lineage/nodesForFile', 'lineage/pipelines']);
    assert.deepEqual(asked[1][1], { nodes: [ORDERS] });
    const tools = tree.items.filter((item): item is ToolItem => item.type === 'tool');
    assert.deepEqual(tools.map((item) => tree.getTreeItem(item).label), ['Airflow', 'Dagster']);
    const airflow = tree.getTreeItem(tools[0]);
    assert.equal(airflow.description, '2 DAGs · 1 task');
    assert.match((airflow.tooltip as vscode.MarkdownString).value, /3 tasks could not be read/);
    assert.match((airflow.tooltip as vscode.MarkdownString).value, /larger than the size limit/);
    assert.equal(tree.getTreeItem(tools[1]).description, '1 pipeline · 1 task');
    // An unknown names its tool; one that names none goes in a group of its own
    const loose = tree.items.at(-1)!;
    assert.equal(tree.getTreeItem(loose).label, 'Could not be read (1)');
    assert.equal(tree.getParent(loose), undefined);
  });

  test("a tool's pipelines, tasks and unknowns, and a pipeline that is one link", async () => {
    const { server } = fakeServer({ pipelines: result });
    const tree = new PipelinesTree(() => [], () => [server]);
    await tree.showFile(undefined);
    const [airflow] = tree.items;
    const children = tree.getChildren(airflow);
    assert.deepEqual(children.map((item) => tree.getTreeItem(item).label), ['daily', 'cosmos', 'Could not be read (1)']);
    assert.equal(tree.getTreeItem(children[0]).description, 'etl');
    const [marts] = tree.getChildren(children[0]);
    assert.equal(tree.getParent(marts), children[0]);
    const mart = tree.getTreeItem(marts);
    assert.equal(mart.description, 'dbt run · heuristic');
    assert.match((mart.tooltip as vscode.MarkdownString).value, /Tasks Cosmos should render: marts\\.orders\\.run/);
    assert.equal(tree.getTreeItem(tree.getChildren(children[1])[0]).label, 'The whole DAG');
    const [unknown] = tree.getChildren(children[2]);
    assert.equal(tree.getTreeItem(unknown).label, 'backfill');
    assert.equal(tree.getParent(children[2]), airflow);
  });

  test('a workflow that runs on pull requests only says so (D-p)', async () => {
    const workflow = (name: string, fields: Partial<Pipeline>) => pipeline(
      `github_actions:${name}`, [task(`github_actions:${name}.build`, { tool: 'github_actions', subkind: 'job' })], fields);
    const pipelines = [
      workflow('checks.yml', { pullRequestOnly: true }), workflow('lint.yml', { pullRequestOnly: true, owner: 'etl' }), workflow('nightly.yml', {}),
    ];
    const { server } = fakeServer({ pipelines: { readers: [reader('github_actions')], pipelines, unknowns: [] } });
    const tree = new PipelinesTree(() => [], () => [server]);
    await tree.showFile(undefined);
    const [github] = tree.items;
    assert.equal(tree.getTreeItem(github).description, '3 workflows · 3 tasks');
    assert.deepEqual(tree.getChildren(github).map((item) => tree.getTreeItem(item).description), [
      'runs on pull requests only', 'etl · runs on pull requests only', undefined,
    ]);
  });

  test('a reader not analysed, or failed, says so under its tool', async () => {
    const { server } = fakeServer({
      pipelines: {
        readers: [
          reader('airflow', {}, { analysed: false, reason: 'no folder matched **/dags' }),
          reader('dagster', { stage: 'failed', message: 'the reader ran out of time' }),
        ],
        pipelines: [],
        unknowns: [{ subject: 'dags/a.py', reference: 'x', reason: 'y' }],
      },
    });
    const tree = new PipelinesTree(() => [], () => [server]);
    await tree.showFile(undefined);
    const [airflow, dagster, loose] = tree.items;
    assert.equal(tree.getTreeItem(airflow).description, 'not analysed');
    assert.equal(tree.getTreeItem(tree.getChildren(airflow)[0]).label, 'Not analysed: no folder matched **/dags');
    assert.equal(tree.getTreeItem(dagster).description, 'failed');
    assert.equal(tree.getTreeItem(tree.getChildren(dagster)[0]).label, 'Reading the pipeline files failed: the reader ran out of time');
    assert.equal(tree.getTreeItem(loose).label, 'Could not be read (1)');
  });

  test('a tool with nothing in the graph says how many tasks could not be read (LP-4dz6)', async () => {
    const readers = [reader('databricks', {}, { pipelines: 0, opaqueTasks: 2 }), reader('github_actions', {}, { pipelines: 0 })];
    const { server } = fakeServer({ pipelines: { readers, pipelines: [], unknowns: [] } });
    const tree = new PipelinesTree(() => [], () => [server]);
    await tree.showFile(undefined);
    assert.deepEqual(tree.items.map((tool) => tree.getChildren(tool).map((item) => tree.getTreeItem(item).label)), [
      [
        'No task in the bundle files read runs dbt.',
        '2 tasks could not be read and do not mention dbt, so they are not listed.',
      ],
      ['No task in the workflow files read runs dbt.'],
    ]);
  });

  test('while a reader reads, and with no reader or no server', async () => {
    const reading = fakeServer({ pipelines: { readers: [reader('airflow', { stage: 'scanning' })], pipelines: [], unknowns: [] } });
    const tree = new PipelinesTree(() => [], () => [reading.server]);
    await tree.showFile(undefined);
    assert.equal(tree.getTreeItem(tree.items[0]).description, 'reading…');
    const none = fakeServer({ pipelines: { readers: [], pipelines: [], unknowns: [] } });
    const empty = new PipelinesTree(() => [], () => [none.server]);
    await empty.showFile(undefined);
    assert.equal(empty.getTreeItem(empty.items[0]).label, 'No reader of pipelines is turned on.');
    const nothing = new PipelinesTree(() => [], () => []);
    await nothing.showFile(undefined);
    assert.deepEqual(nothing.items, []);
  });

  test('a DAG or definitions file shows the pipelines and tasks it defines, of its tools alone (U3)', async () => {
    const airflow: PipelinesResult = {
      readers: [result.readers[1]], pipelines: result.pipelines.filter((p) => p.tool === 'airflow'), unknowns: [],
    };
    const { server, asked } = fakeServer({
      nodes: [
        graphNode('airflow:daily', { kind: 'pipeline', tool: 'airflow', subkind: 'dag' }),
        graphNode('airflow:daily.marts', { kind: 'task', tool: 'airflow', subkind: 'task_group' }),
      ],
      pipelines: airflow,
    });
    const tree = new PipelinesTree(() => [server], () => [server]);
    await tree.showFile(vscode.Uri.file('/w/dags/daily.py'));
    assert.deepEqual(asked[1], ['lineage/pipelines', { nodes: null, tools: ['airflow'] }]);
    const [group] = tree.items;
    assert.deepEqual(tree.items.map((item) => tree.getTreeItem(item).label), ['Airflow']);
    const [daily, ...rest] = tree.getChildren(group);
    assert.equal(tree.getTreeItem(daily).label, 'daily');
    assert.deepEqual(rest, []);
    assert.deepEqual(tree.getChildren(daily).map((item) => tree.getTreeItem(item).label), ['marts']);
    // A Dagster file's assets, under their code location, without the location's other files'
    const load = task('dagster:nightly.load', { tool: 'dagster', subkind: 'asset' });
    const other = task('dagster:nightly.other', { tool: 'dagster', subkind: 'asset' });
    const nightly = pipeline('dagster:nightly', [load, other]);
    const mine = definedIn({ readers: [], pipelines: [nightly], unknowns: [] }, [graphNode(load.id, { kind: 'task' })]);
    assert.deepEqual(mine.pipelines, [{ ...nightly, tasks: [load] }]);
  });

  test("a file beside two projects is the one's whose graph has it, else the nearest's (U3)", async () => {
    const near = fakeServer({ pipelines: { readers: [], pipelines: [], unknowns: [] } });
    const far = fakeServer({
      nodes: [graphNode('airflow:daily', { kind: 'pipeline', tool: 'airflow', subkind: 'dag' })],
      pipelines: { readers: [result.readers[1]], pipelines: [result.pipelines[0]], unknowns: [] },
    });
    const tree = new PipelinesTree(() => [near.server, far.server], () => []);
    await tree.showFile(vscode.Uri.file('/w/dags/daily.py'));
    assert.deepEqual(near.asked.map(([method]) => method), ['lineage/nodesForFile']);
    assert.deepEqual(far.asked.map(([method]) => method), ['lineage/nodesForFile', 'lineage/pipelines']);
    // A file neither graph has: everything, from the nearest
    const nowhere = fakeServer({});
    const readme = new PipelinesTree(() => [near.server, nowhere.server], () => []);
    await readme.showFile(vscode.Uri.file('/w/README.md'));
    assert.deepEqual(near.asked.at(-1), ['lineage/pipelines', { nodes: null }]);
    assert.deepEqual(nowhere.asked.map(([method]) => method), ['lineage/nodesForFile']);
  });

  test('a failed request is said in the view', async () => {
    const { server } = fakeServer({});
    const tree = new PipelinesTree(() => [], () => [server]);
    await tree.showFile(undefined);
    assert.equal(tree.getTreeItem(tree.items[0]).label, 'not answered: lineage/pipelines');
  });
});

suite('Consumers view', () => {
  const metric: Consumer = {
    id: 'metric.shop.revenue', tool: 'dbt_semantic', subkind: 'metric', name: 'revenue', owner: 'finance', location: null,
    reads: [{ node: ORDERS, columns: [], confidence: 'declared', origins: ['manifest'] }],
  };
  const view: Consumer = {
    id: 'looker:view.orders', tool: 'looker', subkind: 'view', name: 'orders', owner: null,
    location: { uri: 'file:///w/views/orders.view.lkml', range: null },
    reads: [
      { node: ORDERS, columns: ['amount', 'id'], confidence: 'heuristic', origins: ['annotation'] },
      { node: 'model.shop.items', columns: [], confidence: 'declared', origins: ['annotation'] },
    ],
  };

  test("what reads the file's dbt nodes, by tool, and how", async () => {
    const { server, asked } = fakeServer({
      nodes: [graphNode(ORDERS), graphNode('model.shop.items'), graphNode('airflow:d.t', { kind: 'task', tool: 'airflow' })],
      consumers: { readers: [], consumers: [view, metric] },
    });
    const tree = new ConsumersTree(() => [server]);
    await tree.showFile(FILE);
    // Only dbt's nodes are asked about
    assert.deepEqual(asked[1], ['lineage/consumers', { nodes: [ORDERS, 'model.shop.items'] }]);
    const [semantic, looker] = tree.items;
    assert.deepEqual([semantic, looker].map((item) => tree.getTreeItem(item).label), ['dbt semantic layer', 'Looker']);
    assert.equal(tree.getTreeItem(looker).description, '1 consumer');
    const [orders] = tree.getChildren(looker);
    const item = tree.getTreeItem(orders);
    assert.equal(item.label, 'orders');
    assert.equal(item.description, 'view');
    assert.deepEqual(item.command?.arguments, [view.location]);
    const reads = tree.getChildren(orders);
    assert.deepEqual(reads.map((read) => [tree.getTreeItem(read).label, tree.getTreeItem(read).description]), [
      ['orders', 'amount, id · heuristic'],
      ['items', 'the whole node · declared'],
    ]);
    assert.equal(tree.getParent(reads[0]), orders);
    assert.equal(tree.getParent(orders), looker);
    const [revenue] = tree.getChildren(semantic);
    assert.equal(tree.getTreeItem(revenue).description, 'metric · finance');
    assert.match((tree.getTreeItem(revenue).tooltip as vscode.MarkdownString).value, /dbt semantic layer/);
  });

  test('a file with no dbt node asks about what a reader read in it, as a TMDL table its pages (U3)', async () => {
    const table = 'powerbi:table.Shop/Orders';
    const page: Consumer = {
      id: 'powerbi:page.Shop/a1', tool: 'powerbi', subkind: 'page', name: 'Sales', owner: null, location: null,
      reads: [{ node: table, columns: ['Amount'], confidence: 'declared', origins: ['powerbi_project'] }],
    };
    const nodes = [graphNode(table, { kind: 'consumer', tool: 'powerbi', subkind: 'table', name: 'Orders' })];
    const near = fakeServer({});
    const { server, asked } = fakeServer({ nodes, consumers: { readers: [], consumers: [page] } });
    // Beside two projects, the one whose graph has the file answers
    const tree = new ConsumersTree(() => [near.server, server]);
    await tree.showFile(vscode.Uri.file('/w/powerbi/Shop.SemanticModel/definition/tables/Orders.tmdl'));
    assert.deepEqual(near.asked.map(([method]) => method), ['lineage/nodesForFile']);
    assert.deepEqual(asked[1], ['lineage/consumers', { nodes: [table] }]);
    const [powerbi] = tree.items;
    assert.equal(tree.getTreeItem(powerbi).label, 'Power BI');
    const [sales] = tree.getChildren(powerbi);
    assert.equal(tree.getTreeItem(sales).label, 'Sales');
    assert.deepEqual(tree.getChildren(sales).map((read) => tree.getTreeItem(read).label), ['Orders']);
  });

  test('a reader still reading, or that failed, is named, so nothing found is not taken for nothing (LP-vd1)', async () => {
    const looker = reader('looker', { stage: 'scanning' });
    const powerbi = reader('powerbi', { stage: 'failed', message: 'reading them took longer than 120 s' });
    const lightdash = reader('lightdash', { stage: 'pending' });
    const labels = (items: ReturnType<typeof itemsOf>) => items.map((item) => new ConsumersTree(() => []).getTreeItem(item).label);
    assert.deepEqual(labels(itemsOf([], [powerbi, looker, lightdash, reader('airflow')])), [
      'Still being read: Lightdash, Looker',
      'Power BI could not be read: reading them took longer than 120 s',
    ]);
    assert.deepEqual(labels(itemsOf([view], [looker])), ['Looker', 'Still being read: Looker']);
    assert.deepEqual(labels(itemsOf([], [reader('looker'), reader('powerbi')])), ['Nothing outside dbt is known to read this.']);
    const scanning = fakeServer({ nodes: [graphNode(ORDERS)], consumers: { readers: [looker], consumers: [] } });
    const tree = new ConsumersTree(() => [scanning.server]);
    await tree.showFile(FILE);
    assert.equal(tree.getTreeItem(tree.items[0]).label, 'Still being read: Looker');
  });

  test('nothing reads it, no dbt node in the file, no project, and a failure', async () => {
    const nobody = fakeServer({ nodes: [graphNode(ORDERS)], consumers: { readers: [], consumers: [] } });
    const tree = new ConsumersTree(() => [nobody.server]);
    await tree.showFile(FILE);
    assert.equal(tree.getTreeItem(tree.items[0]).label, 'Nothing outside dbt is known to read this.');
    const dagFile = fakeServer({ nodes: [graphNode('airflow:d.t', { kind: 'task', tool: 'airflow' })] });
    const forDag = new ConsumersTree(() => [dagFile.server]);
    await forDag.showFile(FILE);
    assert.deepEqual(forDag.items, []);
    assert.deepEqual(dagFile.asked.map(([method]) => method), ['lineage/nodesForFile']);
    const outside = new ConsumersTree(() => []);
    await outside.showFile(FILE);
    assert.deepEqual(outside.items, []);
    const failing = fakeServer({ nodes: [graphNode(ORDERS)], consumers: new Error('the language server is not running') });
    const failed = new ConsumersTree(() => [failing.server]);
    await failed.showFile(FILE);
    assert.equal(failed.getTreeItem(failed.items[0]).label, 'the language server is not running');
  });
});
