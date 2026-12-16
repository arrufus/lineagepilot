// A monorepo in a real VS Code (W.7's exit, U3): impact-shop in analytics/, and its DAG files,
// LookML and Power BI Project at the workspace's root, where its readers read them. Each view
// shows what was read in such a file, and the commands find the project that read it.
import { strict as assert } from 'assert';
import * as path from 'path';
import * as vscode from 'vscode';

import type { ConsumerItem } from '../../views/consumersTree';
import type { GroupItem, NodeItem } from '../../views/lineageTree';
import type { PipelineItem, TaskItem } from '../../views/pipelinesTree';
import { api, ran, readDone, readersSettled, readyServer, root, until } from '../integration/helpers';

const DAG = ['dags', 'daily_marts.py'];
const TABLE = ['powerbi', 'Shop.SemanticModel', 'definition', 'tables', 'Orders.tmdl'];

function at(parts: string[]): vscode.Uri {
  return vscode.Uri.file(path.join(root(), ...parts));
}

/** Open a file as a user does, and show it in the views: the extension also shows the active
 * editor's file whenever a reader's state changes (LP-d78). */
async function show(file: vscode.Uri, ...trees: { showFile(uri: vscode.Uri | undefined): Promise<void> }[]): Promise<void> {
  await vscode.window.showTextDocument(file);
  await Promise.all(trees.map((tree) => tree.showFile(file)));
}

suite('monorepo: files beside the dbt project', () => {
  suiteSetup(async function () {
    this.timeout(240_000);
    const server = await readyServer();
    assert.equal(path.basename(server.project.root), 'analytics');
    await until('every reader to read', 120_000, () => readersSettled(server.status)
      && ['airflow', 'looker', 'powerbi'].every((tool) => readDone(server.status, tool)));
  });

  test('a DAG file at the root shows its DAG and tasks, and what each runs', async () => {
    const { lineageTree } = await api();
    await show(at(DAG), lineageTree);
    const roots = await until("the DAG file's nodes", 30_000, async () => {
      const items = (await lineageTree.getChildren()) as NodeItem[];
      return items.length > 0 && items.every((item) => item.type === 'node') ? items : undefined;
    });
    assert.deepEqual(roots.map((item) => item.node.id),
      ['airflow:daily_marts', 'airflow:daily_marts.marts', 'airflow:daily_marts.notify_finance']);
    // As the extension opens it (panel.ts): the server writes file:///d:/..., VS Code d%3A (LP-1tq)
    const location = roots[1].node.location;
    assert.ok(location);
    assert.equal(vscode.Uri.parse(location.uri).toString(), at(DAG).toString());
    // What a task runs is upstream of it: a change to the model reaches the task
    const [upstream, downstream] = (await lineageTree.getChildren(roots[1])) as GroupItem[];
    const runs = ((await lineageTree.getChildren(upstream)) as NodeItem[]).map((item) => item.node.id);
    assert.ok(runs.includes('model.impact_shop.orders'), runs.join(', '));
    const next = ((await lineageTree.getChildren(downstream)) as NodeItem[]).map((item) => item.node.id);
    assert.deepEqual(next, ['airflow:daily_marts.notify_finance']);
  });

  test("the Pipelines view shows the DAG file's own DAG, under Airflow alone", async () => {
    const { pipelinesTree } = await api();
    await show(at(DAG), pipelinesTree);
    const tools = await until('the DAG in the view', 30_000, () => {
      const labels = pipelinesTree.items.map((item) => pipelinesTree.getTreeItem(item).label);
      return labels[0] === 'Airflow' ? labels : undefined;
    });
    assert.deepEqual(tools, ['Airflow']);
    const dags = pipelinesTree.getChildren(pipelinesTree.items[0]).filter((item) => item.type === 'pipeline');
    assert.deepEqual(dags.map((item) => (item as PipelineItem).pipeline.name), ['daily_marts']);
    assert.deepEqual(pipelinesTree.getChildren(dags[0]).map((item) => (item as TaskItem).task.name), ['marts', 'notify_finance']);
  });

  test('a TMDL table at the root lists the report pages that read it', async () => {
    const { consumersTree } = await api();
    await show(at(TABLE), consumersTree);
    const [powerbi] = await until('what reads the table', 30_000, () => {
      const tools = consumersTree.items.filter((item) => item.type === 'tool');
      return tools.length > 0 ? tools : undefined;
    });
    assert.equal(consumersTree.getTreeItem(powerbi).label, 'Power BI');
    const pages = consumersTree.getChildren(powerbi) as ConsumerItem[];
    assert.ok(pages.length > 0);
    assert.deepEqual([...new Set(pages.map((item) => item.consumer.subkind))], ['page']);
  });

  test("Analyze Impact from a DAG file's editor starts from its DAG", async () => {
    const { lineageTree } = await api();
    await vscode.window.showTextDocument(at(DAG));
    const item = await vscode.commands.executeCommand<NodeItem | undefined>('lineagePilot.showImpact');
    try {
      assert.equal(item?.node.id, 'airflow:daily_marts');
    } finally {
      lineageTree.unpin();
    }
  });

  test('a file at the root that no reader read shows nothing, and no DAG file ran', async () => {
    const { lineageTree } = await api();
    await show(at(['.vscode', 'settings.json']), lineageTree);
    assert.deepEqual(await lineageTree.getChildren(), []);
    assert.equal(ran('planted-dag-ran'), undefined);
  });
});
