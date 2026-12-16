// What the Pipelines and Consumers views share (task 7.6).

import * as vscode from 'vscode';

import type { GraphNode, NodeKind } from '../protocol';
import type { ProjectServer } from '../server';

/** dbt's own kinds: what a file defines that a pipeline runs or a consumer reads. */
export const DBT_KINDS: ReadonlySet<NodeKind> = new Set(['model', 'seed', 'snapshot', 'source', 'exposure', 'relation']);

/** A pipeline and its tasks: what the Pipelines view lists, and nothing reads. */
export const PIPELINE_KINDS: ReadonlySet<NodeKind> = new Set(['pipeline', 'task']);

/** The servers to ask about a file (``ServerManager.serversFor``). */
export type ServersFor = (file: string) => ProjectServer[];

/** A file's nodes, from the first of its servers whose graph has any, and that server: a file
 * beside two projects, such as a DAG file at the repository's root, may be either's (U3). With
 * none, the first server and no nodes. */
export async function fileNodes(
  servers: readonly ProjectServer[], uri: vscode.Uri,
): Promise<{ server: ProjectServer; nodes: GraphNode[] } | undefined> {
  for (const server of servers) {
    const { nodes } = await server.request('lineage/nodesForFile', { uri: uri.toString() });
    if (nodes.length > 0) {
      return { server, nodes };
    }
  }
  return servers[0] && { server: servers[0], nodes: [] };
}

/** A line of text in a view, at the top or under a group. */
export class ViewMessage<P = undefined> {
  readonly type = 'message';
  constructor(readonly text: string, readonly parent?: P) {}

  treeItem(): vscode.TreeItem {
    const tree = new vscode.TreeItem(this.text, vscode.TreeItemCollapsibleState.None);
    tree.iconPath = new vscode.ThemeIcon('info');
    return tree;
  }
}

export function escapeMarkdown(text: string): string {
  return text.replace(/([\\`*_{}[\]()#+\-.!|<>~&])/g, '\\$1');
}

export function messageOf(error: unknown): string {
  const text = error instanceof Error ? error.message : String(error);
  return text.length > 200 ? `${text.slice(0, 197)}...` : text;
}
