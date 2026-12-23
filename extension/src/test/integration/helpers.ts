// Shared by the integration tests, which run inside a real VS Code (see .vscode-test.mjs).
import * as fs from 'fs';
import * as path from 'path';
import * as vscode from 'vscode';

import type { LineagePilotApi } from '../../extension';
import type { ReaderStatus, Status } from '../../protocol';
import type { ProjectServer } from '../../server';

export const EXTENSION_ID = 'lineagepilot.lineagepilot';
export const J = 'model.pilot_shop';
export const label = process.env.LP_LABEL ?? 'trusted';
export const expectTrusted = process.env.LP_EXPECT_TRUSTED !== '0';
const markers = process.env.LP_MARKERS ?? '';

export function root(): string {
  return vscode.workspace.workspaceFolders![0].uri.fsPath;
}

export function uri(...parts: string[]): vscode.Uri {
  return vscode.Uri.file(path.join(root(), ...parts));
}

/** Whether a planted or fake executable recorded that it ran. */
export function ran(name: string): string | undefined {
  const file = path.join(markers, name);
  return fs.existsSync(file) ? fs.readFileSync(file, 'utf8').trim() : undefined;
}

export async function until<T>(what: string, timeoutMs: number, fn: () => Promise<T | undefined> | T | undefined): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: unknown;
  while (Date.now() < deadline) {
    try {
      const value = await fn();
      if (value !== undefined && value !== false) {
        return value;
      }
    } catch (error) {
      last = error;
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  throw new Error(`timed out after ${timeoutMs} ms waiting for ${what}${last ? `: ${last}` : ''}`);
}

/** What one reader is doing and last read, from a status (protocol 2). */
export function readerOf(status: Status | undefined, tool = 'airflow'): ReaderStatus | undefined {
  return status?.readers?.find((reader) => reader.tool === tool);
}

/** A reader is done and its result is in the graph the status describes. While the server replaces
 * its graph there is none, and a status sent then has the reader done but nothing read. */
export function readDone(status: Status | undefined, tool = 'airflow'): boolean {
  const reader = readerOf(status, tool);
  return reader?.stage === 'done' && reader.summary.analysed;
}

/** Every reader has finished, done or failed: they read in parallel and end in any order (task 8.2). */
export function readersSettled(status: Status | undefined): boolean {
  return (status?.readers ?? []).every((reader) => reader.stage === 'done' || reader.stage === 'failed');
}

/**
 * Run ``body``, and put back what was on the clipboard. The clipboard is the machine's: on a
 * runner of our own it is its owner's, who may have copied anything to it (LP-1b9a).
 */
export async function keepingClipboard(body: () => Promise<void>): Promise<void> {
  const theirs = await vscode.env.clipboard.readText();
  try {
    await body();
  } finally {
    await vscode.env.clipboard.writeText(theirs);
  }
}

/**
 * Fail unless the clipboard holds ``expected``, without showing what it holds: it may be another
 * test's, or the machine's owner's (LP-1b9a).
 */
export async function clipboardHolds(expected: string, what: string): Promise<void> {
  const text = await vscode.env.clipboard.readText();
  if (text !== expected) {
    const held = text.startsWith('## Change impact review') ? 'a review, not this one'
      : `${text.length} characters, not shown`;
    throw new Error(`${what}: the clipboard holds ${held}`);
  }
}

export async function api(): Promise<LineagePilotApi> {
  const extension = vscode.extensions.getExtension<LineagePilotApi>(EXTENSION_ID);
  if (!extension) {
    throw new Error(`${EXTENSION_ID} is not installed`);
  }
  return extension.isActive ? extension.exports : extension.activate();
}

/** The project's server, once its index is complete. */
export async function readyServer(): Promise<ProjectServer & { status: Status }> {
  const { manager } = await api();
  return until('the index to be ready', 120_000, () => {
    const server = manager.list()[0];
    const status = server?.status;
    return status?.state === 'ready' && !status.indexing && status.columnLineage === 'done'
      ? (server as ProjectServer & { status: Status }) : undefined;
  });
}

export function position(document: vscode.TextDocument, text: string, offset = 1): vscode.Position {
  const index = document.getText().indexOf(text);
  if (index < 0) {
    throw new Error(`${text} is not in ${document.uri.fsPath}`);
  }
  return document.positionAt(index + offset);
}

/** A diagnostic's code: a plain value, or the value of a code with a documentation link. */
export function codeOf(diagnostic: vscode.Diagnostic): string {
  const code = diagnostic.code;
  return String(typeof code === 'object' && code !== null ? code.value : code);
}
