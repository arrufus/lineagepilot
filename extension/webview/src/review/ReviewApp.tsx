// The Change Impact Review (task 4.4, design sections 7 and 8). It reads like a code review: the
// columns that changed, as a diff; then what that reaches, each row with how sure it is and what
// says so; then what could not be checked. All of it comes from the language server through the
// extension, and "Copy as Markdown" copies the server's text, not what this page shows.
//
// Its sections follow design_next_phase section 7.5 (task 7.6): what changed; dbt's own nodes,
// with the semantic layer; the pipelines that run them, by tool and then by pipeline; the
// consumers that read them, by tool; what loads a changed source, by tool; the owners across
// tools; and the unknowns, by tool.

import { useEffect, useRef, useState } from 'react';
import { Check, Copy, GitCompare, Loader2, Network, RefreshCw } from 'lucide-react';

import {
  boundaryOf, bundleTarget, DERIVED_TASKS, fileWord, inWords, isKnownTool, notListed, pullRequestOnly, subkindLabel, toolOfId,
  wholeWord, withoutTool,
} from '../../../src/kinds';
import type {
  ChangedNode, ColumnDiff, Confidence, ImpactPipeline, Location, NodeKind, Origin, ReaderBundle, ReaderSummary, ReviewImpacted,
  ReviewResult, ReviewSameAs, Unknown,
} from '../../../src/protocol';
import type { ReviewHostMessage, ReviewProblem } from '../../../src/reviewMessages';
import { KIND_LABELS, kindLabel, plural, toolLabel } from '../labels';
import { compareRows, groupsOf, headings, listed, rowWord, whatRows } from './rows';
import type { ReviewTransport } from './transport';

const COPIED_MS = 2000;
// dbt's own nodes, in this order, each kind in a table of its own
const DBT_ORDER: NodeKind[] = ['model', 'snapshot', 'seed', 'source', 'exposure'];
const KIND_HEADINGS: Partial<Record<NodeKind, string>> = {
  model: 'Models', snapshot: 'Snapshots', seed: 'Seeds', source: 'Sources', exposure: 'Exposures',
};
const PIPELINE_KINDS: NodeKind[] = ['pipeline', 'task'];
// Consumers that are dbt's own, listed with dbt's nodes rather than with the other tools'
const DBT_TOOLS = new Set(['dbt_semantic']);
const ORIGIN_LABELS: Record<Origin, string> = {
  manifest: 'the manifest', compiled_sql: 'compiled SQL', catalog: 'the catalog', dag_static: 'the DAG file', annotation: 'an annotation',
  dagster_defs: 'the Dagster definitions', lookml: 'the LookML files', lightdash: 'the Lightdash files',
  powerbi_project: 'the Power BI Project files', databricks_bundle: 'the Databricks bundle',
  github_workflow: 'the GitHub Actions workflow', dlt_static: 'the dlt pipeline code', meltano: 'the Meltano project',
  openlineage: 'the OpenLineage events', export: 'an export',
};
const BASELINE_LABELS: Record<ColumnDiff['baseline'], string> = {
  baseline_manifest: 'the baseline manifest', catalog: 'catalog.json', none: 'no baseline',
};
const STATUS_LABELS: Record<ChangedNode['status'], string> = {
  added: 'added', modified: 'modified', deleted: 'deleted', renamed: 'renamed', untracked: 'new', properties: 'properties changed',
};

const NODE_ID = /^(model|seed|snapshot|source|exposure)\./;

/** ``model.shop.orders#total`` as ``orders.total``, ``airflow:dag.task`` as ``dag.task``, for any
 * tool. Anything else, such as a path, as it is. */
export function shortRef(ref: string): string {
  if (toolOfId(ref) !== undefined) {
    return withoutTool(ref);
  }
  if (!NODE_ID.test(ref)) {
    return ref;
  }
  const [node, column] = ref.split('#');
  const name = node.split('.').pop() ?? node;
  return column ? `${name}.${column}` : name;
}

function ConfidenceMark({ confidence }: { confidence: Confidence }) {
  return (
    <span className="lp-confidence">
      <span className={`lp-legend-line lp-edge-${confidence}`} aria-hidden="true" />
      {confidence}
    </span>
  );
}

interface NodeActions {
  locations: ReviewResult['locations'];
  onOpen(location: Location): void;
  onGraph(id: string): void;
}

function NodeName({ id, name, actions }: { id: string; name: string; actions: NodeActions }) {
  const location = actions.locations[id];
  return (
    <span className="lp-node-title">
      {location
        ? <button type="button" className="lp-link lp-identifier" onClick={() => actions.onOpen(location)} title={`Open ${name}`}>{name}</button>
        : <span className="lp-identifier">{name}</span>}
      {location && (
        <button type="button" className="lp-icon-button" aria-label={`Show ${name} in the lineage graph`} title="Show in the lineage graph"
          onClick={() => actions.onGraph(id)}>
          <Network size={13} aria-hidden="true" />
        </button>
      )}
    </span>
  );
}

function ColumnChanges({ diff }: { diff: ColumnDiff }) {
  if (diff.state === 'not_compared') {
    return diff.reason ? <p className="lp-muted">{diff.reason[0].toUpperCase() + diff.reason.slice(1)}.</p> : null;
  }
  if (diff.state === 'unknown') {
    return <p className="lp-column-unknown"><strong>Columns unknown.</strong> {diff.reason}</p>;
  }
  const changed = diff.removed.length + diff.added.length + diff.typeChanged.length > 0;
  return (
    <>
      {changed && (
        <ul className="lp-diff" aria-label="Column changes">
          {diff.removed.map((name) => (
            <li key={`-${name}`} className="lp-diff-removed">
              <span className="lp-diff-sign" aria-hidden="true">−</span>
              <span className="lp-visually-hidden">Removed </span>
              {name}
            </li>
          ))}
          {diff.added.map((name) => (
            <li key={`+${name}`} className="lp-diff-added">
              <span className="lp-diff-sign" aria-hidden="true">+</span>
              <span className="lp-visually-hidden">Added </span>
              {name}
            </li>
          ))}
          {diff.typeChanged.map((change) => (
            <li key={`~${change.name}`} className="lp-diff-retyped">
              <span className="lp-diff-sign" aria-hidden="true">~</span>
              <span className="lp-visually-hidden">Type changed </span>
              {change.name}: {change.before} to {change.after}
            </li>
          ))}
        </ul>
      )}
      <p className="lp-muted">
        {changed ? `Compared with ${BASELINE_LABELS[diff.baseline]}.` : `No column added, removed or retyped, compared with ${BASELINE_LABELS[diff.baseline]}.`}
        {diff.reason ? ` ${diff.reason}` : ''}
      </p>
    </>
  );
}

/** What a changed node is: ``model``; for a tool's, ``Airflow task group`` or ``Looker view``, as
 * the review's Markdown says it. The semantic layer's are dbt's own. */
export function changedKind(node: ChangedNode): string {
  return node.tool && !DBT_TOOLS.has(node.tool) ? kindLabel(node) : KIND_LABELS[node.kind];
}

function ChangedSection({ nodes, actions }: { nodes: ChangedNode[]; actions: NodeActions }) {
  return (
    <section aria-labelledby="lp-changed">
      <h2 id="lp-changed">Changed</h2>
      {nodes.length === 0 && <p className="lp-muted">No changed file maps to a node.</p>}
      {nodes.map((node) => (
        <article key={node.id} className="lp-changed" aria-label={`${changedKind(node)} ${node.name}`}>
          <h3>
            <NodeName id={node.id} name={node.name} actions={actions} />
            <span className="lp-muted lp-changed-meta">
              {changedKind(node)}, {STATUS_LABELS[node.status]}{node.owner ? `, owned by ${node.owner}` : ''}
            </span>
          </h3>
          <div className="lp-muted lp-identifier lp-files">{node.files.map((file) => file.path).join(', ')}</div>
          <ColumnChanges diff={node.columns} />
          {node.pipeline && <ChangedTask node={node} detail={node.pipeline} />}
        </article>
      ))}
    </section>
  );
}

/** A changed task's DAG or Dagster's code location, as its tool's rows are grouped, and what it
 * runs, follows and loads, from its own edges (LP-o59). A DAG is not said to be in itself. */
function ChangedTask({ node, detail }: { node: ChangedNode; detail: ImpactPipeline }) {
  const group = detail.pipeline;
  return (
    <div className="lp-changed-task">
      {group && !(node.kind === 'pipeline' && group === node.name) && (
        <div>{inWords(node.tool, node.subkind)[2][0]} <span className="lp-identifier">{group}</span></div>
      )}
      <Doings detail={detail} />
      <Derived detail={detail} />
    </div>
  );
}

/** ``Release notes.`` for ``Release notes``, as the review's Markdown writes a reason. */
function sentence(text: string): string {
  return /[.!?]$/.test(text) ? text : `${text}.`;
}

function Reached({ node }: { node: ReviewImpacted }) {
  // A consumer's columns are its fields: a metric's measures, a view's dimensions
  const word = node.kind === 'consumer' ? 'Field' : 'Column';
  const columns = node.columns.length > 0 && (
    <span>{node.columns.length === 1 ? `${word} ` : `${word}s `}<span className="lp-identifier">{node.columns.join(', ')}</span></span>
  );
  if (node.reach === 'column') {
    return columns || null;
  }
  return (
    <>
      <div className="lp-reason" title={node.reason ?? undefined}>Model level{node.reason ? `: ${node.reason}` : ''}</div>
      {columns && <div>{columns}</div>}
    </>
  );
}

function Evidence({ node }: { node: ReviewImpacted }) {
  const sources = [...new Set(node.via.map((step) => shortRef(step.source)))];
  return (
    <>
      {node.origins.map((origin) => ORIGIN_LABELS[origin] ?? origin).join(', ')}
      {sources.length > 0 && <div className="lp-muted">from <span className="lp-identifier">{sources.join(', ')}</span>{node.viaMore > 0 ? ` and ${node.viaMore} more` : ''}</div>}
    </>
  );
}

interface ImpactTableProps {
  heading: string;
  // What the table is called to a screen reader: "Impacted models"
  label: string;
  nodes: ReviewImpacted[];
  actions: NodeActions;
}

function ImpactTable({ heading, label, nodes, actions }: ImpactTableProps) {
  return (
    <>
      <h3>{heading} ({nodes.length})</h3>
      <table className="lp-impact" aria-label={label}>
        <thead>
          <tr><th scope="col">Name</th><th scope="col">Reached</th><th scope="col">Confidence</th><th scope="col">Evidence</th><th scope="col">Owner</th></tr>
        </thead>
        <tbody>
          {nodes.map((node) => (
            <tr key={node.id} className={node.reach === 'column' ? 'lp-reach-column' : 'lp-reach-model'}>
              <th scope="row">
                <NodeName id={node.id} name={node.name} actions={actions} />
                {node.tool && node.subkind && <div className="lp-muted">{subkindLabel(node.subkind)}</div>}
                {/* A saved query's exports: the tables it writes change too */}
                {node.exports && node.exports.length > 0 && (
                  <div className="lp-muted">exports <span className="lp-identifier">{node.exports.join(', ')}</span></div>
                )}
                {/* A dbt exposure and the dashboard it names, as one row (task 9.8) */}
                {(node.sameAs ?? []).map((same) => (
                  <div key={same.id} className="lp-muted">{sameAsLabel(same)} <span className="lp-identifier">{same.name}</span></div>
                ))}
              </th>
              <td><Reached node={node} /></td>
              <td><ConfidenceMark confidence={node.confidence} /></td>
              <td><Evidence node={node} /></td>
              <td>{node.owner ?? <span className="lp-muted">No owner</span>}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </>
  );
}

/** What a row's other self is: "the dbt exposure", or "the Looker dashboard". */
function sameAsLabel(same: ReviewSameAs): string {
  if (!same.tool) {
    return `the dbt ${same.kind}`;
  }
  return `the ${toolLabel(same.tool)} ${subkindLabel(same.subkind) ?? same.kind}`;
}

function moreOf(shown: number, more: number): string {
  return shown > 0 && more > 0 ? ` and ${more} more` : '';
}

/** One task: what it has to do with the change, and why the link is as sure as it is. */
function TaskRow({ node, actions }: { node: ReviewImpacted; actions: NodeActions }) {
  const detail = node.pipeline;
  return (
    <tr className="lp-reach-model">
      <td className="lp-identifier">{detail?.pipeline}</td>
      <th scope="row">
        {rowWord(node)
          ? <span>{rowWord(node)} <NodeName id={node.id} name={node.name} actions={actions} /></span>
          : node.kind === 'pipeline'
            ? <span>The whole {wholeWord(node.tool, node.subkind)}</span>
            : <NodeName id={node.id} name={node.name} actions={actions} />}
        {detail && <Derived detail={detail} />}
      </th>
      <td>{detail && <Doings detail={detail} />}</td>
      <td><ConfidenceMark confidence={node.confidence} /></td>
      <td>
        {node.origins.map((origin) => ORIGIN_LABELS[origin] ?? origin).join(', ')}
        {node.file && <div className="lp-muted lp-identifier">{node.file}</div>}
        {detail?.notes.map((note) => <div key={note} className="lp-muted lp-reason" title={note}>{note}</div>)}
      </td>
      <td>{node.owner ?? <span className="lp-muted">No owner</span>}</td>
    </tr>
  );
}

/** The task IDs Cosmos should render for what a task runs. */
function Derived({ detail }: { detail: ImpactPipeline }) {
  if (detail.tasks.length === 0) {
    return null;
  }
  return (
    <div className="lp-muted">
      {DERIVED_TASKS}: <span className="lp-identifier">{detail.tasks.join(', ')}</span>{moreOf(detail.tasks.length, detail.tasksMore)}
    </div>
  );
}

/** What a task does that matters here: what it runs, how, what it runs after, what it loads, a
 * schedule's job, and when it runs: a cron whatever the row's subkind, as a workflow's job has its
 * workflow's (L2). */
function Doings({ detail }: { detail: ImpactPipeline }) {
  return (
    <>
      {detail.runs.length > 0 && (
        <div>{detail.how.join(', ') || 'Runs'}: <span className="lp-identifier">{detail.runs.join(', ')}</span>{moreOf(detail.runs.length, detail.runsMore)}</div>
      )}
      {detail.after.length > 0 && <div>Runs after <span className="lp-identifier">{detail.after.join(', ')}</span></div>}
      {detail.loads.length > 0 && (
        <div>Loads <span className="lp-identifier">{detail.loads.join(', ')}</span>{moreOf(detail.loads.length, detail.loadsMore)}</div>
      )}
      {detail.job
        ? <div>Job <span className="lp-identifier">{detail.job}</span>{detail.cron && <>, <span className="lp-identifier">{detail.cron}</span></>}</div>
        : detail.cron && <div>Cron <span className="lp-identifier">{detail.cron}</span></div>}
    </>
  );
}

/** ``other `` when a node of ``tool`` changed itself, which its part does not list again. */
function otherOf(result: ReviewResult, tool: string): string {
  return result.changedNodes.some((node) => node.tool === tool) ? 'other ' : '';
}

/** The tools in some reader summaries and rows, by name: a tool with rows and no reader too. */
function toolsOf(summaries: ReaderSummary[], nodes: ReviewImpacted[]): string[] {
  const tools = new Set([...summaries.map((s) => s.tool), ...nodes.map((n) => n.tool ?? '')]);
  tools.delete('');
  return [...tools].sort((a, b) => toolLabel(a).localeCompare(toolLabel(b)) || a.localeCompare(b));
}

/** How many of a reader's problems its part shows, as the review's Markdown does. */
export const PROBLEMS_SHOWN = 5;

/** What a reader could not use, which no unknown says: an annotation entry it ignored, a file it
 * could not parse (LP-gi7). The first few, then how many more. */
export function problemLines(summary: ReaderSummary | undefined): string[] {
  const problems = summary?.problems ?? [];
  return problems.length > PROBLEMS_SHOWN
    ? [...problems.slice(0, PROBLEMS_SHOWN), `and ${problems.length - PROBLEMS_SHOWN} more`]
    : problems;
}

function Problems({ summary }: { summary: ReaderSummary | undefined }) {
  const lines = problemLines(summary);
  if (lines.length === 0) {
    return null;
  }
  return (
    <>
      <p className="lp-muted">Problems:</p>
      <ul className="lp-problems">{lines.map((line, i) => <li key={i}>{line}</li>)}</ul>
    </>
  );
}

/** How many rows a tool has, in how many of its pipelines, for its heading. */
function counted(sorted: ReviewImpacted[]): string {
  return sorted.length === 0 ? '' : ` (${whatRows(sorted)} in ${groupsOf(sorted)})`;
}

/** A tool's tasks, sorted by pipeline, one row each. */
function TaskTable({ label, nodes, actions }: { label: string; nodes: ReviewImpacted[]; actions: NodeActions }) {
  const { group, row } = headings(nodes);
  return (
    <table className="lp-impact lp-impact-pipeline" aria-label={label}>
      <thead>
        <tr><th scope="col">{group}</th><th scope="col">{row}</th><th scope="col">What it has to do with this</th><th scope="col">Confidence</th><th scope="col">Evidence</th><th scope="col">Owner</th></tr>
      </thead>
      <tbody>
        {nodes.map((node) => <TaskRow key={node.id} node={node} actions={actions} />)}
      </tbody>
    </table>
  );
}

/** How many Databricks bundles a review names the target of, as the review's Markdown does. */
export const BUNDLES_SHOWN = 5;

/** Which target each Databricks bundle was read with, or why with none (design_next_phase section
 * 7.1, D-o). */
function Bundles({ bundles }: { bundles: ReaderBundle[] }) {
  const more = bundles.length - BUNDLES_SHOWN;
  return (
    <>
      {bundles.slice(0, BUNDLES_SHOWN).map((bundle) => (
        <p key={bundle.name} className="lp-muted">{bundleTarget(bundle.name, bundle.target, bundle.reason)}</p>
      ))}
      {more > 0 && <p className="lp-muted">...and {more} more {more === 1 ? 'bundle' : 'bundles'}.</p>}
    </>
  );
}

/** One tool's tasks, by pipeline; or why there are none. */
function PipelineTool({ tool, summary, nodes, other, actions }: {
  tool: string; summary: ReaderSummary | undefined; nodes: ReviewImpacted[]; other: string; actions: NodeActions;
}) {
  const name = toolLabel(tool);
  const files = `${fileWord(tool)} file`;
  const [, [one]] = inWords(tool, null);
  if (summary && !summary.analysed) {
    return (
      <>
        <h3>{name}</h3>
        <p className="lp-muted">Not analysed: {sentence(summary.reason ?? `the ${files}s were not read`)}</p>
        <Problems summary={summary} />
      </>
    );
  }
  const sorted = [...nodes].sort(compareRows);
  const checks = pullRequestOnly(tool, summary?.pullRequestOnly);
  return (
    <>
      <h3>{name}{counted(sorted)}</h3>
      {sorted.length === 0 && summary && !summary.pullRequestOnly?.runs && <p className="lp-muted">No {other}{one} in the {plural(summary.files, files)} read runs a changed or downstream node.</p>}
      {sorted.length > 0 && <TaskTable label={`Impacted ${name} ${listed(sorted)}`} nodes={sorted} actions={actions} />}
      {checks && <p className="lp-muted">{checks}</p>}
      <Bundles bundles={summary?.bundles ?? []} />
      {summary && summary.opaqueTasks > 0 && <p className="lp-muted">{notListed(tool, summary.opaqueTasks)}</p>}
      <Problems summary={summary} />
    </>
  );
}

function PipelinesSection({ result, actions }: { result: ReviewResult; actions: NodeActions }) {
  const summaries = result.pipelines ?? [];
  const nodes = result.impacted.filter((node) => PIPELINE_KINDS.includes(node.kind));
  const tools = toolsOf(summaries, nodes);
  if (tools.length === 0) {
    return null;
  }
  return (
    <section aria-labelledby="lp-pipelines">
      <h2 id="lp-pipelines">Pipelines</h2>
      {tools.map((tool) => (
        <PipelineTool key={tool} tool={tool} summary={summaries.find((s) => s.tool === tool)}
          nodes={nodes.filter((node) => node.tool === tool)} other={otherOf(result, tool)} actions={actions} />
      ))}
    </section>
  );
}

/** What loads the changed sources, by tool, each task with the sources it loads (design_next_phase
 * section 7.5, item 5). Shown when a source changed, or something loads one. */
function UpstreamSection({ result, actions }: { result: ReviewResult; actions: NodeActions }) {
  const nodes = result.upstream;
  if (nodes.length === 0 && !result.changedNodes.some((node) => node.kind === 'source')) {
    return null;
  }
  return (
    <section aria-labelledby="lp-upstream">
      <h2 id="lp-upstream">Upstream</h2>
      {nodes.length === 0 && <p className="lp-muted">No task read loads a changed source.</p>}
      {toolsOf([], nodes).map((tool) => {
        const found = nodes.filter((node) => node.tool === tool).sort(compareRows);
        const name = toolLabel(tool);
        return (
          <div key={tool}>
            <h3>{name}{counted(found)}</h3>
            <TaskTable label={`${name} ${listed(found)} that load a changed source`} nodes={found} actions={actions} />
          </div>
        );
      })}
    </section>
  );
}

/** What reads the changed nodes from outside dbt, by tool, with the fields of each that break.
 * Shown when a reader of consumers is turned on, or something declares a consumer. */
function ConsumersSection({ result, actions }: { result: ReviewResult; actions: NodeActions }) {
  const summaries = (result.consumers ?? []).filter((s) => !DBT_TOOLS.has(s.tool));
  const nodes = result.impacted.filter((node) => node.kind === 'consumer' && !DBT_TOOLS.has(node.tool ?? ''));
  const tools = toolsOf(summaries, nodes);
  if (tools.length === 0) {
    return null;
  }
  return (
    <section aria-labelledby="lp-consumers">
      <h2 id="lp-consumers">Consumers</h2>
      {tools.map((tool) => {
        const found = nodes.filter((node) => node.tool === tool);
        const summary = summaries.find((s) => s.tool === tool);
        if (summary && !summary.analysed) {
          return (
            <div key={tool}>
              <h3>{toolLabel(tool)}</h3>
              <p className="lp-muted">Not analysed: {sentence(summary.reason ?? 'its files were not read')}</p>
              <Problems summary={summary} />
            </div>
          );
        }
        const unlinked = summary?.unlinked ?? 0;
        return (
          <div key={tool}>
            {found.length > 0
              ? (
                <>
                  <ImpactTable heading={toolLabel(tool)} label={`Impacted ${toolLabel(tool)} consumers`} nodes={found} actions={actions} />
                  {boundaryOf(tool) && <p className="lp-muted">{boundaryOf(tool)}</p>}
                </>
              )
              : (
                <>
                  <h3>{toolLabel(tool)}</h3>
                  <p className="lp-muted">No {otherOf(result, tool)}consumer in the {plural(summary?.files ?? 0, 'file')} read uses a changed or downstream node.</p>
                </>
              )}
            {unlinked > 0 && <p className="lp-muted">{unlinkedText(unlinked)}</p>}
            <Problems summary={summary} />
          </div>
        );
      })}
    </section>
  );
}

/** The consumers a reader found that read nothing of this dbt project (task 9.3). */
export function unlinkedText(count: number): string {
  return count === 1
    ? '1 consumer reads only tables outside this dbt project, so it is not listed.'
    : `${count} consumers read only tables outside this dbt project, so they are not listed.`;
}

function DownstreamSection({ result, actions }: { result: ReviewResult; actions: NodeActions }) {
  const semantic = result.impacted.filter((node) => node.kind === 'consumer' && DBT_TOOLS.has(node.tool ?? ''));
  return (
    <section aria-labelledby="lp-downstream">
      <h2 id="lp-downstream">Downstream impact</h2>
      {result.impacted.length === 0 && <p className="lp-muted">Nothing is known to be downstream of the changed nodes.</p>}
      {DBT_ORDER.map((kind) => {
        const nodes = result.impacted.filter((node) => node.kind === kind);
        const heading = KIND_HEADINGS[kind] ?? kind;
        return nodes.length > 0
          ? <ImpactTable key={kind} heading={heading} label={`Impacted ${heading.toLowerCase()}`} nodes={nodes} actions={actions} />
          : null;
      })}
      {semantic.length > 0 && <ImpactTable heading="Semantic layer" label="Impacted semantic layer" nodes={semantic} actions={actions} />}
    </section>
  );
}

function OwnersSection({ result }: { result: ReviewResult }) {
  if (result.owners.length === 0) {
    return null;
  }
  const names = new Map(result.impacted.map((node) => [node.id, node.name]));
  return (
    <section aria-labelledby="lp-owners">
      <h2 id="lp-owners">Owners</h2>
      <dl className="lp-owners">
        {result.owners.map((group) => (
          <div key={group.owner ?? ''}>
            <dt>{group.owner ?? <span className="lp-muted">No owner</span>}</dt>
            <dd className="lp-identifier">{group.nodes.map((id) => names.get(id) ?? id).join(', ')}</dd>
          </div>
        ))}
      </dl>
    </section>
  );
}

/** The unknowns by tool, as the review's Markdown groups them. A review's unknowns are about a
 * node, a column or a changed file: a pipeline's, task's or consumer's ID starts with its tool,
 * and anything else, such as a path with a colon in it, is dbt's. dbt first. */
export function unknownGroups(result: ReviewResult): [string, Unknown[]][] {
  const tools = new Set([
    ...[...(result.pipelines ?? []), ...(result.consumers ?? [])].map((s) => s.tool),
    ...[...result.impacted, ...result.upstream].map((n) => n.tool ?? ''),
  ]);
  const groups = new Map<string, Unknown[]>();
  for (const unknown of result.unknowns) {
    const tool = toolOfId(unknown.subject);
    const name = tool !== undefined && (isKnownTool(tool) || tools.has(tool)) ? toolLabel(tool) : 'dbt';
    groups.set(name, [...(groups.get(name) ?? []), unknown]);
  }
  return [...groups].sort((a, b) => Number(b[0] === 'dbt') - Number(a[0] === 'dbt') || a[0].localeCompare(b[0]));
}

function UnknownList({ unknowns }: { unknowns: Unknown[] }) {
  return (
    <ul className="lp-unknowns">
      {unknowns.map((unknown) => (
        <li key={`${unknown.subject}|${unknown.reference}|${unknown.reason}`}>
          <span className="lp-identifier">{shortRef(unknown.subject)}</span>
          <span className="lp-muted"> {unknown.reference}</span>
          <div>{unknown.reason}</div>
        </li>
      ))}
    </ul>
  );
}

function UnknownsSection({ result }: { result: ReviewResult }) {
  const groups = unknownGroups(result);
  return (
    <section aria-labelledby="lp-unknowns">
      <h2 id="lp-unknowns">Unknowns ({result.unknowns.length})</h2>
      {result.unknowns.length === 0 && <p className="lp-muted">Nothing on the way down could not be checked.</p>}
      {groups.length === 1 && <UnknownList unknowns={groups[0][1]} />}
      {groups.length > 1 && groups.map(([name, unknowns]) => (
        <div key={name}>
          <h3>{name} ({unknowns.length})</h3>
          <UnknownList unknowns={unknowns} />
        </div>
      ))}
    </section>
  );
}

function OtherFiles({ result }: { result: ReviewResult }) {
  const total = result.otherFiles.length + result.outsideWorkspace;
  if (total === 0) {
    return null;
  }
  return (
    <details className="lp-other">
      <summary>Other changed files ({total})</summary>
      <ul>
        {result.otherFiles.map((file) => <li key={file.path}><span className="lp-identifier">{file.path}</span> <span className="lp-muted">{file.status}</span></li>)}
        {result.outsideWorkspace > 0 && <li className="lp-muted">{plural(result.outsideWorkspace, 'file')} outside the workspace</li>}
      </ul>
    </details>
  );
}

function headline(result: ReviewResult): string {
  const { summary } = result;
  const impacted = Object.values(summary.impacted).reduce((sum, count) => sum + count, 0);
  return [
    plural(summary.changedNodes, 'changed node'),
    plural(summary.changedColumns, 'changed column'),
    impacted === 0 ? 'nothing downstream' : `${impacted} impacted, ${summary.impactedByColumn} of them traced by column`,
    ...(result.upstream.length > 0 ? [`${result.upstream.length} upstream`] : []),
    plural(summary.unknowns, 'unknown'),
  ].join(', ');
}

function nothingChanged(result: ReviewResult): boolean {
  return result.summary.changedFiles === 0 && result.outsideWorkspace === 0;
}

const FAILURE_ACTIONS: Partial<Record<ReviewProblem, 'manageTrust' | 'pickBase'>> = {
  restricted: 'manageTrust', no_base: 'pickBase', too_many_files: 'pickBase',
};

export default function ReviewApp({ transport }: { transport: ReviewTransport }) {
  const [project, setProject] = useState<{ name: string; root: string } | null>(null);
  const [trusted, setTrusted] = useState(false);
  const [running, setRunning] = useState(true);
  const [result, setResult] = useState<ReviewResult | null>(null);
  const [failure, setFailure] = useState<{ problem: ReviewProblem; message: string } | null>(null);
  const [copied, setCopied] = useState(false);
  const [announcement, setAnnouncement] = useState('');
  const copiedTimer = useRef<ReturnType<typeof setTimeout>>(undefined);

  useEffect(() => {
    const stop = transport.onMessage((message: ReviewHostMessage) => {
      switch (message.type) {
        case 'init':
          setProject(message.project);
          setTrusted(message.trusted);
          break;
        case 'reviewStarted':
          setRunning(true);
          break;
        case 'reviewResult':
          setRunning(false);
          setResult(message.result);
          setFailure(null);
          setAnnouncement(headline(message.result));
          break;
        case 'reviewFailed':
          setRunning(false);
          setResult(null);
          setFailure({ problem: message.problem, message: message.message });
          break;
        case 'copied':
          setCopied(true);
          setAnnouncement('Copied the review as Markdown');
          clearTimeout(copiedTimer.current);
          copiedTimer.current = setTimeout(() => setCopied(false), COPIED_MS);
          break;
      }
    });
    transport.send({ type: 'ready' });
    return () => {
      stop();
      clearTimeout(copiedTimer.current);
    };
  }, [transport]);

  const actions: NodeActions = {
    locations: result?.locations ?? {},
    onOpen: (location) => transport.send({ type: 'openFile', location }),
    onGraph: (id) => transport.send({ type: 'showInGraph', id }),
  };
  const failureAction = failure && FAILURE_ACTIONS[failure.problem];
  const base = result?.base;

  return (
    <div className="lp-review">
      <header className="lp-review-header">
        <div className="lp-review-title">
          <h1><GitCompare size={16} aria-hidden="true" /> Change impact{project ? `: ${project.name}` : ''}</h1>
          {base?.ref && base.commit && (
            <p className="lp-muted">
              Compared with the merge-base of HEAD and <span className="lp-identifier">{base.ref}</span> (<span className="lp-identifier">{base.commit.slice(0, 12)}</span>)
            </p>
          )}
        </div>
        <div className="lp-review-actions">
          <button type="button" onClick={() => transport.send({ type: 'pickBase' })}>Change base</button>
          <button type="button" onClick={() => transport.send({ type: 'refresh' })} disabled={running}>
            <RefreshCw size={14} aria-hidden="true" className={running ? 'lp-spin' : undefined} /> Refresh
          </button>
          <button type="button" className="lp-primary" disabled={!result} onClick={() => transport.send({ type: 'copyMarkdown' })}>
            {copied ? <Check size={14} aria-hidden="true" /> : <Copy size={14} aria-hidden="true" />}
            {copied ? 'Copied' : 'Copy as Markdown'}
          </button>
        </div>
      </header>

      <main className="lp-review-body">
        {!result && !failure && (
          <p className="lp-muted" role="status"><Loader2 size={14} className="lp-spin" aria-hidden="true" /> Working out what changed…</p>
        )}
        {failure && (
          <div className="lp-review-failure" role="alert">
            <p>{failure.message}</p>
            {failureAction === 'manageTrust' && <button type="button" onClick={() => transport.send({ type: 'manageTrust' })}>Manage Workspace Trust</button>}
            {failureAction === 'pickBase' && <button type="button" onClick={() => transport.send({ type: 'pickBase' })}>Choose a base</button>}
          </div>
        )}
        {result && nothingChanged(result) && (
          <p className="lp-review-empty">Nothing differs from this base. Commit or change a file, or choose another base.</p>
        )}
        {result && !nothingChanged(result) && (
          <>
            <p className="lp-review-headline">{headline(result)}.</p>
            {result.summary.staleNodes > 0 && (
              <div className="lp-review-stale" role="status">
                <p>
                  {result.summary.staleNodes === 1 ? 'A changed model is' : `${result.summary.staleNodes} changed models are`} newer than the manifest, so column changes are unknown and impact is at model level.
                </p>
                {trusted && <button type="button" onClick={() => transport.send({ type: 'runCompile' })}>Run dbt compile</button>}
              </div>
            )}
            {result.notes.map((note) => <p key={note} className="lp-review-note">{note}</p>)}
            <ChangedSection nodes={result.changedNodes} actions={actions} />
            <DownstreamSection result={result} actions={actions} />
            <PipelinesSection result={result} actions={actions} />
            <ConsumersSection result={result} actions={actions} />
            <UpstreamSection result={result} actions={actions} />
            <OwnersSection result={result} />
            <UnknownsSection result={result} />
            <OtherFiles result={result} />
          </>
        )}
      </main>
      <div className="lp-visually-hidden" aria-live="polite">{announcement}</div>
    </div>
  );
}
