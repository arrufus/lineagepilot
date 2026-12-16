// What a change to the selected node or column reaches (task 3.2), ported from the dashboard's
// ImpactAnalysis. The old risk levels, recommendations and "proceed" button rested on
// unmeasured heuristics (review finding F13) and are gone: this shows lineage/impact as it is,
// with each node's confidence, the columns hit, why a model was reached at model level, and the
// unknowns.

import { ExternalLink, Loader2, Target, TriangleAlert, X } from 'lucide-react';

import { pullRequestOnly } from '../../../src/kinds';
import type { ImpactedNode, ImpactResult, Location, NodeKind } from '../../../src/protocol';
import { CONFIDENCE_LABELS, KIND_LABELS, kindKey, kindLabel, plural, toolLabel } from '../labels';

export interface ImpactPanelProps {
  name: string;
  result: ImpactResult | null;
  error: string | null;
  onClose(): void;
  onOpen(location: Location): void;
  onFocus(id: string): void;
}

// dbt's kinds, then what runs them, then what reads them (design_next_phase section 7.5)
const ORDER: NodeKind[] = ['model', 'snapshot', 'seed', 'source', 'exposure', 'task', 'pipeline', 'consumer'];

interface Group {
  key: string;
  // ``model``, ``Airflow task``: each tool's apart
  label: string;
  nodes: ImpactedNode[];
}

function rank(node: ImpactedNode): number {
  const index = ORDER.indexOf(node.kind);
  return index < 0 ? ORDER.length : index;
}

export function groups(nodes: ImpactedNode[]): Group[] {
  const byKey = new Map<string, ImpactedNode[]>();
  for (const node of nodes) {
    const key = kindKey(node);
    byKey.set(key, [...(byKey.get(key) ?? []), node]);
  }
  return [...byKey.entries()]
    .map(([key, found]) => ({ key, label: kindLabel({ kind: found[0].kind, tool: found[0].tool }), nodes: found }))
    .sort((a, b) => rank(a.nodes[0]) - rank(b.nodes[0])
      || toolLabel(a.nodes[0].tool).localeCompare(toolLabel(b.nodes[0].tool)) || a.key.localeCompare(b.key));
}

export default function ImpactPanel({ name, result, error, onClose, onOpen, onFocus }: ImpactPanelProps) {
  const checks = pullRequestOnly(null, result?.pullRequestOnly);
  return (
    <aside className="lp-side" aria-label={`Impact of changing ${name}`}>
      <header>
        <div>
          <h2><Target size={16} aria-hidden="true" /> Impact of {name}</h2>
          <div className="lp-muted">Everything downstream that a change could reach</div>
        </div>
        <button type="button" className="lp-icon-button" onClick={() => onClose()} aria-label="Close impact" title="Close">
          <X size={16} aria-hidden="true" />
        </button>
      </header>
      {error && <p className="lp-error" role="alert">{error}</p>}
      {!result && !error && <p className="lp-muted" role="status"><Loader2 size={14} className="lp-spin" aria-hidden="true" /> Working out the impact…</p>}
      {result && (
        <>
          <section aria-label="Summary">
            <div className="lp-cards">
              {Object.entries(result.counts).map(([kind, count]) => (
                <div key={kind} className="lp-card">
                  <div className="lp-card-value">{count}</div>
                  <div className="lp-muted">{KIND_LABELS[kind as NodeKind] ?? kind}{count === 1 ? '' : 's'}</div>
                </div>
              ))}
              {result.nodes.length === 0 && <p>Nothing downstream.</p>}
            </div>
            {checks && <p className="lp-muted">{checks}</p>}
            {result.truncated && <p className="lp-muted">Stopped at the depth limit: there is more downstream.</p>}
            {result.columnLineage === 'computing' && (
              <p className="lp-muted">Column lineage is still being computed, so some models are reached at model level.</p>
            )}
          </section>
          {groups(result.nodes).map(({ key, label, nodes }) => (
            <section key={key} aria-label={`Impacted ${label}s`}>
              <h3>{plural(nodes.length, label)}</h3>
              <ul className="lp-list">
                {nodes.map((hit) => (
                  <li key={hit.id}>
                    <button type="button" className="lp-link" onClick={() => onFocus(hit.id)}>{hit.name}</button>
                    {hit.location && (
                      <button type="button" className="lp-icon-button lp-inline" aria-label={`Open ${hit.name}`}
                        title="Open" onClick={() => onOpen(hit.location!)}>
                        <ExternalLink size={13} aria-hidden="true" />
                      </button>
                    )}
                    <span className="lp-muted">
                      {[plural(hit.depth, 'step'), CONFIDENCE_LABELS[hit.confidence], `${hit.granularity} level`, hit.owner ? `owner ${hit.owner}` : null]
                        .filter(Boolean).join(' · ')}
                    </span>
                    {hit.columns.length > 0 && (
                      <div className="lp-columns">{hit.columns.map((c) => c.split('#').pop()).join(', ')}</div>
                    )}
                    {hit.reason && <div className="lp-muted">{hit.reason}</div>}
                  </li>
                ))}
              </ul>
            </section>
          ))}
          {result.unknowns.length > 0 && (
            <section aria-label="Unknowns">
              <h3><TriangleAlert size={14} aria-hidden="true" /> Unknowns ({result.unknowns.length})</h3>
              <ul className="lp-list">
                {result.unknowns.map((u) => (
                  <li key={`${u.subject}|${u.reference}`}><strong>{u.subject.split('.').pop()}</strong>: {u.reference} <span className="lp-muted">{u.reason}</span></li>
                ))}
              </ul>
            </section>
          )}
        </>
      )}
    </aside>
  );
}
