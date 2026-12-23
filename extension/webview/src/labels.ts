// Words for what the graph shows: node kinds, confidence, transformations, and the accessible
// labels screen readers announce for each node (task 3.4).

import { kindLabel } from '../../src/kinds';
import type { Confidence, GraphEdge, GraphNode } from '../../src/protocol';

// What kinds and tools are called is shared with the tree views (task 7.6)
export { KIND_LABELS, kindKey, kindLabel, toolLabel } from '../../src/kinds';

export const CONFIDENCE_LABELS: Record<Confidence, string> = {
  declared: 'declared',
  inferred: 'inferred',
  heuristic: 'heuristic',
  observed: 'observed',
};

// The confidences, the strongest first, as the core orders them (D-11, LP-sn4): a record of a run
// is below what a definition declares, and above what parsing derives
export const CONFIDENCE_ORDER: readonly Confidence[] = ['declared', 'observed', 'inferred', 'heuristic'];

// The line each is drawn with, in the graph's edges, its legend and the review's rows, so the line
// carries the meaning and not only the colour. styles.css and theme.css draw them: a test checks
export const CONFIDENCE_LINES: Record<Confidence, string> = {
  declared: 'solid',
  observed: 'dash-dot',
  inferred: 'dashed',
  heuristic: 'dotted',
};

/** What screen readers are told the lines of the graph's edges mean. */
export function edgeLinesLabel(): string {
  const [first, ...rest] = CONFIDENCE_ORDER;
  const line = CONFIDENCE_LINES[first];
  const others = rest.map((c) => `${CONFIDENCE_LINES[c]} ${CONFIDENCE_LABELS[c]}`);
  return `${line[0].toUpperCase()}${line.slice(1)} edges are ${CONFIDENCE_LABELS[first]}, ${others.join(', ')}.`;
}

/** sqlglot's expression kinds, as the column view shows them. */
export function transformationLabel(transformation: string | null | undefined): string | null {
  if (!transformation) {
    return null;
  }
  return transformation.replace(/_/g, ' ');
}

export function plural(count: number, one: string, many = `${one}s`): string {
  return `${count} ${count === 1 ? one : many}`;
}

/** What a screen reader announces for a node. */
export function nodeLabel(node: GraphNode, upstream: number, downstream: number): string {
  const parts = [`${kindLabel(node)} ${node.name}`];
  if (node.side === 'root') {
    parts.push('the focus of this view');
  } else {
    parts.push(`${node.side}, ${plural(node.depth, 'step')} away`);
  }
  parts.push(`${upstream} upstream, ${downstream} downstream`);
  if (node.pii) {
    parts.push('has PII indicators');
  }
  if (node.columnLineage === 'unknown') {
    parts.push('column lineage unknown');
  }
  return parts.join(', ');
}

export function edgeLabel(edge: GraphEdge): string {
  const how = transformationLabel(edge.transformation);
  return [how, CONFIDENCE_LABELS[edge.confidence]].filter(Boolean).join(' · ');
}
