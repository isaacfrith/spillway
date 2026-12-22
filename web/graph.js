import { graphlib, layout } from "@dagrejs/dagre";

export const width = 166,
  height = 64;
export const stageKey = (s) => `${s.stage}.${s.attempt}`;
export const signals = {
  time: { label: "Elapsed time", value: (s) => s.end - s.start },
  read: { label: "Shuffle read", value: (s) => s.shuffleReadBytes },
  write: { label: "Shuffle write", value: (s) => s.shuffleWriteBytes },
  spill: { label: "Disk spill", value: (s) => s.diskBytesSpilled },
};
export function ranked(stages, signal) {
  const { value } = signals[signal];
  return stages
    .map((s) => ({ stage: s, value: value(s) }))
    .filter((x) => Number.isFinite(x.value))
    .sort((a, b) => b.value - a.value);
}

export function diagram(plan, full) {
  const g = new graphlib.Graph();
  g.setGraph({
    rankdir: "TB",
    nodesep: 28,
    ranksep: 28,
    marginx: 6,
    marginy: 6,
  });
  g.setDefaultEdgeLabel(() => ({}));
  for (const op of plan.nodes) g.setNode(String(op.id), { width, height, op });
  for (const [a, b] of plan.edges) g.setEdge(String(a), String(b));
  if (!graphlib.alg.isAcyclic(g)) return null;
  if (!full) {
    const pass = new Set(["Project", "ColumnarToRow", "AQEShuffleRead"]);
    for (const key of g.nodes()) {
      const prev = g.predecessors(key),
        next = g.successors(key);
      if (
        prev.length === 1 &&
        next.length === 1 &&
        pass.has(g.node(key).op.name)
      ) {
        g.setEdge(prev[0], next[0]);
        g.removeNode(key);
      }
    }
  }
  layout(g);
  return {
    size: g.graph(),
    nodes: graphlib.alg.topsort(g).map((id) => g.node(id)),
    edges: g.edges().map((e) => ({ ...e, points: g.edge(e).points })),
  };
}
