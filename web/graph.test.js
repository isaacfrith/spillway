import { test } from "node:test";
import assert from "node:assert/strict";
import { diagram, ranked } from "./graph.js";

test("collapsed paths retain both join inputs without inventing stage links", () => {
  const nodes = [
    "Scan",
    "Project",
    "Range",
    "BroadcastHashJoin",
    "WriteFiles",
  ].map((name, id) => ({ id, name }));
  const plan = {
    nodes,
    edges: [
      [0, 1],
      [1, 3],
      [2, 3],
      [3, 4],
    ],
  };
  const g = diagram(plan, false);
  assert.equal(g.nodes.length, 4);
  assert.deepEqual(g.edges.map((e) => `${e.v}:${e.w}`).sort(), [
    "0:3",
    "2:3",
    "3:4",
  ]);
  assert.equal(diagram(plan, true).nodes.length, 5);
  assert.equal(
    diagram({ ...plan, edges: [...plan.edges, [4, 0]] }, true),
    null,
  );
});
test("stage rankings preserve zero, exclude unknowns and separate reads from writes", () => {
  const rows = [
    { shuffleReadBytes: 0 },
    { shuffleWriteBytes: 75 },
    { shuffleReadBytes: 21 },
  ];
  assert.deepEqual(
    ranked(rows, "read").map((r) => r.value),
    [21, 0],
  );
  assert.deepEqual(
    ranked(rows, "write").map((r) => r.value),
    [75],
  );
  assert.deepEqual(ranked(rows, "spill"), []);
});
