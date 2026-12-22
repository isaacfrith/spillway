import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import {
  archive,
  format,
  eligibility,
  experiments,
  changeText,
  observed,
} from "./model.js";
test("directory shows verified measurements only and preserves zero", () => {
  const base = {
    id: "a",
    benchmark: "files",
    execution: "succeeded",
    correctness: "passed",
    metrics: "complete",
    output_files: 16,
  };
  const group = experiments([
    { ...base, id: "b", parent_id: "a", output_files: 0 },
    base,
  ])[0];
  assert.deepEqual(
    observed(group).map((r) => r.width),
    [100, 0],
  );
  group.latest.output_files = null;
  assert.deepEqual(observed(group), []);
  group.latest.output_files = 8;
  group.latest.correctness = "failed";
  assert.deepEqual(observed(group), []);
});
test("same names stay separate and variants follow their baseline", () => {
  const base = {
    id: "a",
    experiment_id: "one",
    name: "demo",
    settings: { "spark.sql.shuffle.partitions": 32 },
    execution: "succeeded",
    correctness: "passed",
    metrics: "complete",
  };
  const child = {
    ...base,
    id: "b",
    parent_id: "a",
    changed_key: "spark.sql.shuffle.partitions",
    settings: { "spark.sql.shuffle.partitions": 64 },
    execution: "proposed",
  };
  const groups = experiments([
    child,
    { ...base, experiment_id: "two", id: "c" },
    base,
  ]);
  assert.equal(groups.length, 2);
  assert.equal(groups[0].status, "Awaiting approval");
  assert.equal(groups[1].status, "Completed");
  assert.deepEqual(
    groups[0].runs.map((r) => r.title),
    ["Baseline", "Variant 1"],
  );
  assert.equal(changeText(child, base), "Shuffle partitions: 32 → 64");
});
test("unknown, zero and negative deltas remain distinct", () => {
  assert.equal(format("duration_ms", null), "—");
  assert.equal(format("disk_spill_bytes", 0), "0 B");
  assert.equal(format("disk_spill_bytes", -1500000), "-1.5 MB");
});
test("historical runs cannot be promoted", () => {
  const rows = archive(JSON.parse(readFileSync("calibration.json")));
  assert.equal(
    rows.find((r) => r.id === "r003").summary.metrics.disk_spill_bytes,
    1542270370,
  );
  assert.ok(
    rows.every(
      (r) => eligibility(r, { verdict: "supported" }) === "Reference only",
    ),
  );
});
test("qualified comparisons are withheld from review", () => {
  const row = {
    parent_id: "a",
    execution: "succeeded",
    correctness: "passed",
    metrics: "complete",
  };
  assert.equal(
    eligibility(row, { verdict: "supported" }),
    "Candidate for human review",
  );
  assert.notEqual(
    eligibility(row, { verdict: "inconclusive" }),
    "Candidate for human review",
  );
});
