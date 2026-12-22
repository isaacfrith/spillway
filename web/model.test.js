import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { archive, format, eligibility } from "./model.js";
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
