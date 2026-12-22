export const short = (id) => id?.slice(0, 8);
export const label = (s) => s?.replaceAll("_", " ");
export function format(key, n) {
  if (n == null) return "—";
  if (key === "duration_ms")
    return `${(n / 1000).toLocaleString("en-US", { maximumFractionDigits: 3 })} s`;
  if (key.endsWith("_bytes")) {
    const i = Math.min(3, Math.floor(Math.log10(Math.max(1, Math.abs(n))) / 3));
    return `${Number((n / 1000 ** i).toFixed(2))} ${["B", "KB", "MB", "GB"][i]}`;
  }
  return n.toLocaleString("en-US");
}
export function archive(data) {
  return Object.entries(data).map(([id, row]) => {
    const passed = id === "r003",
      variant = id === "r004";
    return {
      ...row,
      id,
      archived: true,
      benchmark: "sessionize",
      name: "Local calibration",
      title: {
        r003: "Session baseline",
        r004: "Early session cap",
        r001: "Initial baseline",
      }[id],
      execution: passed ? "succeeded" : "failed",
      correctness: passed ? "passed" : "unavailable",
      metrics: passed ? "complete" : "partial",
      source_revision: id === "r001" ? "52bde23" : "3b99ec3",
      parent_id: variant ? "r003" : null,
      snapshot: { name: "events-v1-standard-42-128" },
      settings: {
        "session.cap.position": variant ? "before_window" : "after_window",
        "spark.sql.shuffle.partitions": 32,
      },
      note: {
        r003: "All 2,000,000 session summaries matched the reference. The cap retained 25,250,000 events.",
        r004: "Executor heartbeat loss and shuffle fetch failures. Measurements include retries and interruptions. The predicted 50% spill reduction remains inconclusive.",
        r001: "Analysis failed because unix_millis rejected TIMESTAMP_NTZ.",
      }[id],
    };
  });
}
export function eligibility(run, comparison) {
  if (run.archived || !run.parent_id) return "Reference only";
  if (
    run.execution !== "succeeded" ||
    run.correctness !== "passed" ||
    run.metrics !== "complete"
  )
    return "Requires successful execution, verified output and complete measurements";
  if (comparison.verdict !== "supported")
    return "Prediction lacks comparable supporting evidence";
  return "Candidate for human review";
}
