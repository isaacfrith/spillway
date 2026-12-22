export const short = (id) => id?.slice(0, 8);
export const jobNames = {
  join: "Adaptive broadcast join",
  sessionize: "Session summaries",
  files: "Small Parquet files",
};
export const jobTitle = (r) =>
  r.job_name ? `${r.job_name} · v${r.job_version}` : jobNames[r.benchmark];
export const dataset = (r) => r.snapshot_name || r.snapshot?.name;
export function observed(group) {
  const { runs, latest } = group;
  const first = runs.find((r) => !r.parent_id);
  if (!first || !verified(first) || !verified(latest)) return [];
  const key =
    { sessionize: "disk_spill_bytes", files: "output_files" }[
      latest.benchmark
    ] || "duration_ms";
  const title = {
    duration_ms: "Duration",
    output_files: "Output files",
    disk_spill_bytes: "Disk spill",
  }[key];
  const records = first === latest ? [first] : [first, latest];
  if (records.some((r) => !Number.isFinite(r[key]))) return [];
  const max = Math.max(1, ...records.map((r) => r[key]));
  return records.map((r) => ({
    title,
    name: r.title,
    value: format(key, r[key]),
    width: (100 * r[key]) / max,
  }));
}
export function experiments(rows) {
  const groups = new Map();
  for (const r of rows) {
    if (!groups.has(r.experiment_id)) groups.set(r.experiment_id, []);
    groups.get(r.experiment_id).push(r);
  }
  return [...groups.values()].map((group) => {
    let variants = 0;
    const runs = group.reverse().map((r) => ({
      ...r,
      title: r.parent_id ? `Variant ${++variants}` : "Baseline",
    }));
    const states = runs.map((r) => r.execution);
    const status = states.some((s) =>
      ["running", "queued", "submitting"].includes(s),
    )
      ? "In progress"
      : states.includes("proposed")
        ? "Awaiting approval"
        : runs.every(verified)
          ? "Completed"
          : runs.some(
                (r) =>
                  r.execution !== "succeeded" || r.correctness === "failed",
              )
            ? "Needs attention"
            : "Check results";
    return { runs, status, variants, latest: runs.at(-1) };
  });
}
export function verified(r) {
  return (
    r.execution === "succeeded" &&
    r.correctness === "passed" &&
    r.metrics === "complete"
  );
}
export function changeText(r, parent) {
  const k = r.changed_key;
  if (!k) return r.parent_id ? "Changed settings" : "Original settings";
  const broadcast = k.endsWith("autoBroadcastJoinThreshold");
  const value = (n) =>
    broadcast ? (n === -1 ? "off" : `${n / 1048576} MiB`) : label(String(n));
  const name = broadcast
    ? "Broadcast limit"
    : {
        "spark.sql.shuffle.partitions": "Shuffle partitions",
        "session.cap.position": "Session cap",
        "output.partitions": "Output partitions",
      }[k] || k;
  return `${name}: ${parent ? value(parent.settings[k]) + " → " : ""}${value(r.settings[k])}`;
}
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
