import React, { useMemo, useState } from "react";
import {
  Database,
  GitMerge,
  Shuffle,
  ArrowDownWideNarrow,
  Layers,
  FileOutput,
  Filter,
} from "lucide-react";
import { diagram, signals, ranked, stageKey, width, height } from "./graph";
import { format } from "./model";
import "./graph.css";

const info = {
  Scan: [
    "Read files",
    Database,
    "Spark reads the source files. File count, size and the columns selected can affect scan work.",
  ],
  Range: [
    "Generate rows",
    Database,
    "Spark creates a sequence of numbers in parallel.",
  ],
  Filter: [
    "Filter rows",
    Filter,
    "Discard rows that do not match the condition. Filtering early can reduce later shuffle traffic.",
  ],
  Exchange: [
    "Shuffle",
    Shuffle,
    "Spark redistributes rows by partition. Writing and fetching blocks can involve disk and network I/O.",
  ],
  AQEShuffleRead: [
    "Adaptive read",
    Shuffle,
    "Spark uses runtime statistics to decide how to read shuffle partitions.",
  ],
  Sort: [
    "Sort rows",
    ArrowDownWideNarrow,
    "Ordering records takes CPU and memory. Large partitions can spill to disk.",
  ],
  SortMergeJoin: [
    "Sort-merge join",
    GitMerge,
    "Spark merges rows with matching keys from ordered inputs. Check upstream sorts and shuffle volume.",
  ],
  BroadcastHashJoin: [
    "Broadcast join",
    GitMerge,
    "Each executor probes a local hash table for matches. This can avoid sorting, at the cost of holding a copy in memory.",
  ],
  BroadcastExchange: [
    "Broadcast",
    Shuffle,
    "Spark collects the smaller input and distributes a copy to executors. Check collection time and data size.",
  ],
  HashAggregate: [
    "Aggregate",
    Layers,
    "Spark combines rows by key in memory. Many distinct keys increase memory demand.",
  ],
  WriteFiles: [
    "Write files",
    FileOutput,
    "Spark writes output partitions. Too many small files can increase write and commit overhead.",
  ],
  Execute: [
    "Execute",
    FileOutput,
    "Spark runs the SQL command. For writes, inspect file counts and commit time.",
  ],
  Project: [
    "Select columns",
    Layers,
    "Spark computes expressions and selects the columns needed downstream.",
  ],
  ColumnarToRow: [
    "To rows",
    Layers,
    "Spark converts column batches into individual rows for downstream work.",
  ],
  AdaptiveSparkPlan: [
    "Adaptive plan",
    Layers,
    "Spark can revise the physical plan using statistics gathered during execution.",
  ],
  Window: [
    "Window",
    Layers,
    "Spark evaluates rows within a partition. Large groups may require sorting and buffering.",
  ],
};
const describe = (op) =>
  info[op.name] || [
    op.name,
    Layers,
    "Inspect the recorded Spark metrics below.",
  ];
const metric = (key, n) =>
  key === "time" ? `${n.toLocaleString()} ms` : format("size_bytes", n);
function subtitle(op) {
  for (const [key, unit] of [
    ["number of output rows", "rows"],
    ["shuffle records written", "rows out"],
    ["number of written files", "files"],
    ["number of partitions", "partitions"],
  ]) {
    const value = op.metrics.find(([k]) => k === key)?.[1];
    if (value) return `${value} ${unit}`;
  }
  return op.stages.length ? `Stage ${op.stages.join(", ")}` : op.name;
}

function MapView({ plan, other, stages }) {
  const [full, expand] = useState(false),
    [chosen, pick] = useState(null),
    [signal, change] = useState("time"),
    [focus, highlight] = useState(null);
  const graph = useMemo(() => diagram(plan, full), [plan, full]);
  if (!graph) return <p>Invalid SQL graph. Connections are unavailable.</p>;
  const changed = (op) =>
    other && !other.some((g) => g.nodes.some((n) => n.name === op.name));
  const op =
    graph.nodes.find((n) => n.op.id === chosen)?.op ||
    graph.nodes.find((n) => n.op.name.endsWith("Join"))?.op ||
    graph.nodes[0].op;
  const [title, , explanation] = describe(op);
  const order = ranked(stages, signal),
    peak = order[0]?.value;
  const active = order.find((x) => stageKey(x.stage) === focus) || order[0];
  const related = active
    ? graph.nodes.filter((n) => n.op.stages.includes(stageKey(active.stage)))
    : [];
  const involved = graph.edges.filter((e) =>
    [e.v, e.w].includes(String(op.id)),
  );
  return (
    <>
      <div className="line mapTools">
        <label>
          <input
            type="checkbox"
            checked={full}
            onChange={(e) => expand(e.target.checked)}
          />{" "}
          Expand SQL paths
        </label>
        {other && (
          <small>
            <i className="unique" /> Only in this run’s plans
          </small>
        )}
      </div>
      <p className="muted">
        Select an operation to inspect its metrics. Scroll down inside the graph
        to follow the output.{" "}
        {full
          ? "Connections come from Spark SQL."
          : "Simple projections, row conversions and adaptive reads are collapsed."}
      </p>
      <div className="graphLayout">
        <div className="canvas scroll" tabIndex={0} aria-label="SQL data flow">
          <div
            style={{
              position: "relative",
              width: graph.size.width,
              height: graph.size.height,
              margin: "auto",
            }}
          >
            <svg
              width={graph.size.width}
              height={graph.size.height}
              aria-hidden="true"
            >
              <defs>
                <marker
                  id="arrow"
                  markerWidth="6"
                  markerHeight="6"
                  refX="5"
                  refY="3"
                  orient="auto"
                >
                  <path d="M0 0L6 3L0 6Z" fill="#68809b" />
                </marker>
              </defs>
              {graph.edges.map((e) => (
                <polyline
                  key={e.v + ":" + e.w}
                  fill="none"
                  stroke={involved.includes(e) ? "#185bd6" : "#93a9c0"}
                  strokeWidth={involved.includes(e) ? 2.5 : 1.6}
                  markerEnd="url(#arrow)"
                  points={e.points.map((p) => `${p.x},${p.y}`).join(" ")}
                />
              ))}
            </svg>
            {graph.nodes.map((node) => {
              const { x, y, op: n } = node,
                [text, Icon] = describe(n);
              return (
                <button
                  key={n.id}
                  style={{
                    left: x - width / 2,
                    top: y - height / 2,
                    width,
                    height,
                  }}
                  className={`op ${changed(n) ? "only" : ""} ${focus && related.includes(node) ? "linked" : ""}`}
                  aria-pressed={n === op}
                  onClick={() => pick(n.id)}
                >
                  <span>
                    <Icon size={15} />
                    {text}
                  </span>
                  <small>{subtitle(n)}</small>
                </button>
              );
            })}
          </div>
        </div>
        <div className="inspector" key={op.id} aria-live="polite">
          <h3>{title}</h3>
          <code>
            {op.name} · #{op.id}
          </code>
          <p>{explanation}</p>
          {op.stages.length > 0 && (
            <p>Task metrics cite stage attempts {op.stages.join(", ")}.</p>
          )}
          {op.metrics.length ? (
            <dl>
              {op.metrics.map(([key, v], i) => (
                <div key={i}>
                  <dt>{key}</dt>
                  <dd>{v}</dd>
                </div>
              ))}
            </dl>
          ) : (
            <small>No standalone counters recorded for this operator.</small>
          )}
        </div>
      </div>
      <p className="muted">
        Spark timing totals can sum parallel tasks. They do not measure elapsed
        time for an operator.
      </p>
      {stages.length > 0 && (
        <section className="hotspots">
          <div className="line">
            <h3>Stages to investigate</h3>
            <select
              aria-label="Rank stages by"
              value={signal}
              onChange={(e) => {
                change(e.target.value);
                highlight(null);
              }}
            >
              {Object.entries(signals).map(([k, s]) => (
                <option key={k} value={k}>
                  {s.label}
                </option>
              ))}
            </select>
          </div>
          <p>
            All measured stages in this run, ranked by{" "}
            {signals[signal].label.toLowerCase()}. Select one to highlight
            explicit task references in the graph.
          </p>
          {!order.length ? (
            <p>No measurements available.</p>
          ) : (
            <>
              {order.map(({ stage: s, value }) => (
                <button
                  key={stageKey(s)}
                  aria-pressed={s === active.stage}
                  onClick={() => {
                    const key = stageKey(s);
                    highlight(key);
                    const target = graph.nodes.find((n) =>
                      n.op.stages.includes(key),
                    );
                    if (target) {
                      pick(target.op.id);
                      requestAnimationFrame(() =>
                        document
                          .querySelector(".op.linked[aria-pressed=true]")
                          ?.scrollIntoView({
                            block: "center",
                            inline: "center",
                          }),
                      );
                    }
                  }}
                >
                  <span>Stage {stageKey(s)}</span>
                  <span className="magnitude">
                    <span
                      style={{ width: `${peak ? (100 * value) / peak : 0}%` }}
                    />
                  </span>
                  <b>{metric(signal, value)}</b>
                </button>
              ))}
              <p>
                <b>Stage {stageKey(active.stage)}</b> ·{" "}
                {active.stage.numTasks ?? "—"}{" "}
                {active.stage.numTasks === 1 ? "task" : "tasks"} ·{" "}
                {metric("time", active.stage.end - active.stage.start)} elapsed.{" "}
                {peak === 0
                  ? "All reported values are zero."
                  : {
                      time: "Overlapping work can hide part of a long stage. Check the timeline before treating it as a bottleneck.",
                      read: "Fetching shuffle blocks can involve local disk or network reads.",
                      write:
                        "Partitioning and serializing shuffle blocks consumes CPU and storage.",
                      spill:
                        "Spill indicates that intermediate data was written to disk under memory pressure.",
                    }[signal]}
              </p>
              <p>
                {related.length
                  ? `Referenced by ${related.map((n) => describe(n.op)[0] + " #" + n.op.id).join(", ")}.`
                  : "No explicit task references for this stage in the visible operators."}
              </p>
              {order.length < stages.length && (
                <small>Stages without this measurement are omitted.</small>
              )}
            </>
          )}
        </section>
      )}
    </>
  );
}

function RunGraph({ data, other }) {
  const [id, select] = useState(null);
  const plan =
    data.graphs.find((g) => g.execution === id) ||
    data.graphs.reduce((a, b) => (a.nodes.length >= b.nodes.length ? a : b));
  return (
    <>
      {data.graphs.length > 1 && (
        <select
          aria-label="SQL execution"
          value={plan.execution}
          onChange={(e) => select(Number(e.target.value))}
        >
          {data.graphs.map((g) => (
            <option key={g.execution} value={g.execution}>
              SQL {g.execution} · {g.nodes.length} operators
            </option>
          ))}
        </select>
      )}
      <MapView
        key={plan.execution}
        plan={plan}
        other={other}
        stages={data.timeline?.stages || []}
      />
    </>
  );
}
export default function Graph({ report, parent, run }) {
  const [key, select] = useState("summary");
  const choices = [
    ["summary", "Selected run"],
    ["parent", parent?.title || "Parent"],
    ["original_baseline", "Original baseline"],
  ].filter(
    ([k]) =>
      report[k]?.graphs?.length &&
      (k !== "original_baseline" ||
        report[k].reference_id !== report.parent?.reference_id),
  );
  if (!choices.length) return <p>SQL graph unavailable.</p>;
  const active = choices.find(([k]) => k === key)?.[0] || choices[0][0];
  const ref = active === "summary" ? choices[1]?.[0] : active;
  const comparable =
    ref &&
    report[ref].metrics.duration_ms?.quality === "comparable" &&
    run.metrics === "complete" &&
    report[ref].availability === "complete";
  return (
    <section className="graphPanel">
      <div className="line">
        <h3>Execution graph</h3>
        <div className="line">
          {choices.map(([k, label]) => (
            <button
              key={k}
              aria-pressed={active === k}
              onClick={() => select(k)}
            >
              {label}
            </button>
          ))}
        </div>
      </div>
      <RunGraph
        key={active}
        data={report[active]}
        other={
          comparable
            ? report[active === "summary" ? ref : "summary"].graphs
            : null
        }
      />
    </section>
  );
}
