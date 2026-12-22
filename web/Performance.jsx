import React, { useState } from "react";
import { format } from "./model";
import "./performance.css";

const phases = {
  before: "Before first stage",
  active: "Stages running",
  between: "Between stages",
  after: "After last stage",
};
const ms = (n) => (n == null ? "—" : `${n.toLocaleString()} ms`);
function role(s) {
  if (s.outputRecords > 0) return "Write output";
  if (s.inputRecords > 0)
    return s.shuffleWriteRecords > 0 ? "Read & shuffle" : "Read input";
  if (s.shuffleReadRecords > 0)
    return s.shuffleWriteRecords > 0 ? "Reshuffle" : "Read shuffle";
  if (s.shuffleWriteRecords > 0) return "Write shuffle";
  return "Other work";
}
function Lane({ title, data, max }) {
  const [index, choose] = useState(0);
  const s = data.stages[index] || data.stages[0];
  const pct = (n) => `${(100 * n) / max}%`;
  return (
    <div className="lane">
      <div className="line">
        <h4>{title}</h4>
        <b>{ms(data.duration)}</b>
      </div>
      {data.stages.map((stage, i) => (
        <button
          key={`${stage.stage}.${stage.attempt}`}
          aria-pressed={stage === s}
          onClick={() => choose(i)}
        >
          <span>
            Stage {stage.stage}
            {stage.attempt ? `.${stage.attempt}` : ""}
            <small>{role(stage)}</small>
          </span>
          <span className="track">
            <span
              style={{
                left: pct(stage.start),
                width: pct(stage.end - stage.start),
              }}
            />
          </span>
          <b>{ms(stage.end - stage.start)}</b>
        </button>
      ))}
      <div className="axis">
        <span>0 s</span>
        <span>{format("duration_ms", max)}</span>
      </div>
      <div className="stageInfo">
        <strong>
          Stage {s.stage} · {role(s)}
        </strong>
        <p>
          {ms(s.start)} – {ms(s.end)} from application start ·{" "}
          {s.numTasks ?? "—"} {s.numTasks === 1 ? "task" : "tasks"} · {s.status}
        </p>
        <dl>
          {[
            ["Input rows", s.inputRecords],
            ["Shuffle rows in", s.shuffleReadRecords],
            ["Shuffle rows out", s.shuffleWriteRecords],
            ["Output rows", s.outputRecords],
            ["Disk spill", format("disk_spill_bytes", s.diskBytesSpilled)],
          ].map(([k, v]) => (
            <div key={k}>
              <dt>{k}</dt>
              <dd>{v?.toLocaleString() ?? "—"}</dd>
            </div>
          ))}
        </dl>
      </div>
    </div>
  );
}
function Operators({ plans, reference }) {
  const ops = (p) => p?.flatMap((x) => x.final || []) || [];
  const left = ops(reference),
    right = ops(plans);
  if (!right.length) return <p>Final adaptive plan unavailable.</p>;
  const counts = (list, k) => list.filter((v) => v === k).length;
  const names = [...new Set([...left, ...right])].filter(
    (k) => !left.length || counts(left, k) !== counts(right, k),
  );
  return (
    <section>
      <h3>
        {left.length
          ? "What changed in Spark’s final plan"
          : "Final plan operators"}
      </h3>
      {left.includes("SortMergeJoin") &&
        right.includes("BroadcastHashJoin") &&
        !right.includes("SortMergeJoin") && (
          <p>
            Spark switched from merging sorted inputs to broadcasting a hash
            table. This can avoid sorting, but the timeline cannot isolate the
            time saved by that change.
          </p>
        )}
      {!names.length ? (
        <p>The captured operator counts are unchanged.</p>
      ) : (
        <div className="operators">
          {names.map((k) => (
            <div key={k}>
              <code>{k}</code>
              <b>
                {left.length ? `${counts(left, k)} → ` : ""}
                {counts(right, k)}
              </b>
            </div>
          ))}
        </div>
      )}
      <small>
        Operator counts across captured final plans. One stage can contain
        several operators.
      </small>
    </section>
  );
}
export default function Performance({ report, parent, run, graph }) {
  const [base, setBase] = useState("parent");
  const data = report.summary.timeline,
    ref = report[base],
    other = ref?.timeline;
  const comparable =
    ref?.metrics.duration_ms?.quality === "comparable" &&
    run.metrics === "complete" &&
    ref.availability === "complete";
  const compare = comparable && other?.stages?.length > 0;
  const name =
    base === "parent" ? parent?.title || "Parent" : "Original baseline";
  if (!data?.stages?.length)
    return (
      <p>
        Stage timestamps are unavailable. Check Overview for task measurements.
      </p>
    );
  const max = Math.max(data.duration, compare ? other.duration : 0);
  const delta = (n) =>
    n === 0
      ? "unchanged"
      : `${ms(Math.abs(n))} ${n > 0 ? "longer" : "shorter"}`;
  const stageChange = compare ? data.parts.active - other.parts.active : 0;
  return (
    <div className="performance">
      <section>
        <div className="line">
          <h3>Where time went</h3>
          {report.parent && (
            <select
              aria-label="Timeline reference"
              value={base}
              onChange={(e) => setBase(e.target.value)}
            >
              <option value="parent">Parent</option>
              <option value="original_baseline">Original baseline</option>
            </select>
          )}
        </div>
        {report.parent && !compare && (
          <p>Showing this run only. Comparable timings are unavailable.</p>
        )}
        <p>Elapsed application time. Overlapping stages count once.</p>
        {(compare
          ? [
              [name, other],
              ["Selected", data],
            ]
          : [["Selected", data]]
        ).map(([label, t]) => (
          <div key={label} className="phaseRow">
            <b>{label}</b>
            <div>
              {Object.keys(phases).map((k) => (
                <span
                  key={k}
                  className={k}
                  title={`${phases[k]}: ${ms(t.parts[k])}`}
                  style={{ width: `${(100 * t.parts[k]) / max}%` }}
                />
              ))}
            </div>
            <b>{ms(t.duration)}</b>
          </div>
        ))}
        <div className="scroll">
          <table>
            <thead>
              <tr>
                <th>Interval</th>
                {compare && <th>{name}</th>}
                <th>Selected</th>
                {compare && <th>Change</th>}
              </tr>
            </thead>
            <tbody>
              {Object.entries(phases).map(([key, label]) => {
                const value = data.parts[key],
                  diff = compare ? value - other.parts[key] : 0;
                return (
                  <tr key={key}>
                    <td>
                      <i className={key} /> {label}
                    </td>
                    {compare && <td>{ms(other.parts[key])}</td>}
                    <td>{ms(value)}</td>
                    {compare && (
                      <td className={diff < 0 ? "passed" : ""}>
                        {diff > 0 ? "+" : ""}
                        {ms(diff)}
                      </td>
                    )}
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
        {compare && (
          <p>
            Time with at least one stage running was <b>{delta(stageChange)}</b>
            . Time outside stages was{" "}
            <b>{delta(data.duration - other.duration - stageChange)}</b>.
          </p>
        )}
        <small>
          Time outside stages includes work Spark’s stage records don’t explain.
          A shorter interval alone cannot establish the cause.
        </small>
      </section>
      <Operators
        plans={report.summary.plans}
        reference={compare ? ref.reference_plans : null}
      />
      {report.summary.graphs?.length > 0 && (
        <button className="exploreTime" onClick={graph}>
          Open execution graph
        </button>
      )}
      <section>
        <h3>Stage timeline</h3>
        <p>
          Select a stage for its task and row counts. Each chart starts at
          application launch. Stage IDs are local to a run; labels describe
          recorded I/O.
        </p>
        {compare && <Lane key={base} title={name} data={other} max={max} />}
        <Lane title="Selected run" data={data} max={max} />
      </section>
    </div>
  );
}
