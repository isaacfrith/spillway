import React, { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  Activity,
  BookOpen,
  ArrowLeft,
  Archive,
  ChevronRight,
  CheckCircle2,
  CircleDashed,
  CircleX,
  Database,
  FileCode2,
  GitBranch,
  LayoutDashboard,
  Plus,
  Play,
  Search,
  ShieldCheck,
  Timer,
  TriangleAlert,
  Waves,
  X,
} from "lucide-react";
import Markdown from "react-markdown";
import remarkGfm from "remark-gfm";
import "@fontsource-variable/public-sans/index.css";
import data from "./calibration.json";
import {
  archive,
  format,
  short,
  label,
  eligibility,
  observed,
  experiments,
  jobTitle,
  jobNames,
  dataset,
  changeText,
  verified,
} from "./model";
import "./style.css";
import { Jobs, Contract } from "./Jobs";
import "./experiments.css";
import Performance from "./Performance";
import { Datasets } from "./Datasets";
const Graph = React.lazy(() => import("./Graph.jsx"));

const history = archive(data);
async function api(path, body) {
  const res = await fetch(
    path,
    body
      ? {
          method: "POST",
          headers: {
            "Content-Type":
              body instanceof File
                ? "application/octet-stream"
                : "application/json",
          },
          body: body instanceof File ? body : JSON.stringify(body),
        }
      : {},
  );
  if (!res.ok) {
    const detail = (await res.json().catch(() => ({}))).detail;
    throw Error(
      typeof detail === "string"
        ? detail
        : detail?.[0]?.msg || `Request failed (${res.status})`,
    );
  }
  return path === "/board/log" ? res.text() : res.json();
}
function useData(key, load) {
  const [state, set] = useState({});
  useEffect(() => {
    let active = true;
    load()
      .then((value) => active && set({ key, value }))
      .catch((e) => active && set({ key, error: e.message }));
    return () => {
      active = false;
    };
  }, [key]);
  return state.key === key ? state : {};
}
function Status({ state }) {
  const Icon =
    state === "succeeded"
      ? CheckCircle2
      : ["failed", "rejected"].includes(state)
        ? CircleX
        : state === "running"
          ? Activity
          : CircleDashed;
  return (
    <span className={"status " + state}>
      <Icon size={15} />
      {label(state)}
    </span>
  );
}
function Stages({ stages = [] }) {
  const max = Math.max(1, ...stages.flatMap((s) => [s.p99_ms, s.p50_ms]));
  return (
    <section>
      <div className="line">
        <h3>Task duration by stage</h3>
        <div className="legend">
          <i />
          p50
          <i />
          p99
        </div>
      </div>
      {!stages.length ? (
        <p>Stage measurements unavailable.</p>
      ) : (
        <>
          <div className="chart">
            {[...stages].reverse().map((s) => (
              <div className="stage" key={`${s.stage}.${s.attempt}`}>
                <strong>
                  Stage {s.stage}
                  {s.attempt ? `.${s.attempt}` : ""}
                </strong>
                <div className="bars">
                  {[s.p50_ms, s.p99_ms].map((n, i) => (
                    <div key={i}>
                      <b style={{ width: `${(100 * n) / max}%` }} />
                      <span>
                        {n == null ? "—" : `${n.toLocaleString("en-US")} ms`}
                      </span>
                    </div>
                  ))}
                </div>
                <div className="spill">
                  {format("disk_spill_bytes", s.disk_spill_bytes)}
                  <small>disk spill</small>
                </div>
              </div>
            ))}
          </div>
          <p className="muted">
            Median and 99th percentile task times. Decimal suffixes identify
            stage retries.
          </p>
        </>
      )}
    </section>
  );
}
function Pairs({ values }) {
  return (
    <dl>
      {Object.entries(values).map(([k, v]) => (
        <div key={k}>
          <dt>{label(k)}</dt>
          <dd>{v ?? "—"}</dd>
        </div>
      ))}
    </dl>
  );
}
function Plans({ plans = [] }) {
  return plans.map((p) => (
    <details key={p.execution}>
      <summary>SQL {p.execution} · Adaptive plan</summary>
      <Pairs
        values={{
          initial: p.initial?.join(" → "),
          final: p.final?.join(" → "),
          broadcast_join_change: p.runtime_broadcasts,
        }}
      />
    </details>
  ));
}
function Compare({ run, report, select }) {
  const [base, set] = useState("parent");
  const ref = report[base];
  if (run.archived || !run.parent_id)
    return (
      <section>
        <h3>{run.parent_id ? "Comparison withheld" : "Baseline run"}</h3>
        <p>
          {run.parent_id
            ? run.note
            : "Select a variant to compare it with its parent and original baseline."}
        </p>
        {run.parent_id && (
          <button onClick={() => select(run.parent_id)}>
            View parent {short(run.parent_id)}
          </button>
        )}
      </section>
    );
  return (
    <section>
      <div className="line">
        <h3>Parent prediction: {report.verdict}</h3>
        <select
          aria-label="Compare with"
          value={base}
          onChange={(e) => set(e.target.value)}
        >
          <option value="parent">Parent</option>
          <option value="original_baseline">Original baseline</option>
        </select>
      </div>
      <p>
        {report.change &&
          `${report.change.key}: ${report.change.from} → ${report.change.to} vs parent. `}
        {report.evidence} {ref?.overlap && "Run intervals overlap."}
      </p>
      {ref && (
        <>
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>Metric</th>
                  <th>
                    <button onClick={() => select(ref.reference_id)}>
                      {short(ref.reference_id)}
                    </button>
                  </th>
                  <th>Selected</th>
                  <th>Change</th>
                  <th>Quality</th>
                </tr>
              </thead>
              <tbody>
                {Object.entries(ref.metrics).map(([key, m]) => (
                  <tr key={key}>
                    <td>{label(key)}</td>
                    {["reference", "observed", "delta"].map((field) => (
                      <td key={field} title={String(m[field] ?? "Unavailable")}>
                        {format(key, m[field])}
                        {field === "delta" && m.percent != null
                          ? ` (${m.percent.toFixed(1)}%)`
                          : ""}
                      </td>
                    ))}
                    <td>{label(m.quality)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <h4>Reference plans</h4>
          <Plans plans={ref.reference_plans} />
          <h4>Selected plans</h4>
          <Plans plans={report.summary.plans} />
        </>
      )}
      <p>Promotion: {eligibility(run, report)}</p>
    </section>
  );
}
function Review({ run, close, done }) {
  const dialog = useRef();
  useEffect(() => {
    dialog.current.showModal();
  }, []);
  const url = `/board/${run.id}`;
  const { value, error } = useData(run.id, () => api(url + "/review"));
  const [busy, setBusy] = useState(false),
    [message, setMessage] = useState("");
  const specs = value
    ? (value.envelope.runs || [value]).map((m) => m.envelope)
    : [];
  const first = specs[0],
    last = specs.at(-1);
  async function start() {
    setBusy(true);
    try {
      const result = await api(url + "/start", {
        digest: value.digest,
        expires_epoch: first.expires_epoch,
      });
      done(result.queued);
    } catch (e) {
      setMessage(e.message);
      setBusy(false);
    }
  }
  return (
    <dialog
      className="review"
      ref={dialog}
      onCancel={(e) => (busy ? e.preventDefault() : close())}
    >
      <div className="line">
        <h2>Review and run</h2>
        <button disabled={busy} onClick={close} aria-label="Close review">
          <X size={16} />
        </button>
      </div>
      {error ? (
        <p role="alert">{error}</p>
      ) : !first ? (
        <p>Loading specifications…</p>
      ) : (
        <>
          <p>
            {run.name} ·{" "}
            {(
              first.snapshot.manifest.rows ?? first.snapshot.manifest.events
            ).toLocaleString()}{" "}
            rows · {first.snapshot.name}
          </p>
          {first.imported && (
            <>
              <strong>
                {first.imported.name} · v{first.imported.version}
              </strong>
              <Contract job={first.imported} />
            </>
          )}
          {specs.map((s, i) => (
            <div className="step" key={s.run}>
              <strong>
                {i + 1}. {s.parent ? "Variant" : "Baseline"} · {short(s.run)}
              </strong>
              <Pairs
                values={
                  s.change
                    ? { [s.change.key]: `${s.change.from} → ${s.change.to}` }
                    : s.settings
                }
              />
              {s.prediction && (
                <p>
                  {s.hypothesis} Prediction: ≥{s.prediction.reduction_percent}%
                  less {label(s.prediction.metric)}.
                </p>
              )}
            </div>
          ))}
          {specs.length === 2 && (
            <p>
              The variant waits for a successful baseline, verified output and
              complete metrics.
            </p>
          )}
          <p>
            One slot · {first.environment.executor_cores} executor cores ·{" "}
            {first.max_runtime_seconds / 60} min per run. Approval ends{" "}
            {new Date(last.expires_epoch * 1000).toLocaleString()}.
          </p>
          <details>
            <summary>Frozen specifications</summary>
            <pre>{JSON.stringify(value.envelope, null, 2)}</pre>
          </details>
          <p>Match this digest in the macOS prompt before confirming:</p>
          <code>{value.digest}</code>
          {message && <p role="alert">{message}</p>}
          <button className="primary" disabled={busy} onClick={start}>
            <Play size={16} />
            {busy
              ? "Waiting for macOS confirmation…"
              : `Approve and run ${specs.length === 2 ? "both" : first.parent ? "variant" : "baseline"}`}
          </button>
        </>
      )}
    </dialog>
  );
}
function Detail({ row, select, propose, desktop, parent, view }) {
  const [review, setReview] = useState(false),
    [notice, setNotice] = useState("");
  async function stop() {
    setNotice("Confirm cancellation in macOS.");
    try {
      await api(`/board/${row.id}/stop`, {});
      setNotice("Stop requested. Waiting for driver termination.");
    } catch (e) {
      setNotice(e.message);
    }
  }
  const tab = ["Performance", "Graph", "Compare", "Diagnosis"].includes(view)
    ? view
    : "Overview";
  const set = (t) => {
    location.hash = `Experiments/${row.id}/${t}`;
  };
  const { value, error } = useData(JSON.stringify(row), async () => {
    if (row.archived) return [row, row, null];
    const url = `/runs/${row.id}`;
    return Promise.all([
      api(url),
      api(url + "/compare"),
      api(url + "/diagnosis").catch((e) => ({ reason: e.message })),
    ]);
  });
  if (!value) return <article>{error || "Loading evidence…"}</article>;
  const [r, report, diagnosis] = value,
    summary = report.summary,
    m = summary.metrics || {};
  const cards = [
    ["duration_ms", "Duration", Timer],
    r.benchmark === "files"
      ? ["output_files", "Output files", Database]
      : ["disk_spill_bytes", "Disk spill", Database],
    ["failed_tasks", "Failed tasks", TriangleAlert],
    ["correctness", "Correctness", ShieldCheck],
  ];
  return (
    <article>
      <div className="line">
        <div>
          <div className="line start">
            <h2>{row.title}</h2>
            <Status state={r.execution} />
          </div>
          <div className="meta">
            <span>
              {r.parent_id
                ? `Based on ${parent?.title || "parent run"}`
                : "Reference run"}
            </span>
            <span>Metrics: {label(r.metrics)}</span>
          </div>
        </div>
        {!r.archived && (
          <div className="line">
            <button onClick={() => propose({ ...r, title: row.title })}>
              <GitBranch size={16} />
              New variant
            </button>
            {desktop && r.execution === "proposed" && (
              <button className="primary" onClick={() => setReview(true)}>
                <Play size={16} />
                Review and run
              </button>
            )}
            {desktop &&
              [
                "queued",
                "submitting",
                "running",
                "reconciliation_required",
              ].includes(r.execution) && (
                <button className="failed" onClick={stop}>
                  Stop experiment
                </button>
              )}
          </div>
        )}
      </div>
      {!desktop && r.execution === "proposed" && (
        <p className="warning">
          This dashboard is in review mode. Launching runs requires desktop mode
          and macOS confirmation.
        </p>
      )}
      {!r.archived && (
        <div className="reading">
          {!r.parent_id ? (
            <p>
              The baseline is your reference. Select <b>New variant</b> to test
              one change against it.
            </p>
          ) : (
            <>
              <p>
                <b>{changeText(r, parent)}</b>. {r.hypothesis}
              </p>
              <Outcome run={r} report={report} parent={parent} />
              {summary.timeline?.stages && tab === "Overview" && (
                <button
                  className="exploreTime"
                  onClick={() => set("Performance")}
                >
                  <Activity size={16} />
                  Explore stage timings
                </button>
              )}
              {r.execution === "proposed" && desktop && (
                <p>
                  Review and run{" "}
                  {parent?.execution === "proposed"
                    ? "the baseline and this variant together"
                    : "this variant"}{" "}
                  when ready.
                </p>
              )}
            </>
          )}
        </div>
      )}
      {review && (
        <Review
          run={r}
          close={() => setReview(false)}
          done={(keys) => {
            setReview(false);
            setNotice(
              `Queued: ${keys.map(short).join(", ")}. Follow run status on the board.`,
            );
          }}
        />
      )}
      {notice && <p role="status">{notice}</p>}
      {r.execution === "queued" && r.parent_id && (
        <p>
          Waiting for admission.{" "}
          <button onClick={() => select(r.parent_id)}>
            View parent {short(r.parent_id)}
          </button>
        </p>
      )}
      <div className="tabs">
        {[
          "Overview",
          ...(summary.timeline?.stages ? ["Performance"] : []),
          ...(summary.graphs?.length ? ["Graph"] : []),
          "Compare",
          "Diagnosis",
        ].map((t) => (
          <button key={t} aria-pressed={tab === t} onClick={() => set(t)}>
            {t}
          </button>
        ))}
      </div>
      {tab === "Graph" ? (
        <React.Suspense fallback={<p>Drawing SQL graph…</p>}>
          <Graph report={report} parent={parent} run={r} />
        </React.Suspense>
      ) : tab === "Performance" ? (
        <Performance
          report={report}
          parent={parent}
          run={r}
          graph={() => set("Graph")}
        />
      ) : tab === "Compare" ? (
        <Compare run={r} report={report} select={select} />
      ) : tab === "Diagnosis" ? (
        <section>
          <h3>Diagnostic evidence</h3>
          <p>
            {r.note ||
              diagnosis?.reason ||
              "Rules evaluated against the pinned experiment revision."}
          </p>
          {diagnosis?.evidence && <Pairs values={diagnosis.evidence} />}
          {diagnosis?.findings?.map((f) => (
            <div key={f.rule_id}>
              <h4>{label(f.rule_id)}</h4>
              <p>
                {f.hypothesis} Alternatives: {f.alternatives.join(", ")}.
              </p>
              {f.change ? (
                <Pairs values={f.change} />
              ) : (
                <p>
                  {f.catalogue_gap ? "Catalogue gap" : "No eligible change"}
                </p>
              )}
            </div>
          ))}
          <Pairs
            values={{
              execution: r.execution_note,
              collection: r.collection_note,
              cancellation: r.cancel_reason,
              source: summary.source,
            }}
          />
          <Plans plans={summary.plans} />
        </section>
      ) : (
        <>
          <div className="metrics">
            {cards.map(([k, name, Icon]) => (
              <div key={k}>
                <span>
                  <Icon size={16} />
                  {name}
                </span>
                <strong
                  title={String(m[k] ?? "")}
                  className={k === "correctness" ? r.correctness : ""}
                >
                  {k === "correctness" ? r.correctness : format(k, m[k])}
                </strong>
              </div>
            ))}
          </div>
          {r.execution === "failed" && (
            <p className="warning">
              {r.note ||
                r.execution_note ||
                "Execution failed. Deltas withheld."}
            </p>
          )}
          <Stages stages={summary.stages} />
          <section>
            <h3>Run specification</h3>
            <Pairs
              values={{
                run: r.id,
                revision: r.source_revision,
                application: r.application_id,
                snapshot: r.snapshot.name,
                ...(r.job_id
                  ? {
                      job: `${r.job_name} · v${r.job_version}`,
                      source_sha256: r.job_sha256,
                    }
                  : {}),
                ...r.settings,
                hypothesis: r.hypothesis,
                prediction:
                  r.prediction &&
                  `≥${r.prediction.reduction_percent}% less ${label(r.prediction.metric)}`,
              }}
            />
            <details>
              <summary>All measured metrics</summary>
              <Pairs
                values={Object.fromEntries(
                  Object.entries(m).map(([k, v]) => [k, format(k, v)]),
                )}
              />
            </details>
            <Plans plans={summary.plans} />
          </section>
        </>
      )}
    </article>
  );
}
function Proposal({ parent, job: initial, close, done }) {
  const dialog = useRef();
  useEffect(() => {
    dialog.current.showModal();
  }, []);
  const { value, error } = useData("options", async () => {
    const options = await api("/board/options");
    return {
      ...options,
      jobs:
        parent || initial
          ? []
          : (await api("/jobs")).filter((j) => j.transform),
    };
  });
  const [choice, choose] = useState("");
  const job = initial || value?.jobs.find((j) => j.id === choice);
  const [key, setKey] = useState(""),
    [busy, setBusy] = useState(false),
    [message, setMessage] = useState("");
  const workload = value?.workloads[parent?.benchmark],
    name = key || Object.keys(workload?.knobs || {})[0],
    knob = workload?.knobs[name];
  async function submit(e) {
    e.preventDefault();
    const f = Object.fromEntries(new FormData(e.target));
    if (job) delete f.benchmark;
    setBusy(true);
    try {
      const run = parent
        ? await api(`/runs/${parent.id}/variants`, {
            changes: { [name]: knob.values ? f.setting : Number(f.setting) },
            hypothesis: f.hypothesis,
            prediction: {
              metric: workload.metric,
              reduction_percent: Number(f.reduction),
            },
          })
        : await api(job ? `/jobs/${job.id}/experiments` : "/experiments", f);
      done(run);
    } catch (err) {
      setMessage(err.message);
      setBusy(false);
    }
  }
  return (
    <dialog
      aria-label={parent ? "New variant" : "New experiment"}
      ref={dialog}
      onCancel={(e) => (busy ? e.preventDefault() : close())}
    >
      <form onSubmit={submit}>
        <div className="line">
          <h2>{parent ? "New variant" : "New experiment"}</h2>
          <button
            type="button"
            disabled={busy}
            aria-label="Close"
            onClick={close}
          >
            <X size={16} />
          </button>
        </div>
        {!value ? (
          error || "Loading…"
        ) : parent ? (
          <>
            <label>
              Setting to change from {parent.title}
              <select value={name} onChange={(e) => setKey(e.target.value)}>
                {Object.keys(workload.knobs).map((k) => (
                  <option key={k}>{k}</option>
                ))}
              </select>
            </label>
            <label>
              New value (currently {parent.settings[name]})
              {knob.values ? (
                <select name="setting">
                  {knob.values
                    .filter((v) => v !== parent.settings[name])
                    .map((v) => (
                      <option key={v}>{v}</option>
                    ))}
                </select>
              ) : (
                <input
                  key={name}
                  name="setting"
                  type="number"
                  required
                  min={knob.minimum}
                  max={knob.maximum}
                  placeholder={`${knob.minimum.toLocaleString()} to ${knob.maximum.toLocaleString()}`}
                />
              )}
            </label>
            <label>
              Hypothesis
              <textarea
                name="hypothesis"
                required
                maxLength={2000}
                placeholder="What should improve, and why?"
              />
            </label>
            <label>
              Predicted reduction in{" "}
              {
                {
                  duration_ms: "duration",
                  disk_spill_bytes: "disk spill",
                  output_files: "output file count",
                }[workload.metric]
              }{" "}
              (%)
              <input
                type="number"
                name="reduction"
                required
                min="1"
                max="100"
              />
            </label>
          </>
        ) : (
          <>
            <label>
              Experiment name
              <input
                name="name"
                required
                defaultValue={job ? `${job.name} v${job.version}` : ""}
                maxLength={100}
              />
            </label>
            {!initial && (
              <label>
                Spark job
                <select
                  required
                  name="benchmark"
                  value={choice}
                  onChange={(e) => choose(e.target.value)}
                >
                  <option value="" disabled>
                    Choose a job
                  </option>
                  {value.jobs.length > 0 && (
                    <optgroup label="Your jobs">
                      {value.jobs.map((j) => (
                        <option key={j.id} value={j.id}>
                          {j.name} · v{j.version}
                        </option>
                      ))}
                    </optgroup>
                  )}
                  <optgroup label="Built-in jobs">
                    {Object.entries(jobNames).map(([key, title]) => (
                      <option key={key} value={key}>
                        {title}
                      </option>
                    ))}
                  </optgroup>
                </select>
              </label>
            )}
            {job ? (
              <>
                <Contract job={job} />
                <p>
                  Local Spark 3.5.5 · 2 executor cores · 512 MiB heap. The
                  baseline uses 32 shuffle partitions. Variants can change that
                  value and predict a reduction in duration.
                </p>
              </>
            ) : (
              <p>
                Start with the original settings as your baseline. You can add
                variants after creating it.
              </p>
            )}
            <label>
              Input snapshot shared by all runs
              <select
                key={job?.id || "builtin"}
                name="snapshot"
                required
                defaultValue={
                  job
                    ? (job.snapshot ??
                      value.snapshots.find((s) =>
                        s.startsWith("events-v1-tiny-"),
                      ))
                    : value.snapshots.find((s) =>
                        s.startsWith("events-v1-tiny-"),
                      )
                }
              >
                {job &&
                  value.imports?.map((d) => (
                    <option key={d.name} value={d.name}>
                      {d.dataset} · {d.rows.toLocaleString()} rows ·{" "}
                      {d.name.slice(-8)}
                    </option>
                  ))}
                {value.snapshots.map((s) => (
                  <option key={s}>{s}</option>
                ))}
              </select>
            </label>
            {!value.snapshots.length && !(job && value.imports?.length) && (
              <p>Generate a snapshot with make data-tiny.</p>
            )}
          </>
        )}
        <p>
          Creates a proposal for review. No Spark job starts until you approve
          it.
        </p>
        {message && <p role="alert">{message}</p>}
        <button
          className="primary"
          disabled={
            !value ||
            busy ||
            (!parent &&
              !value.snapshots.length &&
              !(job && value.imports?.length))
          }
        >
          {parent ? "Create variant" : "Create baseline"}
        </button>
      </form>
    </dialog>
  );
}
function Log() {
  const { value, error } = useData("log", () => api("/board/log"));
  return (
    <article className="notebook">
      {value ? (
        <Markdown
          remarkPlugins={[remarkGfm]}
          skipHtml
          components={{
            img: () => null,
            table: ({ children }) => (
              <div className="scroll">
                <table>{children}</table>
              </div>
            ),
          }}
        >
          {value}
        </Markdown>
      ) : (
        error || "Loading…"
      )}
    </article>
  );
}
function Outcome({ run, report, parent }) {
  const prediction = report.prediction;
  if (!prediction) return null;
  const key = prediction.metric;
  const metric = {
    duration_ms: "Duration",
    disk_spill_bytes: "Disk spill",
    output_files: "Output files",
  }[key];
  const delta = report.parent?.metrics[key];
  const comparable =
    verified(run) &&
    parent &&
    verified(parent) &&
    delta?.quality === "comparable" &&
    delta.percent != null;
  const max = comparable ? Math.max(delta.reference, delta.observed) : 1;
  return (
    <>
      <p>
        Goal: reduce {metric.toLowerCase()} by at least{" "}
        {prediction.reduction_percent}%.
      </p>
      {comparable ? (
        <div className="outcome">
          <strong>
            {metric}{" "}
            {delta.percent === 0
              ? "unchanged"
              : `${Math.abs(delta.percent).toFixed(2)}% ${delta.percent < 0 ? "lower" : "higher"}`}{" "}
            · {report.verdict === "supported" ? "Goal met" : "Goal missed"}
          </strong>
          {[
            [parent.title, delta.reference],
            ["This variant", delta.observed],
          ].map(([name, n]) => (
            <div key={name} className="measure">
              <span>{name}</span>
              <div>
                <div style={{ width: `${(100 * n) / max}%` }} />
              </div>
              <b>{format(key, n)}</b>
            </div>
          ))}
          <small>One observation per run. Repeat to check consistency.</small>
        </div>
      ) : (
        run.execution === "succeeded" && (
          <p>Comparison withheld. See Compare for evidence quality.</p>
        )
      )}
    </>
  );
}
function Reading({ group }) {
  const records = observed(group);
  if (!records.length)
    return (
      <span className="unmeasured">
        {group.status === "Awaiting approval"
          ? "Review proposal"
          : "No verified result"}
      </span>
    );
  return (
    <span className="readings">
      <small>{records[0].title}</small>
      {records.map((r) => (
        <span className="readout" key={r.name}>
          <span>{r.name}</span>
          <span className="rail">
            <span style={{ width: `${r.width}%` }} />
          </span>
          <b>{r.value}</b>
        </span>
      ))}
    </span>
  );
}
function Directory({
  groups,
  query,
  search,
  open,
  select,
  show,
  occupied,
  desktop,
}) {
  const jobs = new Map();
  for (const group of groups) {
    const r = group.latest;
    if (
      ![
        jobTitle(r),
        dataset(r),
        r.name,
        r.benchmark,
        group.status,
        ...group.runs.flatMap((x) => [x.id, x.changed_key, x.execution]),
      ]
        .join(" ")
        .toLowerCase()
        .includes(query.trim().toLowerCase())
    )
      continue;
    const key = r.job_name ? `import:${r.job_name}` : r.benchmark;
    if (!jobs.has(key)) jobs.set(key, []);
    jobs.get(key).push(group);
  }
  return (
    <>
      <div className="line heading">
        <div>
          <h1>Experiments</h1>
          <p>
            Compare a baseline with its variants on the same input snapshot.
          </p>
        </div>
        <div className="line">
          <button onClick={() => show("Jobs")}>
            <FileCode2 size={17} />
            Job workspace
          </button>
          <button className="primary" onClick={() => open(true)}>
            <Plus size={18} />
            New experiment
          </button>
        </div>
      </div>
      <div className="line tools">
        <div className="search">
          <Search size={17} />
          <input
            type="search"
            aria-label="Search experiments"
            placeholder="Find a job or experiment"
            value={query}
            onChange={(e) => search(e.target.value)}
          />
        </div>
        <small>
          {desktop ? "Desktop mode" : "Review mode"} ·{" "}
          {occupied == null
            ? "Connecting…"
            : occupied
              ? `${occupied} active ${occupied === 1 ? "run" : "runs"}`
              : "No active runs"}
        </small>
      </div>
      {[...jobs].map(([key, items]) => {
        const job = items[0].latest;
        return (
          <article className="directory" key={key}>
            <div className="line">
              <h2>
                <FileCode2 size={20} />
                {job.job_name || jobTitle(job)}
              </h2>
              <small>{job.job_name ? "Imported" : "Built-in"} job</small>
            </div>
            {items.map((group) => {
              const { latest: r, status, variants, runs } = group;
              return (
                <button key={r.experiment_id} onClick={() => select(r.id)}>
                  <span>
                    <strong>{r.name}</strong>
                    <small>
                      {r.job_version && `v${r.job_version} · `}
                      {dataset(r)}
                    </small>
                  </span>
                  <span>
                    {runs.length - variants} baseline
                    {runs.length - variants !== 1 ? "s" : ""} · {variants}{" "}
                    variant
                    {variants === 1 ? "" : "s"}
                    <small>
                      {new Date(r.created_at).toLocaleDateString(undefined, {
                        month: "short",
                        day: "numeric",
                        year: "numeric",
                        hour: "numeric",
                        minute: "2-digit",
                      })}
                    </small>
                  </span>
                  <Reading group={group} />
                  <span className="runState" data-state={status}>
                    {status === "Completed" ? (
                      <CheckCircle2 size={15} />
                    ) : status === "Needs attention" ? (
                      <TriangleAlert size={15} />
                    ) : (
                      <CircleDashed size={15} />
                    )}
                    {status}
                  </span>
                  <ChevronRight size={19} />
                </button>
              );
            })}
          </article>
        );
      })}
      {!jobs.size && (
        <article>
          {query
            ? "No matches. Try another job or experiment name."
            : occupied == null
              ? "Connecting to your lab…"
              : "Create your first experiment with a built-in job or import your own PySpark transformation."}
        </article>
      )}
      <button className="archiveLink" onClick={() => select("r003")}>
        <Archive size={16} /> Calibration archive{" "}
        <small>3 read-only runs</small>
        <ChevronRight size={16} />
      </button>
    </>
  );
}
function App() {
  const drafts = useRef(new Map());
  const [live, setLive] = useState(false),
    [board, setBoard] = useState({ runs: [], occupied: null }),
    [route, setRoute] = useState(location.hash),
    [query, search] = useState(""),
    [modal, open] = useState(false);
  const [page, id, column] = route.slice(1).split("/");
  const show = (name) => {
    location.hash = name;
  };
  const select = (id) => show(`Experiments/${id}`);
  useEffect(() => {
    const navigate = () => {
      setRoute(location.hash);
      open(false);
      if (
        !location.hash.match(
          /^#Experiments\/[^/]+\/(Overview|Performance|Graph|Compare|Diagnosis)$/,
        )
      )
        window.scrollTo(0, 0);
    };
    window.addEventListener("hashchange", navigate);
    return () => window.removeEventListener("hashchange", navigate);
  }, []);
  useEffect(() => {
    const stream = new EventSource("/board/events");
    stream.onopen = () => setLive(true);
    stream.onerror = () => setLive(false);
    stream.onmessage = (e) => setBoard(JSON.parse(e.data));
    return () => stream.close();
  }, []);
  const groups = experiments(board.runs);
  const rows =
    groups.find((g) => g.runs.some((r) => r.id === id))?.runs || history;
  const row = rows.find((r) => r.id === id);
  const parentOf = (r) => rows.find((p) => p.id === r.parent_id);
  useEffect(() => {
    document.title = [row?.name, row?.title, page || "Experiments", "Spillway"]
      .filter(Boolean)
      .join(" · ");
  }, [page, row?.id, row?.name, row?.title]);
  useEffect(() => {
    const warn = (e) => {
      if (drafts.current.size) {
        e.preventDefault();
        e.returnValue = true;
      }
    };
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, []);
  return (
    <>
      <header>
        <nav aria-label="Main">
          <strong>
            <Waves size={32} />
            Spillway
          </strong>
          {[
            ["Experiments", LayoutDashboard],
            ["Jobs", FileCode2],
            ["Datasets", Database],
            ["Notebook", BookOpen],
          ].map(([name, Icon]) => (
            <button
              key={name}
              aria-pressed={(page || "Experiments") === name}
              onClick={() => show(name)}
            >
              <Icon size={17} />
              {name}
            </button>
          ))}
          <span role="status" title="Connection to the experiment board">
            <i className={live ? "connected" : ""} />
            {live ? "Live" : "Reconnecting"}
          </span>
        </nav>
      </header>
      <main>
        {page === "Datasets" ? (
          <Datasets {...{ api, id, show, select }} />
        ) : page === "Jobs" ? (
          <Jobs
            key={route}
            drafts={drafts.current}
            route={route}
            api={api}
            snapshot={id}
            column={column}
            propose={(job) => open({ job })}
          />
        ) : page === "Notebook" ? (
          <Log />
        ) : !id ? (
          <Directory
            {...{ groups, query, search, open, select, show }}
            occupied={live ? board.occupied : null}
            desktop={board.desktop}
          />
        ) : !row ? (
          <>
            <button className="back" onClick={() => show("Experiments")}>
              All experiments
            </button>
            <p>{board.occupied == null ? "Loading…" : "Run unavailable."}</p>
          </>
        ) : (
          <>
            <button className="back" onClick={() => show("Experiments")}>
              <ArrowLeft size={16} />
              All experiments
            </button>
            <div className="focus">
              <h1>{row.name}</h1>
              <p>
                {row.archived ? "Read-only calibration archive" : jobTitle(row)}{" "}
                · {dataset(row)}
              </p>
            </div>
            <div className="layout">
              <aside className="runList">
                <h3>
                  {row.archived ? "Historical runs" : "Runs in this experiment"}
                </h3>
                {rows.map((r) => (
                  <button
                    key={r.id}
                    aria-pressed={row.id === r.id}
                    onClick={() => select(r.id)}
                  >
                    <div className="line">
                      <strong>{r.title || r.name}</strong>
                      <small>
                        {verified(r) &&
                          format(
                            "duration_ms",
                            r.duration_ms ?? r.summary?.metrics?.duration_ms,
                          )}
                      </small>
                    </div>
                    <div className="line">
                      <Status state={r.execution} />
                      <small>
                        {r.correctness === "passed"
                          ? "Verified"
                          : label(r.correctness)}
                      </small>
                    </div>
                    {!r.archived && <small>{changeText(r, parentOf(r))}</small>}
                  </button>
                ))}
              </aside>
              <Detail
                key={row.id}
                row={row}
                view={column}
                parent={parentOf(row)}
                select={select}
                propose={open}
                desktop={board.desktop}
              />
            </div>
          </>
        )}
      </main>
      {modal && (
        <Proposal
          parent={modal === true || modal.job ? null : modal}
          job={modal.job}
          close={() => open(false)}
          done={(r) => {
            open(false);
            search("");
            select(r.id);
            setBoard((b) => ({
              ...b,
              runs: [r, ...b.runs.filter((x) => x.id !== r.id)],
            }));
          }}
        />
      )}
    </>
  );
}
createRoot(document.getElementById("root")).render(<App />);
