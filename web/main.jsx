import React, { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  Activity,
  BookOpen,
  Boxes,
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
import { archive, format, short, label, eligibility } from "./model";
import "./style.css";
import { Jobs, Contract } from "./Jobs";

const history = archive(data);
async function api(path, body) {
  const res = await fetch(
    path,
    body
      ? {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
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
            {run.name} · {first.snapshot.manifest.events.toLocaleString()}{" "}
            events · {first.snapshot.name}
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
function Detail({ row, select, propose, desktop }) {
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
  const [tab, set] = useState("Overview");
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
            <h2>{r.title || r.name}</h2>
            <Status state={r.execution} />
          </div>
          <div className="meta">
            <span>{short(r.id)}</span>
            <span>
              <GitBranch size={14} />
              {short(r.source_revision)}
            </span>
            <span>{r.benchmark}</span>
            <span>{r.metrics} metrics</span>
          </div>
        </div>
        {!r.archived && (
          <div className="line">
            <button onClick={() => propose(r)}>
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
        {["Overview", "Compare", "Diagnosis"].map((t) => (
          <button key={t} aria-pressed={tab === t} onClick={() => set(t)}>
            {t}
          </button>
        ))}
      </div>
      {tab === "Compare" ? (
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
function Proposal({ parent, job, close, done }) {
  const dialog = useRef();
  useEffect(() => {
    dialog.current.showModal();
  }, []);
  const { value, error } = useData("options", () => api("/board/options"));
  const [key, setKey] = useState(""),
    [busy, setBusy] = useState(false),
    [message, setMessage] = useState("");
  const workload = value?.workloads[parent?.benchmark],
    name = key || Object.keys(workload?.knobs || {})[0],
    knob = workload?.knobs[name];
  async function submit(e) {
    e.preventDefault();
    const f = Object.fromEntries(new FormData(e.target));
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
    <dialog ref={dialog} onCancel={close}>
      <form onSubmit={submit}>
        <div className="line">
          <h2>{parent ? "New variant" : "New experiment"}</h2>
          <button type="button" aria-label="Close" onClick={close}>
            <X size={16} />
          </button>
        </div>
        {!value ? (
          error || "Loading…"
        ) : parent ? (
          <>
            <label>
              Change from {short(parent.id)}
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
                />
              )}
            </label>
            <label>
              Hypothesis
              <textarea name="hypothesis" required maxLength={2000} />
            </label>
            <label>
              Predicted reduction in {label(workload.metric)} (%)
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
              <label>
                Benchmark
                <select name="benchmark">
                  {Object.keys(value.workloads)
                    .filter((w) => w !== "transform")
                    .map((w) => (
                      <option key={w}>{w}</option>
                    ))}
                </select>
              </label>
            )}
            <label>
              Snapshot
              <select
                name="snapshot"
                required
                defaultValue={
                  job
                    ? value.snapshots.find((s) =>
                        s.startsWith("events-v1-tiny-"),
                      )
                    : undefined
                }
              >
                {value.snapshots.map((s) => (
                  <option key={s}>{s}</option>
                ))}
              </select>
            </label>
            {!value.snapshots.length && (
              <p>Generate a snapshot with make data-tiny.</p>
            )}
          </>
        )}
        <p>
          Creates a proposal for review. No Spark job starts until you approve
          it.
        </p>
        {message && <p role="alert">{message}</p>}
        <button className="primary" disabled={!value || busy}>
          Create proposal
        </button>
      </form>
    </dialog>
  );
}
function Log() {
  const { value, error } = useData("log", () => api("/board/log"));
  return (
    <article className="scroll">
      {value ? (
        <Markdown
          remarkPlugins={[remarkGfm]}
          skipHtml
          components={{ img: () => null }}
        >
          {value}
        </Markdown>
      ) : (
        error || "Loading…"
      )}
    </article>
  );
}
function App() {
  const [live, setLive] = useState(false),
    [board, setBoard] = useState({ runs: [], occupied: null }),
    [id, select] = useState(""),
    [query, search] = useState(""),
    [modal, open] = useState(false),
    [page, show] = useState("Board");
  useEffect(() => {
    const stream = new EventSource("/board/events");
    stream.onopen = () => setLive(true);
    stream.onerror = () => setLive(false);
    stream.onmessage = (e) => setBoard(JSON.parse(e.data));
    return () => stream.close();
  }, []);
  const rows = [...board.runs, ...history];
  const row = id ? (rows.find((r) => r.id === id) ?? { id }) : rows[0];
  const visible = rows.filter((r) =>
    [r.name, r.title, r.id, r.execution, r.benchmark, r.changed_key]
      .join(" ")
      .toLowerCase()
      .includes(query.trim().toLowerCase()),
  );
  return (
    <>
      <header>
        <nav>
          <strong>
            <Waves size={32} />
            Spillway
          </strong>
          {[
            ["Board", LayoutDashboard],
            ["Jobs", FileCode2],
            ["Notebook", BookOpen],
          ].map(([name, Icon]) => (
            <button
              key={name}
              aria-pressed={page === name}
              onClick={() => show(name)}
            >
              <Icon size={17} />
              {name}
            </button>
          ))}
          <span>
            <i className={live ? "connected" : ""} />
            {live ? "Live" : "Reconnecting"}
          </span>
        </nav>
      </header>
      <main>
        {page === "Jobs" ? (
          <Jobs api={api} propose={(job) => open({ job })} />
        ) : page === "Notebook" ? (
          <Log />
        ) : (
          <>
            <div className="line heading">
              <div>
                <h1>Experiment board</h1>
                <p>
                  <Boxes size={17} />
                  Local Spark lab <span>·</span>{" "}
                  {live ? (board.occupied ?? "—") : "—"} slots occupied
                </p>
              </div>
              <button className="primary" onClick={() => open(true)}>
                <Plus size={18} />
                New experiment
              </button>
            </div>
            <div className="layout">
              <aside>
                <div className="search">
                  <Search size={17} />
                  <input
                    type="search"
                    aria-label="Search runs"
                    placeholder="Search runs"
                    value={query}
                    onChange={(e) => search(e.target.value)}
                  />
                </div>
                {["Recent runs", "Calibration archive"].map((group, i) => (
                  <React.Fragment key={group}>
                    <h3>{group}</h3>
                    {!i && !board.runs.length && (
                      <p>
                        {live
                          ? "No worker runs yet. Create an experiment to start."
                          : "Connecting to the run database…"}
                      </p>
                    )}
                    {visible
                      .filter((r) => !!r.archived === !!i)
                      .map((r) => (
                        <button
                          key={r.id}
                          aria-pressed={row.id === r.id}
                          onClick={() => select(r.id)}
                        >
                          <div className="line">
                            <strong>{r.title || r.name}</strong>
                            <small>{short(r.id)}</small>
                          </div>
                          <div className="line">
                            <Status state={r.execution} />
                            <small>
                              {r.parent_id ? "Variant" : "Baseline"}
                            </small>
                          </div>
                          {r.changed_key && (
                            <small>
                              {r.changed_key}: {r.settings[r.changed_key]}
                            </small>
                          )}
                        </button>
                      ))}
                  </React.Fragment>
                ))}
                {!visible.length && <p>No matching runs.</p>}
              </aside>
              <Detail
                key={row.id}
                row={row}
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
            show("Board");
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
