import React, { useEffect, useRef, useState } from "react";
import {
  CheckCircle2,
  FileCode2,
  Upload,
  Plus,
  TriangleAlert,
  ArrowRight,
  Copy,
} from "lucide-react";
import "./jobs.css";
const Editor = React.lazy(() => import("./Editor"));
import { Database, Filter, Layers, Table2 } from "lucide-react";

function Flow({ plan, counts }) {
  const steps = [
    [Database, "Read", counts.input, "Source rows"],
    ...(plan.event_type
      ? [[Filter, "Filter", counts.filtered, `Keep ${plan.event_type} events`]]
      : []),
    [Layers, "Group", counts.groups, plan.keys.join(", ")],
    [
      Table2,
      "Output",
      counts.groups,
      plan.total ? `Sum ${plan.total}` : "Count per group",
    ],
  ];
  return (
    <div className="previewFlow">
      <h3>Data flow · DuckDB preview</h3>
      <div className="flow">
        {steps.map(([Icon, title, n, detail]) => (
          <div key={title}>
            <span>
              <Icon size={16} /> {title}
            </span>
            <b>{n.toLocaleString()}</b>
            <small>{detail}</small>
          </div>
        ))}
      </div>
      <small>
        Counts across the selected snapshot. Spark stages and timings appear
        after a run.
      </small>
    </div>
  );
}

const example = `def transform(events):
    return (
        events.filter(events.event_type == "play")
        .groupBy("country", "device_type")
        .count()
    )
`;
export function Contract({ job }) {
  const plan = job.transform;
  if (!plan)
    return (
      <div className="warning">
        <strong>
          <TriangleAlert size={16} /> Review only
        </strong>
        <p>{job.issue}</p>This version cannot start an experiment.
      </div>
    );
  return (
    <div className="contract">
      <strong>
        <CheckCircle2 size={17} /> Supported transformation
      </strong>
      {job.preview?.counts ? (
        <Flow plan={plan} counts={job.preview.counts} />
      ) : (
        <dl>
          <div>
            <dt>Input</dt>
            <dd>
              {plan.event_type ? `Only ${plan.event_type} events` : "All rows"}
            </dd>
          </div>
          <div>
            <dt>Group by</dt>
            <dd>{plan.keys.join(", ")}</dd>
          </div>
          <div>
            <dt>Result</dt>
            <dd>
              {plan.total ? `Sum of ${plan.total}` : "Row count"} per group
            </dd>
          </div>
        </dl>
      )}
      <p>DuckDB checks every group and value against the original snapshot.</p>
      {job.preview && (
        <>
          <h4>Expected output · first 5 groups at most</h4>
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  {job.preview.columns.map((c) => (
                    <th key={c}>{c}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {job.preview.rows.map((row, i) => (
                  <tr key={i}>
                    {row.map((v, j) => (
                      <td key={j}>{v == null ? <em>null</em> : String(v)}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <small>
            DuckDB preview on {job.preview.snapshot}. No Spark job submitted.
          </small>
        </>
      )}
      {job.preview_issue && <p>{job.preview_issue}</p>}
    </div>
  );
}

export function Jobs({
  api,
  propose,
  snapshot: initial,
  column,
  drafts,
  route,
}) {
  const draft = drafts.get(route);
  const [dirty, setDirty] = useState(!!draft);
  const [snapshot, setSnapshot] = useState(draft?.snapshot || initial || ""),
    [inputs, setInputs] = useState([]),
    [columns, setColumns] = useState([]),
    [schemaError, schemaIssue] = useState("");
  const editor = useRef(null);
  const [revision, reset] = useState(0);
  useEffect(() => {
    let active = true;
    api("/datasets")
      .then((items) => {
        if (!active) return;
        const valid = items.filter((d) => !d.issue);
        setInputs(valid);
        setSnapshot(
          (s) =>
            s ||
            valid.find((d) => d.name.startsWith("events-v1-tiny-"))?.name ||
            valid[0]?.name ||
            "",
        );
      })
      .catch((e) => active && schemaIssue(e.message));
    return () => {
      active = false;
    };
  }, []);
  useEffect(() => {
    if (!snapshot) return;
    let active = true;
    setColumns([]);
    schemaIssue("");
    api(`/datasets/${encodeURIComponent(snapshot)}`)
      .then((d) => active && setColumns(d.columns))
      .catch((e) => active && schemaIssue(e.message));
    return () => {
      active = false;
    };
  }, [snapshot]);
  function insert(key) {
    const view = editor.current;
    if (!view) return;
    const from = view.state.selection.main.from;
    const before = view.state.sliceDoc(Math.max(0, from - 1), from);
    view.dispatch(
      view.state.replaceSelection(
        ['"', "'", "."].includes(before) ? key : `"${key}"`,
      ),
    );
    view.focus();
  }
  const suggested =
    snapshot && /^[A-Za-z_][A-Za-z0-9_]{0,63}$/.test(column || "");
  const [jobs, setJobs] = useState([]),
    [selected, setSelected] = useState(null);
  const [name, setName] = useState(
      draft?.name ?? (suggested ? `Count by ${column}` : "Plays by device"),
    ),
    [source, setSource] = useState(
      draft?.source ??
        (suggested
          ? `def transform(events):\n    return events.groupBy("${column}").count()\n`
          : example),
    );
  const [preview, setPreview] = useState(null),
    [error, setError] = useState(""),
    [busy, setBusy] = useState(false);
  const file = useRef();
  useEffect(() => {
    if (dirty) drafts.set(route, { name, source, snapshot });
    else drafts.delete(route);
  }, [dirty, name, source, snapshot, route, drafts]);
  function replace() {
    return (
      !dirty || window.confirm("Discard your unsaved changes to this job?")
    );
  }
  useEffect(() => {
    let active = true;
    api("/jobs")
      .then((rows) => {
        if (active) setJobs(rows);
      })
      .catch((e) => setError(e.message));
    return () => {
      active = false;
    };
  }, []);
  function edit(title, text, imported = false) {
    if (!replace()) return;
    setDirty(imported);
    reset((n) => n + 1);
    setName(title);
    setSource(text);
    setSelected(null);
    setPreview(null);
    setError("");
  }
  async function perform(action) {
    setBusy(true);
    setError("");
    try {
      await action();
    } catch (e) {
      setError(e.message);
    } finally {
      setBusy(false);
    }
  }
  async function upload(event) {
    const input = event.target.files[0];
    event.target.value = "";
    if (!input) return;
    await perform(async () => {
      if (!/\.py$/i.test(input.name) || input.size > 65536)
        throw Error("Choose a .py file up to 64 KiB.");
      const text = new TextDecoder("utf-8", { fatal: true }).decode(
        await input.arrayBuffer(),
      );
      edit(
        input.name
          .slice(0, -3)
          .replace(/[^A-Za-z0-9 _.-]/g, " ")
          .replace(/^[^a-zA-Z0-9]+/, "")
          .slice(0, 80),
        text,
        true,
      );
    });
  }
  function load(job) {
    setDirty(false);
    reset((n) => n + 1);
    setSelected(job);
    setSource(job.source);
    setName(job.name);
    setPreview(job);
  }
  function register() {
    perform(async () => {
      const job = await api("/jobs", { name, source });
      load(job);
      setJobs((rows) => [job, ...rows.filter((r) => r.id !== job.id)]);
    });
  }
  return (
    <>
      <div className="line heading">
        <div>
          <h1>Job workspace</h1>
          <p>
            Choose an input, edit the transformation and validate it to see how
            rows move through the job.
          </p>
        </div>
        <input ref={file} hidden type="file" accept=".py" onChange={upload} />
        <button
          disabled={busy}
          className="primary"
          onClick={() => file.current.click()}
        >
          <Upload size={17} />
          Import .py file
        </button>
      </div>
      <div className="layout jobs">
        <aside>
          <label>
            Input snapshot
            <select
              disabled={busy}
              value={snapshot}
              onChange={(e) => {
                setSnapshot(e.target.value);
                setPreview(selected);
              }}
            >
              {inputs.map((d) => (
                <option value={d.name} key={d.name}>
                  {d.created ? `${d.dataset} · ${d.name.slice(-8)}` : d.name}
                </option>
              ))}
            </select>
          </label>
          {schemaError ? (
            <p role="alert">{schemaError}</p>
          ) : columns.length ? (
            <details open className="schema">
              <summary>Columns ({columns.length})</summary>
              {!selected && <p>Click to insert at the cursor.</p>}
              {columns.map((c) => (
                <button
                  key={c.name}
                  disabled={busy || !!selected}
                  onClick={() => insert(c.name)}
                >
                  <span>{c.name}</span>
                  <small>{c.type}</small>
                </button>
              ))}
            </details>
          ) : (
            <p>{snapshot ? "Reading schema…" : "No snapshot selected"}</p>
          )}
          <div className="line">
            <h3>Job versions</h3>
            <button
              className="addJob"
              disabled={busy}
              onClick={() => edit("", "")}
            >
              <Plus size={16} />
              New
            </button>
          </div>
          {[...drafts]
            .filter(([key]) => key !== route)
            .map(([key, d]) => (
              <button key={key} onClick={() => (location.hash = key)}>
                <strong>{d.name || "Untitled job"}</strong>
                <small>Unsaved draft</small>
              </button>
            ))}
          {jobs.length === 0 && (
            <p>
              Registered versions will appear here. Try the example or import
              your file.
            </p>
          )}
          {jobs.map((job) => (
            <button
              disabled={busy}
              key={job.id}
              aria-pressed={selected?.id === job.id}
              onClick={() =>
                replace() &&
                perform(async () => load(await api(`/jobs/${job.id}`)))
              }
            >
              <div className="line">
                <strong>{job.name}</strong>
                <small>v{job.version}</small>
              </div>
              <div className="line">
                <small>{job.issue ? "Review only" : "Ready"}</small>
                <small>{job.sha256.slice(0, 10)}</small>
              </div>
            </button>
          ))}
          <button
            className="sample"
            disabled={busy}
            onClick={() => edit("Plays by device", example)}
          >
            <FileCode2 size={17} />
            Load example
          </button>
        </aside>
        <article>
          <div className="line">
            <h2>
              {selected ? `${name} · v${selected.version}` : "PySpark editor"}
            </h2>
            {dirty && (
              <small role="status">Unsaved draft · kept in this tab</small>
            )}
            {selected && (
              <button onClick={() => edit(name, source)} disabled={busy}>
                <Copy size={16} />
                Edit as new version
              </button>
            )}
          </div>
          {!selected && (
            <label>
              Job name
              <input
                disabled={busy}
                value={name}
                maxLength={80}
                onChange={(e) => {
                  setDirty(true);
                  setName(e.target.value);
                }}
              />
            </label>
          )}
          <React.Suspense fallback={<p>Opening editor…</p>}>
            <Editor
              key={revision}
              {...{ source, columns, editor }}
              locked={!!selected || busy}
              onEdit={(text) => {
                setDirty(true);
                setSource(text);
                setPreview(null);
                setError("");
              }}
            />
          </React.Suspense>
          <div className="line editorTools">
            <small>
              {selected ? "Read-only version" : "Ctrl + Space for suggestions"}
            </small>
            <button
              className="primary"
              disabled={busy || !source.trim()}
              onClick={() =>
                perform(async () => {
                  const result = await api(
                    snapshot
                      ? `/jobs/validate?snapshot=${encodeURIComponent(snapshot)}`
                      : "/jobs/validate",
                    { source },
                  );
                  setPreview(result);
                })
              }
            >
              {busy ? "Working…" : "Validate job"}
            </button>
          </div>
          {!selected && (
            <>
              <p className="muted">
                Remove credentials and private data first. Validation reads the
                script locally. Registration keeps the source in PostgreSQL,
                accessible to clients of this local API.
              </p>
              <details>
                <summary>Supported Python format</summary>
                <p>
                  Use a single <code>transform(events)</code> function with one
                  return statement. Omit imports and session setup. Optionally
                  filter <code>events.event_type</code> by play, pause, seek,
                  heartbeat or stop.
                </p>
                <p>
                  Group by one to three columns from the selected dataset.
                  Finish with <code>.count()</code>,{" "}
                  <code>.sum("event_id")</code> or{" "}
                  <code>.sum("playback_position_ms")</code>.
                </p>
                <p>
                  Only the translated operations run in Spark. Other scripts can
                  be saved for review.
                </p>
              </details>
            </>
          )}
          {preview && <Contract job={preview} />}
          {selected && (
            <p className="muted">
              Source SHA-256: <code>{selected.sha256}</code>
            </p>
          )}
          {error && <p role="alert">{error}</p>}
          <div className="line actions">
            {!selected && preview && (
              <button
                className="primary"
                disabled={busy || !name.trim()}
                onClick={register}
              >
                {preview.issue ? "Save for review" : "Register version"}
              </button>
            )}
            {selected?.transform && (
              <button
                className="primary"
                disabled={busy}
                onClick={() => propose({ ...selected, snapshot })}
              >
                New experiment
                <ArrowRight size={16} />
              </button>
            )}
          </div>
        </article>
      </div>
    </>
  );
}
