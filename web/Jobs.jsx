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
          <dd>{plan.total ? `Sum of ${plan.total}` : "Row count"} per group</dd>
        </div>
      </dl>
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

export function Jobs({ api, propose, snapshot, column }) {
  const suggested =
    snapshot && /^[A-Za-z_][A-Za-z0-9_]{0,63}$/.test(column || "");
  const [jobs, setJobs] = useState([]),
    [selected, setSelected] = useState(null);
  const [name, setName] = useState(
      suggested ? `Count by ${column}` : "Plays by device",
    ),
    [source, setSource] = useState(
      suggested
        ? `def transform(events):\n    return events.groupBy("${column}").count()\n`
        : example,
    );
  const [preview, setPreview] = useState(null),
    [error, setError] = useState(""),
    [busy, setBusy] = useState(false);
  const file = useRef();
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
  function edit(title, text) {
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
      );
    });
  }
  function load(job) {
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
          <h1>Spark jobs</h1>
          <p>
            {snapshot
              ? `Selected input: ${snapshot}`
              : "Register a PySpark transformation and test it against a frozen snapshot."}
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
              {selected ? `${name} · v${selected.version}` : "Import a job"}
            </h2>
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
                onChange={(e) => setName(e.target.value)}
              />
            </label>
          )}
          <label>
            PySpark source
            <textarea
              className="source"
              spellCheck={false}
              readOnly={!!selected || busy}
              value={source}
              onChange={(e) => edit(name, e.target.value)}
              placeholder="Paste your transform(events) function here"
            />
          </label>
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
            {!selected && !preview && (
              <button
                className="primary"
                disabled={busy || !source.trim()}
                onClick={() =>
                  perform(async () =>
                    setPreview(
                      await api(
                        snapshot
                          ? `/jobs/validate?snapshot=${encodeURIComponent(snapshot)}`
                          : "/jobs/validate",
                        { source },
                      ),
                    ),
                  )
                }
              >
                Validate job
              </button>
            )}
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
