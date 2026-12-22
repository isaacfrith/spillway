import React, { useEffect, useRef, useState } from "react";
import { Database, Upload, X, FileCode2 } from "lucide-react";
import { jobTitle, format } from "./model";
import "./datasets.css";
const family = (d) => `${d.created ? "upload" : "lab"}:${d.dataset}`;

function Import({ api, close, done }) {
  const dialog = useRef();
  const [file, setFile] = useState(null),
    [name, setName] = useState(""),
    [error, setError] = useState(""),
    [busy, setBusy] = useState(false);
  useEffect(() => dialog.current.showModal(), []);
  async function submit(e) {
    e.preventDefault();
    const kind = file.name.split(".").pop().toLowerCase();
    if (
      !["csv", "parquet"].includes(kind) ||
      file.size > 32 * 1024 ** 2 ||
      !file.size
    )
      return setError("Select a non-empty CSV or Parquet file up to 32 MiB.");
    setBusy(true);
    try {
      done(await api(`/datasets?name=${name}&kind=${kind}`, file));
    } catch (e) {
      setError(e.message);
      setBusy(false);
    }
  }
  return (
    <dialog
      ref={dialog}
      onCancel={(e) => (busy ? e.preventDefault() : close())}
    >
      <form onSubmit={submit}>
        <div className="line">
          <h2>Import dataset</h2>
          <button
            type="button"
            aria-label="Close"
            disabled={busy}
            onClick={close}
          >
            <X size={16} />
          </button>
        </div>
        <p>
          Choose a trusted local file up to 32 MiB, 2 million rows and 64
          columns. Use simple column names without spaces.
        </p>
        <label>
          CSV or Parquet file
          <input
            type="file"
            accept=".csv,.parquet"
            required
            disabled={busy}
            onChange={(e) => {
              const next = e.target.files[0];
              setFile(next);
              setError("");
              if (next)
                setName(
                  next.name
                    .replace(/\.[^.]+$/, "")
                    .toLowerCase()
                    .replace(/[^a-z0-9]+/g, "-")
                    .replace(/^[^a-z]+/, "")
                    .slice(0, 48),
                );
            }}
          />
        </label>
        <label>
          Dataset name
          <input
            required
            disabled={busy}
            pattern="[a-z][a-z0-9\-]*"
            maxLength={48}
            value={name}
            onChange={(e) => setName(e.target.value)}
            placeholder="customer-orders"
          />
        </label>
        <p>
          Use lowercase letters, digits and hyphens. Reuse a name to add a
          version. CSV needs a header; values stay as text. Parquet supports
          flat text, numbers, dates and booleans.
        </p>
        <p>
          Snapshots are retained on this computer. Anyone with access to the lab
          API can preview rows. Remove sensitive data first.
        </p>
        {error && <p role="alert">{error}</p>}
        <button className="primary" disabled={busy}>
          {busy ? "Importing…" : "Save snapshot"}
        </button>
      </form>
    </dialog>
  );
}
function Snapshot({ api, item, versions, show, select }) {
  const [data, setData] = useState(null),
    [tab, setTab] = useState("Preview"),
    [error, setError] = useState("");
  const [column, setColumn] = useState("");
  useEffect(() => {
    let active = true;
    api(`/datasets/${item.name}`)
      .then((d) => {
        if (active) {
          setData(d);
          setColumn(
            d.columns
              .filter((c) => c.groupable && c.distinct > 1)
              .sort((a, b) => a.distinct - b.distinct)[0]?.name ||
              d.columns.find((c) => c.groupable)?.name ||
              "",
          );
        }
      })
      .catch((e) => active && setError(e.message));
    return () => {
      active = false;
    };
  }, [item.name]);
  if (!data)
    return <article>{error || "Checking files and reading a sample…"}</article>;
  const n = Math.min(data.rows, 10000);
  return (
    <article>
      <div className="line">
        <h2>{data.dataset}</h2>
        {data.created && (
          <select
            aria-label="Snapshot version"
            value={data.name}
            onChange={(e) => show(`Datasets/${e.target.value}`)}
          >
            {versions.map((v, i) => (
              <option value={v.name} key={v.name}>
                v{versions.length - i} · {new Date(v.created).toLocaleString()}
              </option>
            ))}
          </select>
        )}
      </div>
      <p>
        {data.rows.toLocaleString()} rows · {data.columns.length} columns ·{" "}
        {format("stored_bytes", data.bytes)} stored as Parquet
      </p>
      {data.format === "CSV" && (
        <p>CSV values are stored as text. Empty fields are null.</p>
      )}
      <div className="tabs">
        {["Preview", "Column profile", `Usage (${data.usage.length})`].map(
          (t) => (
            <button key={t} aria-pressed={t === tab} onClick={() => setTab(t)}>
              {t}
            </button>
          ),
        )}
      </div>
      {tab === "Preview" ? (
        <>
          <p>
            First {data.preview.length} rows · values truncated at 120
            characters
          </p>
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  {data.columns.map((c) => (
                    <th key={c.name}>
                      {c.name}
                      <br />
                      <small>{c.type}</small>
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {data.preview.map((row, i) => (
                  <tr key={i}>
                    {row.map((cell, j) => (
                      <td key={j}>{cell ?? <em>null</em>}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      ) : tab === "Column profile" ? (
        <>
          <p>
            First {n.toLocaleString()} rows. A large share for one value,
            including null, can indicate skew when grouping.
          </p>
          <div className="scroll">
            <table>
              <thead>
                <tr>
                  <th>Column</th>
                  <th>Type</th>
                  <th>Nulls</th>
                  <th>Distinct non-null</th>
                  <th>Largest group</th>
                </tr>
              </thead>
              <tbody>
                {data.columns.map((c) => (
                  <tr key={c.name}>
                    <td>{c.name}</td>
                    <td>{c.type}</td>
                    <td>{c.nulls}</td>
                    <td>{c.distinct.toLocaleString()}</td>
                    <td>
                      <meter min={0} max={n} value={c.largest} />{" "}
                      {((100 * c.largest) / n).toFixed(2)}%
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      ) : data.usage.length ? (
        data.usage.map((u) => (
          <button className="usage" key={u.id} onClick={() => select(u.id)}>
            {u.name} · {jobTitle(u)}
          </button>
        ))
      ) : (
        <p>No experiments use this snapshot yet.</p>
      )}
      <div className="builder">
        <h3>Count rows by column</h3>
        <p>Open an editable PySpark job with this snapshot selected.</p>
        {column ? (
          <div className="line start">
            <select
              aria-label="Group by column"
              value={column}
              onChange={(e) => setColumn(e.target.value)}
            >
              {data.columns
                .filter((c) => c.groupable)
                .map((c) => (
                  <option key={c.name}>{c.name}</option>
                ))}
            </select>
            <button
              className="primary"
              onClick={() => show(`Jobs/${item.name}/${column}`)}
            >
              <FileCode2 size={16} />
              Create job
            </button>
          </div>
        ) : (
          <p>No supported grouping columns.</p>
        )}
      </div>
      <details>
        <summary>Snapshot identity</summary>
        <p>{data.name}</p>
        <small>Manifest SHA-256: {data.sha256}</small>
      </details>
    </article>
  );
}
export function Datasets({ api, id, show, select }) {
  const [items, setItems] = useState(null),
    [error, setError] = useState(""),
    [adding, add] = useState(false);
  useEffect(() => {
    let active = true;
    api("/datasets")
      .then((rows) => active && setItems(rows))
      .catch((e) => active && setError(e.message));
    return () => {
      active = false;
    };
  }, []);
  const groups = new Map();
  for (const d of items || []) {
    if (!groups.has(family(d))) groups.set(family(d), []);
    groups.get(family(d)).push(d);
  }
  const item = id ? items?.find((d) => d.name === id) : items?.[0];
  return (
    <>
      <div className="line heading">
        <div>
          <h1>Datasets</h1>
          <p>
            Explore your inputs and choose a frozen version for a Spark job.
          </p>
        </div>
        <button className="primary" disabled={!items} onClick={() => add(true)}>
          <Upload size={17} />
          Import dataset
        </button>
      </div>
      {error ? (
        <p role="alert">{error}</p>
      ) : !items ? (
        <p>Loading…</p>
      ) : !items.length ? (
        <article>Import a CSV or Parquet file to get started.</article>
      ) : (
        <div className="layout datasets">
          <aside>
            {[true, false].map((imported) => {
              const rows = [...groups.values()].filter(
                ([d]) => !!d.created === imported,
              );
              return rows.length ? (
                <React.Fragment key={String(imported)}>
                  <h3>{imported ? "Your datasets" : "Lab snapshots"}</h3>
                  {rows.map(([d, ...rest]) => (
                    <button
                      key={d.name}
                      aria-pressed={!!item && family(item) === family(d)}
                      onClick={() => show(`Datasets/${d.name}`)}
                    >
                      <div className="line start">
                        <Database size={16} />
                        <strong>{d.dataset}</strong>
                      </div>
                      <div className="line">
                        <small>
                          {d.issue ||
                            `${d.rows.toLocaleString()} rows · ${d.format}`}
                        </small>
                        <small>
                          {rest.length
                            ? `${rest.length + 1} versions`
                            : format("stored_bytes", d.bytes)}
                        </small>
                      </div>
                    </button>
                  ))}
                </React.Fragment>
              ) : null;
            })}
          </aside>
          {item ? (
            <Snapshot
              key={item.name}
              {...{ api, item, show, select }}
              versions={groups.get(family(item))}
            />
          ) : (
            <article>Select an available snapshot.</article>
          )}
        </div>
      )}
      {adding && (
        <Import
          api={api}
          close={() => add(false)}
          done={(d) => {
            add(false);
            setItems((rows) =>
              [d, ...rows.filter((x) => x.name !== d.name)].sort((a, b) =>
                b.created.localeCompare(a.created),
              ),
            );
            show(`Datasets/${d.name}`);
          }}
        />
      )}
    </>
  );
}
