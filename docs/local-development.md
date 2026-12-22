# Local development

Run `make setup check` with Python 3.12 and uv. `make up` starts Spark 3.5.5
standalone with two worker cores and 2 GiB of advertised executor memory. Allow
additional memory for Java, the driver and Docker. Run `make status` or `make logs`
to troubleshoot startup. `make down` stops the services. Keep the host awake.

```sh
uv run spillway preflight
uv run --script tools/check_mcp.py
```

The first check queries the master and History Server directly. The second
starts a temporary Kubeflow stdio server with isolated AWS configuration,
lists applications and exits. Neither submits a job.

| Command | Events | Sessions | Heavy sessions |
| --- | ---: | ---: | ---: |
| `make data-tiny` | 10,000 | 800 | 2 × 1,000 |
| `make data-small` | 1,000,000 | 70,000 | 5 × 40,000 |
| `make data-standard` | 30,000,000 | 2,000,000 | 25 × 200,000 |

DuckDB streams the seeded inputs to Snappy Parquet under `data/snapshots/`.
The manifest records the UTC window, generator and engine versions, counts and
file checksum. Use the partitioned Parquet paths when reading a snapshot.
The default standard file needs about 2 GB. Existing paths are protected;
use `uv run spillway data generate --profile small --seed 43` for another snapshot.
The tiny profile only exercises truncation with a reduced fixture cap.

## Propose an experiment

Start at the repository root with a clean, committed benchmark and catalogue.
`make db` starts PostgreSQL 16 on loopback port 55432 and applies Alembic
migrations. `make api` serves [interactive API docs](http://127.0.0.1:8765/docs).
The default Compose password is public and intended for local development only.
Keep the API and database on a trusted machine. Only approval requires a token. Set
`SPILLWAY_DATABASE_URL` to use a separate PostgreSQL database with psycopg.

With a tiny snapshot already generated, run in another terminal:

```sh
uv run spillway experiment create session-skew --snapshot events-v1-tiny-42-128
uv run spillway runs
```

Copy the baseline's `id` into `PARENT`, then propose a change:

```sh
PARENT='<baseline run UUID>'
uv run spillway variant new --from "$PARENT" \
  --set session.cap.position=before_window \
  --hypothesis 'Bound the rows reaching the final window' --spill-reduction 50
uv run spillway show "$PARENT"
uv run spillway repeat "$PARENT"
```

The tiny dataset exercises proposal creation; use a calibrated input to test
performance. The percentage above is a prediction. Repeating creates a distinct
proposal with the same specification. Requests never launch a Spark application.
The database records the manifest and digest, source revision and knob catalogue
digest. Historical manual runs remain in `EXPERIMENTS.md`.

`make test-integration` applies migrations and runs API tests in isolated
transactional schemas. Worker tests use simulated drivers and real Git worktrees.

## Dashboard

From the repository root use `make db` and `make dashboard` with Node.js 22.12+
and npm. Open `http://127.0.0.1:8766/dashboard/`. The dashboard starts its own
local API against the same database as the CLI. Leave the operator token out
of this process. The usual CLI and MCP API still uses port 8765. Restart the
dashboard after rebuilding assets or changing Python code.

- **Experiments** groups investigations by Spark job. Open an experiment to
  select its baseline or a numbered variant. Browser Back retraces run selections.
  **All experiments** returns to the directory. Historical examples live in
  **Calibration archive**. Search by name, snapshot, status, ID or changed setting. The
  connection indicator tracks the board stream; it cannot confirm worker health.
- Create an experiment from a local snapshot or propose one change from a
  worker run. For siblings select the same parent again. The browser never needs a token.
- On macOS, `make desktop` instead of `make dashboard` enables human confirmation
  and a single live worker. It processes any previously queued approvals. Check
  the queue first and do not run another worker alongside it. Open the exact
  `http://127.0.0.1:8766/dashboard/` URL. Select a proposed variant and click
  **Review and run**. If its baseline is proposed, the two existing runs form
  one exclusive plan. A validated parent allows a standalone variant. Selecting
  a baseline alone reviews only that baseline. Existing YAML plans use the CLI.
  The approval window lasts one hour from review, with 30 minutes per run.
  Check the digest and run IDs in the native prompt. Cancel or let the prompt
  time out to leave the proposals unchanged. **Stop experiment** requests
  cancellation of all unfinished plan members after macOS confirmation.
  Leave the app running until termination is confirmed. Only confirm prompts
  you initiated. This relies on control of the local desktop and is unsuitable
  for shared hosts. Remote agents must not have desktop automation privileges.
- Compare with the parent or original baseline. Predictions always refer to
  the parent. The review indicator is advisory. Check correctness, overlap,
  repeated measurements and plan evidence before selecting a baseline.
- The three read-only calibration records come from `EXPERIMENTS.md` and
  `web/calibration.json`. To regenerate the aggregate measurements on a lab
  retaining the original applications, run `uv run python tools/calibration.py`
  and review the diff before rebuilding. No Spark application is submitted.

Run `npm --prefix web test` for view logic and `npm --prefix web run format:check`
for formatting. With the dashboard running, the tiny snapshot present and
Chrome installed, run `npm --prefix web run smoke` for desktop and mobile checks.
The browser test uses intercepted responses for the comparison fixture and
writes screenshots under `.spillway/screenshots/`.

## Import a dataset

Open **Datasets → Import dataset** and choose a trusted local file. Use a
lowercase name beginning with a letter, up to 48 letters, digits and hyphens.
The lab accepts up to 32 MiB, 2 million rows and 64 columns. Use simple ASCII
column names beginning with a letter or underscore, with digits allowed after
the first character. Use at most 64 characters per name.

- CSV: UTF-8 with a header and comma delimiter. Fields stay text to preserve
  identifiers. Empty fields are null.
- Parquet: flat text, signed integers, floating point, decimal, boolean or date
  columns. Floating point columns and `count` are excluded from grouping.

The lab stores normalized Parquet in `data/snapshots/`. Import changed content
under the same name to add a version. Reimporting identical bytes under that
name selects the same snapshot. Earlier experiments keep their original files.
Only use data suitable for this local lab: API clients can preview rows and
Spark containers can read snapshots. Source uploads are staged temporarily.

**Preview** shows ten rows at most. **Column profile** uses the first 10,000
rows, so a large group can reflect file ordering. **Usage** links to experiments
on that exact snapshot. Select a column and **Create job** to edit a grouped
count. **Validate job** computes a preview using the selected input. Register
the job and select **New experiment** to review the snapshot before creating
the baseline. Built-in benchmarks require generated event snapshots.

## Read a Spark timeline

Open a measured experiment and select **Performance**. The first chart groups
elapsed time into four categories; it does not show their chronological order.
The stage timeline below plots each attempt from submission to completion on
a shared scale. Select an attempt for task counts, records read and written,
shuffle traffic and spill. Labels describe I/O counters. Spark can change the
stage numbering and the work in a stage between runs.

Overlapping intervals count once. Before, between and after intervals cover
the rest of the application duration. Missing or inconsistent timestamps hide
the timeline. Use **Overview** for task percentiles. Changes in final plan
operator counts help explain a hypothesis, but do not measure operator time.

## Explore the execution graph

Select **Graph** on a run with captured Spark SQL nodes. Switch between the
selected run and its references, then choose a SQL execution. Arrows follow
the saved SQL plan from inputs toward output. **Expand SQL paths** reveals
projections, column-to-row conversions and adaptive shuffle reads that the
compact view folds into single paths. Spark's unconnected code generation
containers are omitted. Green marks indicate an operator type absent from
the comparison run's captured plans when elapsed times are comparable.

Select a node to inspect its counters. Use **Stages to investigate** to rank
stage attempts across the application by wall time, shuffle reads, shuffle
writes or disk spill. Selecting a stage outlines operators whose metrics cite
a task from that attempt. Missing references are common. An operator can
cite more than one stage, and a stage can include many operators. Task totals
can include parallel work. Use **Performance** for elapsed time comparisons.

## Import a PySpark job

Run `make db` to apply migration 0007. Generate the tiny snapshot with
`make data-tiny` if it does not exist. Start the dashboard as above.

1. Open **Jobs**. Choose an input snapshot. Click a column to insert it or use
   Ctrl+Space for suggestions. Unsaved edits survive navigation within this
   tab. Register a version before closing or refreshing the page.
   Edit the example, paste a function or import a UTF-8 `.py`
   file (64 KiB maximum). Remove secrets and private information first. The
   local API exposes saved source to other clients with access to this lab.
2. Choose **Validate job**. This parses the source without importing it. If
   the selected input is compatible, DuckDB shows the input, filtered and grouped
   counts plus up to five expected groups. These are logical transformations.
   Only Spark execution produces measured stages. Validation alone does not
   store a version or submit work.
3. Choose **Register version**. Identical text under the same name reuses
   the existing version. **Edit as new version** preserves the earlier source.
4. Select **New experiment**, choose a snapshot, then **Create baseline**.
   For a paired experiment, create a variant before running the baseline.
   Change `spark.sql.shuffle.partitions` from 32 to another value in 2–2000,
   record a hypothesis and predict a percentage reduction in application
   duration. Review the variant to approve both runs in desktop mode.

```python
def transform(events):
    return (
        events.filter(events.event_type == "play")
        .groupBy("country", "device_type")
        .sum("playback_position_ms")
    )
```

Use exactly one function with one return statement, without imports, decorators,
type declarations, session setup or file operations. The optional `filter`
or `where` accepts `events.event_type == "play"` or another event type
(`pause`, `seek`, `heartbeat`, `stop`). Group by one to three distinct column
names available in the snapshot. Finish with `count()`, `sum("event_id")` or
`sum("playback_position_ms")`. Spark runs the approved operations through a
fixed adapter. Sums require signed integer inputs. Output schema, values and duplicate
rows are checked separately. Unsupported scripts can be saved for review only.
Remote datasets, custom dependencies and automated tuning recommendations
for imported jobs remain future work.

## Approve and queue one run

If port 8765 is occupied, set `export SPILLWAY_API_PORT=8767` in the terminal
running `make api` and in its CLI clients. The MCP bridge also accepts this
port setting. All clients stay on loopback. Check the server started successfully
before entering an approval. Keep the dashboard on its separate port 8766.

Run `make db` after updating to apply migrations. Provide the same randomly
generated `SPILLWAY_OPERATOR_TOKEN` (at least 32 characters) to `make api` and
the trusted operator CLI through a private environment. The API reads the token
at runtime and refuses approvals when it is absent or too short. For example,
in one trusted shell with a fresh API instance:

```sh
export SPILLWAY_OPERATOR_TOKEN="$(openssl rand -hex 32)"
make api &
# Once the API is listening, select an existing proposed run:
uv run spillway runs
RUN='<proposed run UUID>'
uv run spillway approve "$RUN" --minutes 30
uv run spillway show "$RUN"
```

Review the exact change, source commit, manifest, limits, prediction, output
and UTC deadline. Declining leaves the proposal unchanged. Confirming writes an
immutable approval for that run and prepares a local branch and checkout under
`.spillway/worktrees/exp-<experiment UUID>/<specification UUID>/`.
Repeats share the checkout and require independent approval. A checkout may
remain on disk if a later database operation fails. Spillway never resets it.

From a client without the token, `uv run spillway queue "$RUN"` can queue an
approved run once. The API checks the worktree, catalogue, manifest and every
Parquet digest again. Changed files cause a conflict. A deadline is absolute
and can be at most three hours out; each run is capped at 30 minutes within
that window. An expired approval stays on record. Use `repeat` to propose a
new execution. An enabled worker may submit the run as soon as it enters the queue.

**Trust boundary:** every client with the token acts as `local-operator`.
The token protects approval, cancellation and manual notebook rebuilds. Keep it out of agent
environments, command arguments and source control. A process with direct
database, host shell or Docker access can bypass the API. Use a restricted
agent environment before enabling unattended execution.

## Local worker

The host worker assumes the default `spillway` Compose project, local Docker
Desktop, and the repository root as its working directory. `make up` and `make db`
do not start the worker. Check `uv run spillway runs` before enabling it: it
will process existing queued approvals and reconcile previous submissions.

```sh
uv run python -m spillway.worker --dispatch --slots 1
```

Use a separate terminal without the operator token. One slot reserves two executor
cores, 512 MiB of executor heap and 1 GiB of driver heap. These are declared
budgets; allow extra memory for JVM overhead and other services. The two-slot
configuration requires four worker cores (`SPILLWAY_SPARK_CORES=4 make up` on
an idle cluster) and `--slots 2`. Use one worker process per lab. Two-slot
execution has only been exercised with simulated drivers.

The worker persists the driver name before launch and retains driver containers
and logs. Inspect `uv run spillway show "$RUN"` and `docker logs "spillway-$RUN"`.
From the trusted operator terminal, `uv run spillway cancel "$RUN" --reason
"Time budget"` requests cancellation. Keep the worker running until termination
is confirmed. Stopping the worker leaves launched drivers running under their
own deadline guards. Restart it to resume observation.

If driver identity or termination is uncertain, the run holds its slot in
`reconciliation_required`. Inspect Docker, the Spark master and History Server
before considering a repeat. A missing driver can require manual investigation.
Successful execution still requires independent output validation and metrics.

## Bounded plans

`uv run spillway plan prepare configs/validation.yaml` creates six unapproved
proposals in PostgreSQL. Save the returned plan ID as `PLAN`. Inspect it with
`uv run spillway plan show "$PLAN"`. The example fixes the standard snapshot,
one baseline and five siblings. Each sibling changes one setting from the
baseline: 64 partitions, early cap, 48 partitions, 96 partitions or 128 partitions.
The spill predictions are hypotheses for review.

In the operator terminal, `uv run spillway plan start "$PLAN" --minutes 60`
shows the specifications and prompts before queuing the full set. A running
worker can dispatch immediately. The shared deadline includes review time and
is limited to three hours. Each driver gets at most 30 minutes within that
window. Individual members cannot be approved separately.

The baseline runs alone. Its output must pass validation and its metrics must
be complete before siblings can start. The worker waits for pending correctness
checks on finished siblings. Two consecutive failures in this example close
admission; already running drivers retain their deadlines. To stop the entire
round, use `uv run spillway plan cancel "$PLAN" --reason "Operator stop"`.
Keep the worker running to confirm termination.

`plan show` reports measurements and peak concurrent reservations, counted
from dispatch until confirmed finish. Spark tasks may overlap for less time.
Check application IDs and History Server timestamps before reporting actual
concurrency. Overlapping runs yield qualified comparisons; repeat promising
changes in isolation before making a performance claim.

## Inspect completed runs

From the repository root the worker reads completed application history via
`tools/check_mcp.py`, validates successful output using the original snapshot,
and updates `EXPERIMENTS.md`. Local output copies stay under `.spillway/results`.
Raw responses and normalised metrics live in PostgreSQL. A transient failure
retries only the pending measurement or validation, up to five attempts. Check
`collection_note` in `spillway show` if evidence remains unavailable.

```sh
uv run spillway compare "$RUN"
uv run spillway compare "$RUN" --json
uv run spillway log rebuild
```

Comparisons require the API and PostgreSQL. They work with the Spark cluster
and MCP server offline. The JSON includes per-stage quantiles and initial/final
SQL operators. The operator-only rebuild action and worker use the same writer.
Keep manual notes outside the generated markers. The writer skips an unchanged
notebook and refuses to replace uncommitted edits or discard existing run IDs.
It commits just the notebook locally and never pushes. Review before publication.

The calibration runs predate the API; their original application IDs are
available for direct inspection without adding synthetic database records.

Pass standalone application IDs to compare Kubeflow stage spill with native REST
by stage and attempt. Raw responses stay under `.spillway/history`. Run output
validation separately against a local copy of the Spark output including `_SUCCESS`.

```sh
uv run --script tools/check_mcp.py app-20261221104409-0001
uv run spillway validate data/snapshots/events-v1-standard-42-128 .spillway/exp001/r003
```

These IDs and paths refer to the original lab. The validator checks manifest hashes,
input counts, unique IDs, required fields and every output row with multiplicity.
It compares the four published features per session, not individual event membership.

An in-container timeout did not bound wall time in exp001. The new wrapper checks
both wall time and a monotonic timer, reserving five seconds for shutdown. The
host worker independently checks the persisted deadline. Neither can act while
the host is asleep. Keep it awake and supervise the first live run.
