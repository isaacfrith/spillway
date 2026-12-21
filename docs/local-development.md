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
transactional schemas. The recovery function quarantines expired worker leases;
it still needs a worker to invoke it and reconcile Spark application evidence.

## Approve and queue one run

Run `make db` after updating to apply migration 0002. Provide the same randomly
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
new execution. Queuing currently stops at the database state transition.
The future worker must recheck approval and the deadline at dispatch.

**Trust boundary:** every client with the token acts as `local-operator`.
The token protects the HTTP approval route only. Keep it out of agent
environments, command arguments and source control. A process with direct
database, host shell or Docker access can bypass the API. Use a restricted
agent environment before enabling unattended execution.

## Inspect completed runs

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

An in-container timeout did not bound wall time in exp001. The host supervisor
checks absolute and monotonic deadlines and requests cancellation after a clock
jump. Runner integration and confirmation of Spark termination remain outstanding.
Keep the host awake and avoid unattended submissions until recovery is tested.
