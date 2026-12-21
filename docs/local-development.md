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
