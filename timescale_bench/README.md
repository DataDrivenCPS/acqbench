# timescale_bench: bulk writes and reads of 36 × 100k rows in TimescaleDB

Where does the time go when acquirium stores a large dataset in Postgres? A user
reported that storing 30+ columns of 100k+ rows through acquirium takes minutes
where plain Postgres takes seconds, and suspected `INSERT … ON CONFLICT` being
used even for brand-new data. This bench writes the same 3.6M rows five ways,
then reads them back three ways, on the same Postgres, inside the
resource-capped box (`vm/`).

| Variant | What writes the rows |
|---|---|
| `acquirium` | the acquirium server, `POST /insert_timeseries_arrow` |
| `acquirium-json` | the same server, `POST /insert_timeseries` |
| `acq-sql-replay` | acquirium's own write SQL, replayed with psycopg, no server: revision bump, `COPY` into a temp staging table, `INSERT … SELECT … ON CONFLICT DO UPDATE` |
| `acq-schema-copy` | plain `COPY` into acquirium's own table, with the indexes acquirium created |
| `plain-copy` | plain `COPY` into a bare hypertable: no indexes, no unique constraint |

The differences are the answer: acquirium − replay is what the server adds on
top of its SQL; replay − schema-copy is the staging + `ON CONFLICT` merge
versus `COPY` into the same table; schema-copy − plain is the indexes.

Reads run seven queries (latest point, latest 1,000, 1 day, 30 days, a whole
stream, a week of every stream, everything) against acquirium over HTTP,
against acquirium's table with the exact SQL acquirium issues, and against the
bare table. Every read ends in a Polars frame in the client.

## Running it

From the repo root, with the box up (`vm/benchvm up`):

```bash
vm/benchvm exec python timescale_bench/bench.py --out timescale_bench/results/<name>
python3 timescale_bench/make_report.py timescale_bench/results/<name>
```

`--ref` (default `git:main`), `--streams` (36), `--rows` per stream (100,000),
`--reps` (3) and `--warmup` (1) change the shape. A run takes about 15 minutes
at the defaults, plus a few minutes the first time to install the ref and build
its warm template.

## Method

- **The same data for every variant.** 36 streams × 100,000 float samples at
  5-minute steps from 2025-01-01 (about a year), generated deterministically.
- **One stream per request or transaction, in order,** as a study storing its
  columns does. Request bodies and `COPY` payloads are encoded before the timed
  region; encode time is recorded separately.
- **Every pass starts from an emptied table** (`TRUNCATE` then `CHECKPOINT`),
  with stream registrations kept, so every row is new data. That is the case
  the report is about. 1 warmup pass, then 3 measured ones; medians reported.
- **One Postgres for everything:** the harness's timescale service, tuned for
  the box it runs in (`TS_TUNE_*` from the box's cgroup limits). It keeps its
  data on tmpfs, so there is no disk I/O in these numbers.
- **The acquirium server is stopped** before the direct variants run, so it
  does not compete with them for the box's CPUs.
- **The replayed SQL is pinned** to acquirium `cbf6020b`; the run warns if the
  ref resolves to another commit.
- **CPU attribution:** each pass records the CPU used by the Postgres
  container (its cgroup), the acquirium server (its process tree) and the
  benchmark process.
- **Correctness checks:** every write must report 100,000 rows; every pass
  must leave exactly 3.6M rows; every read must return the expected row count.

## Notes

- The harness's `Client` predates two API changes on acquirium main:
  `/insert_graph` now requires `source_id`, and the insert endpoints take
  `stream_name` rather than `ref_name`. This bench builds those requests
  itself. The harness's `write_*` and `ingest_query` workloads will fail
  against main until `src/acqbench/protocol.py` catches up.
- Templates are cached under `.cache/templates/by-commit/<sha>/`. The harness's
  own cache is keyed by ref name only and would reuse a stale `git-main`
  template from an older commit.

## The Escapement branch (`bench_escapement.py`)

On `gtf-data-processing-model`, acquirium stores readings in Escapement instead
of its own Timescale tables. A request holds at most 10,000 rows, writes are
applied asynchronously in epochs, and the store compresses chunks older than
seven days before each epoch. `bench_escapement.py` runs the same data and
read battery against that branch:

| Variant | What writes the rows |
|---|---|
| `acquirium` | the server, `POST /insert_timeseries_arrow`, 10 requests per stream, the last one waits for publication (as acquirium's client does) |
| `acquirium-json` | the same through `POST /insert_timeseries` |
| `acquirium-nowait` | every request sent without waiting, then one wait at the end |
| `escapement` | Escapement alone from Python (`escapement_direct.py`, run with the ref's interpreter), same requests and engine settings |
| `esc-schema-copy` | plain `COPY` into Escapement's `readings` table layout |
| `plain-copy` | the bare hypertable |

Each acquirium and Escapement pass starts from an empty Escapement schema; the
server restarts for every pass, keeping its graph. `--start today` moves the
data out of the compression horizon (it then runs into the future), which
isolates what compression costs. `escapement_breakdown.py RESULTS_DIR` logs
every Postgres statement of one Escapement pass, for 2025 data and for data
from today, and sums the time per statement.

```bash
vm/benchvm exec python timescale_bench/bench_escapement.py --out timescale_bench/results/<name>
vm/benchvm exec python timescale_bench/bench_escapement.py --start today --out timescale_bench/results/<name>-today
vm/benchvm exec python timescale_bench/escapement_breakdown.py timescale_bench/results/<name>
```

The branch reads half-open `[start, end)` ranges; the bench shifts
`read_shapes`'s inclusive ends by one step so every query returns the same rows.

## DPR SCADA CSVs through the CSV driver (`csv_ingest.py`)

`csv_ingest.py` ingests the CSVs in `../DPR Pilot Logs New/` (newest first, in batches of `--batch` files) through acquirium's own `CSVIngestDriver`, on Escapement's Postgres store (`--backend postgres`, a separate disk-backed TimescaleDB container on port 55434 with `pg_stat_statements`) or its DuckDB store (`--backend duckdb`). After each batch it waits for publication, measures the store, and starts another batch only while `--budget-hours` allows.

| File | Role |
|---|---|
| `csv_ingest.py` | Controller: Postgres container, server, batches, storage, `pg_stat_statements` by statement shape |
| `csv_ingest_client.py` | Runs the driver file by file under the branch's interpreter, timing each driver step |
| `csv_instrument/sitecustomize.py` | Loaded by the server through `PYTHONPATH`: times each ingest step per request and samples the engine's status |
| `csv_recover.py` | Restarts a run's server on its store after a crash and records what survived |
| `csv_report.py` | Summarises a run: per-batch speed and storage, client/server steps, engine phases, statements |

Results: [reports/dpr_csv_ingest_escapement_2026-12-09.md](../reports/dpr_csv_ingest_escapement_2026-12-09.md).

## Escapement alone, epoch by epoch (`escapement_profile.py`)

`escapement_profile.py` drives an Escapement engine directly (`escapement_profile_worker.py`, no acquirium) with a backfill shaped like the CSV ingest, on plain Postgres, on uncompressed Timescale chunks and on compressed ones, and accounts for the publishing connection's time from Postgres's statement log. `--diagnose` adds `auto_explain` and keeps the log. Results: [reports/escapement_epoch_profile_2026-12-09.md](../reports/escapement_epoch_profile_2026-12-09.md).
