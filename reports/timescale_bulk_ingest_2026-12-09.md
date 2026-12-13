# Bulk ingest into TimescaleDB: where acquirium's time goes (36 streams × 100k rows)

Follow-up on the gtf-data-processing-model branch, which replaces this write path: [timescale_bulk_ingest_escapement_2026-12-09.md](timescale_bulk_ingest_escapement_2026-12-09.md).

**Result in one line:** storing 3.6M rows through acquirium main takes **26.6 s** over Arrow and **31.6 s** over JSON, against **5.6 s** for plain `COPY` into acquirium's own table and **2.7 s** into a bare hypertable. About **17 s of the 26.6 s is acquirium's `INSERT … ON CONFLICT DO UPDATE`**. The server's own work adds only 3 s, and the indexes acquirium needs add 3 s. Reads through acquirium are as fast as direct psycopg for bulk data; the server adds 1–2 ms per request.

Prompted by a user report (flex-orchestrator storing 30+ columns of 100k+ rows): acquirium is about 10× slower than basic Postgres, and the suspect is `ON CONFLICT` used even for brand-new data. Measured inside the 4-vCPU / 8 GiB box (`vm/`) with `timescale_bench/`; raw numbers in `timescale_bench/results/2026-12-09-main-36x100k/`.

## Findings

**1. The `ON CONFLICT` merge is two thirds of the write time.** acquirium's write transaction for one stream has five statements: revision bump, temp staging table, `COPY` into it, stream-id insert, then `INSERT … SELECT … ORDER BY stream_id, ts ON CONFLICT (stream_id, ts) DO UPDATE`. Timed one by one (median per stream, 3 passes of 36 streams):

| Statement | acquirium (ms) | Same, without `ON CONFLICT` (ms) |
|---|--:|--:|
| revision bump | 0.7 | 0.7 |
| create staging table | 1.1 | 1.0 |
| `COPY` into staging | 68 | 68 |
| insert stream ids | 9.5 | 9.3 |
| **merge into the hypertable** | **599** | **128** |
| commit | 2.4 | 3.3 |
| **36 streams, total** | **24.6 s** | **7.6 s** |

Dropping the clause alone, with the same staging table, join and sort, takes the transaction from 24.6 s to 7.6 s, about 2 s more than a direct `COPY` (5.6 s). With the clause, Postgres checks the unique `(stream_id, ts)` index for a conflict before inserting each row. For new data that check never finds anything.

**2. The server itself is not the problem.** Over Arrow, the server adds 3.0 s on top of its SQL (80 ms per stream) and uses 3.6 CPU-seconds. Postgres uses 26.3 CPU-seconds in a 26.6 s pass, so one Postgres backend is busy the whole time. JSON costs 5 s more than Arrow (+133 ms per stream), almost all of it server CPU parsing the body (8.7 s vs 3.6 s).

**3. acquirium's indexes double the cost of a plain `COPY`** (2.7 → 5.6 s): the unique `(stream_id, ts)` index, the `last_revision` index, and wider rows (374 vs 181 MiB). They're what keeps reads fast (see 4), so dropping them isn't the fix.

**4. Reads are fine on the server side.** acquirium matches direct psycopg on bulk reads: 2.67 s vs 2.60 s for all 3.6M rows, and 72 vs 73 ms for one 100k-row stream. Both decode rows into Python one at a time. The server adds 1–2 ms per request, which shows only on small queries and on 36-request fan-outs (a week of every stream: 130 vs 72 ms). A `COPY … TO STDOUT` read parsed by Polars takes 1.83 s for all 3.6M rows, 1.4× faster than row fetching. The bare table, with no index, is slower on every read (3.56 s for everything).

**5. Writes are serialized.** Not measured here, but visible in the code: every write takes the store's lock and its one persistent connection (`RevisionPublisher.publish` → `_lock`, `_write_conn`). So concurrent requests would queue behind each other, and the box's other 3 CPUs stay idle during ingest.

## How this relates to the user's table

Their numbers went through a different path. They used the study API (`record()`, JSON, `/experiments/runs/{id}/record`) through acquirium's Python client library. This bench drives the plain timeseries endpoints over raw HTTP and does not exercise either of those.

- Their "Store SignalFrame, 36 cols" took 167 s, of which 15.7 s was client-library time (adapter) and 151 s HTTP (wire). Here the same row count takes 27–32 s server-side. The other ~120 s is either the study path or their environment; **this bench cannot say which**. Measuring `record()` is the next step.
- Their "Read dataset, 36 cols" took 9.4 s, of which 7.6 s was in the client library and 1.45 s on the wire. That matches finding 4: the server reads quickly, and the cost is in the client library.
- The overall ratio matches their "10× slower than basic Postgres": 10× (Arrow) and 12× (JSON) against a bare-table `COPY`.

## What would help, in order of measured payoff

1. **Skip `ON CONFLICT` for data that can't conflict.** Measured: −17 s of 26.6 s. Keeping the staging table and replacing the merge with a plain `INSERT … SELECT` gives 7.6 s; `COPY` straight into the hypertable gives 5.6 s. Upsert semantics still need a guard. One option is to check, per stream, whether any row already exists in the batch's `[min ts, max ts]` range: one probe on the existing unique index, then use the fast path when the range is empty and the merge otherwise. The cost of that check was not measured.
2. **Arrow for study `record()`.** Measured on the timeseries endpoints: −5 s (−16%). Worth doing, but it is second to item 1.
3. **Look at the client library for reads.** The server reads 3.6M rows in about 2.7 s. The 7.6 s the user saw is client-side. Reading with `COPY` instead of fetching rows cut bulk reads by 30% here (1.83 vs 2.60 s), which the server could do too.

## Caveats

- **No disk I/O.** Postgres keeps its data on tmpfs (the harness's choice, to remove disk variance). On disk, every commit adds a WAL flush, and absolute times will be higher.
- **One client, writing streams one after another,** in the same box, so it shares the 4 CPUs with the server and Postgres. The client used ≤0.14 CPU-seconds per pass.
- **No compression.** acquirium's 7-day compression policy did not run during the bench (0 compressed chunks); its first run is 12 h after the table is created.
- **Memory peaks include page cache.** The whole box peaked at 4.2–5.5 GiB of 8 GiB.
- **One commit of acquirium:** main at `cbf6020b`. The 0.5.x storage rework is not measured.

## Setup

| | |
|---|---|
| Box | 4 CPUs pinned to 4-7 (Intel(R) Core(TM) Ultra 7 265F), 8,192 MiB memory, swap 0 |
| Postgres | 17.12, TimescaleDB 2.32.2, `timescale/timescaledb:latest-pg17`, data on tmpfs (acqbench services) |
| Postgres tuning | shared_buffers 2048 MiB, effective_cache_size 6144 MiB, work_mem 16 MiB, max_wal_size 1024 MB, synchronous_commit on |
| acquirium | `git:main` → `0.4.1+cbf6020b1ce4`, server boot 5.2 s from a warm template |
| Data | 36 streams × 100,000 rows = 3,600,000 rows, 5min steps from 2025-01-01, float values |
| Method | one stream (one request / one transaction) at a time; 1 warmup + 3 measured passes, each into an emptied table; medians reported |
| Client | Python 3.12.3, psycopg 3.3.10, polars 2.2.0, running in the same box |

## Writes: 3,600,000 rows, one stream at a time

| Variant | Total (s) | Per stream (ms) | Rows/s | × plain | Postgres CPU (s) | Server CPU (s) | Client CPU (s) | Table + indexes |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| **acquirium** — acquirium server, `POST /insert_timeseries_arrow` | 26.6 (26.6–26.8) | 738 | 135,201 | 10.0× | 26.3 | 3.58 | 0.11 | 374 MiB (138 MiB index) |
| **acquirium-json** — acquirium server, `POST /insert_timeseries` (JSON) | 31.6 (31.3–31.9) | 870 | 113,748 | 11.8× | 27.2 | 8.65 | 0.12 | 374 MiB (138 MiB index) |
| **acq-sql-replay** — acquirium's write SQL run directly: staging `COPY` + `INSERT … ON CONFLICT` | 23.6 (23.5–24.5) | 657 | 152,633 | 8.8× | 24.6 | — | 0.14 | 374 MiB (138 MiB index) |
| **acq-schema-copy** — acquirium's table and indexes, plain `COPY` | 5.55 (5.54–5.56) | 153 | 648,181 | 2.1× | 5.59 | — | 0.06 | 369 MiB (132 MiB index) |
| **plain-copy** — bare hypertable, no indexes or constraints, plain `COPY` | 2.67 (2.67–2.67) | 73.8 | 1,347,305 | 1.0× | 2.63 | — | 0.06 | 181 MiB (0 MiB index) |

Total is the median wall time of the measured passes (min–max in brackets). Per stream is the median of every stream's write across those passes. CPU is what each party used during a pass: the Postgres container's cgroup, the acquirium server's process tree, and the benchmark process.

### Where the time goes

| Difference | Total (s) | Per stream (ms) | Postgres CPU (s) |
|---|--:|--:|--:|
| JSON instead of Arrow (same server) | +5.0 | +133 | +0.8 |
| acquirium server on top of its own SQL (HTTP, Polars, dedupe, CSV, revision) | +3.0 | +80 | +1.7 |
| staging table + `ON CONFLICT` merge instead of `COPY`, same table | +18.0 | +504 | +19.0 |
| acquirium's indexes and wider rows instead of a bare table | +2.9 | +79 | +3.0 |

## Reads: median latency (ms), ending in a Polars frame in the client

| Query | Rows | acquirium (HTTP, Arrow) | acquirium's table, direct SQL | bare table, direct SQL | acquirium ÷ direct |
|---|--:|--:|--:|--:|--:|
| latest_1 — newest point, one stream | 1 | 2.5 | 0.53 | 1.2 | 4.8× |
| latest_1000 — newest 1,000 points, one stream | 1,000 | 2.7 | 1.6 | 3.7 | 1.7× |
| window_1day — 1 day, one stream (288 rows) | 288 | 1.8 | 0.80 | 1.9 | 2.3× |
| window_30days — 30 days, one stream (8,640 rows) | 8,640 | 8.5 | 6.6 | 12.6 | 1.3× |
| full_stream — whole stream (100,000 rows) | 100,000 | 71.7 | 73.1 | 101 | 1.0× |
| all_streams_1week — 1 week, all 36 streams (72,576 rows) | 72,576 | 130 | 71.7 | 174 | 1.8× |
| all_streams_full — every row, all 36 streams (3,600,000 rows) | 3,600,000 | 2,665 | 2,602 | 3,557 | 1.0× |

Peak memory of the whole box during the writes: acquirium 5,101 MiB, acquirium-json 5,519 MiB, acq-sql-replay 4,437 MiB, acq-schema-copy 4,249 MiB, plain-copy 4,198 MiB.

Merge-statement breakdown and the `COPY` read: `timescale_bench/merge_breakdown.py` → `merge_breakdown.json`.

## Reproduce

```bash
vm/benchvm up                         # 4 CPUs (P-cores 4-7), 8 GiB, no swap
vm/benchvm exec python timescale_bench/bench.py --out timescale_bench/results/2026-12-09-main-36x100k
vm/benchvm exec python timescale_bench/merge_breakdown.py timescale_bench/results/2026-12-09-main-36x100k
python3 timescale_bench/make_report.py timescale_bench/results/2026-12-09-main-36x100k
```
