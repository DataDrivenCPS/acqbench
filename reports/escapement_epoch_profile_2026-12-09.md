# Where an Escapement epoch's time goes on Postgres (Escapement 0.4.5 alone, 2026-12-09)

**Result in one line:** compression explains only the slow `INSERT` (5.5× per epoch). A second cost is independent of it: every epoch loads all of its keys into an unindexed temp table and joins `DELETE` statements against it to move replaced readings to history, even when the epoch replaces nothing. That takes a third of the time on plain Postgres. On a compressed chunk, single statements of 4–20 s made a newest-first backfill 1.6× slower than an oldest-first one.

No acquirium is involved: `escapement_profile_worker.py` calls `Engine.write` directly. Same box (4 vCPU, 8 GB), Postgres 17.12 with TimescaleDB 2.32.2 on disk. Follow-up to [the DPR CSV ingest report](dpr_csv_ingest_escapement_2026-12-09.md).

## Setup

- **Data:** 36.1M readings: 256 streams, 49 "files" of 2,880 rows at 4 s steps (6.5 days). Each file is sent the way acquirium's CSV driver sends one: column-major, in 10,000-row requests (3,626 requests). Epochs take 128 requests, 1.28M readings.
- **Timing:** Postgres logs every statement with millisecond timestamps. Time between statements on the publishing connection is time in Escapement. `pg_stat_statements` gives WAL and buffers. `auto_explain` (a separate run) gives the plans of slow statements.
- **Configurations**, all with unmodified Escapement:

| Configuration | What it isolates |
|---|---|
| `plain` | A database without the TimescaleDB extension: ordinary tables |
| `ts-recent` | TimescaleDB, data ending now: hypertable chunks that are never due for compression |
| `ts-old-asc` | TimescaleDB, data ending 2026-06-01, oldest file first: chunks compressed as soon as they exist |
| `ts-old` | The same, newest file first (the order of the CSV run) |

## Results

| | plain | ts-recent | ts-old-asc | ts-old (newest first) |
|---|--:|--:|--:|--:|
| Readings/s, submit → published | 386k | 383k | 152k | 94k |
| Median full epoch (1.28M readings) | 3.44 s | 3.56 s | 8.27 s | 8.31 s |
| `INSERT INTO readings`, per epoch | 1.14 s | 1.23 s | 6.88 s | 6.62 s |
| `DELETE` → history, per epoch (median) | 0.89 s | 0.90 s | 0.00 s | 0.00 s |
| `DELETE` → history, whole run | 22 s | 20 s | 5 s | **152 s** |
| `COPY keys` + `COPY began`, per epoch | 0.58 s | 0.56 s | 0.56 s | 0.56 s |
| In Escapement, between transactions, per epoch | 0.72 s | 0.81 s | 0.70 s | 0.91 s |
| Rows the `DELETE`s moved | 0 | 0 | 0 | 0 |

Whole-run shares:

| | plain (94 s) | ts-old, newest first (384 s) |
|---|--:|--:|
| `INSERT INTO readings` | 34% | 49% |
| `DELETE` → history | 24% | 40% |
| In Escapement between transactions (read and decode the log, pre-read, build the change set) | 24% | 7% |
| `COPY keys`, `COPY began` | 17% | 4% |
| `ANALYZE keys`, commit, bookkeeping | 1% | <1% |

## What the numbers say

1. **TimescaleDB itself costs nothing.** An uncompressed hypertable is as fast as plain tables: 383k against 386k readings/s.

2. **Compression explains the `INSERT`, and only the `INSERT`.** It goes from 1.2 s to 6.6–6.9 s per epoch.
   - `EXPLAIN ANALYZE` of an epoch-sized insert into a compressed chunk shows 2.1M compressed-batch scans for 1.28M rows, and no decompression. It is the per-row primary-key check against the compressed part.
   - The chunks are compressed in name only. Escapement compresses a chunk before the next epoch once its event time is older than 7 days, which in a backfill is right after the first small epoch touches it. Everything written later lands uncompressed in a chunk flagged compressed.
   - At the end of the run the hypertable held 4–7 MB of compressed data and a 2.1 GB heap, the same heap size as the uncompressed runs (2.2 GB). Nearly every row paid the compressed-chunk price and is stored uncompressed.
   - Inserting rows that interleave with compressed rows costs about the same (7.2 s).

3. **The replaced-readings `DELETE` is a separate cost, and an algorithmic one.**
   - Each epoch, Escapement copies every altered key into the temp table `keys` (1.28M rows, no index), runs `ANALYZE keys`, and runs `DELETE FROM readings r USING keys k … RETURNING` into `history`. On plain Postgres that is one statement per epoch. On compressed Timescale chunks it is one statement per stream run, with the run's bounds as constants.
   - On plain Postgres the statement takes 0.89 s per epoch to delete nothing. With `COPY keys` and `ANALYZE keys`, that is 33% of the run.
   - On compressed chunks the per-run statements usually take microseconds: the plan probes `readings` first, finds nothing in the run's range, and never reads `keys`.
   - The plan collapses when a run's range contains existing rows that the epoch is not replacing. Then it is a nested loop: for each existing row, a sequential scan of all 1.27M keys. Logged plans show 160 existing rows × 1.27M keys = 3.9 s, and 480 rows = 11.8 s (after decompressing a batch to find them). Single statements took up to 19.7 s.
   - This happens at epoch boundaries. An epoch ends partway through one stream's column of a file. Newest-first, the next epoch writes that stream both after those rows (the rest of the file) and before them (the next, older file). Escapement merges keys less than an hour apart into one run, so the run spans the rows already stored.
   - Oldest-first, the next epoch only writes after them, so it rarely happens: 5 s of `DELETE` in the whole run against 152 s.
   - The planner estimates one existing row in the range, which is why it picks the nested loop.

4. **Escapement knows the answer before it asks.** It builds the epoch's change set in memory first. Each changed key carries the value published before it, and `Changes::ended()` lists the keys that have one. In all four runs that list was empty every epoch. `publish` still loads every key and runs the `DELETE`s, then checks that the number moved equals `ended`.

5. **Escapement's own time between transactions is 0.7–0.9 s per epoch:** reading 128 requests from the log, decoding them, the pre-read and building the change set. It is a quarter of a plain epoch. I could not break it down further: `perf` is not permitted on this machine.

## What this suggests

None of these is a policy:

- **Load only the keys that end a published version** (`Changes::ended()`) into `keys`, and skip the `DELETE` when there are none. A backfill then does no `COPY keys`, no `ANALYZE` and no `DELETE`. Corrections join against a table the size of the correction. From the plain run, that is about a third of the time; from the newest-first run, 40%.
- **The compressed-chunk `INSERT` cost is the primary key.** Escapement already guarantees one reading per key: it is the single writer, and it has read the previous values. Without the unique constraint, the same insert into a compressed chunk costs what it does uncompressed, and Timescale's direct-compress `COPY` becomes available (0.3–0.4 s per epoch in [the COPY test](dpr_csv_ingest_escapement_2026-12-09.md), files in `timescale_bench/results/copytest/`).

## Caveats

- Synthetic data with no text values, one source. The request shape and epoch size match the CSV run, and the per-epoch `INSERT` cost matches it too (6.6–6.9 s here, 6.9 s there).
- The step is 4 s here against about 11 s in the CSV files. That makes the slow `DELETE` more frequent here: about a third of epochs. In the CSV run the `DELETE`s were 15% of statement time; I did not capture plans there.
- One run per configuration. The diagnostic rerun of `ts-old` with `auto_explain` took 309 s rather than 384 s, with `DELETE` spikes in different epochs, so the newest-first total moves with where epoch boundaries fall.
- DuckDB was not profiled. Its store uses the same `keys` table and a similar semi-join and `DELETE` each epoch.

## Reproduce

```sh
vm/benchvm exec python timescale_bench/escapement_profile.py --configs plain,ts-recent,ts-old,ts-old-asc \
    --out timescale_bench/results/2026-12-09-escapement-profile
vm/benchvm exec python timescale_bench/escapement_profile.py --diagnose --configs ts-old \
    --out timescale_bench/results/2026-12-09-escapement-profile-diagnose   # plans in ts-old.pg.log
```
