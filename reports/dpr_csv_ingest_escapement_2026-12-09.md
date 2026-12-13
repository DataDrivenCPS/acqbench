# DPR pilot SCADA CSVs through acquirium's CSV driver: Escapement on Postgres vs DuckDB (gtf-data-processing-model, 2026-12-09)

**Result in one line:** on the same 765 files (547M readings), DuckDB published everything in 19 min (484k readings/s). Postgres took 81 min (112k readings/s), then stopped publishing for good at file 767, because one corrupted CSV produced a value containing NUL bytes. Fully compressed, both stores take about 6.7–6.8 bytes per reading. While ingesting, though, Postgres held about 79 bytes per reading. DuckDB got through 2,941 files (2.04B readings, 13.9 GB). Its server was then OOM-killed in the 8 GB box.

Same box as the earlier reports: 4 vCPU, 8 GB ([vm/](../vm/)). acquirium `gtf-data-processing-model` @ 04bd2f3 (Escapement 0.4.5). Postgres 17.12 and TimescaleDB 2.32.2, data on a Docker volume on NVMe (not tmpfs), shared_buffers 2 GB, synchronous_commit on. For DuckDB the branch default applies: `data_dir/escapement-epoch.duckdb`, also on NVMe.

## What was run

- **Input:** `DPR Pilot Logs New/`, 5,235 top-level CSVs (23.8 GB) dated 2021-05-31 to 2026-12-09. Files went newest first by the timestamp in the name, starting with the 17 most recently added (`2026.12.09-0954`, `2026.12.09-0940`, `2026.12.04-1425-14` … `-1425`).
- **Batches:** 1000 files at a time. Batch 1 runs 2026-12-09 back to 2025-11-18: 4.87 GB, 2.80M CSV rows, 714.5M readings after dropping NaN and blank cells, 71,944 requests of 10,000 readings.
- **Client:** acquirium's own `CSVIngestDriver` with `format = "wide"`, `header_contains = ["Date", "Time"]`, `date_col`/`clock_col`, `date_format = "%m/%d/%Y %I:%M:%S %p"`, `timezone = "UTC"` and `null_values = ["NaN"]`.
  - For each file it does what `FileIngestDriver.tick` does: `read()`, then `insert_observations()`, which normalizes, registers new streams and POSTs 10k-row Arrow requests with `wait=0`.
  - Like any driver, it moves to the next file without waiting for publication.
  - After each 1000-file batch it waits until everything is published. The store is measured, and the next batch starts only while the time so far plus the last batch's still fits 2.5 h.
- **Timing sources:**
  - Client steps: timers around the driver's own functions.
  - Server steps: `csv_instrument/sitecustomize.py` wraps the ingest path, and samples `engine.status()` every 50 ms.
  - Database statements: `pg_stat_statements`.
  - acquirium is not modified.

## Speed

| | Postgres (TimescaleDB) | DuckDB |
|---|--:|--:|
| Files 1–765 (547.2M readings), submit → all published | **4,875 s (112k readings/s)** | **1,131 s (484k readings/s)** |
| Batch 1, files 1–1000 (714.5M readings) | admitted in 960 s; publication **stopped at file 767** (see problem 1) | **1,531 s (467k/s)** |
| Batch 2, files 1001–2000 (678.4M) | not run (budget) | 1,862 s (364k/s) |
| Batch 3, files 2001–3000 (659.0M from 942 files) | not run | 2,089 s (315k/s); server OOM-killed at file 2,943 (problem 2) |
| CSV throughput | 0.8 MB/s (6.4 s per file) | 3.2 MB/s (1.5 s per file), falling to 2.1 MB/s by batch 3 |

On Postgres, admission is not the limit. All 1000 files were accepted in 16 min, 744k readings/s, while publication ran at 112k/s. When admission finished, over 56,000 requests (560M readings) were waiting in the log. DuckDB publishes as fast as it admits, and nothing ever queued up. DuckDB gets slower as the store grows: 467k, then 364k, then 315k readings/s.

## Storage

| | Postgres | DuckDB |
|---|--:|--:|
| End of batch 1 (DuckDB) / at the fault (Postgres) | database **48.9 GB**: `readings` 42.9 GB (heap 22.7, primary-key indexes 17.3, compressed data 2.8) for 545M readings, plus the log's 5.9 GB of unpublished payloads | **5.16 GB** for 714.5M (7.2 B/reading) |
| After batches 2 and 3 | — | 10.00 GB, then **13.89 GB** for 2,044.5M stored readings |
| At rest, compressed | `readings` **3.65 GB for 545.2M (6.7 B/reading)**, after compressing every chunk *and* `REINDEX` | **13.89 GB for 2,044.5M (6.8 B/reading)** |

On Postgres, the 7-day chunks behind the newest week are compressed before each epoch. Rows written into an already-compressed chunk land uncompressed, and Escapement recompresses those chunks at most once an hour. So during ingest most of the data sits uncompressed: about 79 bytes per reading.

Compressing every chunk afterwards (340 s) brought `readings` down to 20.6 GB, but 17.0 GB of that was the uncompressed chunks' primary-key indexes: their heaps were empty (0 bytes) and each index was still about 480 MB. `REINDEX` took 4 s and brought `readings` to 3.65 GB. Space freed by compression is not returned until something rebuilds those indexes.

## Where the time goes

### Client: acquirium's CSV driver, per file

| Step | Postgres run | DuckDB batch 1 |
|---|--:|--:|
| `driver.read` | 80 ms | 86 ms |
|   read the text (twice: once to find the header) | 6 ms | 9 ms |
|   find the header line | 6 ms | 10 ms |
|   `pl.read_csv` (all text) | 12 ms | 13 ms |
|   `to_observations` (timestamp parse, wide → long, drop nulls) | 52 ms | 53 ms |
| `normalize_observations` | 0.4 ms | 0.6 ms |
| `register_declared` | 67 ms (60 s total, in two 30 s stalls; problem 3) | 7 ms |
| `insert_timeseries_arrow`: split into 10k-row requests, Arrow IPC, POST | 805 ms | 1,431 ms |
|   of which waiting on 72 POSTs | 784 ms (10.9 ms each) | 1,404 ms (19.5 ms each) |
| Client CPU | 0.20 s | 0.22 s |

Reading and reshaping a 5 MB file takes about 90 ms. The rest of the driver's time is waiting for the server to admit its requests.

### Server: one 10,000-reading request (`POST /insert_timeseries_arrow`)

| Step | Postgres | DuckDB batch 1 → 3 |
|---|--:|--:|
| Endpoint: read the Arrow IPC body, split by source | 0.73 ms | 1.43 ms |
| Manager: stream name → URI | 0.43 | 0.52 |
| Manager: attach value kinds, validate refs | 0.38 | 0.47 |
| Core: `split_values` (parse numbers, drop NaN, blank and inf) | 1.01 | 1.20 |
| Core: `latest_per_key` (dedupe within the request) | 0.93 | 1.07 |
| Core: build the engine's Arrow table, other | 0.43 | 0.53 |
| **`engine.write`: durable admission to Escapement's log** | **5.16** | **12.0 → 17.3 → 21.1** |
| Total in the handler | 9.06 ms | 17.2 ms (batch 1) |
| HTTP and serialization (client POST minus handler) | 1.8 ms | 2.3 ms |

Python's share is 3.9 ms per request beside Postgres and 5.2 ms beside DuckDB, which runs inside the server process and shares its CPU. Admission is the difference. On DuckDB, admission writes to the same database as the publisher, and it slows as publication slows, from 12 to 21 ms. That is what paces the DuckDB run.

On Postgres, admission's SQL takes 0.65 ms per request (`INSERT INTO log` 0.57 ms, plus a lock, a duplicate lookup and an update). The other ~4.5 ms is outside statement execution: payload encoding, round trips and the commit.

### Database: Escapement's epoch transaction (Postgres, 441 epochs, 545M readings)

| Statement | Time | Share | |
|---|--:|--:|---|
| `INSERT INTO readings SELECT … FROM began` | 3,030 s | 68% | 181k rows/s; rows mostly land in already-compressed chunks |
| `WITH old AS (DELETE FROM readings … ) INSERT INTO history` | 661 s | 15% | 113,035 calls (one per stream per epoch), **0 rows**: nothing was ever replaced |
| `compress_chunk` | 301 s | 7% | 72 calls, inside epochs |
| Pre-read of current readings in the written ranges | 199 s | 4% | |
| `COPY began` / `COPY keys` (binary) | 240 s | 5% | |
| Read the admitted requests from the log | 35 s | 1% | |
| `ANALYZE keys`, clearing applied payloads, bookkeeping | 17 s | <1% | |
| **Statement total** | **4,483 s** | | Wall time was 4,875 s |

- **Epoch size:** each epoch takes the 128-request cap (1.28M readings). The median epoch took 9.4 s and the 95th percentile 16 s, roughly flat over the run.
- **One stall:** epoch 363 took 308 s, recompressing a chunk while 11 autovacuums ran on others.
- **One core:** each epoch is a single transaction on a single backend. Postgres used 4,787 s of CPU in 4,875 s, about one core, while the 4-vCPU box averaged 1.3 cores busy. Engine status agrees: 89% of the time "publishing", 11% between epochs.

### DuckDB: engine phases (statement-level timing is not available)

| Batch | Publishing | Between epochs | Building | Idle | Server CPU |
|---|--:|--:|--:|--:|--:|
| 1 | 948 s | 543 s | 27 s | 14 s | 2.3 cores |
| 2 | 1,187 s | 638 s | 30 s | 8 s | 2.4 cores |
| 3 | 1,375 s | 670 s | 32 s | 7 s | 2.4 cores |

DuckDB runs inside the server process and Escapement has no tracing, so its transaction can only be seen as a whole. Epochs stay small because publication keeps up: 43,810 epochs for 206,634 requests, about 4.7 requests (47k readings) each. Publishing time per batch grows with the store, and admission waits on it.

## Problems found

1. **One corrupted CSV stops Postgres publication for good.**
   - The file `DPR Pilot R1 SCADA v14.10 - 2026.01.31-2156-46.csv` breaks off mid-row at line 2,225 and is zero-filled up to the logger's usual 5.12 MB. Its last cell is 1,155,337 NUL bytes.
   - The CSV driver passes that cell on as a reading. `split_values` keeps an unparseable value on a numeric stream as text.
   - Postgres rejects NUL in text (`invalid byte sequence for encoding "UTF8": 0x00`). The whole 128-request epoch fails, and Escapement records a fault.
   - Nothing after it publishes again. 16,820 requests (168M readings, files 767–1000) stay in the log (5.9 GB), and the server still answers 200 to new writes. A client sees the problem only when it waits for publication.
   - DuckDB accepted the same request without a fault.
   - It is the only file of the 5,235 with NUL bytes.
2. **The DuckDB server ran out of memory at 2.04B readings.**
   - While ingesting file 2,943 (`2024.03.29-1227-97`), the kernel killed the acquirium process: 7.9 GB anonymous RSS in the 8 GB box, with the allocation coming from Escapement's `escapement-epoch` thread.
   - Escapement leaves DuckDB's `memory_limit` at DuckDB's default (a fraction of the machine's memory) unless `ESCAPEMENT_DUCKDB_MEMORY_LIMIT` is set, and acquirium does not set it. The rest of the server needs about 1.3 GB on top of that.
   - Nothing was lost. After a restart (3 s), every one of the 206,634 accepted requests was already published, and 2,044,535,896 readings were readable.
3. **Registering new streams stalls the driver for 30 s while Postgres is behind.**
   - The file format changed twice in batch 1, from v15 to v14 column sets. Each time, `register_streams` took 30.1 s.
   - Registration reconciles transforms, which installs a catalog request and waits for its publication. That request sits behind the ingest backlog, so the wait times out after 30 s. The server log shows `Transform reconciliation failed: Timeout: timed out` at both moments.
   - Ingest then carries on. On DuckDB there is no backlog, so registration took under 1 s.
4. **One file uses two-digit years.** `v13.04 - 2025.02.13-1457-14.csv` has dates like `2/19/25`. With the `%Y` format I configured, they parse as year 25, and the server rejects the request with 400 (`time is outside the signed 64-bit range`). The file is not ingested. The driver's fallback formats might handle it without `date_format`; I did not try.

Readings stored are 0.3–0.4% fewer than readings sent. Consecutive files share some timestamps, and the store keeps one reading per stream and time.

## Caveats

- **Postgres covers 765 files, not 1000,** because of problem 1. A second batch would not have fit the 2.5 h budget anyway: at this rate 1000 files take about 1 h 46 min.
- **DuckDB stopped after 2,941 files** because of problem 2. A fourth batch did not run.
- **Newest-first is the slow path for Postgres.** All but the newest week lands in chunks that are already compressed. Live data, written in time order, stays in an uncompressed chunk. In [the 36-stream benchmark](timescale_bulk_ingest_escapement_2026-12-09.md) that path was about 3× faster.
- One driver sends one file at a time. Several drivers would admit faster, but on Postgres publication is the limit, and it runs on one core.
- Box memory is 8 GB, shared by the client, the server and (for Postgres) the database. Postgres's cgroup peaked at 7.6 GB including page cache, with no OOM.
- The timing wrappers add about 10 µs per call, under 0.2% of a 9 ms request.

## Reproduce

```sh
vm/benchvm exec python timescale_bench/csv_ingest.py --backend postgres --files 6000 --batch 1000 --budget-hours 2.5 \
    --out timescale_bench/results/2026-12-09-dpr-csv-postgres
vm/benchvm exec python timescale_bench/csv_ingest.py --backend duckdb --files 6000 --batch 1000 --budget-hours 2.5 \
    --out timescale_bench/results/2026-12-09-dpr-csv-duckdb
vm/benchvm exec python timescale_bench/csv_recover.py --out timescale_bench/results/2026-12-09-dpr-csv-duckdb  # after the OOM
vm/benchvm exec python timescale_bench/csv_report.py timescale_bench/results/2026-12-09-dpr-csv-*
```

Raw data is in `timescale_bench/results/2026-12-09-dpr-csv-{postgres,duckdb}/` (gitignored):
- `results.json`: per-batch checkpoints and statement totals.
- `client_files.jsonl`: per-file client steps.
- `server_timing.jsonl`: per-request server steps and engine status.
- `server/server.log`.

The Postgres data, including the blocked log, is still in the Docker volume `acqbench-pgdisk` inside the box.
