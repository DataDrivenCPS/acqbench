# Bulk ingest on the gtf-data-processing-model branch (Escapement): 36 streams × 100k rows

**Result in one line:** with data from the last week, the branch stores the 3.6M rows in **9.0 s** through acquirium over Arrow, against **26.6 s** on main. That's 3.5× a bare-table `COPY`, where main was 10×. Without a wait after each stream, it takes **6.5 s**. With data older than a week (2025 here), it takes **26.3 s**, no faster than main. The `ON CONFLICT` cost is gone, but Escapement compresses each week-long chunk as soon as the first stream fills it, and the other 35 streams then insert into compressed chunks.

Same box, Postgres, data and queries as [the main-branch report](timescale_bulk_ingest_2026-12-09.md). Branch at `04bd2f3a`, with escapement-db 0.4.5. Raw numbers are in `timescale_bench/results/2026-12-09-escapement-36x100k/` (2025 data) and `…-today/` (data starting today).

## What changed in the write path

On the branch, acquirium no longer writes to Postgres itself. Readings go to Escapement, a storage engine written in Rust:

- **Requests are capped at 10,000 rows,** so each 100k-row stream is 10 requests. acquirium's client sends them in order and only the last one waits for publication. The bench does the same.
- **Admission appends each request to a log table** in Postgres. That took 0.6 s for all 360 requests.
- **A background driver applies pending requests in batches** ("epochs", up to 128 requests each), each in one transaction:
  1. binary `COPY` of the keys and values into temp tables;
  2. a read of the current values for those keys;
  3. `DELETE … RETURNING` of the readings being replaced, into `history`;
  4. a plain `INSERT … SELECT` into `readings`, which has a `(stream, event_time)` primary key. There is no `ON CONFLICT`.
- **Before each epoch, the store compresses every chunk whose time range ended more than 7 days ago.** acquirium has no way to change that setting.

## Writes

Median of 3 passes, each starting from an empty store, writing one stream at a time:

| | main | branch, 2025 data | branch, data from today |
|---|--:|--:|--:|
| acquirium, Arrow, waits after each stream | 26.6 s | 26.3 s | **9.0 s** |
| acquirium, JSON, waits after each stream | 31.6 s | 28.0 s | 15.1 s |
| acquirium, Arrow, one wait at the end | — | 22.3 s | **6.5 s** |
| storage layer alone, no server ¹ | 23.6 s | 25.2 s | 8.9 s |
| `COPY` into the store's own table | 5.6 s | 3.4 s | 3.4 s ² |
| `COPY` into a bare hypertable | 2.7 s | 2.6 s | 2.6 s ² |

¹ main: acquirium's own SQL replayed with psycopg. Branch: Escapement driven from Python, with acquirium's engine settings.
² Measured with the 2025 data. A plain `COPY` never compresses, so the date doesn't change it.

Table size after a pass:
- **main:** 374 MiB, of which 138 MiB is index.
- **branch:** 314–318 MiB, of which 107–109 MiB is index, plus 27–73 MiB of request log. The log's payloads are cleared once published; vacuum reclaims the space.

## Findings

**1. Without compression, the branch writes 3× faster than main.** Escapement reads the current values first and then does a plain insert, instead of `ON CONFLICT`. Writing new data costs 2.5× a bare `COPY` (6.5 s vs 2.6 s); on main it cost 10×. The `INSERT INTO readings` itself took 2.9 s for 3.6M rows, and the rest is spread over small steps. From the statement log of one Escapement-alone pass with today's data:

| Statement | Time | Calls |
|---|--:|--:|
| `INSERT INTO readings` | 2.93 s | 146 |
| read the current values of the keys (`COPY (SELECT …) TO STDOUT`) | 1.93 s | 146 |
| `COPY` keys and values into temp tables | 1.84 s | 292 |
| admit requests into the log | 0.58 s | 360 |
| list chunks before each epoch | 0.33 s | 146 |
| `ANALYZE` the keys table | 0.30 s | 146 |
| move replaced readings to `history` | 0.19 s | 146 |
| everything else | 1.0 s | |
| **logged total / wall time** | **9.1 s / 10.2 s** | |

**2. With data older than a week, compression cancels the gain.** In the same pass with 2025 data, `INSERT INTO readings` takes **18.1 s** instead of 2.9 s, while compressing the chunks itself costs only 0.12 s (52 calls). The sequence:
- The first stream's requests create each week's chunk.
- That week ended more than 7 days ago, so the next epoch compresses the chunk.
- The other 35 streams then insert into a compressed chunk, and TimescaleDB checks each row's primary key against the compressed data.
- Partly compressed chunks are recompressed at most once an hour. So the table ends the same size as an uncompressed one (314 vs 318 MiB): the pass pays for compression and saves no space.

Any stream-by-stream import of data older than a week hits this, including re-importing an earlier study.

**3. acquirium's server adds little.** acquirium vs Escapement alone: 26.3 vs 25.2 s with 2025 data, 9.0 vs 8.9 s with today's. Over Arrow the server used 5.5 CPU-seconds, which includes the Escapement engine running inside it. Escapement alone used 3.3.

**4. JSON now costs relatively more than Arrow.** With recent data, JSON adds 6.1 s and uses 16.4 server CPU-seconds, against 5.5 for Arrow. JSON requests arrive more slowly, so each one was published as its own epoch: 361 epochs, against 111 for Arrow. Arrow for study `record()` matters more on the branch than it did on main.

**5. Waiting after every stream costs about 30%.** When all 360 requests go out before a single wait, Escapement applies up to 128 per epoch: 8–10 epochs instead of 111, and 9.0 s becomes 6.5 s. The client library waits at the end of each `insert_timeseries_arrow` call, so a caller writing many columns could send them all and wait once.

## Reads

Median ms over HTTP, one request per stream unless marked:

| Query | main | branch, 2025 data | branch, data from today |
|---|--:|--:|--:|
| newest point | 2.5 | 7.9 | 4.1 |
| newest 1,000 points | 2.7 | 7.1 | 4.3 |
| 1 day (288 rows) | 1.8 | 6.4 | 5.2 |
| 30 days (8,640 rows) | 8.5 | 13.4 | 11.9 |
| whole stream (100k rows) | 71.7 | 80.3 | 68.5 |
| a week of all 36 streams, 36 requests | 130 | 265 | 233 |
| a week of all 36 streams, one `POST /timeseries` | — | 72 | 73 |
| everything (3.6M rows), 36 requests | 2,665 | 2,973 | 2,553 |
| everything (3.6M rows), one `POST /timeseries` | — | 2,206 | 2,009 |

- **Small reads got slower.** Each request now adds about 4 ms on top of the query (1–2 ms on main), and 5–7 ms in the partly compressed state. Direct SQL on the same table answers these in 0.3–1.4 ms. As a result, a week of all streams over 36 requests takes about twice as long as on main.
- **Bulk reads match main,** and the new multi-stream endpoint beats it: everything in 2.0–2.2 s (main: 2.7 s), and a week of every stream in 72 ms (main: 130 ms).

## How this relates to the user's report

If flex-orchestrator's studies record current data, these numbers say the branch would cut the server-side store time about 3×. If they import older data, it wouldn't change it. This bench drives the timeseries endpoints, not study `record()`, so their client-library time is still unmeasured.

## What would help

1. **Base compression on how long ago a chunk was last written, not only on its event time.** Alternatively, let acquirium's config set or disable `compress_after`: Escapement's Rust store has that option, but its Python `Engine.open` doesn't expose it. For any historical import, this is the difference between 26 s and 9 s.
2. **Arrow for `record()`.** JSON costs 6 s more and three times the server CPU.
3. **One wait per batch instead of per stream** in bulk paths: −28%.
4. **Lower per-request read overhead** (4–7 ms, against 1–2 ms on main) for dashboards and other small, frequent reads. Bulk reads are fine.

## Caveats

- **The "today" data runs about 11 months into the future.** That keeps every chunk inside the 7-day horizon while keeping the 5-minute spacing, so the two runs differ only in compression. Real recent data, such as a live experiment sampled at 1 Hz, would also stay uncompressed; it would just fill fewer chunks.
- **Recompression wasn't measured.** It runs about an hour later, once for every partly compressed chunk, and Escapement holds its reads while it runs.
- **Statement logging slowed the breakdown passes:** 26.2 vs 25.2 s with 2025 data, 10.2 vs 8.9 s with today's. Read the shares, not the absolute times.
- **As in the main report:** no disk I/O (Postgres data on tmpfs), a single client, and study `record()` not measured.

## Reproduce

```bash
vm/benchvm exec python timescale_bench/bench_escapement.py --out timescale_bench/results/2026-12-09-escapement-36x100k
vm/benchvm exec python timescale_bench/bench_escapement.py --start today \
    --variants acquirium-json,acquirium-nowait,acquirium,escapement \
    --out timescale_bench/results/2026-12-09-escapement-36x100k-today
vm/benchvm exec python timescale_bench/escapement_breakdown.py timescale_bench/results/2026-12-09-escapement-36x100k
```
