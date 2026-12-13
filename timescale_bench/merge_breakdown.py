#!/usr/bin/env python3
"""Follow-up to bench.py: split acquirium's write transaction into its statements,
run it again without ON CONFLICT, and time a COPY-based bulk read.

Needs a database bench.py has run against (acquirium's tables and stream ids in
place). Writes merge_breakdown.json into the given results directory.

  vm/benchvm exec python timescale_bench/merge_breakdown.py timescale_bench/results/<run>
"""

from __future__ import annotations

import io
import json
import statistics
import sys
import time
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent))
from bench import (  # noqa: E402
    REPLAY_COPY, REPLAY_IDS, REPLAY_MERGE, REPLAY_NEXT_REVISION, REPLAY_STAGING, SOURCE_ID, STAGING,
    compute_ref_uri, connect, make_stream, replay_csv,
)

STREAMS, ROWS, PASSES, WARMUP = 36, 100_000, 3, 1

# acquirium's merge with the ON CONFLICT clause removed: plain INSERT ... SELECT
# from the same staging table, same join, same sort.
NO_CONFLICT = REPLAY_MERGE.split("ON CONFLICT")[0]
VARIANTS = {"on-conflict (acquirium)": REPLAY_MERGE, "no ON CONFLICT": NO_CONFLICT}


def main() -> None:
    out_dir = Path(sys.argv[1]).resolve()
    names = [f"s{i:02d}" for i in range(STREAMS)]
    uris = [compute_ref_uri(SOURCE_ID, n) for n in names]
    frames = [make_stream(si, ROWS) for si in range(STREAMS)]
    bodies = [replay_csv(uris[si], frames[si]) for si in range(STREAMS)]
    admin, conn = connect(), connect()
    ids = dict(admin.execute("SELECT stream_uri, stream_id FROM stream_ids").fetchall())
    if not all(u in ids for u in uris):
        raise SystemExit("acquirium's stream ids are missing: run bench.py against this database first")

    result: dict = {"writes": {}, "reads": {}}
    for label, merge in VARIANTS.items():
        passes = []
        for p in range(WARMUP + PASSES):
            admin.execute("TRUNCATE timeseries")
            admin.execute("CHECKPOINT")
            steps: dict[str, list[float]] = {k: [] for k in ("revision", "staging", "copy", "ids", "merge", "commit")}
            t_pass = time.perf_counter()
            for si in range(STREAMS):
                t = time.perf_counter()

                def lap(step: str) -> None:
                    nonlocal t
                    now = time.perf_counter()
                    steps[step].append((now - t) * 1000)
                    t = now

                tx = conn.transaction()
                tx.__enter__()
                with conn.cursor() as cur:
                    revision = cur.execute(REPLAY_NEXT_REVISION).fetchone()[0]
                    lap("revision")
                    cur.execute(f"DROP TABLE IF EXISTS {STAGING}")
                    cur.execute(REPLAY_STAGING)
                    lap("staging")
                    with cur.copy(REPLAY_COPY) as cp:
                        cp.write(bodies[si])
                    lap("copy")
                    cur.execute(REPLAY_IDS)
                    lap("ids")
                    cur.execute(merge, (revision,))
                    if cur.rowcount != ROWS:
                        raise RuntimeError(f"{label}: merged {cur.rowcount} rows, expected {ROWS}")
                    lap("merge")
                tx.__exit__(None, None, None)
                lap("commit")
            wall = time.perf_counter() - t_pass
            n = admin.execute("SELECT count(*) FROM timeseries").fetchone()[0]
            if n != STREAMS * ROWS:
                raise RuntimeError(f"{label}: table holds {n} rows")
            if p >= WARMUP:
                passes.append({"wall_s": round(wall, 3),
                               "step_total_s": {k: round(sum(v) / 1000, 3) for k, v in steps.items()},
                               "step_median_ms": {k: round(statistics.median(v), 1) for k, v in steps.items()}})
            print(f"{label} pass {p + 1 - WARMUP if p >= WARMUP else 'warmup'}: {wall:.2f}s "
                  + " ".join(f"{k}={sum(v) / 1000:.2f}s" for k, v in steps.items()), flush=True)
        result["writes"][label] = passes

    # Bulk read of every row: COPY ... TO STDOUT parsed by Polars, against the
    # fetchall-into-Python path bench.py and acquirium both use.
    admin.execute("ANALYZE timeseries")
    stream_ids = [ids[u] for u in uris]
    times = []
    for r in range(4):
        t0 = time.perf_counter()
        total = 0
        with conn.cursor() as cur:
            for sid in stream_ids:
                buf = io.BytesIO()
                with cur.copy(
                    "COPY (SELECT ts, numeric_value FROM timeseries WHERE stream_id = %s AND NOT deleted "
                    "ORDER BY ts) TO STDOUT WITH (FORMAT csv)", (sid,)
                ) as cp:
                    for chunk in cp:
                        buf.write(chunk)
                df = pl.read_csv(buf.getvalue(), has_header=False, new_columns=["ts", "value"],
                                 schema_overrides={"ts": pl.Datetime("us", "UTC"), "value": pl.Float64})
                total += df.height
        if total != STREAMS * ROWS:
            raise RuntimeError(f"COPY read returned {total} rows")
        if r:
            times.append((time.perf_counter() - t0) * 1000)
    result["reads"]["all_streams_full via COPY TO + polars.read_csv"] = {"rows": total, "ms": [round(x, 1) for x in times]}
    print(f"all_streams_full via COPY: median {statistics.median(times):.0f} ms", flush=True)

    (out_dir / "merge_breakdown.json").write_text(json.dumps(result, indent=2))
    print(f"wrote {out_dir / 'merge_breakdown.json'}")


if __name__ == "__main__":
    main()
