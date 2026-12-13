#!/usr/bin/env python3
"""Escapement alone: the writes bench_escapement.py sends through acquirium,
submitted straight to an Escapement engine from Python, with no acquirium
server in between.

Run with the acquirium ref's interpreter, which has escapement installed;
bench_escapement.py starts it and reads one RESULT line per pass from stdout.
Each pass opens a fresh schema with the engine settings acquirium's server
uses (Manager defaults), writes every stream as requests of --chunk rows in
order, and waits for publication after each stream's last request, as
acquirium's client does.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import polars as pl
import psycopg
from escapement import Engine


def cg_cpu_s(path: Path | None) -> float | None:
    if path is None:
        return None
    try:
        for line in (path / "cpu.stat").read_text().splitlines():
            k, v = line.split()
            if k == "usage_usec":
                return int(v) / 1e6
    except OSError:
        return None
    return None


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--dsn", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--input", type=Path, required=True, help="Arrow IPC file: si, ts, value, by stream")
    ap.add_argument("--uris", type=Path, required=True, help="JSON list of stream URIs, by si")
    ap.add_argument("--source", required=True)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--chunk", type=int, default=10_000)
    ap.add_argument("--wait", type=float, default=600)
    ap.add_argument("--pg-cgroup", type=Path)
    # acquirium's Manager defaults (Server/manager.py)
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--epoch-requests", type=int, default=128)
    ap.add_argument("--max-pending", type=int, default=100_000)
    args = ap.parse_args()

    uris = json.loads(args.uris.read_text())
    data = pl.read_ipc(args.input, memory_map=False)
    S = len(uris)
    N = data.height // S
    # The Arrow tables acquirium's Core hands Engine.write (stream, time, number, text).
    chunks = []
    for si in range(S):
        frame = data.slice(si * N, N).select(
            pl.lit(uris[si]).alias("stream"), pl.col("ts").alias("time"),
            pl.col("value").alias("number"), pl.lit(None, pl.String).alias("text"),
        )
        chunks.append([frame.slice(off, args.chunk).to_arrow() for off in range(0, N, args.chunk)])
    del data

    for rep in range(args.warmup + args.reps):
        with psycopg.connect(args.dsn, autocommit=True) as c:
            c.execute(f'DROP SCHEMA IF EXISTS "{args.schema}" CASCADE')
        engine = Engine.open(args.dsn, schema=args.schema, workers=args.workers,
                             epoch_requests=args.epoch_requests, max_pending=args.max_pending)
        try:
            per_stream = []
            pg0, p0 = cg_cpu_s(args.pg_cgroup), time.process_time()
            t0 = time.perf_counter()
            for si in range(S):
                t1 = time.perf_counter()
                receipt = None
                for i, table in enumerate(chunks[si]):
                    receipt = engine.write(args.source, f"{si}:{i}@r{rep}", table)
                snap = engine.snapshot(after=receipt, timeout=args.wait)
                del snap
                per_stream.append(round((time.perf_counter() - t1) * 1000, 1))
            wall = time.perf_counter() - t0
            pg1, p1 = cg_cpu_s(args.pg_cgroup), time.process_time()
            status = engine.status()
        finally:
            engine.close()
        with psycopg.connect(args.dsn, autocommit=True) as c:
            rows = c.execute(f'SELECT count(*) FROM "{args.schema}".readings').fetchone()[0]
            epochs = c.execute(
                f'SELECT count(*) FILTER (WHERE first_request IS NOT NULL) FROM "{args.schema}".epochs'
            ).fetchone()[0]
        print("RESULT " + json.dumps({
            "kind": "warmup" if rep < args.warmup else "reps",
            "wall_s": round(wall, 3),
            "per_stream_ms": per_stream,
            "cpu_s": {
                "postgres": round(pg1 - pg0, 3) if pg0 is not None and pg1 is not None else None,
                "client": round(p1 - p0, 3),
            },
            "rows": rows,
            "requests": sum(len(c) for c in chunks),
            "epochs_with_requests": epochs,
            "engine_status": {k: status.get(k) for k in ("published", "accepted", "applied", "pending", "fault")},
        }), flush=True)


if __name__ == "__main__":
    main()
