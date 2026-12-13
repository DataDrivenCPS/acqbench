#!/usr/bin/env python3
"""Drive an Escapement engine directly with a backfill shaped like the DPR CSV
ingest: no acquirium. Run with an interpreter that has escapement installed;
escapement_profile.py starts it and reads the RESULT line.

The data is --files "files" of --rows-per-file rows x --streams streams at a
fixed step, ending at --end-ns. A file is written the way acquirium's CSV
driver sends one: reshaped column-major (all of stream 1, then stream 2, ...)
and cut into requests of --chunk rows, so a request holds a few streams over
the file's whole time span. Files go newest first or oldest first. Every
request is admitted without waiting; the run ends when the last is published.
"""

from __future__ import annotations

import argparse
import json
import time

import numpy as np
import polars as pl
from escapement import Engine


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--dsn", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--streams", type=int, default=256)
    ap.add_argument("--rows-per-file", type=int, default=2880)
    ap.add_argument("--files", type=int, required=True)
    ap.add_argument("--step-s", type=float, default=4.0)
    ap.add_argument("--end-ns", type=int, required=True)
    ap.add_argument("--order", choices=("newest", "oldest"), default="newest")
    ap.add_argument("--chunk", type=int, default=10_000)
    ap.add_argument("--epoch-requests", type=int, default=128)
    ap.add_argument("--max-pending", type=int, default=100_000)
    ap.add_argument("--workers", type=int, default=2)
    args = ap.parse_args()

    S, R = args.streams, args.rows_per_file
    step_us = int(args.step_s * 1_000_000)
    end_us = args.end_ns // 1000
    uris = [f"urn:escprof#s{i:03d}" for i in range(S)]
    stream_col = pl.Series("stream", np.repeat(np.array(uris), R))
    rng = np.random.default_rng(7)

    engine = Engine.open(args.dsn, schema=args.schema, workers=args.workers,
                         epoch_requests=args.epoch_requests, max_pending=args.max_pending)
    order = range(args.files) if args.order == "newest" else range(args.files - 1, -1, -1)
    receipt, requests, rows = None, 0, 0
    try:
        t0 = time.time()
        for f in order:
            first = end_us - (f + 1) * R * step_us
            times = np.tile(first + np.arange(R, dtype=np.int64) * step_us, S)
            frame = pl.DataFrame({
                "stream": stream_col,
                "time": pl.Series(times).cast(pl.Datetime("us")).dt.replace_time_zone("UTC"),
                "number": np.round(rng.random(S * R) * 100, 3),
                "text": pl.Series([None] * (S * R), dtype=pl.String),
            })
            for i, off in enumerate(range(0, frame.height, args.chunk)):
                receipt = engine.write("escprof", f"{f}:{i}", frame.slice(off, args.chunk).to_arrow())
                requests += 1
            rows += frame.height
        t_admitted = time.time()
        engine.snapshot(after=receipt, timeout=6 * 3600)
        t_published = time.time()
        status = engine.status()
    finally:
        engine.close()
    print("RESULT " + json.dumps({
        "t0": t0, "t_admitted": t_admitted, "t_published": t_published, "rows": rows, "requests": requests,
        "status": {k: status.get(k) for k in ("published", "accepted", "applied", "pending", "fault")},
    }), flush=True)


if __name__ == "__main__":
    main()
