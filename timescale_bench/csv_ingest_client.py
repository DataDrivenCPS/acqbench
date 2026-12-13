#!/usr/bin/env python3
"""Ingest DPR pilot CSVs through acquirium's own CSVIngestDriver, file by file,
timing each step. Run with the acquirium ref's interpreter; csv_ingest.py
starts it and reads one JSON line per file from --out.

For each file, in the order given, it does what FileIngestDriver.tick() does
for a new file: read() (read the text, find the header, polars read_csv with
every cell as text, to_observations), then insert_observations() (normalize,
register new streams, split into 10,000-row Arrow requests, POST each with
wait=0). Like every driver, it does not wait for publication. Timers wrap the
driver's helpers in this process; nothing in acquirium is modified.
"""

from __future__ import annotations

import argparse
import functools
import json
import time
from collections import defaultdict
from pathlib import Path

import polars as pl

from acquirium.Client import client as client_mod
from acquirium.Client.acquirium import Acquirium
from acquirium.Drivers import Driver as driver_mod
from acquirium.Drivers.BuiltInDrivers import csv_ingest as ci

ACC: dict[str, list[float]] = defaultdict(lambda: [0.0, 0])


def timed(name, fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        p0 = time.perf_counter()
        try:
            return fn(*args, **kwargs)
        finally:
            slot = ACC[name]
            slot[0] += time.perf_counter() - p0
            slot[1] += 1
    return wrapper


def instrument() -> None:
    ci._read_text = timed("read_text", ci._read_text)
    ci._header_line = timed("find_header", ci._header_line)
    ci.to_observations = timed("to_observations", ci.to_observations)
    pl.read_csv = timed("read_csv", pl.read_csv)  # ci calls pl.read_csv
    ci.CSVIngestDriver.read = timed("driver.read", ci.CSVIngestDriver.read)
    base = driver_mod.IngestDriver
    base.normalize_observations = timed("normalize_observations", base.normalize_observations)
    base.register_declared = timed("register_declared", base.register_declared)
    base.insert_observations = timed("insert_observations", base.insert_observations)
    cls = client_mod.AcquiriumClient
    cls.insert_timeseries_arrow = timed("client.insert_timeseries_arrow", cls.insert_timeseries_arrow)
    cls._post_admitted = timed("http_post", cls._post_admitted)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--files", type=Path, required=True, help="JSON list of CSV paths, in ingest order")
    ap.add_argument("--watch-dir", type=Path, required=True)
    ap.add_argument("--source-id", default="dpr-pilot")
    ap.add_argument("--state-dir", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--batch", type=int, default=1000,
                    help="files per batch; after each, wait for publication and for the controller")
    ap.add_argument("--handshake", type=Path, required=True,
                    help="directory where the controller writes batch-<k>.go or batch-<k>.stop")
    args = ap.parse_args()

    instrument()
    aq = Acquirium(server_url="127.0.0.1", server_port=args.port)
    config = {
        "__config_dir": str(args.state_dir),
        "server": {"data_dir": str(args.state_dir)},
        "driver": {
            "driver_id": "dpr-bench",
            "source_id": args.source_id,
            "watch_dir": str(args.watch_dir),
            "glob": "*.csv",
            "format": "wide",
            # Line 1 is a banner ("Date:,3/9/2023,Time:,..."); the header is the
            # first line with bare Date and Time cells.
            "header_contains": ["Date", "Time"],
            "date_col": "Date",
            "clock_col": "Time",
            "date_format": "%m/%d/%Y %I:%M:%S %p",
            "timezone": "UTC",
            # The SCADA export writes NaN for a missing reading.
            "null_values": ["NaN"],
        },
    }
    driver = ci.CSVIngestDriver(aq, config)
    driver.setup()

    files = [Path(p) for p in json.loads(args.files.read_text())]
    last_receipt = None
    batch, batch_start, batch_files = 1, time.time(), 0
    with args.out.open("a", buffering=1) as out:
        for i, path in enumerate(files):
            ACC.clear()
            c0, t0, p0 = time.process_time(), time.time(), time.perf_counter()
            error = None
            obs_rows = csv_rows = 0
            receipts: list = []
            try:
                read = driver.read(path, None)
                obs = read.observations
                csv_rows = int(read.next_cursor or 0)
                if obs is not None and not obs.is_empty():
                    obs_rows = obs.height
                    result = driver.insert_observations(obs)
                    receipts = result.get("receipts", [])
                    sent = int(result.get("rows_inserted", 0))
                else:
                    sent = 0
            except Exception as e:  # one bad file must not stop the run
                error = repr(e)[:500]
                sent = 0
            wall = time.perf_counter() - p0
            out.write(json.dumps({
                "i": i, "file": path.name, "bytes": path.stat().st_size,
                "csv_rows": csv_rows, "observations": obs_rows, "rows_inserted": sent,
                "requests": len(receipts),
                "last_sequence": receipts[-1]["sequence"] if receipts else None,
                "t_start": round(t0, 4), "wall_s": round(wall, 4),
                "client_cpu_s": round(time.process_time() - c0, 4),
                "steps": {k: [round(v[0], 5), v[1]] for k, v in ACC.items()},
                "error": error,
            }) + "\n")
            if receipts:
                last_receipt = receipts[-1]
            batch_files += 1
            if batch_files < args.batch and i + 1 < len(files):
                continue
            # End of a batch: wait until everything admitted so far is published,
            # as a user loading files in batches would, then let the controller
            # measure the store before the next batch starts.
            t_admitted = time.time()
            wait_error = None
            if last_receipt is not None:
                try:
                    aq.client.wait(last_receipt, timeout=48 * 3600)
                except Exception as e:
                    wait_error = repr(e)[:500]
            t_published = time.time()
            out.write(json.dumps({
                "batch": batch, "files_in_batch": batch_files, "files_total": i + 1,
                "t_start": round(batch_start, 4), "t_admitted": round(t_admitted, 4),
                "t_published": round(t_published, 4),
                "last_sequence": last_receipt["sequence"] if last_receipt else None,
                "error": wait_error,
            }) + "\n")
            go, stop = args.handshake / f"batch-{batch}.go", args.handshake / f"batch-{batch}.stop"
            while not (go.exists() or stop.exists()):
                time.sleep(0.2)
            if stop.exists() or wait_error:
                break
            batch, batch_start, batch_files = batch + 1, time.time(), 0


if __name__ == "__main__":
    main()
