#!/usr/bin/env python3
"""Summarise csv_ingest.py runs: per-batch speed and storage, the client's and
server's time per step, the engine's phases and Postgres's time per statement.

  python timescale_bench/csv_report.py RESULTS_DIR [RESULTS_DIR ...] > summary.json
"""

from __future__ import annotations

import bisect
import json
import sys
from collections import defaultdict
from pathlib import Path

# Server steps, nested: each parent's time includes its children's. The
# exclusive ("self") time of a parent is what it does besides its children.
TREE = {
    "app._insert_arrow_body": ["manager.insert_timeseries_frame"],
    "manager.insert_timeseries_frame": ["manager._ingest"],
    "manager._ingest": ["manager._validate_refs", "core.ingest"],
    "core.ingest": ["split_values", "core._write_readings"],
    "core._write_readings": ["latest_per_key", "engine.write"],
}
SELF_LABEL = {
    "app._insert_arrow_body": "endpoint: read Arrow IPC body, split by source",
    "manager.insert_timeseries_frame": "manager: stream name -> URI",
    "manager._ingest": "manager: attach value kinds",
    "manager._validate_refs": "manager: validate stream refs",
    "core.ingest": "core: misc",
    "split_values": "core: split_values (parse, drop NaN/blank)",
    "core._write_readings": "core: build Arrow table for the engine",
    "latest_per_key": "core: latest_per_key (dedupe in request)",
    "engine.write": "engine.write (admission: durable log append)",
    "app._receipt": "endpoint: receipt",
    "manager.register_streams": "register_streams",
}
CLIENT_ORDER = ["read_text", "find_header", "read_csv", "to_observations", "driver.read",
                "normalize_observations", "register_declared", "http_post",
                "client.insert_timeseries_arrow", "insert_observations"]


def batches_of(res: dict) -> list[dict]:
    return res["checkpoints"]


def batch_windows(run: Path) -> list[tuple[float, float, int]]:
    wins = []
    for line in (run / "client_files.jsonl").read_text().splitlines():
        rec = json.loads(line)
        if "batch" in rec:
            wins.append((rec["t_start"], rec["t_published"], rec["batch"]))
    return wins


def server_steps(run: Path, wins: list[tuple[float, float, int]]) -> dict:
    """Totals per step and batch (by the event's start time), plus engine phases."""
    starts = [w[0] for w in wins]
    tot: dict[int, dict[str, list[float]]] = defaultdict(lambda: defaultdict(lambda: [0.0, 0, 0]))
    status: list[dict] = []

    def which(t: float) -> int | None:
        i = bisect.bisect_right(starts, t) - 1
        if i >= 0 and t <= wins[i][1] + 1:
            return wins[i][2]
        return None

    with (run / "server_timing.jsonl").open() as f:
        for line in f:
            rec = json.loads(line)
            ev = rec["ev"]
            if ev == "status":
                status.append(rec)
                continue
            if "dur" not in rec:
                continue
            b = which(rec["t"])
            if b is None:
                continue
            slot = tot[b][ev]
            slot[0] += rec["dur"]
            slot[1] += 1
            slot[2] += rec.get("rows") or 0
    out = {}
    for b, steps in tot.items():
        incl = {k: v[0] for k, v in steps.items()}
        excl = {}
        for k, v in incl.items():
            excl[k] = v - sum(incl.get(c, 0.0) for c in TREE.get(k, []))
        out[b] = {"inclusive_s": {k: round(v, 3) for k, v in incl.items()},
                  "self_s": {SELF_LABEL.get(k, k): round(v, 3) for k, v in excl.items()},
                  "calls": {k: v[1] for k, v in steps.items()},
                  "rows": {k: v[2] for k, v in steps.items() if v[2]}}
    # Engine phases: time between consecutive status samples, by the earlier sample's state.
    phases: dict[int, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for a, nxt in zip(status, status[1:]):
        b = which(a["t"])
        if b is None:
            continue
        state = a.get("phase") or ("backlog" if (a.get("pending") or 0) > 0 else "idle")
        phases[b][state] += nxt["t"] - a["t"]
    for b in out:
        out[b]["engine_phase_s"] = {k: round(v, 1) for k, v in phases.get(b, {}).items()}
    return out


def epochs(run: Path, wins) -> dict:
    p = run / "server_timing.jsonl.epochs.json"
    if not p.exists():
        return {}
    recs = json.loads(p.read_text())
    starts = [w[0] for w in wins]
    by: dict[int, list] = defaultdict(list)
    prev = None
    for r in recs:
        t = r["committed"] / 1e9
        i = bisect.bisect_right(starts, t) - 1
        lo, hi = r["requests"] if r.get("requests") else (None, None)
        n = (hi - lo + 1) if lo is not None else 0
        gap = (t - prev) if prev is not None else None
        prev = t
        if i >= 0:
            by[wins[i][2]].append((n, gap))
    out = {}
    for b, xs in by.items():
        ns = sorted(n for n, _ in xs if n)
        gaps = sorted(g for _, g in xs if g is not None)
        out[b] = {"epochs": len(xs), "with_requests": len(ns),
                  "requests_per_epoch_median": ns[len(ns) // 2] if ns else None,
                  "requests_per_epoch_max": ns[-1] if ns else None,
                  "seconds_between_commits_median": round(gaps[len(gaps) // 2], 3) if gaps else None,
                  "seconds_between_commits_p95": round(gaps[int(len(gaps) * .95)], 3) if gaps else None}
    return out


def statements(res: dict) -> dict:
    out, prev = {}, {}
    for cp in batches_of(res):
        cur = cp.get("statements_cumulative") or {}
        d = {}
        for k, v in cur.items():
            p = prev.get(k, {"ms": 0, "calls": 0, "rows": 0})
            dm = v["ms"] - p["ms"]
            if dm > 1 or v["calls"] - p["calls"]:
                d[k] = {"s": round(dm / 1000, 2), "calls": v["calls"] - p["calls"], "rows": v["rows"] - p["rows"]}
        out[cp["batch"]] = dict(sorted(d.items(), key=lambda kv: -kv[1]["s"]))
        prev = cur
    if res.get("postgres_statements") and batches_of(res):
        # Totals at the end, including the read-back after the last batch.
        out["total"] = {k: {"s": round(v["ms"] / 1000, 2), "calls": v["calls"], "rows": v["rows"]}
                        for k, v in res["postgres_statements"].items() if v["ms"] > 1}
    return out


def main() -> None:
    summary = {}
    for arg in sys.argv[1:]:
        run = Path(arg)
        res = json.loads((run / "results.json").read_text())
        wins = batch_windows(run)
        summary[run.name] = {
            "backend": res["backend"], "input": res["input"], "timing": res.get("timing"),
            "stored": res.get("stored"), "errors": res.get("errors"), "stopped_early": res.get("stopped_early"),
            "batches": [{k: v for k, v in cp.items() if k != "statements_cumulative"} for cp in batches_of(res)],
            "server": server_steps(run, wins), "epochs": epochs(run, wins),
            "statements": statements(res) if res["backend"] == "postgres" else None,
            "postgres_relations": res.get("postgres_relations"), "postgres_chunks": res.get("postgres_chunks"),
            "store_bytes_at_rest": res.get("store_bytes_at_rest"),
            "postgres_fully_compressed": res.get("postgres_fully_compressed"),
            "peak_bytes": res.get("peak_bytes"),
        }
    json.dump(summary, sys.stdout, indent=1, default=str)


if __name__ == "__main__":
    main()
