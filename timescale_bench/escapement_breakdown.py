#!/usr/bin/env python3
"""Where Postgres spends its time when Escapement ingests: one escapement_direct.py
pass (36 streams x 100,000 rows, 10,000-row requests, wait after each stream)
with every statement logged, for 2025 data (older than Escapement's 7-day
compression horizon) and for data starting today (never compressed).

Statement durations come from Postgres's own log (log_min_duration_statement
= 0, set for the pass and reset after), summed per statement shape: parse,
bind and execute of one statement count together. Logging every statement
slows the pass a little; read the shares, not the absolute total.

  vm/benchvm exec python timescale_bench/escapement_breakdown.py RESULTS_DIR

RESULTS_DIR is a bench_escapement.py results directory (for its ref); the
breakdown goes to RESULTS_DIR/escapement_breakdown.json.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import bench as B  # noqa: E402
from bench import SOURCE_ID, connect, make_stream  # noqa: E402

from acqbench import services  # noqa: E402
from acqbench.protocol import compute_ref_uri  # noqa: E402

ROOT = HERE.parent
SCHEMA = "esc_breakdown"
LINE = re.compile(r"duration: ([0-9.]+) ms\s+(?:statement|(?:parse|bind|execute) [^:]*):\s*(.*)")

# Statement shapes, matched in order on the statement's first line.
SHAPES = [
    ("admit: INSERT INTO log", r"^INSERT INTO log VALUES"),
    ("admit: UPDATE log_state", r"^UPDATE log_state"),
    ("epoch: COPY keys (binary)", r"^COPY keys FROM STDIN"),
    ("epoch: COPY began (binary)", r"^COPY began FROM STDIN"),
    ("epoch: ANALYZE keys", r"^ANALYZE keys"),
    ("epoch: DELETE replaced readings -> history", r"^WITH old AS \(DELETE FROM readings"),
    ("epoch: INSERT INTO readings", r"^INSERT INTO readings"),
    ("epoch: compress_chunk", r"compress_chunk\("),
    ("epoch: list chunks", r"timescaledb_information\.chunks"),
    ("epoch: clear applied payloads", r"^UPDATE log SET payload"),
    ("epoch: record epoch", r"^INSERT INTO epochs|^UPDATE store_state"),
    ("commit", r"^COMMIT"),
]


def shape_of(sql: str) -> str:
    for name, pattern in SHAPES:
        if re.search(pattern, sql):
            return name
    return "other: " + re.sub(r"\d+", "N", " ".join(sql.split()))[:60]


def run_pass(py: Path, start: str, frames_start: datetime, out_dir: Path, pg_cg: Path | None) -> dict:
    B.EPOCH = frames_start
    S, N = 36, 100_000
    uris = [compute_ref_uri(SOURCE_ID, f"s{i:02d}") for i in range(S)]
    inp, uri_file = out_dir / "_breakdown_input.arrow", out_dir / "_breakdown_uris.json"
    pl.concat([make_stream(si, N).with_columns(pl.lit(si, pl.Int16).alias("si")) for si in range(S)]).write_ipc(inp)
    uri_file.write_text(json.dumps(uris))
    conn = connect()
    conn.execute("ALTER SYSTEM SET log_min_duration_statement = 0")
    conn.execute("SELECT pg_reload_conf()")
    time.sleep(1)
    since = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    try:
        cmd = [str(py), str(HERE / "escapement_direct.py"), "--dsn", services.DSN, "--schema", SCHEMA,
               "--input", str(inp), "--uris", str(uri_file), "--source", SOURCE_ID, "--reps", "1", "--warmup", "0"]
        if pg_cg is not None:
            cmd += ["--pg-cgroup", str(pg_cg)]
        proc = subprocess.run(cmd, capture_output=True, text=True, check=True)
        result = json.loads(next(l for l in proc.stdout.splitlines() if l.startswith("RESULT "))[7:])
        time.sleep(1)
        logs = subprocess.run(["docker", "logs", "--since", since, services.CONTAINER],
                              capture_output=True, text=True).stderr
    finally:
        conn.execute("ALTER SYSTEM RESET log_min_duration_statement")
        conn.execute("SELECT pg_reload_conf()")
        inp.unlink(missing_ok=True)
        uri_file.unlink(missing_ok=True)
    totals: dict[str, float] = defaultdict(float)
    counts: dict[str, int] = defaultdict(int)
    for line in logs.splitlines():
        m = LINE.search(line)
        if not m:
            continue
        name = shape_of(m.group(2))
        totals[name] += float(m.group(1))
        if " execute " in line or "statement:" in line:
            counts[name] += 1
    chunks = conn.execute(
        "SELECT count(*), count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks "
        "WHERE hypertable_schema = %s AND hypertable_name = 'readings'", (SCHEMA,)).fetchone()
    conn.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
    conn.close()
    ordered = sorted(totals.items(), key=lambda kv: -kv[1])
    return {
        "start": start,
        "wall_s": result["wall_s"],
        "postgres_cpu_s": result["cpu_s"]["postgres"],
        "epochs_with_requests": result["epochs_with_requests"],
        "chunks": chunks[0], "compressed_chunks": chunks[1],
        "logged_statement_s": round(sum(totals.values()) / 1000, 2),
        "by_statement": [{"statement": k, "s": round(v / 1000, 3), "count": counts[k]} for k, v in ordered],
    }


def main() -> None:
    out_dir = Path(sys.argv[1]).resolve()
    meta = json.loads((out_dir / "results.json").read_text())["acquirium"]
    venv = ROOT / "venvs" / meta["ref"].replace(":", "-").replace("/", "-")
    py = venv / "bin" / "python"
    pg_cg = B.pg_cgroup()
    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    out = {"ref": meta["ref"], "resolved": meta["resolved"], "passes": []}
    for label, start in (("2025-01-01", datetime(2025, 1, 1, tzinfo=timezone.utc)), ("today", today)):
        res = run_pass(py, label, start, out_dir, pg_cg)
        out["passes"].append(res)
        print(f"{label}: {res['wall_s']:.1f}s wall, {res['logged_statement_s']:.1f}s logged, "
              f"{res['compressed_chunks']}/{res['chunks']} chunks compressed", flush=True)
        for row in res["by_statement"][:12]:
            print(f"   {row['s']:8.2f}s  {row['count']:6d}x  {row['statement']}", flush=True)
    (out_dir / "escapement_breakdown.json").write_text(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
