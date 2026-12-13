#!/usr/bin/env python3
"""Render timescale_bench results as Markdown tables (stdlib only).

  python3 timescale_bench/make_report.py timescale_bench/results/<run> > tables.md
"""

from __future__ import annotations

import json
import statistics
import sys
from pathlib import Path

WRITES = [
    ("acquirium", "acquirium server, `POST /insert_timeseries_arrow`"),
    ("acquirium-json", "acquirium server, `POST /insert_timeseries` (JSON)"),
    ("acq-sql-replay", "acquirium's write SQL run directly: staging `COPY` + `INSERT … ON CONFLICT`"),
    ("acq-schema-copy", "acquirium's table and indexes, plain `COPY`"),
    ("plain-copy", "bare hypertable, no indexes or constraints, plain `COPY`"),
]
READS = [
    ("acquirium", "acquirium (HTTP, Arrow)"),
    ("acq-schema", "acquirium's table, direct SQL"),
    ("plain", "bare table, direct SQL"),
]
DELTAS = [
    ("JSON instead of Arrow (same server)", "acquirium-json", "acquirium"),
    ("acquirium server on top of its own SQL (HTTP, Polars, dedupe, CSV, revision)", "acquirium", "acq-sql-replay"),
    ("staging table + `ON CONFLICT` merge instead of `COPY`, same table", "acq-sql-replay", "acq-schema-copy"),
    ("acquirium's indexes and wider rows instead of a bare table", "acq-schema-copy", "plain-copy"),
]


def med(xs):
    return statistics.median(xs)


def fmt_s(x):
    return f"{x:.1f}" if x >= 10 else f"{x:.2f}"


def fmt_ms(x):
    return f"{x:,.0f}" if x >= 100 else (f"{x:.1f}" if x >= 1 else f"{x:.2f}")


def mb(b):
    return f"{b / 2**20:,.0f} MiB"


def write_summary(w):
    reps = w["reps"]
    walls = [r["wall_s"] for r in reps]
    per = [x for r in reps for x in r["per_stream_ms"]]
    cpu = {k: [r["cpu_s"][k] for r in reps if r["cpu_s"].get(k) is not None]
           for k in ("postgres", "server", "client", "box")}
    return {
        "wall": med(walls), "wall_min": min(walls), "wall_max": max(walls),
        "per_stream": med(per), "per_stream_max": max(per),
        "cpu": {k: (med(v) if v else None) for k, v in cpu.items()},
        "table": reps[-1]["table"],
        "peak_box": max(r["peak_bytes"]["box_mem"] for r in reps),
    }


def main() -> None:
    run = Path(sys.argv[1])
    R = json.loads((run / "results.json").read_text())
    shape, env = R["shape"], R["environment"]
    rows = shape["total_rows"]
    out: list[str] = []
    p = out.append

    p("## Setup\n")
    box = env["box"]
    quota = box["cpu.max"].split()
    cpus = "unlimited" if quota[0] == "max" else f"{int(quota[0]) / int(quota[1]):g}"
    mem = "unlimited" if box["memory.max"] == "max" else mb(int(box["memory.max"]))
    pg = env["postgres"]
    s = pg["settings"]
    p("| | |\n|---|---|")
    p(f"| Box | {cpus} CPUs pinned to {box['cpuset']} ({box['cpu_model']}), {mem} memory, "
      f"swap {box['memory.swap.max']} |")
    p(f"| Postgres | {pg['version']}, TimescaleDB {pg['timescaledb']}, `{pg['image']}`, data on {pg['data_dir']} |")
    p(f"| Postgres tuning | shared_buffers {int(s['shared_buffers'].split()[0]) * 8 // 1024} MiB, "
      f"effective_cache_size {int(s['effective_cache_size'].split()[0]) * 8 // 1024} MiB, "
      f"work_mem {int(s['work_mem'].split()[0]) // 1024} MiB, max_wal_size {s['max_wal_size']}, "
      f"synchronous_commit {s['synchronous_commit']} |")
    a = R.get("acquirium", {})
    p(f"| acquirium | `{a.get('ref')}` → `{a.get('resolved')}`, server boot {a.get('startup_s')} s "
      f"from a warm template |")
    p(f"| Data | {shape['streams']} streams × {shape['rows_per_stream']:,} rows = {rows:,} rows, "
      f"{shape['step']} steps from {shape['start'][:10]}, float values |")
    p(f"| Method | {shape['unit_of_write']}; {shape['warmup']} warmup + {shape['reps']} measured passes, "
      f"each into an emptied table; medians reported |")
    p(f"| Client | Python {env['client']['python']}, psycopg {env['client']['psycopg']}, "
      f"polars {env['client']['polars']}, running in the same box |")
    p("")

    W = {k: write_summary(R["writes"][k]) for k, _ in WRITES if k in R["writes"]}
    base = W.get("plain-copy", {}).get("wall")
    p(f"## Writes: {rows:,} rows, one stream at a time\n")
    p("| Variant | Total (s) | Per stream (ms) | Rows/s | × plain | Postgres CPU (s) "
      "| Server CPU (s) | Client CPU (s) | Table + indexes |")
    p("|---|--:|--:|--:|--:|--:|--:|--:|--:|")
    for k, what in WRITES:
        if k not in W:
            p(f"| **{k}** — {what} | failed: {R['errors'].get(k, 'not run')} | | | | | | | |")
            continue
        w, c, t = W[k], W[k]["cpu"], W[k]["table"]
        p(f"| **{k}** — {what} | {fmt_s(w['wall'])} ({fmt_s(w['wall_min'])}–{fmt_s(w['wall_max'])}) "
          f"| {fmt_ms(w['per_stream'])} | {rows / w['wall']:,.0f} "
          f"| {w['wall'] / base:.1f}× | {fmt_s(c['postgres'])} "
          f"| {fmt_s(c['server']) if c['server'] is not None else '—'} | {fmt_s(c['client'])} "
          f"| {mb(t['total_bytes'])} ({mb(t['index_bytes'])} index) |")
    p("")
    p("Total is the median wall time of the measured passes (min–max in brackets). Per stream is the "
      "median of every stream's write across those passes. CPU is what each party used during a pass: "
      "the Postgres container's cgroup, the acquirium server's process tree, and the benchmark process.\n")

    p("### Where the time goes\n")
    p("| Difference | Total (s) | Per stream (ms) | Postgres CPU (s) |")
    p("|---|--:|--:|--:|")
    for label, hi, lo in DELTAS:
        if hi in W and lo in W:
            p(f"| {label} | {W[hi]['wall'] - W[lo]['wall']:+.1f} "
              f"| {W[hi]['per_stream'] - W[lo]['per_stream']:+,.0f} "
              f"| {W[hi]['cpu']['postgres'] - W[lo]['cpu']['postgres']:+.1f} |")
    p("")

    have = [(k, label) for k, label in READS if k in R["reads"]]
    if have:
        p("## Reads: median latency (ms), ending in a Polars frame in the client\n")
        p("| Query | Rows | " + " | ".join(label for _, label in have) + " | acquirium ÷ direct |")
        p("|---|--:|" + "--:|" * len(have) + "--:|")
        shapes = [s for s in R["reads"][have[0][0]] if not s.startswith("_")]
        for shape in shapes:
            cells, meds = [], {}
            for k, _ in have:
                q = R["reads"][k].get(shape)
                if q:
                    meds[k] = med(q["ms"])
                    cells.append(fmt_ms(meds[k]))
                else:
                    cells.append("—")
            ratio = (f"{meds['acquirium'] / meds['acq-schema']:.1f}×"
                     if "acquirium" in meds and "acq-schema" in meds else "—")
            q0 = R["reads"][have[0][0]][shape]
            p(f"| {shape} — {q0['desc']} | {q0['rows']:,} | " + " | ".join(cells) + f" | {ratio} |")
        p("")
    p("Peak memory of the whole box during the writes: " + ", ".join(
        f"{k} {mb(W[k]['peak_box'])}" for k, _ in WRITES if k in W) + ".")
    if R.get("errors"):
        p("\nErrors: " + "; ".join(f"{k}: {v}" for k, v in R["errors"].items()))
    print("\n".join(out))


if __name__ == "__main__":
    main()
