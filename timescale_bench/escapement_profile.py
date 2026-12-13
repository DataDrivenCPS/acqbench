#!/usr/bin/env python3
"""Where an Escapement epoch's time goes on Postgres, with no acquirium:
escapement_profile_worker.py drives the engine directly with a backfill shaped
like the DPR CSV ingest, and this script accounts for the publishing
connection's time from Postgres's own statement log.

Configurations (unmodified Escapement in each; --configs picks):
  plain      a database without the TimescaleDB extension: ordinary tables
  ts-recent  TimescaleDB, data ending now and spanning under 7 days: hypertable
             chunks that Escapement's compress_after (7 days) never compresses
  ts-old     TimescaleDB, the same data ending months ago, newest file first:
             every chunk is due for compression as soon as it exists
  ts-old-asc the same, oldest file first

Measured per configuration:
  timeline   every statement of the publishing connection, from the log
             (log_min_duration_statement = 0, millisecond timestamps). Time
             between statements is time spent in Escapement, not in Postgres.
  statements pg_stat_statements per statement shape: time, rows, WAL bytes,
             blocks read/dirtied
  explain    ts-old only: EXPLAIN (ANALYZE, BUFFERS) of an insert like an
             epoch's, into the compressed chunk, rolled back

Postgres runs in its own container (acqbench-escprof, port 55435, data on a
Docker volume), with the harness's tuning and pg_stat_statements loaded.

  vm/benchvm exec python timescale_bench/escapement_profile.py --out timescale_bench/results/<name>
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import re
import statistics
import subprocess
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from bench import cg_cpu_s, log  # noqa: E402
import bench as B  # noqa: E402
from csv_ingest import container_cgroup, docker, shape_of  # noqa: E402

from acqbench import services  # noqa: E402
from acqbench.provision import provision  # noqa: E402
from acqbench.spec import Ref  # noqa: E402

ROOT = HERE.parent
CONTAINER, PORT, VOLUME = "acqbench-escprof", 55435, "acqbench-escprof"
SCHEMA = "escprof"
LINE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+) UTC \[(\d+)\] LOG:  duration: ([\d.]+) ms"
                  r"(?:  (statement|parse|bind|execute)[^:]*: (.*))?$")


def dsn(db: str) -> str:
    return f"postgresql://{services.PG_USER}:{services.PG_PASSWORD}@127.0.0.1:{PORT}/{db}"


def pg_up(diagnose: bool = False) -> None:
    extra = ["-c", "session_preload_libraries=auto_explain", "-c", "auto_explain.log_min_duration=30ms",
             "-c", "auto_explain.log_analyze=on", "-c", "auto_explain.log_timing=off",
             "-c", "auto_explain.log_buffers=on", "-c", "log_autovacuum_min_duration=0"] if diagnose else []
    docker("rm", "-f", CONTAINER, check=False)
    docker("volume", "rm", "-f", VOLUME, check=False)
    docker("run", "-d", "--name", CONTAINER,
           "-e", f"POSTGRES_USER={services.PG_USER}", "-e", f"POSTGRES_PASSWORD={services.PG_PASSWORD}",
           "-e", f"POSTGRES_DB={services.PG_DB}", "-p", f"{PORT}:5432", *services._tune_env(),
           "-v", f"{VOLUME}:/var/lib/postgresql/data", services.IMAGE,
           "postgres", "-c", "shared_preload_libraries=timescaledb,pg_stat_statements",
           "-c", "pg_stat_statements.max=10000", "-c", "pg_stat_statements.track_utility=on",
           "-c", "log_min_duration_statement=0", "-c", "log_line_prefix=%m [%p] ",
           "-c", "log_parameter_max_length=32", "-c", "log_timezone=UTC", *extra)
    time.sleep(8)
    for _ in range(120):
        try:
            with psycopg.connect(dsn(services.PG_DB), autocommit=True, connect_timeout=3) as c:
                c.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
                c.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
                # template0 has no TimescaleDB: Escapement then creates ordinary tables.
                c.execute("CREATE DATABASE plain TEMPLATE template0")
                return
        except psycopg.Error:
            time.sleep(1)
    raise RuntimeError("postgres did not start")


def parse_log(since: float) -> dict[int, list[tuple[float, float, str, str]]]:
    """pid -> [(start, end, kind, shape)] from the container's log after the given epoch second."""
    stamp = datetime.fromtimestamp(since - 1, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    p = subprocess.run(["docker", "logs", "--since", stamp, CONTAINER], capture_output=True, text=True,
                       errors="replace")
    by_pid: dict[int, list] = defaultdict(list)
    for line in (p.stdout + p.stderr).splitlines():
        m = LINE.match(line)
        if not m:
            continue
        ts, pid, dur, kind, sql = m.groups()
        end = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc).timestamp()
        if end < since:
            continue
        d = float(dur) / 1000
        shape = shape_of((sql or "").lstrip())
        if kind in ("parse", "bind"):
            shape = "parse/bind"
        by_pid[int(pid)].append((end - d, end, kind or "", shape))
    return by_pid


def timeline(events: list[tuple[float, float, str, str]], after: float) -> dict[str, Any]:
    """Account for the publishing connection's time, epoch by epoch (COMMIT to COMMIT)."""
    events = sorted(events, key=lambda e: e[1])
    epochs, cur, prev_end = [], defaultdict(float), None
    start = None
    for s, e, _kind, shape in events:
        if start is None:
            start = prev_end if prev_end is not None else s
        if prev_end is not None and s > prev_end:
            # Time with no statement running: Escapement's own work before this statement.
            cur["(escapement) before " + shape] += s - prev_end
        cur[shape] += e - max(s, prev_end or s)
        prev_end = max(prev_end or e, e)
        if shape == "commit":
            epochs.append((start, e, dict(cur)))
            cur, start = defaultdict(float), None
    full = [ep for ep in epochs if ep[0] >= after and "epoch: INSERT INTO readings" in ep[2]]
    keys = sorted({k for ep in full for k in ep[2]})
    med = {k: statistics.median([ep[2].get(k, 0.0) for ep in full]) for k in keys} if full else {}
    tot = {k: sum(ep[2].get(k, 0.0) for ep in full) for k in keys}
    span = (full[-1][1] - full[0][0]) if full else 0.0
    def pick(ep: dict[str, float], key: str) -> float:
        return round(ep.get(key, 0.0), 3)

    series = [{"start": round(ep[0] - epochs[0][0], 1), "s": round(ep[1] - ep[0], 2),
               "insert": pick(ep[2], "epoch: INSERT INTO readings"),
               "delete": pick(ep[2], "epoch: DELETE replaced readings -> history"),
               "compress": pick(ep[2], "epoch: compress_chunk"),
               "escapement": round(sum(v for k, v in ep[2].items() if k.startswith("(escapement)")), 3)}
              for ep in epochs if "epoch: INSERT INTO readings" in ep[2]]
    return {
        "series": series,
        "epochs_total": len(epochs), "epochs_counted": len(full), "span_s": round(span, 2),
        "epoch_s_median": round(statistics.median([ep[1] - ep[0] for ep in full]), 3) if full else None,
        "per_epoch_median_s": dict(sorted(((k, round(v, 4)) for k, v in med.items()), key=lambda kv: -kv[1])),
        "total_s": dict(sorted(((k, round(v, 2)) for k, v in tot.items()), key=lambda kv: -kv[1])),
        "postgres_s": round(sum(v for k, v in tot.items() if not k.startswith("(escapement)")), 2),
        "escapement_s": round(sum(v for k, v in tot.items() if k.startswith("(escapement)")), 2),
    }


def statements(db: str) -> dict[str, dict[str, float]]:
    out: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    with psycopg.connect(dsn(services.PG_DB), autocommit=True) as c:
        rows = c.execute(
            "SELECT query, calls, total_exec_time, rows, wal_bytes, wal_fpi, shared_blks_read, shared_blks_dirtied, "
            "shared_blks_hit, local_blks_written FROM pg_stat_statements "
            "WHERE dbid = (SELECT oid FROM pg_database WHERE datname = %s)", (db,)).fetchall()
    for q, calls, ms, n, wal, fpi, read, dirtied, hit, local in rows:
        slot = out[shape_of(q.lstrip())]
        for k, v in (("s", ms / 1000), ("calls", calls), ("rows", n), ("wal_mb", float(wal) / 1e6), ("wal_fpi", fpi),
                     ("shared_read_mb", read * 8192 / 1e6), ("shared_dirtied_mb", dirtied * 8192 / 1e6),
                     ("shared_hit_mb", hit * 8192 / 1e6), ("local_written_mb", local * 8192 / 1e6)):
            slot[k] += v
    return {k: {kk: round(vv, 2) for kk, vv in v.items()}
            for k, v in sorted(out.items(), key=lambda kv: -kv[1]["s"]) if v["s"] > 0.05}


def explain_inserts(end_ns: int, files: int, rows_per_file: int, step_s: float, streams: int) -> dict[str, Any]:
    """EXPLAIN ANALYZE of epoch-like inserts into the oldest (compressed) chunk, rolled back:
    one just older than everything stored (as a newest-first backfill writes), one
    interleaved in time with rows already compressed (as late or out-of-order data would be)."""
    step = int(step_s * 1e9)
    oldest = end_ns - files * rows_per_file * step
    out = {}
    with psycopg.connect(dsn(services.PG_DB), autocommit=False) as c:
        for name, first in (("older_than_stored", oldest - 5000 * step),
                            ("interleaved_with_compressed", end_ns - 5000 * step + step // 2)):
            c.execute(f'SET LOCAL search_path TO "{SCHEMA}", public')
            c.execute("SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0")
            c.execute("CREATE TEMP TABLE b (stream INTEGER, event_time BIGINT, value DOUBLE PRECISION, text TEXT) "
                      "ON COMMIT DROP")
            c.execute("INSERT INTO b SELECT s.id, t, 1.5, NULL FROM (SELECT id FROM streams ORDER BY id LIMIT %s) s, "
                      "generate_series(%s::bigint, %s::bigint, %s::bigint) t ORDER BY 1, 2",
                      (streams, first, first + 4999 * step, step))
            t = time.time()
            plan = [r[0] for r in c.execute(
                "EXPLAIN (ANALYZE, BUFFERS, WAL) INSERT INTO readings SELECT stream, event_time, value, text, 999999 FROM b"
            ).fetchall()]
            out[name] = {"seconds": round(time.time() - t, 2), "plan": plan}
            c.rollback()
        # Escapement's per-run DELETE (one stream, constant bounds) against a full epoch's keys,
        # with the chunk's statistics as the run left them and again after ANALYZE.
        c.execute(f'SET LOCAL search_path TO "{SCHEMA}", public')
        c.execute("SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0")
        c.execute("CREATE TEMP TABLE keys (stream INTEGER, event_time BIGINT) ON COMMIT DROP")
        first = oldest - 5000 * step
        c.execute("INSERT INTO keys SELECT s.id, t FROM (SELECT id FROM streams ORDER BY id LIMIT %s) s, "
                  "generate_series(%s::bigint, %s::bigint, %s::bigint) t ORDER BY 1, 2",
                  (streams, first, first + 4999 * step, step))
        c.execute("ANALYZE keys")
        sid = c.execute("SELECT id FROM streams ORDER BY id OFFSET 100 LIMIT 1").fetchone()[0]
        delete = ("EXPLAIN (ANALYZE, BUFFERS) WITH old AS (DELETE FROM readings r USING keys k "
                  "WHERE r.stream = k.stream AND r.event_time = k.event_time AND "
                  f"(r.stream = {sid} AND r.event_time >= {first} AND r.event_time < {first + 5000 * step}) "
                  "RETURNING r.*) INSERT INTO history SELECT stream, event_time, value, text, since, 999999 FROM old")
        for name in ("delete_stats_as_left", "delete_after_analyze"):
            if name == "delete_after_analyze":
                c.execute("ANALYZE readings")
            t = time.time()
            plan = [r[0] for r in c.execute(delete).fetchall()]
            out[name] = {"seconds": round(time.time() - t, 3), "plan": plan}
        c.rollback()
    return out


def chunk_state(db: str, timescale: bool) -> dict[str, Any]:
    with psycopg.connect(dsn(db), autocommit=True) as c:
        c.execute(f'SET search_path TO "{SCHEMA}", public')
        out: dict[str, Any] = {"readings_rows": c.execute("SELECT count(*) FROM readings").fetchone()[0],
                               "log_bytes": c.execute("SELECT pg_total_relation_size('log')").fetchone()[0]}
        if timescale:
            s = c.execute("SELECT table_bytes, index_bytes, toast_bytes, total_bytes FROM "
                          "hypertable_detailed_size('readings')").fetchone()
            out["readings_bytes"] = dict(zip(("table", "index", "toast", "total"), s))
            out["chunks"] = [dict(zip(("chunk", "start", "compressed", "partial"), r)) for r in c.execute(
                "SELECT chunk_name, range_start_integer, is_compressed, _timescaledb_functions.chunk_status("
                "format('%%I.%%I', chunk_schema, chunk_name)::regclass) & 8 <> 0 FROM timescaledb_information.chunks "
                "WHERE hypertable_schema = %s AND hypertable_name = 'readings' ORDER BY 2", (SCHEMA,)).fetchall()]
        else:
            out["readings_bytes"] = {"table": c.execute("SELECT pg_table_size('readings')").fetchone()[0],
                                     "index": c.execute("SELECT pg_indexes_size('readings')").fetchone()[0]}
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--ref", default="git:gtf-data-processing-model")
    ap.add_argument("--configs", default="plain,ts-recent,ts-old")
    ap.add_argument("--streams", type=int, default=256)
    ap.add_argument("--rows-per-file", type=int, default=2880)
    ap.add_argument("--files", type=int, default=49, help="49 files x 2880 rows x 4 s = 6.5 days")
    ap.add_argument("--step-s", type=float, default=4.0)
    ap.add_argument("--old-end", default="2026-06-01T00:00:00+00:00")
    ap.add_argument("--diagnose", action="store_true",
                    help="log the plan of every statement over 30 ms (auto_explain) and every autovacuum, and "
                         "keep Postgres's log; the timings of such a run are not comparable")
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()
    args.out = args.out.resolve()
    args.out.mkdir(parents=True, exist_ok=True)
    B._log_file = args.out / "run.log"

    install = provision(Ref.parse(args.ref), ROOT / "venvs", ROOT)
    install = dataclasses.replace(install, **{
        f: ROOT / Path(getattr(install, f)) for f in ("venv", "python", "acquirium_bin")
        if not Path(getattr(install, f)).is_absolute()})
    services.down()
    pg_up(args.diagnose)
    pg_cg = container_cgroup(CONTAINER)
    results: dict[str, Any] = {"acquirium_ref": install.resolved, "configs": {}, "args": {
        k: getattr(args, k) for k in ("streams", "rows_per_file", "files", "step_s", "old_end")}}
    old_end = int(datetime.fromisoformat(args.old_end).timestamp() * 1e9)

    for name in args.configs.split(","):
        db = "plain" if name == "plain" else services.PG_DB
        end_ns = int(time.time() * 1e9) if name == "ts-recent" else old_end
        order = "oldest" if name.endswith("-asc") else "newest"
        with psycopg.connect(dsn(db), autocommit=True) as c:
            c.execute(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE')
            c.execute("CHECKPOINT")
        with psycopg.connect(dsn(services.PG_DB), autocommit=True) as c:
            c.execute("SELECT pg_stat_statements_reset()")
        log(f"{name}: {args.files} files x {args.rows_per_file} rows x {args.streams} streams, {order} first")
        since, cpu0 = time.time(), cg_cpu_s(pg_cg)
        p = subprocess.run(
            [str(install.python), str(HERE / "escapement_profile_worker.py"), "--dsn", dsn(db), "--schema", SCHEMA,
             "--streams", str(args.streams), "--rows-per-file", str(args.rows_per_file), "--files", str(args.files),
             "--step-s", str(args.step_s), "--end-ns", str(end_ns), "--order", order],
            capture_output=True, text=True)
        cpu1 = cg_cpu_s(pg_cg)
        line = next((ln for ln in p.stdout.splitlines() if ln.startswith("RESULT ")), None)
        if line is None:
            log(f"{name}: worker failed: {p.stderr[-2000:]}")
            results["configs"][name] = {"error": p.stderr[-2000:]}
            continue
        r = json.loads(line[7:])
        if args.diagnose:
            stamp = datetime.fromtimestamp(since - 1, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            with (args.out / f"{name}.pg.log").open("w") as f:
                subprocess.run(["docker", "logs", "--since", stamp, CONTAINER], stdout=f, stderr=subprocess.STDOUT)
        by_pid = parse_log(since)
        owner = max(by_pid, key=lambda pid: sum(1 for e in by_pid[pid] if e[3] == "epoch: INSERT INTO readings"))
        admit = max(by_pid, key=lambda pid: sum(1 for e in by_pid[pid] if e[3] == "admit: INSERT INTO log"))
        cfg = {
            "rows": r["rows"], "requests": r["requests"], "status": r["status"],
            "admit_s": round(r["t_admitted"] - r["t0"], 2), "wall_s": round(r["t_published"] - r["t0"], 2),
            "rows_per_s": round(r["rows"] / (r["t_published"] - r["t0"])),
            "postgres_cpu_s": round(cpu1 - cpu0, 1) if cpu0 is not None and cpu1 is not None else None,
            "publisher": timeline(by_pid[owner], r["t_admitted"]),
            "publisher_all_epochs": timeline(by_pid[owner], 0),
            "admission_sql_s": round(sum(e[1] - e[0] for e in by_pid[admit]), 2),
            "statements": statements(db),
            "state": chunk_state(db, name != "plain"),
        }
        if name == "ts-old":
            cfg["explain"] = explain_inserts(end_ns, args.files, args.rows_per_file, args.step_s, args.streams)
        results["configs"][name] = cfg
        (args.out / "profile.json").write_text(json.dumps(results, indent=1, default=str))
        pub = cfg["publisher"]
        log(f"{name}: {r['rows']:,} rows in {cfg['wall_s']:.0f}s = {cfg['rows_per_s']:,}/s; "
            f"{pub['epochs_counted']} full epochs, median {pub['epoch_s_median']}s "
            f"(postgres {pub['postgres_s']}s, escapement {pub['escapement_s']}s of {pub['span_s']}s)")
    docker("rm", "-f", CONTAINER, check=False)
    docker("volume", "rm", "-f", VOLUME, check=False)
    log(f"done: {args.out / 'profile.json'}")


if __name__ == "__main__":
    main()
