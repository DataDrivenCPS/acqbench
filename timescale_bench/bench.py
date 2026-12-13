#!/usr/bin/env python3
"""Bulk write and read-back of 36 streams x 100,000 rows in TimescaleDB, five ways.

Prompted by a user report: storing 30+ columns of 100k+ rows through acquirium
takes minutes where plain Postgres takes seconds, and the suspect is
INSERT ... ON CONFLICT being used even for brand-new data. This measures where
the time goes. Same data, same Postgres (the harness's timescale service, tuned
to the box it runs in), one stream per write transaction, as a study storing
its columns does:

  acquirium        acquirium <ref> server, POST /insert_timeseries_arrow
  acquirium-json   the same server, POST /insert_timeseries
  acq-sql-replay   acquirium's own write SQL, replayed with psycopg, no server:
                   revision bump, COPY into a temp staging table, then
                   INSERT ... SELECT ... ON CONFLICT DO UPDATE into its hypertable
  acq-schema-copy  acquirium's tables and indexes, exactly as acquirium created
                   them, filled with plain COPY
  plain-copy       a bare hypertable (stream_id, ts, value): no indexes, no
                   unique constraint, plain COPY

Reading the differences between them:
  acquirium - acq-sql-replay       what the server adds on top of its SQL
                                   (HTTP, Arrow/Polars handling, dedupe, CSV)
  acq-sql-replay - acq-schema-copy staging table + ON CONFLICT merge vs COPY,
                                   into the same table
  acq-schema-copy - plain-copy     the unique (stream_id, ts) index, the
                                   last_revision index, the wider rows

Reads run one battery of queries against acquirium (HTTP, Arrow), against
acquirium's table directly with the SQL acquirium itself issues, and against
the bare table.

The replayed SQL is copied from acquirium's Storage/timescale_store.py
(_insert_frame) at cbf6020b; the run warns if the ref resolves elsewhere.

Run it inside the resource-capped box (vm/benchvm), from the repo root:

  vm/benchvm exec python timescale_bench/bench.py --out timescale_bench/results/<name>
"""

from __future__ import annotations

import argparse
import json
import math
import platform
import statistics
import subprocess
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import httpx
import polars as pl
import psutil
import psycopg
import pyarrow as pa
import pyarrow.ipc as ipc

from acqbench import services
from acqbench.protocol import Client, compute_ref_uri
from acqbench.provision import provision
from acqbench.render import render_config, render_env
from acqbench.server import free_port, running_server
from acqbench.spec import Backend, Cell, Ref, ServerConfig, Topology
from acqbench.template import TemplateCache, seed_from_template

ROOT = Path(__file__).resolve().parent.parent
REPLAY_SHA = "cbf6020b"

SOURCE_ID = "tsbench"
EPOCH = datetime(2025, 1, 1, tzinfo=timezone.utc)
STEP = timedelta(minutes=5)  # a year of 5-minute samples is ~105k rows
ARROW_MIME = "application/vnd.apache.arrow.stream"
CG = Path("/sys/fs/cgroup")

# -- acquirium's write SQL (Storage/timescale_store.py, _insert_frame) ---------

STAGING = "_acquirium_incoming_timeseries"
REPLAY_NEXT_REVISION = (
    "UPDATE system_state SET current_revision = current_revision + 1 RETURNING current_revision"
)
REPLAY_STAGING = f"""
    CREATE TEMP TABLE {STAGING} (
        stream_uri TEXT NOT NULL,
        ts TIMESTAMPTZ NOT NULL,
        numeric_value DOUBLE PRECISION,
        text_value TEXT
    ) ON COMMIT DROP
"""
REPLAY_COPY = f"COPY {STAGING} (stream_uri, ts, numeric_value, text_value) FROM STDIN WITH (FORMAT csv)"
REPLAY_IDS = f"""
    INSERT INTO stream_ids (stream_uri)
    SELECT DISTINCT i.stream_uri FROM {STAGING} AS i
    WHERE NOT EXISTS (SELECT 1 FROM stream_ids AS r WHERE r.stream_uri = i.stream_uri)
    ON CONFLICT (stream_uri) DO NOTHING
"""
REPLAY_MERGE = f"""
    INSERT INTO timeseries (stream_id, ts, numeric_value, text_value, deleted, last_revision)
    SELECT r.stream_id, i.ts, i.numeric_value, i.text_value, FALSE, %s
    FROM {STAGING} AS i
    JOIN stream_ids AS r USING (stream_uri)
    ORDER BY r.stream_id, i.ts
    ON CONFLICT (stream_id, ts) DO UPDATE SET
        numeric_value = EXCLUDED.numeric_value,
        text_value = EXCLUDED.text_value,
        deleted = FALSE,
        last_revision = EXCLUDED.last_revision
"""

# -- the bare table ----------------------------------------------------------------

PLAIN = "plain_timeseries"
PLAIN_DDL = [
    f"DROP TABLE IF EXISTS {PLAIN}",
    f"CREATE TABLE {PLAIN} (stream_id INTEGER NOT NULL, ts TIMESTAMPTZ NOT NULL, value DOUBLE PRECISION)",
    # Same default 7-day chunks as acquirium's table; no default ts index.
    f"SELECT create_hypertable('{PLAIN}', 'ts', create_default_indexes => FALSE)",
]

_log_file: Path | None = None


def log(msg: str) -> None:
    line = f"{datetime.now().strftime('%H:%M:%S')} {msg}"
    print(line, flush=True)
    if _log_file:
        with _log_file.open("a") as f:
            f.write(line + "\n")


# -- data --------------------------------------------------------------------------


def make_stream(si: int, n: int) -> pl.DataFrame:
    """n samples at 5-minute steps from EPOCH: a daily sine plus a stream offset
    and deterministic jitter, so every stream and row is distinct."""
    i = pl.int_range(0, n, eager=True, dtype=pl.Int64)
    epoch_us = int(EPOCH.timestamp() * 1_000_000)
    ts = (i * int(STEP.total_seconds() * 1_000_000) + epoch_us).cast(pl.Datetime("us")).dt.replace_time_zone("UTC")
    value = (
        (i.cast(pl.Float64) * (2 * math.pi / 288)).sin() * 10
        + si
        + ((i * 7919 + si * 104729) % 1000).cast(pl.Float64) / 1000
    )
    return pl.DataFrame({"ts": ts, "value": value})


def arrow_body(name: str, df: pl.DataFrame) -> bytes:
    table = df.select(
        pl.lit(SOURCE_ID).alias("source_id"), pl.lit(name).alias("stream_name"), "ts", "value"
    ).to_arrow()
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, table.schema) as w:
        w.write_table(table)
    return sink.getvalue().to_pybytes()


def json_body(name: str, df: pl.DataFrame) -> bytes:
    ts = df["ts"].dt.strftime("%Y-%m-%dT%H:%M:%SZ").to_list()
    return json.dumps(
        [{"source_id": SOURCE_ID, "stream_name": name, "values": list(zip(ts, df["value"].to_list()))}]
    ).encode()


def id_csv(stream_id: int, df: pl.DataFrame) -> bytes:
    return df.select(pl.lit(stream_id, pl.Int32).alias("stream_id"), "ts", "value").write_csv(
        include_header=False
    ).encode()


def replay_csv(stream_uri: str, df: pl.DataFrame) -> bytes:
    # The frame acquirium COPYs into its staging table, built the way it builds it.
    return df.select(
        pl.lit(stream_uri).alias("stream_uri"),
        "ts",
        pl.col("value").alias("numeric_value"),
        pl.lit(None, pl.Utf8).alias("text_value"),
    ).write_csv(include_header=False).encode()


# -- measurement helpers -----------------------------------------------------------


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


def cg_mem(path: Path | None) -> int | None:
    try:
        return int((path / "memory.current").read_text()) if path else None
    except (OSError, ValueError):
        return None


def tree_cpu_s(ps: psutil.Process | None) -> float | None:
    if ps is None:
        return None
    total = 0.0
    for p in [ps, *ps.children(recursive=True)]:
        try:
            t = p.cpu_times()
            total += t.user + t.system
        except psutil.Error:
            pass
    return total


def tree_rss(ps: psutil.Process | None) -> int | None:
    if ps is None:
        return None
    total = 0
    for p in [ps, *ps.children(recursive=True)]:
        try:
            total += p.memory_info().rss
        except psutil.Error:
            pass
    return total


def pg_cgroup() -> Path | None:
    """The Timescale container's cgroup, as seen from inside the box."""
    try:
        pid = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Pid}}", services.CONTAINER],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
        rel = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::", 1)[1]
        path = CG / rel.lstrip("/")
        return path if (path / "cpu.stat").exists() else None
    except (OSError, subprocess.SubprocessError, IndexError):
        return None


class Probe:
    """CPU counters for the box, Postgres, the acquirium server tree and this
    process, plus a sampler thread that keeps the memory peaks."""

    def __init__(self, pg_cg: Path | None, server: psutil.Process | None = None):
        self.pg_cg, self.server = pg_cg, server

    def cpu(self) -> dict[str, float | None]:
        return {
            "box": cg_cpu_s(CG),
            "postgres": cg_cpu_s(self.pg_cg),
            "server": tree_cpu_s(self.server),
            "client": time.process_time(),
        }

    @staticmethod
    def delta(a: dict, b: dict) -> dict[str, float | None]:
        return {k: (round(b[k] - a[k], 3) if a[k] is not None and b[k] is not None else None) for k in a}

    def __enter__(self) -> "Probe":
        self.peak = {"box_mem": 0, "postgres_mem": 0, "server_rss": 0}
        self._stop = threading.Event()

        def run() -> None:
            while not self._stop.wait(0.25):
                for k, v in (
                    ("box_mem", cg_mem(CG)),
                    ("postgres_mem", cg_mem(self.pg_cg)),
                    ("server_rss", tree_rss(self.server)),
                ):
                    if v is not None and v > self.peak[k]:
                        self.peak[k] = v

        self._t = threading.Thread(target=run, daemon=True)
        self._t.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        self._stop.set()
        self._t.join()


def connect() -> psycopg.Connection:
    return psycopg.connect(services.DSN, autocommit=True)


def table_stats(conn: psycopg.Connection, table: str) -> dict[str, Any]:
    rows = conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    size = conn.execute(
        "SELECT table_bytes, index_bytes, toast_bytes, total_bytes FROM hypertable_detailed_size(%s)", (table,)
    ).fetchone()
    chunks = conn.execute(
        "SELECT count(*), count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks "
        "WHERE hypertable_name = %s", (table,)
    ).fetchone()
    return {
        "rows": rows,
        "table_bytes": size[0], "index_bytes": size[1], "toast_bytes": size[2], "total_bytes": size[3],
        "chunks": chunks[0], "compressed_chunks": chunks[1],
    }


# -- writes ------------------------------------------------------------------------


def run_writes(
    name: str,
    write_one: Callable[[int], int],
    *,
    reset: Callable[[], None],
    table: str,
    conn: psycopg.Connection,
    probe: Probe,
    streams: int,
    rows: int,
    reps: int,
    warmup: int,
) -> dict[str, Any]:
    """warmup + reps passes; each starts from an empty table and writes every
    stream in its own request or transaction, in order."""
    out: dict[str, Any] = {"reps": [], "warmup": []}
    for rep in range(warmup + reps):
        kind = "warmup" if rep < warmup else "reps"
        reset()
        per_stream: list[float] = []
        with probe:
            c0 = probe.cpu()
            t0 = time.perf_counter()
            for si in range(streams):
                ts = time.perf_counter()
                n = write_one(si)
                per_stream.append((time.perf_counter() - ts) * 1000)
                if n != rows:
                    raise RuntimeError(f"{name}: stream {si} wrote {n} rows, expected {rows}")
            wall = time.perf_counter() - t0
            c1 = probe.cpu()
        stats = table_stats(conn, table)
        if stats["rows"] != streams * rows:
            raise RuntimeError(f"{name}: table holds {stats['rows']} rows, expected {streams * rows}")
        out[kind].append({
            "wall_s": round(wall, 3),
            "per_stream_ms": [round(x, 1) for x in per_stream],
            "cpu_s": Probe.delta(c0, c1),
            "peak_bytes": dict(probe.peak),
            "table": stats,
        })
        log(f"  {name} {kind[:-1] if kind == 'reps' else kind} {rep - warmup + 1 if kind == 'reps' else rep + 1}: "
            f"{wall:.2f}s, {streams * rows / wall:,.0f} rows/s, "
            f"median {statistics.median(per_stream):.0f} ms/stream")
    return out


# -- reads -------------------------------------------------------------------------


def read_shapes(rows: int, streams: int) -> list[tuple[str, str, int, dict[str, Any], int, int]]:
    """(name, description, how many streams, query bounds, rows per stream, repeats)."""
    mid = EPOCH + STEP * (rows // 2)
    day = timedelta(days=1)
    per_day = int(day / STEP)

    def window(days: int) -> tuple[dict[str, Any], int]:
        # Inclusive bounds, as acquirium applies them; clipped to the data's end.
        return {"start": mid, "end": mid + days * day - STEP}, min(days * per_day, rows - rows // 2)

    d1, n1 = window(1)
    d30, n30 = window(30)
    w7, n7 = window(7)
    return [
        ("latest_1", "newest point, one stream", 1, {"limit": 1, "order": "desc"}, 1, 15),
        ("latest_1000", "newest 1,000 points, one stream", 1, {"limit": 1000, "order": "desc"}, min(1000, rows), 15),
        ("window_1day", f"1 day, one stream ({n1:,} rows)", 1, d1, n1, 15),
        ("window_30days", f"30 days, one stream ({n30:,} rows)", 1, d30, n30, 10),
        ("full_stream", f"whole stream ({rows:,} rows)", 1, {}, rows, 7),
        ("all_streams_1week", f"1 week, all {streams} streams ({n7 * streams:,} rows)", streams, w7, n7, 5),
        ("all_streams_full", f"every row, all {streams} streams ({rows * streams:,} rows)", streams, {}, rows, 3),
    ]


def sql_reader(conn: psycopg.Connection, table: str, cols: list[tuple[str, Any]], extra: str = "") -> Callable:
    """A reader issuing the query acquirium's TimescaleStore.timeseries() issues,
    against any table, and returning a Polars frame."""
    select = ", ".join(c for c, _ in cols)
    schema = dict(cols)

    def read(stream_id: int, start=None, end=None, limit=None, order="asc") -> pl.DataFrame:
        clauses, params = ["stream_id = %s"], [stream_id]
        if extra:
            clauses.append(extra)
        if start:
            clauses.append("ts >= %s")
            params.append(start)
        if end:
            clauses.append("ts <= %s")
            params.append(end)
        q = f"SELECT {select} FROM {table} WHERE {' AND '.join(clauses)} ORDER BY ts {'ASC' if order == 'asc' else 'DESC'}"
        if limit:
            q += " LIMIT %s"
            params.append(limit)
        rows = conn.execute(q, params).fetchall()
        return pl.DataFrame(rows, schema=schema, orient="row")

    return read


def run_reads(name: str, read: Callable[..., pl.DataFrame], keys: list[Any], rows: int, streams: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for shape, desc, k, bounds, per_stream, repeats in read_shapes(rows, streams):
        times: list[float] = []
        for i in range(repeats + 1):  # the first execution is a discarded warmup
            t0 = time.perf_counter()
            got = sum(read(key, **bounds).height for key in keys[:k])
            ms = (time.perf_counter() - t0) * 1000
            if got != per_stream * k:
                raise RuntimeError(f"{name}/{shape}: read {got} rows, expected {per_stream * k}")
            if i:
                times.append(ms)
        out[shape] = {"desc": desc, "rows": per_stream * k, "ms": [round(t, 2) for t in times]}
        log(f"  {name} {shape}: median {statistics.median(times):.1f} ms ({per_stream * k:,} rows)")
    return out


# -- environment -------------------------------------------------------------------


def environment(conn: psycopg.Connection) -> dict[str, Any]:
    def cg(name: str) -> str | None:
        try:
            return (CG / name).read_text().strip()
        except OSError:
            return None

    settings = dict(conn.execute(
        "SELECT name, setting || coalesce(' ' || unit, '') FROM pg_settings WHERE name IN "
        "('shared_buffers','effective_cache_size','work_mem','maintenance_work_mem','max_wal_size',"
        "'max_worker_processes','max_parallel_workers','max_parallel_workers_per_gather',"
        "'synchronous_commit','wal_level','checkpoint_timeout')"
    ).fetchall())
    digest = subprocess.run(
        ["docker", "inspect", "-f", "{{index .RepoDigests 0}}", services.IMAGE], capture_output=True, text=True
    ).stdout.strip()
    git = subprocess.run(["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"], capture_output=True, text=True)
    cpu_model = next((l.split(":", 1)[1].strip() for l in Path("/proc/cpuinfo").read_text().splitlines()
                      if l.startswith("model name")), platform.processor())
    return {
        "box": {
            "cpu.max": cg("cpu.max"), "cpuset": cg("cpuset.cpus.effective"),
            "memory.max": cg("memory.max"), "memory.swap.max": cg("memory.swap.max"),
            "cpu_model": cpu_model,
        },
        "postgres": {
            "image": services.IMAGE, "digest": digest,
            "version": conn.execute("SHOW server_version").fetchone()[0],
            "timescaledb": conn.execute(
                "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'").fetchone()[0],
            "settings": settings,
            "data_dir": "tmpfs (acqbench services)",
        },
        "client": {"python": platform.python_version(), "psycopg": psycopg.__version__,
                   "polars": pl.__version__, "pyarrow": pa.__version__},
        "suite_commit": git.stdout.strip(),
    }


# -- main --------------------------------------------------------------------------


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--ref", default="git:main")
    ap.add_argument("--streams", type=int, default=36)
    ap.add_argument("--rows", type=int, default=100_000, help="rows per stream")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--startup-timeout", type=float, default=1800)
    args = ap.parse_args()

    global _log_file
    args.out = args.out.resolve()  # the server runs from its own workdir
    args.out.mkdir(parents=True, exist_ok=True)
    _log_file = args.out / "run.log"
    S, N = args.streams, args.rows
    names = [f"s{i:02d}" for i in range(S)]
    uris = [compute_ref_uri(SOURCE_ID, n) for n in names]
    common = dict(streams=S, rows=N, reps=args.reps, warmup=args.warmup)

    results: dict[str, Any] = {
        "started": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "shape": {"streams": S, "rows_per_stream": N, "total_rows": S * N, "step": "5min",
                  "start": EPOCH.isoformat(), "reps": args.reps, "warmup": args.warmup,
                  "unit_of_write": "one stream (one request / one transaction) at a time"},
        "writes": {}, "reads": {}, "errors": {},
    }
    out_json = args.out / "results.json"

    def save() -> None:
        out_json.write_text(json.dumps(results, indent=2, default=str))

    log(f"data: {S} streams x {N:,} rows = {S * N:,} rows")
    frames = [make_stream(si, N) for si in range(S)]

    services.up()
    services.reset_database()
    pg_cg = pg_cgroup()
    conn = connect()
    results["environment"] = environment(conn)
    log(f"postgres {results['environment']['postgres']['version']}, timescaledb "
        f"{results['environment']['postgres']['timescaledb']}, cgroup {pg_cg}")

    # ---- 1. acquirium --------------------------------------------------------
    ref = Ref.parse(args.ref)
    install = provision(ref, ROOT / "venvs", ROOT)
    results["acquirium"] = {"ref": install.ref_spec, "version": install.version, "resolved": install.resolved}
    log(f"acquirium {install.ref_spec} -> {install.resolved}")
    if REPLAY_SHA not in install.resolved:
        log(f"WARNING: acq-sql-replay replays the SQL of {REPLAY_SHA}; this ref resolved to {install.resolved}")

    cell = Cell(ref=ref, config=ServerConfig(backend=Backend.TIMESCALE), topology=Topology.SERVER)
    # Keyed by commit: the harness's own cache is keyed by ref name only, and
    # would hand a months-old git-main template to today's main.
    sha = install.resolved.split("+")[-1][:12]
    templates = TemplateCache(ROOT / ".cache" / "templates" / "by-commit" / sha, ROOT / ".cache" / "fastembed")
    t0 = time.perf_counter()
    template = templates.get(cell, install, startup_timeout=args.startup_timeout)
    log(f"template ready in {time.perf_counter() - t0:.0f}s: {template}")

    workdir = args.out / "server"
    workdir.mkdir(exist_ok=True)
    seed_from_template(template, workdir / "data")
    port = free_port()
    config = render_config(cell, workdir, port=port, pg_dsn=services.DSN, recreate=False, data_dir=workdir / "data")
    env = render_env(cell, workdir, fastembed_cache=ROOT / ".cache" / "fastembed", port=port)

    with running_server(install, config, workdir, port=port, env_extra=env,
                        startup_timeout=args.startup_timeout) as srv:
        results["acquirium"]["startup_s"] = round(srv.startup_seconds, 1)
        log(f"server up in {srv.startup_seconds:.0f}s on :{port}")
        client = Client(srv.base_url, timeout=600)
        # Main requires the graph's owner (source_id) on /insert_graph, which the
        # harness's Client.insert_graph does not send yet.
        r = client._http.post("/insert_graph", json={
            "rdf_graph": client.make_registration_ttl(SOURCE_ID, names, value_kind="numeric"),
            "format": "turtle", "replace": False, "source_id": SOURCE_ID,
        })
        if r.status_code != 200:
            raise RuntimeError(f"/insert_graph -> {r.status_code}: {r.text[:500]}")
        registered = {r[0] for r in conn.execute(
            "SELECT stream_uri FROM streams WHERE source_id = %s", (SOURCE_ID,)).fetchall()}
        if registered != set(uris):
            raise RuntimeError(f"registered {len(registered)} streams, expected the {S} computed URIs")
        probe = Probe(pg_cg, srv.ps)
        http = httpx.Client(base_url=srv.base_url, timeout=600)

        def reset_acq() -> None:
            conn.execute("TRUNCATE timeseries")
            conn.execute("CHECKPOINT")

        for variant, path, mime, encode in (
            ("acquirium-json", "/insert_timeseries", "application/json", json_body),
            ("acquirium", "/insert_timeseries_arrow", ARROW_MIME, arrow_body),
        ):
            t0 = time.perf_counter()
            bodies = [encode(names[si], frames[si]) for si in range(S)]
            encode_s = time.perf_counter() - t0
            log(f"{variant}: {sum(map(len, bodies)) / 1e6:.0f} MB of request bodies, encoded in {encode_s:.1f}s")

            def write_one(si: int, path=path, mime=mime, bodies=bodies) -> int:
                r = http.post(path, content=bodies[si], headers={"Content-Type": mime})
                if r.status_code != 200:
                    raise RuntimeError(f"{path} -> {r.status_code}: {r.text[:500]}")
                return int(r.json()["rows_inserted"])

            try:
                results["writes"][variant] = run_writes(
                    variant, write_one, reset=reset_acq, table="timeseries", conn=conn, probe=probe, **common)
                results["writes"][variant]["encode_s"] = round(encode_s, 2)
                results["writes"][variant]["body_bytes"] = sum(map(len, bodies))
            except Exception as e:  # keep going: the other variants still answer the question
                results["errors"][variant] = repr(e)
                log(f"{variant} FAILED: {e!r}")
            del bodies
            save()

        # Reads against what the arrow pass left behind.
        if "acquirium" in results["writes"]:
            conn.execute("ANALYZE timeseries")
            conn.execute("CHECKPOINT")

            def acq_read(uri: str, **kw: Any) -> pl.DataFrame:
                return pl.from_arrow(client.read_timeseries_table(uri, **kw))

            with Probe(pg_cg, srv.ps) as p:
                results["reads"]["acquirium"] = run_reads("acquirium", acq_read, uris, N, S)
            results["reads"]["acquirium"]["_peak_bytes"] = dict(p.peak)
            save()
        http.close()
        client.close()
    log("acquirium server stopped")

    # ---- 2. acquirium's SQL and schema, no server ------------------------------
    ids = dict(conn.execute("SELECT stream_uri, stream_id FROM stream_ids").fetchall())
    stream_ids = [ids[u] for u in uris]
    probe = Probe(pg_cg)
    wconn = connect()

    def reset_acq_direct() -> None:
        conn.execute("TRUNCATE timeseries")
        conn.execute("CHECKPOINT")

    t0 = time.perf_counter()
    replay_bodies = [replay_csv(uris[si], frames[si]) for si in range(S)]
    replay_encode = time.perf_counter() - t0

    def replay_one(si: int) -> int:
        with wconn.transaction(), wconn.cursor() as cur:
            revision = cur.execute(REPLAY_NEXT_REVISION).fetchone()[0]
            cur.execute(f"DROP TABLE IF EXISTS {STAGING}")
            cur.execute(REPLAY_STAGING)
            with cur.copy(REPLAY_COPY) as cp:
                cp.write(replay_bodies[si])
            cur.execute(REPLAY_IDS)
            cur.execute(REPLAY_MERGE, (revision,))
            return cur.rowcount

    try:
        results["writes"]["acq-sql-replay"] = run_writes(
            "acq-sql-replay", replay_one, reset=reset_acq_direct, table="timeseries", conn=conn, probe=probe, **common)
        results["writes"]["acq-sql-replay"]["encode_s"] = round(replay_encode, 2)
    except Exception as e:
        results["errors"]["acq-sql-replay"] = repr(e)
        log(f"acq-sql-replay FAILED: {e!r}")
    del replay_bodies
    save()

    def copy_writer(table: str, cols: str, bodies: list[bytes]) -> Callable[[int], int]:
        def one(si: int) -> int:
            with wconn.transaction(), wconn.cursor() as cur:
                with cur.copy(f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv)") as cp:
                    cp.write(bodies[si])
                # COPY's own row count; run_writes also checks the table's total.
                return cur.rowcount
        return one

    t0 = time.perf_counter()
    acq_bodies = [id_csv(stream_ids[si], frames[si]) for si in range(S)]
    acq_encode = time.perf_counter() - t0
    try:
        results["writes"]["acq-schema-copy"] = run_writes(
            "acq-schema-copy", copy_writer("timeseries", "stream_id, ts, numeric_value", acq_bodies),
            reset=reset_acq_direct, table="timeseries", conn=conn, probe=probe, **common)
        results["writes"]["acq-schema-copy"]["encode_s"] = round(acq_encode, 2)
        conn.execute("ANALYZE timeseries")
        conn.execute("CHECKPOINT")
        rconn = connect()
        read = sql_reader(rconn, "timeseries",
                          [("ts", pl.Datetime("us", "UTC")), ("numeric_value", pl.Float64), ("text_value", pl.Utf8)],
                          extra="NOT deleted")
        with Probe(pg_cg) as p:
            results["reads"]["acq-schema"] = run_reads("acq-schema", read, stream_ids, N, S)
        results["reads"]["acq-schema"]["_peak_bytes"] = dict(p.peak)
        rconn.close()
    except Exception as e:
        results["errors"]["acq-schema-copy"] = repr(e)
        log(f"acq-schema-copy FAILED: {e!r}")
    del acq_bodies
    save()

    # ---- 3. bare hypertable ----------------------------------------------------
    for stmt in PLAIN_DDL:
        conn.execute(stmt)

    def reset_plain() -> None:
        conn.execute(f"TRUNCATE {PLAIN}")
        conn.execute("CHECKPOINT")

    t0 = time.perf_counter()
    plain_bodies = [id_csv(si + 1, frames[si]) for si in range(S)]
    plain_encode = time.perf_counter() - t0
    try:
        results["writes"]["plain-copy"] = run_writes(
            "plain-copy", copy_writer(PLAIN, "stream_id, ts, value", plain_bodies),
            reset=reset_plain, table=PLAIN, conn=conn, probe=probe, **common)
        results["writes"]["plain-copy"]["encode_s"] = round(plain_encode, 2)
        conn.execute(f"ANALYZE {PLAIN}")
        conn.execute("CHECKPOINT")
        rconn = connect()
        read = sql_reader(rconn, PLAIN, [("ts", pl.Datetime("us", "UTC")), ("value", pl.Float64)])
        with Probe(pg_cg) as p:
            results["reads"]["plain"] = run_reads("plain", read, list(range(1, S + 1)), N, S)
        results["reads"]["plain"]["_peak_bytes"] = dict(p.peak)
        rconn.close()
    except Exception as e:
        results["errors"]["plain-copy"] = repr(e)
        log(f"plain-copy FAILED: {e!r}")
    del plain_bodies

    results["finished"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    save()
    wconn.close()
    conn.close()
    log(f"done: {out_json}")


if __name__ == "__main__":
    main()
