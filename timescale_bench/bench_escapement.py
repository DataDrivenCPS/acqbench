#!/usr/bin/env python3
"""Bulk write and read-back of 36 streams x 100,000 rows through an acquirium
ref whose readings live in Escapement (gtf-data-processing-model), against
the same baselines as bench.py.

On that branch acquirium no longer has its own TimescaleStore. Readings go to
Escapement, an epoch engine written in Rust. A write request is admitted into
Escapement's request log in Postgres, which makes it durable, and a background
driver applies pending requests in batches ("epochs"), each one transaction:
binary COPY of the keys and new values into temp tables, DELETE ... RETURNING
of the readings they replace into `history`, then INSERT ... SELECT into
`readings`. No ON CONFLICT. Before each epoch the store also compresses
every chunk whose event time ended more than seven days ago.

A request holds at most 10,000 rows, so a 100,000-row stream is ten requests.
acquirium's client sends them in order and waits for publication only on the
last one; so does this script.

  acquirium         the ref's server, POST /insert_timeseries_arrow
  acquirium-json    the same server, POST /insert_timeseries
  acquirium-nowait  every request of every stream sent without waiting, then
                    one wait at the end: the pipelined best case
  escapement        Escapement alone, from Python (escapement_direct.py), the
                    same requests, engine settings and waits; no acquirium
  esc-schema-copy   Escapement's readings table as Escapement creates it,
                    filled with plain COPY (no log, no epochs, no compression)
  plain-copy        the bare hypertable of bench.py

Every acquirium and escapement pass starts from an empty Escapement schema;
the server is restarted for each pass (the graph and its registrations stay).

Reads, against what the last acquirium pass left: GET /timeseries per stream
(bench.py's battery), POST /timeseries reading all streams in one request,
and direct SQL against Escapement's readings table and the two COPY tables.

Run it inside the box, from the repo root:

  vm/benchvm exec python timescale_bench/bench_escapement.py --out timescale_bench/results/<name>
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import statistics
import subprocess
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

import httpx
import polars as pl
import psycopg
import pyarrow as pa
import pyarrow.ipc as ipc

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import bench as B  # noqa: E402  (helpers shared with the main-branch bench)
from bench import (  # noqa: E402
    ARROW_MIME, PLAIN, PLAIN_DDL, SOURCE_ID, STEP, Probe, arrow_body, connect, environment,
    id_csv, log, make_stream, pg_cgroup, read_shapes, run_reads, run_writes, sql_reader,
)

from acqbench import services  # noqa: E402
from acqbench.protocol import Client, compute_ref_uri  # noqa: E402
from acqbench.provision import provision  # noqa: E402
from acqbench.server import free_port, running_server  # noqa: E402
from acqbench.spec import Ref  # noqa: E402

ROOT = HERE.parent
ESC = "acquirium_epoch"   # the schema acquirium's Manager gives Escapement on Postgres
DIRECT = "esc_direct"
COPY_SCHEMA = "esc_copy"
DAY_NS = 86_400 * 10**9
UNIX = datetime(1970, 1, 1, tzinfo=timezone.utc)
VARIANTS = ("acquirium-json", "acquirium-nowait", "acquirium", "escapement", "esc-schema-copy", "plain-copy")


def ns(t: datetime) -> int:
    return (t - UNIX) // timedelta(microseconds=1) * 1000


def table_stats(conn: psycopg.Connection, table: str) -> dict[str, Any]:
    """bench.table_stats, schema-aware, plus history and the request log for
    an Escapement schema."""
    schema, _, name = table.rpartition(".")
    schema = schema or "public"
    q = conn.execute
    out: dict[str, Any] = {"rows": q(f"SELECT count(*) FROM {schema}.{name}").fetchone()[0]}
    size = q("SELECT table_bytes, index_bytes, toast_bytes, total_bytes FROM hypertable_detailed_size(%s::regclass)",
             (f"{schema}.{name}",)).fetchone()
    out.update(table_bytes=size[0], index_bytes=size[1], toast_bytes=size[2], total_bytes=size[3])
    out["chunks"], out["compressed_chunks"] = q(
        "SELECT count(*), count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks "
        "WHERE hypertable_schema = %s AND hypertable_name = %s", (schema, name)).fetchone()
    if name == "readings" and q("SELECT to_regclass(%s) IS NOT NULL", (f"{schema}.log",)).fetchone()[0]:
        out["history_bytes"] = q("SELECT total_bytes FROM hypertable_detailed_size(%s::regclass)",
                                 (f"{schema}.history",)).fetchone()[0]
        out["log_bytes"] = q("SELECT pg_total_relation_size(%s::regclass)", (f"{schema}.log",)).fetchone()[0]
        out["epochs_with_requests"] = q(
            f"SELECT count(*) FILTER (WHERE first_request IS NOT NULL) FROM {schema}.epochs").fetchone()[0]
    return out


B.table_stats = table_stats  # bench.run_writes looks it up at call time


def esc_reader(conn: psycopg.Connection, table: str) -> Callable[..., pl.DataFrame]:
    """Direct SQL on an Escapement-layout table, row fetch into Polars, the
    way bench.sql_reader reads acquirium main's table. Inclusive bounds, as
    read_shapes gives them."""

    def read(stream_id: int, start=None, end=None, limit=None, order="asc") -> pl.DataFrame:
        clauses, params = ["stream = %s"], [stream_id]
        if start:
            clauses.append("event_time >= %s")
            params.append(ns(start))
        if end:
            clauses.append("event_time <= %s")
            params.append(ns(end))
        q = (f"SELECT event_time, value FROM {table} WHERE {' AND '.join(clauses)} "
             f"ORDER BY event_time {'ASC' if order == 'asc' else 'DESC'}")
        if limit:
            q += " LIMIT %s"
            params.append(limit)
        rows = conn.execute(q, params).fetchall()
        return pl.DataFrame(rows, schema={"event_time": pl.Int64, "value": pl.Float64}, orient="row")

    return read


def run_reads_many(name: str, read_many: Callable[..., int], rows: int, streams: int) -> dict[str, Any]:
    """The all-stream shapes of read_shapes, each as one request for every stream."""
    out: dict[str, Any] = {}
    for shape, desc, k, bounds, per_stream, repeats in read_shapes(rows, streams):
        if k != streams:
            continue
        times: list[float] = []
        for i in range(repeats + 1):
            t0 = time.perf_counter()
            got = read_many(**bounds)
            ms = (time.perf_counter() - t0) * 1000
            if got != per_stream * k:
                raise RuntimeError(f"{name}/{shape}: read {got} rows, expected {per_stream * k}")
            if i:
                times.append(ms)
        out[shape] = {"desc": desc + ", one request", "rows": per_stream * k, "ms": [round(t, 2) for t in times]}
        log(f"  {name} {shape}: median {statistics.median(times):.1f} ms ({per_stream * k:,} rows)")
    return out


def copy_writer(wconn: psycopg.Connection, table: str, cols: str, bodies: list[bytes]) -> Callable[[int], int]:
    def one(si: int) -> int:
        with wconn.transaction(), wconn.cursor() as cur:
            with cur.copy(f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT csv)") as cp:
                cp.write(bodies[si])
            return cur.rowcount
    return one


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--ref", default="git:gtf-data-processing-model")
    ap.add_argument("--streams", type=int, default=36)
    ap.add_argument("--rows", type=int, default=100_000, help="rows per stream")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--chunk", type=int, default=10_000, help="rows per request (the server's limit)")
    ap.add_argument("--wait", type=float, default=600, help="seconds a waiting request may wait for publication")
    ap.add_argument("--start", default="2025-01-01",
                    help="first timestamp (UTC date), or 'today'. 2025 data is older than Escapement's "
                         "7-day compression horizon; 'today' keeps every chunk younger than it")
    ap.add_argument("--variants", default=",".join(VARIANTS))
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--startup-timeout", type=float, default=1800)
    args = ap.parse_args()

    args.out = args.out.resolve()
    args.out.mkdir(parents=True, exist_ok=True)
    B._log_file = args.out / "run.log"
    variants = [v for v in args.variants.split(",") if v]
    if unknown := set(variants) - set(VARIANTS):
        raise SystemExit(f"unknown variants: {sorted(unknown)}")
    if args.start == "today":
        start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        start = datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc)
    B.EPOCH = start  # make_stream and read_shapes read it at call time

    S, N, W, R = args.streams, args.rows, args.warmup, args.reps
    names = [f"s{i:02d}" for i in range(S)]
    uris = [compute_ref_uri(SOURCE_ID, n) for n in names]
    spans = [(off, min(args.chunk, N - off)) for off in range(0, N, args.chunk)]
    common = dict(streams=S, rows=N, reps=R, warmup=W)

    results: dict[str, Any] = {
        "started": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "shape": {"streams": S, "rows_per_stream": N, "total_rows": S * N, "step": "5min",
                  "start": start.isoformat(), "reps": R, "warmup": W, "rows_per_request": args.chunk,
                  "unit_of_write": f"one stream at a time: {len(spans)} requests of up to {args.chunk:,} rows "
                                   "in order, the last waiting for publication (acquirium's client)"},
        "writes": {}, "reads": {}, "errors": {},
    }
    out_json = args.out / "results.json"

    def save() -> None:
        out_json.write_text(json.dumps(results, indent=2, default=str))

    log(f"data: {S} streams x {N:,} rows = {S * N:,} rows from {start.date()}, "
        f"{len(spans)} requests per stream; variants {variants}")
    frames = [make_stream(si, N) for si in range(S)]

    services.up()
    services.reset_database()
    pg_cg = pg_cgroup()
    conn = connect()
    results["environment"] = environment(conn)
    log(f"postgres {results['environment']['postgres']['version']}, timescaledb "
        f"{results['environment']['postgres']['timescaledb']}, cgroup {pg_cg}")

    install = provision(Ref.parse(args.ref), ROOT / "venvs", ROOT)
    # A cached install record can hold paths relative to the repo root; the
    # server runs from its own working directory.
    install = dataclasses.replace(install, **{
        field: ROOT / Path(getattr(install, field)) for field in ("venv", "python", "acquirium_bin")
        if not Path(getattr(install, field)).is_absolute()})
    esc_version = subprocess.run(
        [str(install.python), "-c", "import escapement; print(escapement.__version__)"],
        capture_output=True, text=True).stdout.strip()
    results["acquirium"] = {"ref": install.ref_spec, "version": install.version,
                            "resolved": install.resolved, "escapement": esc_version, "startup_s": []}
    log(f"acquirium {install.ref_spec} -> {install.resolved}, escapement {esc_version}")

    workdir = args.out / "server"
    workdir.mkdir(exist_ok=True)

    @contextmanager
    def server(tag: str) -> Iterator[Any]:
        # A fresh Escapement schema each pass; the graph and ledger stay.
        conn.execute(f"DROP SCHEMA IF EXISTS {ESC} CASCADE")
        port = free_port()
        config = workdir / "acquirium.toml"
        (workdir / "data").mkdir(exist_ok=True)
        config.write_text(
            "[server]\n"
            f'host = "127.0.0.1"\nport = {port}\n'
            f'data_dir = "{workdir / "data"}"\n'
            f'engine_path = "{services.DSN}"\n'
            "exact_only = true\nrecreate = false\n"
        )
        env = {"ACQUIRIUM_ONTOENV_ROOT": str(workdir / "ontoenv")}
        with running_server(install, config, workdir, port=port, env_extra=env,
                            startup_timeout=args.startup_timeout) as srv:
            results["acquirium"]["startup_s"].append(round(srv.startup_seconds, 1))
            r = httpx.post(f"{srv.base_url}/streams/register", timeout=600, json=[
                {"source_id": SOURCE_ID, "stream_name": n, "value_kind": "numeric"} for n in names])
            if r.status_code != 200:
                raise RuntimeError(f"/streams/register -> {r.status_code}: {r.text[:500]}")
            log(f"server up in {srv.startup_seconds:.0f}s on :{port} ({tag})")
            yield srv

    def check(r: httpx.Response, waited: bool) -> int:
        if r.status_code != 200:
            raise RuntimeError(f"{r.request.url.path} -> {r.status_code}: {r.text[:500]}")
        body = r.json()
        if waited:
            for receipt in body["receipts"]:
                if not receipt["published"] or receipt["error"]:
                    raise RuntimeError(f"not published: {receipt}")
        return int(body["rows_inserted"])

    def acquirium_variant(variant: str, send: Callable[[httpx.Client, int, int, int, float], int],
                          *, pipelined: bool = False, after: Callable[[Any], None] | None = None) -> dict[str, Any]:
        out: dict[str, Any] = {"reps": [], "warmup": []}
        for rep in range(W + R):
            kind = "warmup" if rep < W else "reps"
            with server(f"{variant} {kind} {rep + 1 if rep < W else rep - W + 1}") as srv:
                http = httpx.Client(base_url=srv.base_url, timeout=900)
                probe = Probe(pg_cg, srv.ps)
                per_stream: list[float] = []
                with probe:
                    c0 = probe.cpu()
                    t0 = time.perf_counter()
                    for si in range(S):
                        t1 = time.perf_counter()
                        n = 0
                        for i in range(len(spans)):
                            last = i == len(spans) - 1 and (si == S - 1 or not pipelined)
                            n += send(http, si, i, rep, args.wait if last else 0)
                        per_stream.append((time.perf_counter() - t1) * 1000)
                        if n != N:
                            raise RuntimeError(f"{variant}: stream {si} wrote {n} rows, expected {N}")
                    wall = time.perf_counter() - t0
                    c1 = probe.cpu()
                status = http.get("/engine/status").json()
                stats = table_stats(conn, f"{ESC}.readings")
                if stats["rows"] != S * N:
                    raise RuntimeError(f"{variant}: readings holds {stats['rows']} rows, expected {S * N}")
                out[kind].append({
                    "wall_s": round(wall, 3),
                    "per_stream_ms": [round(x, 1) for x in per_stream],
                    "cpu_s": Probe.delta(c0, c1),
                    "peak_bytes": dict(probe.peak),
                    "table": stats,
                    "engine_status": status,
                })
                log(f"  {variant} {kind} {rep + 1 if rep < W else rep - W + 1}: {wall:.2f}s, "
                    f"{S * N / wall:,.0f} rows/s, median {statistics.median(per_stream):.0f} ms/stream, "
                    f"{stats['epochs_with_requests']} epochs, {stats['compressed_chunks']}/{stats['chunks']} "
                    f"chunks compressed")
                if after is not None and rep == W + R - 1:
                    after(srv)
                http.close()
        return out

    def guarded(variant: str, fn: Callable[[], None]) -> None:
        if variant not in variants:
            return
        try:
            fn()
        except Exception as e:  # keep going: the other variants still answer the question
            results["errors"][variant] = repr(e)
            log(f"{variant} FAILED: {e!r}")
        save()

    # ---- 1. acquirium --------------------------------------------------------------
    def send_arrow(bodies: list[list[bytes]]) -> Callable[..., int]:
        def send(http: httpx.Client, si: int, i: int, rep: int, wait: float) -> int:
            r = http.post("/insert_timeseries_arrow", params={"wait": wait}, content=bodies[si][i],
                          headers={"Content-Type": ARROW_MIME, "X-Acquirium-Request-Id": f"{names[si]}:{i}@r{rep}"})
            return check(r, wait > 0)
        return send

    def encode_arrow() -> tuple[list[list[bytes]], float]:
        t0 = time.perf_counter()
        bodies = [[arrow_body(names[si], frames[si].slice(off, n)) for off, n in spans] for si in range(S)]
        return bodies, time.perf_counter() - t0

    def reads_after(srv: Any) -> None:
        conn.execute(f"ANALYZE {ESC}.readings")
        conn.execute("CHECKPOINT")
        client = Client(srv.base_url, timeout=600)

        def acq_read(uri: str, start=None, end=None, limit=None, order="asc") -> pl.DataFrame:
            # The branch reads half-open [start, end); read_shapes gives inclusive ends.
            return pl.from_arrow(client.read_timeseries_table(
                uri, start=start, end=end + STEP if end else None, limit=limit, order=order))

        with Probe(pg_cg, srv.ps) as p:
            results["reads"]["acquirium"] = run_reads("acquirium", acq_read, uris, N, S)
        results["reads"]["acquirium"]["_peak_bytes"] = dict(p.peak)
        save()

        http = httpx.Client(base_url=srv.base_url, timeout=600)

        def read_many(start=None, end=None, limit=None, order="asc") -> int:
            body: dict[str, Any] = {"uris": uris, "order": order}
            if start:
                body["start"] = start.isoformat()
            if end:
                body["end"] = (end + STEP).isoformat()
            if limit:
                body["limit"] = limit
            r = http.post("/timeseries", json=body)
            r.raise_for_status()
            return pl.from_arrow(ipc.open_stream(r.content).read_all()).height

        with Probe(pg_cg, srv.ps) as p:
            results["reads"]["acquirium-many"] = run_reads_many("acquirium-many", read_many, N, S)
        results["reads"]["acquirium-many"]["_peak_bytes"] = dict(p.peak)
        http.close()
        save()

        ids = dict(conn.execute(f"SELECT name, id FROM {ESC}.streams").fetchall())
        rconn = connect()
        with Probe(pg_cg) as p:
            results["reads"]["esc-table"] = run_reads(
                "esc-table", esc_reader(rconn, f"{ESC}.readings"), [ids[u] for u in uris], N, S)
        results["reads"]["esc-table"]["_peak_bytes"] = dict(p.peak)
        rconn.close()
        client.close()

    def arrow_variant(variant: str, pipelined: bool, with_reads: bool) -> Callable[[], None]:
        def run() -> None:
            bodies, encode_s = encode_arrow()
            log(f"{variant}: {sum(len(b) for row in bodies for b in row) / 1e6:.0f} MB of request bodies, "
                f"encoded in {encode_s:.2f}s")
            results["writes"][variant] = acquirium_variant(
                variant, send_arrow(bodies), pipelined=pipelined, after=reads_after if with_reads else None)
            results["writes"][variant]["encode_s"] = round(encode_s, 2)
            results["writes"][variant]["body_bytes"] = sum(len(b) for row in bodies for b in row)
        return run

    def json_variant_prebuilt() -> None:
        t0 = time.perf_counter()
        template = [[json.dumps([{
            "source_id": SOURCE_ID, "stream_name": names[si], "request_id": f"{names[si]}:{i}",
            "values": list(zip(frames[si]["ts"].slice(off, n).dt.strftime("%Y-%m-%dT%H:%M:%SZ").to_list(),
                               frames[si]["value"].slice(off, n).to_list())),
        }]).encode() for i, (off, n) in enumerate(spans)] for si in range(S)]
        encode_s = time.perf_counter() - t0
        total = sum(len(b) for row in template for b in row)
        log(f"acquirium-json: {total / 1e6:.0f} MB of request bodies, encoded in {encode_s:.1f}s")
        # The same request IDs every pass: each pass opens a fresh Escapement
        # schema, which has never seen them.
        def send(http: httpx.Client, si: int, i: int, rep: int, wait: float) -> int:
            r = http.post("/insert_timeseries", params={"wait": wait}, content=template[si][i],
                          headers={"Content-Type": "application/json"})
            return check(r, wait > 0)

        results["writes"]["acquirium-json"] = acquirium_variant("acquirium-json", send)
        results["writes"]["acquirium-json"]["encode_s"] = round(encode_s, 2)
        results["writes"]["acquirium-json"]["body_bytes"] = total

    guarded("acquirium-json", json_variant_prebuilt)
    guarded("acquirium-nowait", arrow_variant("acquirium-nowait", pipelined=True, with_reads=False))
    guarded("acquirium", arrow_variant("acquirium", pipelined=False, with_reads=True))
    log("acquirium passes done")

    # ---- 2. Escapement alone -----------------------------------------------------
    def escapement_variant() -> None:
        inp, uri_file = args.out / "_direct_input.arrow", args.out / "_direct_uris.json"
        pl.concat([f.with_columns(pl.lit(si, pl.Int16).alias("si")) for si, f in enumerate(frames)]).write_ipc(inp)
        uri_file.write_text(json.dumps(uris))
        cmd = [str(install.python), str(HERE / "escapement_direct.py"), "--dsn", services.DSN,
               "--schema", DIRECT, "--input", str(inp), "--uris", str(uri_file), "--source", SOURCE_ID,
               "--reps", str(R), "--warmup", str(W), "--chunk", str(args.chunk), "--wait", str(args.wait)]
        if pg_cg is not None:
            cmd += ["--pg-cgroup", str(pg_cg)]
        out: dict[str, Any] = {"reps": [], "warmup": []}
        try:
            with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as proc:
                for line in proc.stdout:
                    if not line.startswith("RESULT "):
                        log(f"  escapement| {line.rstrip()}")
                        continue
                    rec = json.loads(line[len("RESULT "):])
                    kind = rec.pop("kind")
                    if rec["rows"] != S * N:
                        raise RuntimeError(f"escapement: readings holds {rec['rows']} rows, expected {S * N}")
                    out[kind].append(rec)
                    log(f"  escapement {kind}: {rec['wall_s']:.2f}s, {S * N / rec['wall_s']:,.0f} rows/s, "
                        f"median {statistics.median(rec['per_stream_ms']):.0f} ms/stream, "
                        f"{rec['epochs_with_requests']} epochs")
            if proc.returncode:
                raise RuntimeError(f"escapement_direct.py exited {proc.returncode}")
        finally:
            inp.unlink(missing_ok=True)
            uri_file.unlink(missing_ok=True)
        out["table_after_last"] = table_stats(conn, f"{DIRECT}.readings")
        results["writes"]["escapement"] = out

    guarded("escapement", escapement_variant)

    # ---- 3. COPY into Escapement's table layout and into the bare table -----------
    wconn = connect()
    probe = Probe(pg_cg)

    def esc_copy_variant() -> None:
        conn.execute(f"DROP SCHEMA IF EXISTS {COPY_SCHEMA} CASCADE")
        conn.execute(f"CREATE SCHEMA {COPY_SCHEMA}")
        # Escapement's readings DDL (store/pg.rs, layout 8) and hypertable settings.
        conn.execute(f"CREATE TABLE {COPY_SCHEMA}.readings (stream INTEGER NOT NULL, event_time BIGINT NOT NULL, "
                     "value DOUBLE PRECISION, text TEXT, since BIGINT NOT NULL, PRIMARY KEY (stream, event_time))")
        conn.execute(f"SELECT create_hypertable('{COPY_SCHEMA}.readings', 'event_time', "
                     f"chunk_time_interval => {7 * DAY_NS}::bigint, create_default_indexes => false)")
        t0 = time.perf_counter()
        bodies = [frames[si].select(pl.lit(si + 1, pl.Int32).alias("stream"),
                                    pl.col("ts").dt.epoch("ns").alias("event_time"), "value",
                                    pl.lit(1, pl.Int64).alias("since")).write_csv(include_header=False).encode()
                  for si in range(S)]
        encode_s = time.perf_counter() - t0

        def reset() -> None:
            conn.execute(f"TRUNCATE {COPY_SCHEMA}.readings")
            conn.execute("CHECKPOINT")

        results["writes"]["esc-schema-copy"] = run_writes(
            "esc-schema-copy", copy_writer(wconn, f"{COPY_SCHEMA}.readings", "stream, event_time, value, since", bodies),
            reset=reset, table=f"{COPY_SCHEMA}.readings", conn=conn, probe=probe, **common)
        results["writes"]["esc-schema-copy"]["encode_s"] = round(encode_s, 2)
        conn.execute(f"ANALYZE {COPY_SCHEMA}.readings")
        conn.execute("CHECKPOINT")
        rconn = connect()
        with Probe(pg_cg) as p:
            results["reads"]["esc-copy-table"] = run_reads(
                "esc-copy-table", esc_reader(rconn, f"{COPY_SCHEMA}.readings"), list(range(1, S + 1)), N, S)
        results["reads"]["esc-copy-table"]["_peak_bytes"] = dict(p.peak)
        rconn.close()

    def plain_variant() -> None:
        for stmt in PLAIN_DDL:
            conn.execute(stmt)

        def reset() -> None:
            conn.execute(f"TRUNCATE {PLAIN}")
            conn.execute("CHECKPOINT")

        t0 = time.perf_counter()
        bodies = [id_csv(si + 1, frames[si]) for si in range(S)]
        encode_s = time.perf_counter() - t0
        results["writes"]["plain-copy"] = run_writes(
            "plain-copy", copy_writer(wconn, PLAIN, "stream_id, ts, value", bodies),
            reset=reset, table=PLAIN, conn=conn, probe=probe, **common)
        results["writes"]["plain-copy"]["encode_s"] = round(encode_s, 2)
        conn.execute(f"ANALYZE {PLAIN}")
        conn.execute("CHECKPOINT")
        rconn = connect()
        read = sql_reader(rconn, PLAIN, [("ts", pl.Datetime("us", "UTC")), ("value", pl.Float64)])
        with Probe(pg_cg) as p:
            results["reads"]["plain"] = run_reads("plain", read, list(range(1, S + 1)), N, S)
        results["reads"]["plain"]["_peak_bytes"] = dict(p.peak)
        rconn.close()

    guarded("esc-schema-copy", esc_copy_variant)
    guarded("plain-copy", plain_variant)

    results["finished"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    save()
    wconn.close()
    conn.close()
    log(f"done: {out_json}")


if __name__ == "__main__":
    main()
