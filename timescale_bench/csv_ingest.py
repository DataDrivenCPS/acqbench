#!/usr/bin/env python3
"""Ingest the DPR pilot SCADA CSVs through acquirium's CSV driver on the
gtf-data-processing-model branch, and measure speed, storage and where the
time goes, on Escapement's Postgres (TimescaleDB) store or its DuckDB store.

Files are ingested newest first (by the timestamp in the file name), one at a
time, by acquirium's own CSVIngestDriver running in a separate process
(csv_ingest_client.py). Like every acquirium driver it hands each file to the
server and moves on without waiting for publication; Escapement applies the
admitted requests in the background. The run ends when the last request is
published.

Measured:
  client   each step of the driver, per file (csv_ingest_client.py)
  server   each step of the ingest endpoint, per request, and the engine's
           phase every 50 ms (csv_instrument/sitecustomize.py, loaded by the
           server through PYTHONPATH; acquirium is not modified)
  postgres time per statement shape (pg_stat_statements, read and reset
           every 30 s), database and data-directory size
  duckdb   the store's file sizes
  all      CPU of the client, server and Postgres; memory

Files go in batches of --batch (1000). The client submits a batch's files as a
driver would, then waits until all of them are published; the controller then
measures the store (size, statement totals, CPU) and lets the next batch start
if the time so far plus the last batch's still fits --budget-hours.

Postgres here is NOT the harness's tmpfs service: a thousand files do not fit
in RAM. It is a separate TimescaleDB container with its data on a Docker
volume (disk), the same image and tuning, and pg_stat_statements loaded.
The harness's tmpfs container is removed first, so its RAM is free.

  vm/benchvm exec python timescale_bench/csv_ingest.py --backend postgres --files 1000 \
      --out timescale_bench/results/<name>
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import re
import subprocess
import sys
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import psutil
import psycopg

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from bench import CG, cg_cpu_s, cg_mem, log, tree_cpu_s, tree_rss  # noqa: E402
import bench as B  # noqa: E402
from escapement_breakdown import SHAPES  # noqa: E402

from acqbench import services  # noqa: E402
from acqbench.protocol import compute_ref_uri  # noqa: E402
from acqbench.provision import provision  # noqa: E402
from acqbench.server import free_port, running_server  # noqa: E402
from acqbench.spec import Ref  # noqa: E402

ROOT = HERE.parent
DPR = ROOT.parent / "DPR Pilot Logs New"
SOURCE_ID = "dpr-pilot"
PG_CONTAINER, PG_PORT, PG_VOLUME = "acqbench-timescaledb-disk", 55434, "acqbench-pgdisk"
DSN = f"postgresql://{services.PG_USER}:{services.PG_PASSWORD}@127.0.0.1:{PG_PORT}/{services.PG_DB}"
# Statement shapes: escapement_breakdown's, plus the statements its 36-stream
# run never showed by themselves.
SHAPES = [
    *SHAPES,
    ("epoch: pre-read current readings in the written ranges", r"^COPY \(SELECT x\.\* FROM \(VALUES"),
    ("epoch: read admitted requests from log", r"^SELECT seq, kind, payload FROM log"),
    ("admit: lock log_state/store_state", r"^SELECT accepted, applied FROM log_state"),
    ("admit: duplicate-request lookup", r"^SELECT l\.source, l\.request_id"),
    ("epoch: register streams", r"^COPY streams FROM STDIN|^INSERT INTO streams"),
]


def shape_of(sql: str) -> str:
    for name, pattern in SHAPES:
        if re.search(pattern, sql):
            return name
    return "other: " + re.sub(r"\d+", "N", " ".join(sql.split()))[:70]


NAME = re.compile(r" - (\d{4})\.(\d{2})\.(\d{2})-(\d{4})(?:-(\d+))?\.csv$")


def ordered_files(root: Path) -> list[Path]:
    """Top-level CSVs, newest first by the start time in the name, then by
    continuation part (-1, -2, ...) descending, so data runs backwards in time."""
    items = []
    for p in root.glob("*.csv"):
        m = NAME.search(p.name)
        if m:
            y, mo, d, hm, part = m.groups()
            items.append(((int(y), int(mo), int(d), int(hm), int(part or 0)), p))
    items.sort(key=lambda kv: kv[0], reverse=True)
    return [p for _, p in items]


def docker(*args: str, check: bool = True, timeout: float = 300) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check, timeout=timeout)


def container_cgroup(name: str) -> Path | None:
    try:
        pid = docker("inspect", "-f", "{{.State.Pid}}", name).stdout.strip()
        rel = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::", 1)[1]
        path = CG / rel.lstrip("/")
        return path if (path / "cpu.stat").exists() else None
    except (OSError, subprocess.SubprocessError, IndexError):
        return None


def pg_up() -> None:
    services.down()  # the harness's tmpfs Postgres keeps its data in the box's RAM
    docker("rm", "-f", PG_CONTAINER, check=False)
    docker("volume", "rm", "-f", PG_VOLUME, check=False)
    docker("run", "-d", "--name", PG_CONTAINER,
           "-e", f"POSTGRES_USER={services.PG_USER}", "-e", f"POSTGRES_PASSWORD={services.PG_PASSWORD}",
           "-e", f"POSTGRES_DB={services.PG_DB}", "-p", f"{PG_PORT}:5432", *services._tune_env(),
           "-v", f"{PG_VOLUME}:/var/lib/postgresql/data", services.IMAGE,
           "postgres", "-c", "shared_preload_libraries=timescaledb,pg_stat_statements",
           "-c", "pg_stat_statements.max=10000")
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(DSN, autocommit=True, connect_timeout=3) as c:
                c.execute("SELECT 1")
                break
        except psycopg.Error:
            time.sleep(1)
    else:
        raise RuntimeError(f"{PG_CONTAINER} did not accept connections")
    time.sleep(3)  # the image restarts Postgres once after its init scripts
    for _ in range(60):
        try:
            with psycopg.connect(DSN, autocommit=True, connect_timeout=3) as c:
                c.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
                c.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
                return
        except psycopg.Error:
            time.sleep(1)
    raise RuntimeError("could not create extensions")


def du_bytes(path: str, *, in_container: str | None = None) -> int | None:
    cmd = ["du", "-sb", path]
    if in_container:
        cmd = ["docker", "exec", in_container, *cmd]
    p = subprocess.run(cmd, capture_output=True, text=True)
    try:
        return int(p.stdout.split()[0])
    except (IndexError, ValueError):
        return None


class StatementStats:
    """pg_stat_statements, read and reset periodically and summed by statement
    shape, so per-epoch SQL texts never overflow its table."""

    def __init__(self, every: float = 30.0):
        self.every = every
        self.totals: dict[str, dict[str, float]] = defaultdict(lambda: {"ms": 0.0, "calls": 0, "rows": 0})
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._conn = psycopg.connect(DSN, autocommit=True)
        self._conn.execute("SELECT pg_stat_statements_reset()")
        self._t = threading.Thread(target=self._run, daemon=True)
        self._t.start()

    def snapshot(self) -> dict[str, dict[str, float]]:
        """Cumulative totals so far, by shape."""
        self.collect()
        with self._lock:
            return {k: dict(v) for k, v in self.totals.items()}

    def collect(self) -> None:
        with self._lock:
            self._collect()

    def _collect(self) -> None:
        rows = self._conn.execute(
            "SELECT query, calls, total_exec_time, rows FROM pg_stat_statements "
            "WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())").fetchall()
        self._conn.execute("SELECT pg_stat_statements_reset()")
        for query, calls, ms, nrows in rows:
            if "pg_stat_statements" in query:
                continue
            slot = self.totals[shape_of(query.lstrip())]
            slot["ms"] += ms
            slot["calls"] += calls
            slot["rows"] += nrows

    def _run(self) -> None:
        while not self._stop.wait(self.every):
            try:
                self.collect()
            except psycopg.Error as e:
                log(f"pg_stat_statements read failed: {e!r}")

    def stop(self) -> dict[str, dict[str, float]]:
        self._stop.set()
        self._t.join()
        self.collect()
        self._conn.close()
        return dict(sorted(self.totals.items(), key=lambda kv: -kv[1]["ms"]))


class Peaks:
    def __init__(self, procs: dict[str, Any]):
        self.procs, self.peak = procs, defaultdict(int)
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)
        self._t.start()

    def _run(self) -> None:
        while not self._stop.wait(0.5):
            for k, f in (("box", lambda: cg_mem(CG)), *self.procs.items()):
                try:
                    v = f()
                except (psutil.Error, OSError):  # a process that has exited
                    continue
                if v is not None and v > self.peak[f"{k}_mem"]:
                    self.peak[f"{k}_mem"] = v

    def stop(self) -> dict[str, int]:
        self._stop.set()
        self._t.join()
        return dict(self.peak)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--backend", choices=("postgres", "duckdb"), required=True)
    ap.add_argument("--ref", default="git:gtf-data-processing-model")
    ap.add_argument("--files", type=int, default=1000, help="how many files, newest first")
    ap.add_argument("--batch", type=int, default=1000,
                    help="files per batch: submit them, wait for publication, measure, go on")
    ap.add_argument("--budget-hours", type=float, default=2.0,
                    help="start another batch only if the time so far plus the last batch's fits")
    ap.add_argument("--dir", type=Path, default=DPR)
    ap.add_argument("--compress-at-end", action=argparse.BooleanOptionalAction, default=True,
                    help="postgres: afterwards, compress every chunk and measure the size again")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--startup-timeout", type=float, default=1800)
    args = ap.parse_args()

    args.out = args.out.resolve()
    args.out.mkdir(parents=True, exist_ok=True)
    B._log_file = args.out / "run.log"
    results: dict[str, Any] = {"started": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                               "backend": args.backend, "checkpoints": [], "errors": []}
    out_json = args.out / "results.json"

    def save() -> None:
        out_json.write_text(json.dumps(results, indent=2, default=str))

    files = ordered_files(args.dir)[: args.files]
    total_bytes = sum(p.stat().st_size for p in files)
    results["input"] = {"dir": str(args.dir), "files": len(files), "bytes": total_bytes,
                        "newest": files[0].name, "oldest": files[-1].name, "order": "newest first"}
    (args.out / "files.json").write_text(json.dumps([str(p) for p in files]))
    log(f"{args.backend}: {len(files)} files, {total_bytes / 1e9:.2f} GB, {files[0].name} back to {files[-1].name}")

    install = provision(Ref.parse(args.ref), ROOT / "venvs", ROOT)
    install = dataclasses.replace(install, **{
        f: ROOT / Path(getattr(install, f)) for f in ("venv", "python", "acquirium_bin")
        if not Path(getattr(install, f)).is_absolute()})
    results["acquirium"] = {"ref": install.ref_spec, "resolved": install.resolved}

    pg_cg = None
    if args.backend == "postgres":
        pg_up()
        pg_cg = container_cgroup(PG_CONTAINER)
        with psycopg.connect(DSN, autocommit=True) as c:
            results["postgres"] = {
                "version": c.execute("SHOW server_version").fetchone()[0],
                "timescaledb": c.execute("SELECT extversion FROM pg_extension WHERE extname='timescaledb'").fetchone()[0],
                "settings": dict(c.execute(
                    "SELECT name, setting || coalesce(' ' || unit, '') FROM pg_settings WHERE name IN "
                    "('shared_buffers','effective_cache_size','work_mem','maintenance_work_mem','max_wal_size',"
                    "'synchronous_commit','wal_level','max_worker_processes')").fetchall()),
                "storage": f"docker volume {PG_VOLUME} (disk)",
            }
        log(f"postgres {results['postgres']['version']} timescaledb {results['postgres']['timescaledb']} on disk")
    else:
        services.down()
        docker("rm", "-f", PG_CONTAINER, check=False)

    workdir = args.out / "server"
    data_dir = workdir / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    timing = args.out / "server_timing.jsonl"
    timing.unlink(missing_ok=True)
    client_out = args.out / "client_files.jsonl"
    client_out.unlink(missing_ok=True)
    port = free_port()
    config = workdir / "acquirium.toml"
    config.write_text(
        "[server]\n" f'host = "127.0.0.1"\nport = {port}\n' f'data_dir = "{data_dir}"\n'
        + (f'engine_path = "{DSN}"\n' if args.backend == "postgres" else "")
        + "exact_only = true\nrecreate = false\n")
    env = {"ACQUIRIUM_ONTOENV_ROOT": str(workdir / "ontoenv"), "PYTHONPATH": str(HERE / "csv_instrument"),
           "ACQ_TIMING_FILE": str(timing), "ACQ_SAMPLE_S": "0.05"}

    def store_bytes() -> dict[str, Any]:
        if args.backend == "postgres":
            with psycopg.connect(DSN, autocommit=True) as c:
                db = c.execute("SELECT pg_database_size(current_database())").fetchone()[0]
            return {"database": db,
                    "data_dir": du_bytes("/var/lib/postgresql/data", in_container=PG_CONTAINER),
                    "wal": du_bytes("/var/lib/postgresql/data/pg_wal", in_container=PG_CONTAINER)}
        files_ = {p.name: p.stat().st_size for p in data_dir.glob("escapement-epoch.duckdb*")}
        return {"escapement_files": sum(files_.values()), "by_file": files_,
                "oxigraph": du_bytes(str(data_dir / ".oxigraph")), "data_dir": du_bytes(str(data_dir))}

    with running_server(install, config, workdir, port=port, env_extra=env,
                        startup_timeout=args.startup_timeout) as srv:
        log(f"server up in {srv.startup_seconds:.0f}s on :{port}")
        http = httpx.Client(base_url=srv.base_url, timeout=120)
        stats = StatementStats() if args.backend == "postgres" else None
        handshake = args.out / "handshake"
        handshake.mkdir(exist_ok=True)
        for p in handshake.iterdir():
            p.unlink()
        client = subprocess.Popen(
            [str(install.python), str(HERE / "csv_ingest_client.py"), "--port", str(port),
             "--files", str(args.out / "files.json"), "--watch-dir", str(args.dir),
             "--source-id", SOURCE_ID, "--state-dir", str(workdir / "client-state"), "--out", str(client_out),
             "--batch", str(args.batch), "--handshake", str(handshake)],
            stdout=(args.out / "client.log").open("w"), stderr=subprocess.STDOUT)
        cps = psutil.Process(client.pid)
        peaks = Peaks({"server": lambda: tree_rss(srv.ps), "client": lambda: tree_rss(cps),
                       "postgres": lambda: cg_mem(pg_cg)})

        def cpu() -> dict[str, float | None]:
            return {"box": cg_cpu_s(CG), "postgres": cg_cpu_s(pg_cg), "server": tree_cpu_s(srv.ps)}

        def status() -> dict[str, Any]:
            try:
                return http.get("/engine/status").json()
            except Exception as e:
                return {"error": repr(e)}

        c0, t0 = cpu(), time.time()
        records: list[dict] = []
        offset, last_log, ingest_s = 0, t0, 0.0
        c_prev = c0

        def on_batch(b: dict) -> bool:
            """Measure the store after a batch; return whether to run another."""
            nonlocal ingest_s, c_prev
            st = status()
            c_now = cpu()
            mine = [r for r in records if r.get("i", -1) >= b["files_total"] - b["files_in_batch"]]
            wall = b["t_published"] - b["t_start"]
            ingest_s += wall
            cp = {
                "batch": b["batch"], "files": b["files_in_batch"], "files_total": b["files_total"],
                "first_file": mine[0]["file"] if mine else None, "last_file": mine[-1]["file"] if mine else None,
                "csv_bytes": sum(r["bytes"] for r in mine), "csv_rows": sum(r["csv_rows"] for r in mine),
                "readings_sent": sum(r["rows_inserted"] for r in mine),
                "requests": sum(r["requests"] for r in mine),
                "admit_s": round(b["t_admitted"] - b["t_start"], 2),
                "publish_wait_s": round(b["t_published"] - b["t_admitted"], 2),
                "wall_s": round(wall, 2),
                "client_cpu_s": round(sum(r["client_cpu_s"] for r in mine), 2),
                "cpu_s": {k: round(c_now[k] - c_prev[k], 2) if c_prev[k] is not None and c_now[k] is not None
                          else None for k in c_now},
                "client_steps": {},
                "engine": {k: st.get(k) for k in ("published", "accepted", "applied", "pending", "fault")},
                "store_bytes": store_bytes(), "box_mem": cg_mem(CG), "error": b.get("error"),
                "statements_cumulative": stats.snapshot() if stats is not None else None,
            }
            for r in mine:
                for k, (s, n) in r["steps"].items():
                    slot = cp["client_steps"].setdefault(k, [0.0, 0])
                    slot[0] += s
                    slot[1] += n
            cp["client_steps"] = {k: [round(v[0], 3), v[1]] for k, v in cp["client_steps"].items()}
            c_prev = c_now
            results["checkpoints"].append(cp)
            save()
            sb = cp["store_bytes"]
            size = sb.get("database") if args.backend == "postgres" else sb.get("escapement_files")
            log(f"  batch {b['batch']}: {cp['files']} files ({cp['first_file']} .. {cp['last_file']}), "
                f"{cp['readings_sent']:,} readings in {wall:.0f}s = {cp['readings_sent'] / max(wall, 1e-9):,.0f}/s "
                f"(admitted after {cp['admit_s']:.0f}s, then {cp['publish_wait_s']:.0f}s to publish); "
                f"store {size / 1e9:.2f} GB")
            more = b["files_total"] < len(files) and not b.get("error")
            if more and ingest_s + wall > args.budget_hours * 3600:
                log(f"  stopping: {ingest_s / 60:.0f} min so far and the last batch took {wall / 60:.0f} min "
                    f"(budget {args.budget_hours} h)")
                results["stopped_early"] = {"after_files": b["files_total"], "budget_hours": args.budget_hours}
                more = False
            (handshake / f"batch-{b['batch']}.{'go' if more else 'stop'}").touch()
            return more

        while True:
            done = client.poll() is not None
            chunk = ""
            if client_out.exists():
                with client_out.open() as f:
                    f.seek(offset)
                    chunk = f.read()
            if chunk:
                complete = chunk[: chunk.rfind("\n") + 1]
                offset += len(complete)
                for line in complete.splitlines():
                    rec = json.loads(line)
                    if "batch" in rec:
                        on_batch(rec)
                        continue
                    records.append(rec)
                    if rec["error"]:
                        results["errors"].append({"file": rec["file"], "error": rec["error"]})
                        log(f"  {rec['file']}: ERROR {rec['error']}")
            if time.time() - last_log > 120 and records:
                st = status()
                log(f"  {len(records)} files submitted, applied {st.get('applied')} / accepted "
                    f"{st.get('accepted')} requests")
                last_log = time.time()
            if done:
                break
            time.sleep(1)
        if client.returncode:
            results["errors"].append({"client_exit": client.returncode})
            log(f"client exited {client.returncode}; see client.log")

        # Everything admitted is published by now (the client waited); check anyway.
        while True:
            st = status()
            if st.get("pending") == 0 and (st.get("applied") or 0) >= (st.get("accepted") or 0):
                break
            if "error" in st or srv.ps is None or not srv.ps.is_running():
                results["errors"].append({"server_unreachable": st.get("error")})
                log(f"server unreachable: {st.get('error')}")
                break
            if st.get("fault"):
                results["errors"].append({"engine_fault": st.get("fault")})
                log(f"engine fault: {st.get('fault')}")
                break
            time.sleep(1)
        c1 = cpu()
        results["timing"] = {
            "ingest_s": round(ingest_s, 2), "elapsed_s": round(time.time() - t0, 2),
            "files": len(records), "readings_sent": sum(r["rows_inserted"] for r in records),
            "cpu_s": {**{k: round(c1[k] - c0[k], 2) if c0[k] is not None else None for k in c0},
                      "client": round(sum(r["client_cpu_s"] for r in records), 2)},
        }
        files = files[: len(records)]  # the files actually ingested, for the read-back below
        results["peak_bytes"] = peaks.stop()
        if stats is not None:
            results["postgres_statements"] = stats.stop()
        save()

        # Stored readings, read back through the server.
        names = set()
        for path in files:
            with path.open(errors="replace", newline="") as f:
                for _, row in zip(range(50), csv.reader(f)):
                    cells = [c.strip() for c in row]
                    if {"Date", "Time"} <= set(cells):  # the driver's header_contains rule
                        names.update(c for c in cells if c not in ("Date", "Time"))
                        break
        uris = [compute_ref_uri(SOURCE_ID, n) for n in sorted(names)]
        try:
            info = http.post("/timeseries_info", json={"uris": uris}, timeout=600).json()
            counts = [v.get("row_count", 0) for v in info.values()] if isinstance(info, dict) else []
            results["stored"] = {"streams_with_rows": sum(1 for c in counts if c), "readings": sum(counts),
                                 "header_columns": len(names)}
            log(f"stored {results['stored']['readings']:,} readings in {results['stored']['streams_with_rows']} streams")
        except Exception as e:
            results["errors"].append({"timeseries_info": repr(e)})

        (timing.parent / (timing.name + ".epochs")).touch()
        for _ in range(120):
            if (timing.parent / (timing.name + ".epochs.json")).exists():
                break
            time.sleep(0.5)
        http.close()
        if args.backend == "postgres":
            with psycopg.connect(DSN, autocommit=True) as c:
                schema = "acquirium_epoch"
                rel = {}
                for name in ("readings", "history"):
                    s = c.execute("SELECT table_bytes, index_bytes, toast_bytes, total_bytes "
                                  "FROM hypertable_detailed_size(%s::regclass)", (f"{schema}.{name}",)).fetchone()
                    rel[name] = dict(zip(("table", "index", "toast", "total"), s))
                for name in ("log", "epochs", "streams"):
                    rel[name] = {"total": c.execute("SELECT pg_total_relation_size(%s::regclass)",
                                                    (f"{schema}.{name}",)).fetchone()[0]}
                chunks = c.execute(
                    "SELECT count(*), count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks "
                    "WHERE hypertable_schema = %s AND hypertable_name = 'readings'", (schema,)).fetchone()
                partial = c.execute(
                    "SELECT count(*) FROM timescaledb_information.chunks c WHERE hypertable_schema = %s AND "
                    "hypertable_name = 'readings' AND _timescaledb_functions.chunk_status("
                    "format('%%I.%%I', chunk_schema, chunk_name)::regclass) & 8 <> 0", (schema,)).fetchone()[0]
                results["postgres_relations"] = rel
                results["postgres_chunks"] = {"readings": chunks[0], "compressed": chunks[1], "partial": partial}
        save()
    log("server stopped")

    # Storage at rest.
    if args.backend == "postgres":
        with psycopg.connect(DSN, autocommit=True) as c:
            c.execute("CHECKPOINT")
    results["store_bytes_at_rest"] = store_bytes()
    if args.backend == "postgres" and args.compress_at_end:
        t = time.time()
        with psycopg.connect(DSN, autocommit=True) as c:
            chunk_names = [r[0] for r in c.execute(
                "SELECT format('%I.%I', chunk_schema, chunk_name) FROM timescaledb_information.chunks "
                "WHERE hypertable_schema = 'acquirium_epoch' AND hypertable_name IN ('readings', 'history') "
                "ORDER BY range_start_integer").fetchall()]
            for n in chunk_names:
                c.execute("SELECT compress_chunk(%s::regclass, recompress => true)", (n,))
            c.execute("VACUUM ANALYZE")
            c.execute("CHECKPOINT")
            s = c.execute("SELECT total_bytes, index_bytes FROM "
                          "hypertable_detailed_size('acquirium_epoch.readings')").fetchone()
        results["postgres_fully_compressed"] = {"seconds": round(time.time() - t, 1), "chunks": len(chunk_names),
                                                "readings_total": s[0], "readings_index": s[1],
                                                "store_bytes": store_bytes()}
        log(f"fully compressed in {time.time() - t:.0f}s: readings {s[0] / 1e9:.2f} GB")
    results["finished"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    save()
    log(f"done: {out_json}")


if __name__ == "__main__":
    main()
