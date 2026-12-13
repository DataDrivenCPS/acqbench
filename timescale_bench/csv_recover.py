#!/usr/bin/env python3
"""Restart the acquirium server of a csv_ingest.py run on its existing store,
after the run's server died, and record what survived.

It starts the server with the run's own config, waits until Escapement has
published every request it had accepted, counts the stored readings through
/timeseries_info, stops the server, measures the store at rest, and adds a
"recovery" section to the run's results.json.

  vm/benchvm exec python timescale_bench/csv_recover.py --out timescale_bench/results/<run>
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import sys
import time
import tomllib
from pathlib import Path

import httpx

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from bench import log  # noqa: E402
import bench as B  # noqa: E402

from acqbench.protocol import compute_ref_uri  # noqa: E402
from acqbench.provision import provision  # noqa: E402
from acqbench.server import running_server  # noqa: E402
from acqbench.spec import Ref  # noqa: E402

ROOT = HERE.parent


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--ref", default="git:gtf-data-processing-model")
    ap.add_argument("--source-id", default="dpr-pilot")
    args = ap.parse_args()
    out = args.out.resolve()
    B._log_file = out / "run.log"
    res_path = out / "results.json"
    results = json.loads(res_path.read_text())
    workdir = out / "server"
    config = workdir / "acquirium.toml"
    port = tomllib.loads(config.read_text())["server"]["port"]
    data_dir = workdir / "data"

    def sizes() -> dict:
        files = {p.name: p.stat().st_size for p in data_dir.glob("escapement-epoch.duckdb*")}
        return {"escapement_files": sum(files.values()), "by_file": files}

    install = provision(Ref.parse(args.ref), ROOT / "venvs", ROOT)
    install = dataclasses.replace(install, **{
        f: ROOT / Path(getattr(install, f)) for f in ("venv", "python", "acquirium_bin")
        if not Path(getattr(install, f)).is_absolute()})
    before = sizes()
    env = {"ACQUIRIUM_ONTOENV_ROOT": str(workdir / "ontoenv"), "PYTHONPATH": str(HERE / "csv_instrument"),
           "ACQ_TIMING_FILE": str(out / "recover_timing.jsonl"), "ACQ_SAMPLE_S": "0.5"}
    log("recovery: restarting the server on the existing store")
    t0 = time.time()
    with running_server(install, config, workdir, port=port, env_extra=env, startup_timeout=3600) as srv:
        http = httpx.Client(base_url=srv.base_url, timeout=600)
        first = http.get("/engine/status").json()
        log(f"recovery: server up in {srv.startup_seconds:.0f}s; engine {first}")
        while True:
            st = http.get("/engine/status").json()
            if st.get("pending") == 0 or st.get("fault"):
                break
            time.sleep(1)
        t_pub = time.time()
        log(f"recovery: everything accepted is published after {t_pub - t0:.0f}s; engine {st}")
        names = set()
        n = len([1 for line in (out / "client_files.jsonl").read_text().splitlines() if '"i"' in line])
        for p in json.loads((out / "files.json").read_text())[:n]:
            with open(p, errors="replace", newline="") as f:
                for _, row in zip(range(50), csv.reader(f)):
                    cells = [c.strip() for c in row]
                    if {"Date", "Time"} <= set(cells):
                        names.update(c for c in cells if c not in ("Date", "Time"))
                        break
        uris = [compute_ref_uri(args.source_id, nm) for nm in sorted(names)]
        info = http.post("/timeseries_info", json={"uris": uris}).json()
        counts = [v.get("row_count", 0) for v in info.values()]
        stored = {"streams_with_rows": sum(1 for c in counts if c), "readings": sum(counts),
                  "header_columns": len(names), "files_attempted": n}
        log(f"recovery: stored {stored['readings']:,} readings in {stored['streams_with_rows']} streams")
        http.close()
    results["recovery"] = {
        "startup_s": round(srv.startup_seconds, 1), "published_after_s": round(t_pub - t0, 1),
        "engine_at_start": first, "engine_after": st, "store_bytes_before": before,
    }
    results["stored"] = stored
    results["store_bytes_at_rest"] = sizes()
    res_path.write_text(json.dumps(results, indent=2, default=str))
    log(f"recovery: store at rest {results['store_bytes_at_rest']['escapement_files'] / 1e9:.2f} GB")


if __name__ == "__main__":
    main()
