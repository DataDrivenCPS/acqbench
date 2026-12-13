"""Timing instrumentation for an acquirium server run by timescale_bench/csv_ingest.py.

Loaded through PYTHONPATH as `sitecustomize`. Does nothing unless
ACQ_TIMING_FILE is set. Then it wraps the server's ingest steps with timers,
appending one JSON line per call, and samples the Escapement engine's status
every ACQ_SAMPLE_S seconds from a background thread. Touching
<ACQ_TIMING_FILE>.epochs makes the sampler dump the engine's epoch records to
<ACQ_TIMING_FILE>.epochs.json. acquirium itself is not modified: the wrappers
are installed on its modules as they are imported.
"""

import os

_OUT = os.environ.get("ACQ_TIMING_FILE")

if _OUT:
    import functools
    import importlib.abc
    import importlib.machinery
    import json
    import sys
    import threading
    import time

    _lock = threading.Lock()
    _fh = open(_OUT, "a", buffering=1)
    _SAMPLE_S = float(os.environ.get("ACQ_SAMPLE_S", "0.05"))

    def _emit(rec):
        line = json.dumps(rec, default=str)
        with _lock:
            _fh.write(line + "\n")

    def _timed(name, fn, rows=None):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            t0, p0 = time.time(), time.perf_counter()
            try:
                return fn(*args, **kwargs)
            finally:
                rec = {"ev": name, "t": round(t0, 6), "dur": round(time.perf_counter() - p0, 6)}
                if rows is not None:
                    try:
                        rec["rows"] = rows(args, kwargs)
                    except Exception:
                        pass
                _emit(rec)
        return wrapper

    def _height(index):
        return lambda args, kwargs: int(args[index].height) if len(args) > index else None

    def _sampler(core):
        trigger, last = _OUT + ".epochs", None
        while True:
            time.sleep(_SAMPLE_S)
            try:
                st = core.engine.status()
                building = st.get("building") or {}
                rec = (st.get("published"), st.get("accepted"), st.get("applied"), st.get("pending"),
                       building.get("epoch"), building.get("phase"), st.get("fault"))
                if rec != last:
                    last = rec
                    _emit({"ev": "status", "t": round(time.time(), 4), "published": rec[0], "accepted": rec[1],
                           "applied": rec[2], "pending": rec[3], "building_epoch": rec[4], "phase": rec[5],
                           "fault": rec[6]})
                if os.path.exists(trigger):
                    records, after = [], 0
                    while True:
                        page = core.engine.epochs(after, 1000)
                        if not page:
                            break
                        for r in page:
                            records.append({k: r.get(k) for k in ("epoch", "requests", "activated", "committed")})
                        after = page[-1]["epoch"]
                    with open(_OUT + ".epochs.json", "w") as f:
                        json.dump(records, f)
                    os.remove(trigger)
            except Exception as e:  # the engine closing at shutdown, mostly
                _emit({"ev": "sampler_error", "t": time.time(), "error": repr(e)})
                time.sleep(1)

    def _patch_core(m):
        cls = m.Core
        init = cls.__init__

        def __init__(self, *args, **kwargs):
            init(self, *args, **kwargs)
            threading.Thread(target=_sampler, args=(self,), name="acq-timing-sampler", daemon=True).start()

        cls.__init__ = __init__
        cls.ingest = _timed("core.ingest", cls.ingest, rows=_height(3))
        cls._write_readings = _timed("core._write_readings", cls._write_readings, rows=_height(3))
        m.split_values = _timed("split_values", m.split_values, rows=_height(0))
        m.latest_per_key = _timed("latest_per_key", m.latest_per_key, rows=_height(0))

    def _patch_manager(m):
        cls = m.Manager
        cls.insert_timeseries_frame = _timed("manager.insert_timeseries_frame", cls.insert_timeseries_frame,
                                             rows=_height(2))
        cls._ingest = _timed("manager._ingest", cls._ingest, rows=_height(2))
        cls._validate_refs = _timed("manager._validate_refs", cls._validate_refs)
        cls.register_streams = _timed("manager.register_streams", cls.register_streams)

    def _patch_app(m):
        m._insert_arrow_body = _timed("app._insert_arrow_body", m._insert_arrow_body)
        m._receipt = _timed("app._receipt", m._receipt)

    def _patch_escapement(m):
        cls = m.Engine
        cls.write = _timed("engine.write", cls.write,
                           rows=lambda a, k: int(a[3].num_rows) if len(a) > 3 and a[3] is not None else None)

    _TARGETS = {
        "acquirium.core": _patch_core,
        "acquirium.Server.manager": _patch_manager,
        "acquirium.Server.app": _patch_app,
        "escapement": _patch_escapement,
    }

    class _Finder(importlib.abc.MetaPathFinder):
        def find_spec(self, name, path, target=None):
            patch = _TARGETS.get(name)
            if patch is None:
                return None
            spec = importlib.machinery.PathFinder.find_spec(name, path)
            if spec is None or spec.loader is None:
                return spec
            exec_module = spec.loader.exec_module

            def exec_and_patch(module, _exec=exec_module, _patch=patch):
                _exec(module)
                _patch(module)
                _emit({"ev": "patched", "t": time.time(), "module": module.__name__})

            spec.loader.exec_module = exec_and_patch
            return spec

    sys.meta_path.insert(0, _Finder())

    # Chain to the next sitecustomize on the path (Debian ships one).
    _here = os.path.dirname(os.path.abspath(__file__))
    for _entry in sys.path:
        _cand = os.path.join(_entry, "sitecustomize.py")
        if os.path.abspath(_entry or ".") != _here and os.path.exists(_cand):
            try:
                exec(compile(open(_cand).read(), _cand, "exec"), {"__name__": "_chained_sitecustomize"})
            except Exception:
                pass
            break
