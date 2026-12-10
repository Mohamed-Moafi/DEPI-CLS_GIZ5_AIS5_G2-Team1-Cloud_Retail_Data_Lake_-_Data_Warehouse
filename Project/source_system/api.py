"""
CyberLife source-system API mimic.

It behaves like an ERP that exports its data into the lake's landing zone (ADLS Gen2 or a local folder), and has two modes:

  python -m source_system.api now                 generate one extract right now, then exit
  python -m source_system.api daily               keep running; generate one extract every day at 09:00 (SOURCE_TIMEZONE)
                                                  while this process is alive. A small HTTP endpoint is served as well:
                                                    GET  /health   liveness
                                                    GET  /status   next scheduled run + last extract
                                                    POST /extract  generate an extract right now (same as `now`)

Each extract is a full snapshot of the source system; every day the source also adds that day's orders (and a few customers).
Every extract contains a different random set of data defects - the pipeline has to find them itself, nothing tells it where they are.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from source_system import generator, problems, sink            # noqa: E402

_LOCK = threading.Lock()
_STATUS: dict = {"last_extract": None, "next_run": None, "running": False}


def log(msg: str) -> None:
    print(f"[{dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] [source-api] {msg}", flush=True)


def settings() -> dict:
    e = os.environ.get
    return {
        "state_dir": e("SOURCE_STATE_DIR", "./source_state"), "customers": int(e("SOURCE_CUSTOMERS", "20000")), "orders": int(e("SOURCE_ORDERS", "150000")),
        "products": int(e("SOURCE_PRODUCTS", "200")), "history_days": int(e("SOURCE_HISTORY_DAYS", "730")), "seed": e("SOURCE_SEED"),
        "problems": e("SOURCE_PROBLEMS", "random"), "tz": e("SOURCE_TIMEZONE", "UTC"), "at": e("SOURCE_DAILY_AT", "09:00"), "port": int(e("SOURCE_PORT", "8000")),
    }


def run_extraction(cfg: dict | None = None, *, lakes=None, now: dt.datetime | None = None, return_truth: bool = False):
    """Generate one extract and write it to landing. Returns the control record (and, for tests only, the in-memory ground truth)."""
    import cyberlife_common as cc
    cfg = {**settings(), **(cfg or {})}
    with _LOCK:
        _STATUS["running"] = True
        try:
            landing, _lake = lakes if lakes else cc.open_lakes()
            tz = ZoneInfo(cfg["tz"])
            now = now or dt.datetime.now(tz)
            as_of = now.date()
            batch_id = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            t0 = time.perf_counter()
            fixed = cfg.get("seed") not in (None, "")
            seed = int(cfg["seed"]) if fixed else int.from_bytes(os.urandom(4), "big")       # seed of the source "world" (only used on first creation)
            db = generator.SourceDB(cfg["state_dir"])
            db.ensure(as_of, customers=cfg["customers"], orders=cfg["orders"], products=cfg["products"], history_days=cfg["history_days"], seed=seed)
            # defects: different on every run, unless a seed was given explicitly (reproducible demos)
            run_rng = np.random.default_rng([seed, as_of.toordinal()] if fixed else int.from_bytes(os.urandom(8), "big"))
            frames = generator.render_extract(db, as_of, run_rng)
            truth = problems.inject(frames, run_rng, as_of, cfg["problems"])
            control = sink.write_batch(landing, cc.CFG.roots["landing"], frames, batch_id, as_of, dt.datetime.now(dt.timezone.utc))
            total = sum(control["rows"].values())
            log(f"extract {batch_id} written to {landing.describe()}/{cc.CFG.roots['landing']}: {len(control['files'])} files, {total:,} rows ({time.perf_counter() - t0:.1f}s)")
            _STATUS["last_extract"] = {"batch_id": batch_id, "as_of_date": as_of.isoformat(), "rows": control["rows"], "files": len(control["files"])}
            return (control, truth) if return_truth else control
        finally:
            _STATUS["running"] = False


# ----------------------------------------------------------------------------------------------------------------------
# daily scheduler
# ----------------------------------------------------------------------------------------------------------------------
def next_run_at(now: dt.datetime, at: str = "09:00") -> dt.datetime:
    """Next occurrence of HH:MM strictly after `now` (timezone-aware)."""
    hh, mm = (int(x) for x in at.split(":"))
    cand = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
    return cand if cand > now else (cand + dt.timedelta(days=1)).replace(hour=hh, minute=mm)


def scheduler_loop(cfg: dict, stop: threading.Event, run_on_start: bool) -> None:
    tz = ZoneInfo(cfg["tz"])
    if run_on_start:
        _safe_extract(cfg)
    while not stop.is_set():
        nxt = next_run_at(dt.datetime.now(tz), cfg["at"])
        _STATUS["next_run"] = nxt.isoformat()
        log(f"next extract at {nxt.isoformat()}")
        while not stop.is_set() and dt.datetime.now(tz) < nxt:
            stop.wait(min(30.0, max(0.5, (nxt - dt.datetime.now(tz)).total_seconds())))
        if not stop.is_set():
            _safe_extract(cfg)


def _safe_extract(cfg: dict) -> None:
    try:
        run_extraction(cfg)
    except Exception as e:                      # keep the daily loop alive; the next day tries again
        log(f"extract FAILED: {type(e).__name__}: {e}")


class _Handler(BaseHTTPRequestHandler):
    cfg: dict = {}

    def _send(self, code: int, obj: dict) -> None:
        body = json.dumps(obj, indent=2, default=str).encode()
        self.send_response(code); self.send_header("Content-Type", "application/json"); self.send_header("Content-Length", str(len(body))); self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self._send(200, {"status": "ok"})
        elif self.path == "/status":
            self._send(200, {**_STATUS, "daily_at": self.cfg["at"], "timezone": self.cfg["tz"]})
        else:
            self._send(404, {"error": "unknown path", "paths": ["/health", "/status", "POST /extract"]})

    def do_POST(self):
        if self.path != "/extract":
            return self._send(404, {"error": "unknown path"})
        if _LOCK.locked():
            return self._send(409, {"error": "an extract is already running"})
        try:
            c = run_extraction(self.cfg)
            self._send(200, {"batch_id": c["batch_id"], "as_of_date": c["as_of_date"], "rows": c["rows"]})
        except Exception as e:
            self._send(500, {"error": f"{type(e).__name__}: {e}"})

    def log_message(self, fmt, *args):
        pass


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="CyberLife source-system API mimic")
    sub = ap.add_subparsers(dest="mode", required=True)
    for name, helptext in (("now", "generate one extract now and exit"), ("daily", "generate an extract every day at the configured time while running")):
        p = sub.add_parser(name, help=helptext)
        p.add_argument("--customers", type=int); p.add_argument("--orders", type=int); p.add_argument("--products", type=int)
        p.add_argument("--history-days", type=int); p.add_argument("--seed", type=int, help="reproducible extract (default: random every run)")
        p.add_argument("--problems", choices=["random", "none"], help="'none' produces a clean extract (default: random defects)")
        p.add_argument("--state-dir")
        if name == "daily":
            p.add_argument("--at", help="HH:MM, default 09:00"); p.add_argument("--tz", help="IANA timezone, default $SOURCE_TIMEZONE or UTC")
            p.add_argument("--port", type=int); p.add_argument("--run-on-start", action="store_true", help="also generate one extract at startup")
    a = ap.parse_args(argv)
    from cyberlife_common import load_dotenv
    load_dotenv()
    cfg = settings()
    for k in ("customers", "orders", "products", "history_days", "seed", "problems", "state_dir", "at", "tz", "port"):
        v = getattr(a, k, None)
        if v is not None:
            cfg[k] = v

    if a.mode == "now":
        run_extraction(cfg)
        return 0

    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    _Handler.cfg = cfg
    server = ThreadingHTTPServer(("0.0.0.0", cfg["port"]), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log(f"daily mode: extract every day at {cfg['at']} ({cfg['tz']}); HTTP on :{cfg['port']}  (GET /status, POST /extract). Ctrl+C to stop.")
    scheduler_loop(cfg, stop, a.run_on_start)
    server.shutdown()
    log("stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
