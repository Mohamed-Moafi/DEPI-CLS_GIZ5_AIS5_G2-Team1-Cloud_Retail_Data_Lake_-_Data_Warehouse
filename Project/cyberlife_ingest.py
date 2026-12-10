# -*- coding: utf-8 -*-
"""cyberlife_ingest.py - landing -> raw: pick a delivered batch, verify it, copy it byte-for-byte, record a manifest."""
from __future__ import annotations

from cyberlife_common import *          # noqa: F401,F403
import cyberlife_common as cc


def list_batches(ctx):
    """Committed batches in landing (a batch exists once its control file exists), oldest first."""
    d = ctx.path("landing", "_control")
    files = ctx.landing.try_list(d) or []
    return [f for f in files if f["name"].startswith("batch_") and f["name"].endswith(".json")]


def pick_batch(ctx, batch_id=None):
    batches = list_batches(ctx)
    require(batches, f"no committed batch in {ctx.landing.describe()}/{ctx.root('landing')}/_control - start the source system "
                     "(python -m source_system.api now) or run the pipeline with --generate-source")
    if batch_id and batch_id != "latest":
        hit = [b for b in batches if b["name"] == f"batch_{batch_id}.json"]
        require(hit, f"batch {batch_id} not found; available: {[b['name'][6:-5] for b in batches][-5:]}")
        f = hit[0]
    else:
        f = batches[-1]
    return json.loads(ctx.landing.read_bytes(f["path"])), f["path"]


def ingest_batch(ctx, batch_id=None):
    """Verify every file of the batch against its control record, copy landing -> raw, verify the copy. Returns the ingest manifest."""
    control, control_path = pick_batch(ctx, batch_id)
    bid = control["batch_id"]
    log(f"batch {bid} (extracted {control['extracted_at']}, as-of {control['as_of_date']}, {len(control['files'])} files)")
    entries = []
    for f in control["files"]:
        data = ctx.landing.read_bytes(f["path"])
        require(len(data) == f["bytes"], f"{f['path']}: {len(data):,} bytes in landing but the control file says {f['bytes']:,} - the delivery is incomplete or corrupted")
        require(hashlib.sha256(data).hexdigest() == f["sha256"], f"{f['path']}: sha256 differs from the control file - corrupted delivery")
        rel = ctx.path("raw", f["entity"], bid, f["file"])
        ctx.lake.write_bytes(rel, data, overwrite=True)
        back = ctx.lake.read_bytes(rel)
        require(hashlib.sha256(back).hexdigest() == f["sha256"], f"{rel}: raw copy differs from landing")
        entries.append({**f, "raw_path": rel})
    manifest = {"run_id": ctx.run_id, "batch_id": bid, "as_of_date": control["as_of_date"], "extracted_at": control["extracted_at"],
                "source_system": control.get("source_system"), "control_file": control_path, "files": entries, "rows_control": control["rows"],
                "ingested_at": dt.datetime.now(dt.timezone.utc).isoformat()}
    return manifest


def load_raw(ctx, manifest):
    """Read the batch from raw into Spark (all text) and check row counts against the source's control record."""
    raw = {}
    for e in SOURCE_ENTITIES:
        df = cc.read_raw(ctx, e, manifest["batch_id"])
        n = df.count()
        exp = manifest["rows_control"][e]
        require(n == exp, f"raw/{e}: Spark reads {n:,} rows but the source delivered {exp:,} - file unreadable or truncated")
        raw[e] = df
    return raw
