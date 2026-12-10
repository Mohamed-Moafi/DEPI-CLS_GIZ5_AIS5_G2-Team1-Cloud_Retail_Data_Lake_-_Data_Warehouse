"""Writes one extract (a "batch") into the landing zone: data files first, the control file last."""
from __future__ import annotations

import datetime as dt
import hashlib
import io
import json

import pandas as pd

from . import schema as S


def _csv_bytes(df: pd.DataFrame) -> bytes:
    return df.to_csv(index=False, lineterminator="\n").encode("utf-8")


def _typed(v, kind):
    """JSON/Excel keep real numbers and booleans where the value is clean; a defective value stays as the text it is."""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    if kind == "int":
        try:
            return int(v) if str(v).strip().lstrip("-").isdigit() else v
        except Exception:
            return v
    if kind == "float":
        try:
            return float(v) if str(v).strip() not in ("", "N/A") and str(v).strip().lstrip("-").replace(".", "", 1).isdigit() else v
        except Exception:
            return v
    if kind == "bool":
        return {"true": True, "false": False}.get(str(v), v)
    return v


KINDS = {"products": {"product_id": "int", "list_price": "float", "is_active": "bool"}, "stores": {"store_id": "int", "latitude": "float", "longitude": "float"}}


def _records(entity: str, df: pd.DataFrame) -> list[dict]:
    kinds = KINDS.get(entity, {})
    return [{c: _typed(v, kinds.get(c)) for c, v in row.items()} for row in df.to_dict("records")]


def _json_bytes(entity: str, df: pd.DataFrame) -> bytes:
    return json.dumps(_records(entity, df), ensure_ascii=False, indent=1).encode("utf-8")


def _xlsx_bytes(entity: str, df: pd.DataFrame) -> bytes:
    buf = io.BytesIO()
    pd.DataFrame(_records(entity, df), columns=list(df.columns)).astype(object).to_excel(buf, index=False, engine="openpyxl", sheet_name=entity)
    return buf.getvalue()


def write_batch(landing, landing_root: str, frames: dict[str, pd.DataFrame], batch_id: str, as_of: dt.date, extracted_at: dt.datetime) -> dict:
    files = []
    for entity, fmt in S.ENTITY_FORMAT.items():
        df = frames[entity]
        parts: list[tuple[str, bytes, int]] = []
        if fmt == "csv":
            step = S.MAX_ROWS_PER_CSV_FILE
            for i, start in enumerate(range(0, max(len(df), 1), step), start=1):
                chunk = df.iloc[start:start + step]
                parts.append((f"{entity}_{batch_id}_part{i:04d}.csv", _csv_bytes(chunk), len(chunk)))
        elif fmt == "json":
            parts.append((f"{entity}_{batch_id}.json", _json_bytes(entity, df), len(df)))
        else:
            parts.append((f"{entity}_{batch_id}.xlsx", _xlsx_bytes(entity, df), len(df)))
        for name, data, rows in parts:
            rel = "/".join([landing_root.strip("/"), entity, batch_id, name])
            landing.write_bytes(rel, data, overwrite=True)
            files.append({"entity": entity, "file": name, "path": rel, "format": fmt, "rows": rows, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
    control = {
        "source_system": S.SOURCE_NAME, "generator_version": S.GENERATOR_VERSION, "batch_id": batch_id,
        "extracted_at": extracted_at.isoformat(), "as_of_date": as_of.isoformat(), "extract_type": "full_snapshot",
        "files": files, "rows": {e: sum(f["rows"] for f in files if f["entity"] == e) for e in S.ENTITY_FORMAT},
    }
    landing.write_bytes("/".join([landing_root.strip("/"), "_control", f"batch_{batch_id}.json"]), json.dumps(control, indent=2).encode(), overwrite=True)
    return control
