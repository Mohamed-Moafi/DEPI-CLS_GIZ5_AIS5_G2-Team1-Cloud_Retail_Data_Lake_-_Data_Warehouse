"""
Random data defects added to every extract.

Every run draws a *different* random subset of the problem types below (at least MIN_ACTIVE of them) with a random intensity,
so no two extracts have the same defects.  Nothing about the injected defects is written to the lake: the pipeline's ingestion
profile (notebook 00b / cyberlife_profile.py) has to find them on its own.  `inject()` does return a ground-truth list in
memory, which only the automated test (tests/test_problem_coverage.py) uses to prove that the profile catches every defect type.

Two kinds of defects:
  * "flag"        - the pipeline can repair or merely report them (bad casing, malformed e-mail, orphan keys, ...)
  * "quarantine"  - the pipeline must reject the row (duplicate key, negative quantity, impossible date, ...).
                    The number of such rows per entity is capped (default 0.8 %), so the quality gate that blocks at 1 % still
                    passes while the defects are real.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Callable

import numpy as np
import pandas as pd

from . import schema as S

MIN_ACTIVE = 10
P_ACTIVE = 0.60
QUARANTINE_BUDGET_RATE = 0.008

SPECIAL_CHARS = list("!@#$%^&*_?0123456789+=")
OUT_OF_US = [(43.6532, -79.3832), (45.4215, -75.6972), (45.5017, -73.5673), (49.2827, -123.1207), (49.8951, -97.1384),
             (25.6866, -100.3161), (28.6353, -106.0889), (29.0729, -110.9559), (32.6278, -115.4545)]
OTHER_CODES = list(S.CATEGORIES)


class Frames:
    """String DataFrames of the extract + bookkeeping of which rows already carry a defect."""

    def __init__(self, tables: dict[str, pd.DataFrame], rng: np.random.Generator, as_of: dt.date):
        self.t, self.rng, self.as_of = tables, rng, as_of
        self.free = {k: np.ones(len(v), bool) for k, v in tables.items()}
        lines = tables["order_items"]["order_id"].value_counts()
        self.single_line = tables["orders"]["order_id"].map(lines).fillna(0).to_numpy() == 1
        self.budget: dict[str, int | None] = {}

    def pick(self, table: str, n: int, mask: np.ndarray | None = None) -> np.ndarray:
        if mask is not None and len(mask) < len(self.free[table]):        # rows appended later (duplicates) are never eligible
            mask = np.concatenate([mask, np.zeros(len(self.free[table]) - len(mask), bool)])
        free = self.free[table] if mask is None else (self.free[table] & mask)
        cand = np.flatnonzero(free)
        n = int(min(n, len(cand)))
        sel = self.rng.choice(cand, n, replace=False) if n else np.array([], dtype=int)
        self.free[table][sel] = False
        return np.sort(sel)

    def put(self, table: str, col: str, idx: np.ndarray, values) -> None:
        if len(idx):
            self.t[table].loc[idx, col] = np.array(list(values), dtype=object)

    def get(self, table: str, col: str, idx: np.ndarray) -> list:
        return self.t[table].loc[idx, col].tolist()

    def append(self, table: str, rows: pd.DataFrame) -> None:
        self.t[table] = pd.concat([self.t[table], rows], ignore_index=True)
        self.free[table] = np.concatenate([self.free[table], np.zeros(len(rows), bool)])

    def choice(self, options):
        return options[int(self.rng.integers(0, len(options)))]


@dataclass
class Problem:
    rule: str
    table: str
    column: str
    kind: str                     # "flag" | "quarantine"
    fn: Callable
    entity: str | None = None     # processed entity whose quarantine budget is used
    rate: tuple = (0.002, 0.02)   # flag problems: share of the table's rows


REGISTRY: list[Problem] = []


def register(rule, table, column, kind, entity=None, rate=(0.002, 0.02)):
    def deco(fn):
        REGISTRY.append(Problem(rule, table, column, kind, fn, entity, rate))
        return fn
    return deco


def _pairs(n: int) -> int:
    return max(1, n)


# ======================================================================================================================
# customers
# ======================================================================================================================
def _mk_name_special(col):
    def fn(fr, n):
        idx = fr.pick("customers", n); out = []
        for v in fr.get("customers", col, idx):
            pos = int(fr.rng.integers(0, len(v) + 1)); out.append(v[:pos] + fr.choice(SPECIAL_CHARS) + v[pos:])
        fr.put("customers", col, idx, out)
        return [("name_special", "customers", col, len(idx))]
    return fn


def _mk_name_ws(col):
    def fn(fr, n):
        idx = fr.pick("customers", n); out = []
        for v in fr.get("customers", col, idx):
            k = int(fr.rng.integers(0, 3))
            out.append(" " + v if k == 0 else (v + " " if k == 1 else (v.replace(" ", "  ", 1) if " " in v else v + "  ")))
        fr.put("customers", col, idx, out)
        return [("name_ws", "customers", col, len(idx))]
    return fn


def _mk_name_case(col):
    def fn(fr, n):
        idx = fr.pick("customers", n)
        up = fr.rng.random(len(idx)) < 0.5
        fr.put("customers", col, idx, [v.upper() if u else v.lower() for v, u in zip(fr.get("customers", col, idx), up)])
        return [("name_case", "customers", col, len(idx))]
    return fn


for _c in ("first_name", "last_name"):
    register("name_special", "customers", _c, "flag")(_mk_name_special(_c))
    register("name_ws", "customers", _c, "flag")(_mk_name_ws(_c))
    register("name_case", "customers", _c, "flag")(_mk_name_case(_c))


@register("email_bad", "customers", "email", "flag")
def p_email_bad(fr, n):
    idx = fr.pick("customers", n); out = []
    for v in fr.get("customers", "email", idx):
        k = int(fr.rng.integers(0, 5))
        out.append(v.replace("@", "", 1) if k == 0 else (v.split("@")[0] + "@" + v.split("@")[-1].replace(".", "") if k == 1 else (v.replace(".", " ", 1) if k == 2 else (v.replace("@", "@@", 1) if k == 3 else ""))))
    fr.put("customers", "email", idx, out)
    return [("email_bad", "customers", "email", len(idx))]


@register("email_dup", "customers", "email", "flag", rate=(0.001, 0.01))
def p_email_dup(fr, n):
    m = _pairs(n // 2)
    idx = fr.pick("customers", 2 * m); m = len(idx) // 2
    tgt, src = idx[:m], idx[m:2 * m]
    vals = fr.get("customers", "email", src)
    fr.put("customers", "email", tgt, [v.upper() if fr.rng.random() < 0.5 else v for v in vals])
    return [("email_dup", "customers", "email", 2 * m)]


@register("phone_bad", "customers", "phone", "flag")
def p_phone_bad(fr, n):
    idx = fr.pick("customers", n)
    bad = ["555-0147", "N/A", "call after 5pm", "123", "(212) 555-01", "", "12345678901234567", "none"]
    fr.put("customers", "phone", idx, [fr.choice(bad) for _ in idx])
    return [("phone_bad", "customers", "phone", len(idx))]


@register("bd_bad", "customers", "birth_date", "flag")
def p_bd_bad(fr, n):
    idx = fr.pick("customers", n)
    bad = ["unknown", "13/40/1980", "31/02/1975", "", "199X-04-12", "0000-00-00", "N/A", "1980-13-45", "32-01-1990"]
    fr.put("customers", "birth_date", idx, [fr.choice(bad) for _ in idx])
    return [("bd_bad", "customers", "birth_date", len(idx))]


@register("bd_age", "customers", "birth_date", "flag", rate=(0.001, 0.01))
def p_bd_age(fr, n):
    idx = fr.pick("customers", n); out = []
    fmts = ["%Y-%m-%d", "%b %d, %Y", "%Y/%m/%d", "%Y.%m.%d"]
    for _ in idx:
        years = float(fr.rng.uniform(2, 16.5)) if fr.rng.random() < 0.5 else float(fr.rng.uniform(81.5, 105))
        d = fr.as_of - dt.timedelta(days=int(years * 365.25))
        out.append(d.strftime(fr.choice(fmts)))
    fr.put("customers", "birth_date", idx, out)
    return [("bd_age", "customers", "birth_date", len(idx))]


@register("domain_bad", "customers", "customer_type", "flag")
def p_ctype_bad(fr, n):
    idx = fr.pick("customers", n)
    fr.put("customers", "customer_type", idx, [fr.choice(["residential", "BUSINESS ", " Residential", "Corporate", "N/A", "Resid."]) for _ in idx])
    return [("domain_bad", "customers", "customer_type", len(idx))]


@register("date_bad", "customers", "created_date", "quarantine", entity="customers")
def p_created_bad(fr, n):
    idx = fr.pick("customers", n)
    fr.put("customers", "created_date", idx, [fr.choice(["0000-00-00", "yesterday", "", "2024-13-01", "N/A"]) for _ in idx])
    return [("date_bad", "customers", "created_date", len(idx))]


@register("missing_required", "customers", "customer_code", "quarantine", entity="customers")
def p_code_missing(fr, n):
    idx = fr.pick("customers", n)
    fr.put("customers", "customer_code", idx, [fr.choice(["", None, "  "]) for _ in idx])
    return [("missing_required", "customers", "customer_code", len(idx))]


@register("dup_surrogate", "customers", "customer_id", "quarantine", entity="customers")
def p_cust_dup_pk(fr, n):
    idx = fr.pick("customers", n)
    fr.append("customers", fr.t["customers"].loc[idx].copy())
    return [("dup_surrogate", "customers", "customer_id", 2 * len(idx)), ("dup_natural", "customers", "customer_code", 2 * len(idx))]


@register("dup_natural", "customers", "customer_code", "quarantine", entity="customers")
def p_cust_dup_code(fr, n):
    idx = fr.pick("customers", 2 * n); m = len(idx) // 2
    tgt, src = idx[:m], idx[m:2 * m]
    fr.put("customers", "customer_code", tgt, fr.get("customers", "customer_code", src))
    return [("dup_natural", "customers", "customer_code", 2 * m)]


# ======================================================================================================================
# customer_addresses
# ======================================================================================================================
@register("addr_id", "customer_addresses", "address_id", "flag")
def p_addr_id(fr, n):
    idx = fr.pick("customer_addresses", n)
    fr.put("customer_addresses", "address_id", idx, [fr.choice(["addr-%d", "customer_%d_address_1", "ADDR%05d", "customer_%d-address_", "%d"]) % int(fr.rng.integers(1, 99999)) for _ in idx])
    return [("addr_id", "customer_addresses", "address_id", len(idx))]


@register("fk_orphan", "customer_addresses", "customer_id", "flag", rate=(0.0005, 0.005))
def p_addr_orphan(fr, n):
    idx = fr.pick("customer_addresses", n)
    fr.put("customer_addresses", "customer_id", idx, [str(9_000_000 + i) for i in range(len(idx))])
    return [("fk_orphan", "customer_addresses", "customer_id", len(idx))]


@register("cust_coord", "customer_addresses", "latitude/longitude", "flag", rate=(0.001, 0.01))
def p_addr_coord(fr, n):
    idx = fr.pick("customer_addresses", n); lat, lon = [], []
    for la, lo in zip(fr.get("customer_addresses", "latitude", idx), fr.get("customer_addresses", "longitude", idx)):
        k = int(fr.rng.integers(0, 6))
        if k == 0: la, lo = "", lo
        elif k == 1: la, lo = la, "N/A"
        elif k == 2: la, lo = lo, la                       # swapped
        elif k == 3: la, lo = "0.000000", "0.000000"
        elif k == 4: la, lo = "91.500000", lo
        else: la, lo = la, str(abs(float(lo)))             # sign lost
        lat.append(la); lon.append(lo)
    fr.put("customer_addresses", "latitude", idx, lat); fr.put("customer_addresses", "longitude", idx, lon)
    return [("cust_coord", "customer_addresses", "latitude/longitude", len(idx))]


@register("cust_geo", "customer_addresses", "latitude/longitude", "flag", rate=(0.0005, 0.005))
def p_addr_geo(fr, n):
    idx = fr.pick("customer_addresses", n); lat, lon = [], []
    for _ in idx:
        la, lo = OUT_OF_US[int(fr.rng.integers(0, len(OUT_OF_US)))]
        lat.append(f"{la + float(fr.rng.uniform(-0.02, 0.02)):.6f}"); lon.append(f"{lo + float(fr.rng.uniform(-0.02, 0.02)):.6f}")
    fr.put("customer_addresses", "latitude", idx, lat); fr.put("customer_addresses", "longitude", idx, lon)
    return [("cust_geo", "customer_addresses", "latitude/longitude", len(idx))]


@register("postal_bad", "customer_addresses", "postal_code", "flag")
def p_postal(fr, n):
    idx = fr.pick("customer_addresses", n); out = []
    for v in fr.get("customer_addresses", "postal_code", idx):
        k = int(fr.rng.integers(0, 5))
        out.append("ABCDE" if k == 0 else (v.lstrip("0")[:4] if k == 1 else (v + "9" if k == 2 else ("" if k == 3 else "N/A"))))
    out = [o if not (len(o) == 5 and o.isdigit()) else "1234" for o in out]       # a stripped zip that still has 5 digits would be valid
    fr.put("customer_addresses", "postal_code", idx, out)
    return [("postal_bad", "customer_addresses", "postal_code", len(idx))]


# ======================================================================================================================
# products
# ======================================================================================================================
@register("sku_bad", "products", "sku", "quarantine", entity="products")
def p_sku_bad(fr, n):
    idx = fr.pick("products", n)
    fr.put("products", "sku", idx, [fr.choice(["A-1", "AP001", "ap-001", "AP-1234", "", None, "AP_001"]) for _ in idx])
    return [("sku_bad", "products", "sku", len(idx))]


@register("price_bad", "products", "list_price", "quarantine", entity="products")
def p_price_bad(fr, n):
    idx = fr.pick("products", n)
    fr.put("products", "list_price", idx, [fr.choice(["0", "-50.00", "N/A", "", "$45,000.00"]) for _ in idx])
    return [("price_bad", "products", "list_price", len(idx))]


@register("cat_mismatch", "products", "category_code", "flag", rate=(0.01, 0.05))
def p_cat_mismatch(fr, n):
    idx = fr.pick("products", n)
    cur = fr.get("products", "category_code", idx)
    fr.put("products", "category_code", idx, [fr.choice([c for c in OTHER_CODES if c != v]) for v in cur])
    return [("cat_mismatch", "products", "category_code", len(idx))]


@register("fk_orphan", "products", "category_code", "flag", rate=(0.005, 0.03))
def p_cat_orphan(fr, n):
    idx = fr.pick("products", n)
    fr.put("products", "category_code", idx, [fr.choice(["ZZ", "XX", "??"]) for _ in idx])
    return [("fk_orphan", "products", "category_code", len(idx))]


@register("date_bad", "products", "launch_date", "flag", rate=(0.005, 0.03))
def p_launch_bad(fr, n):
    idx = fr.pick("products", n)
    fr.put("products", "launch_date", idx, [fr.choice(["2024-02-30", "", "yesterday", "0000-00-00"]) for _ in idx])
    return [("date_bad", "products", "launch_date", len(idx))]


@register("dup_natural", "products", "sku", "quarantine", entity="products")
def p_prod_dup_sku(fr, n):
    idx = fr.pick("products", 2 * n); m = len(idx) // 2
    fr.put("products", "sku", idx[:m], fr.get("products", "sku", idx[m:2 * m]))
    return [("dup_natural", "products", "sku", 2 * m)]


@register("dup_surrogate", "products", "product_id", "quarantine", entity="products")
def p_prod_dup_pk(fr, n):
    idx = fr.pick("products", n)
    fr.append("products", fr.t["products"].loc[idx].copy())
    return [("dup_surrogate", "products", "product_id", 2 * len(idx)), ("dup_natural", "products", "sku", 2 * len(idx))]


# ======================================================================================================================
# stores
# ======================================================================================================================
@register("state_bad", "stores", "state_code", "quarantine", entity="stores")
def p_state_bad(fr, n):
    idx = fr.pick("stores", n)
    fr.put("stores", "state_code", idx, [fr.choice(["AK", "HI", "ZZ", "XX", "", "Texas", "PR"]) for _ in idx])
    return [("state_bad", "stores", "state_code", len(idx))]


@register("store_coord", "stores", "latitude/longitude", "quarantine", entity="stores")
def p_store_coord(fr, n):
    idx = fr.pick("stores", n); lat, lon = [], []
    for la, lo in zip(fr.get("stores", "latitude", idx), fr.get("stores", "longitude", idx)):
        k = int(fr.rng.integers(0, 5))
        if k == 0: la, lo = "0.00000", "0.00000"
        elif k == 1: la = "91.50000"
        elif k == 2: lo = str(abs(float(lo)))
        elif k == 3: lo = "N/A"
        else: la = ""
        lat.append(la); lon.append(lo)
    fr.put("stores", "latitude", idx, lat); fr.put("stores", "longitude", idx, lon)
    return [("store_coord", "stores", "latitude/longitude", len(idx))]


@register("state_counts", "stores", "state_code", "flag", rate=(0.0, 0.0))
def p_state_counts(fr, n):
    st = fr.t["stores"]
    counts = st["state_code"].value_counts()
    counts = counts[counts.index.isin(list(S.STATE_CENTERS))]
    state = fr.choice(list(counts.index)); need = 6 - int(counts[state])
    src = st.index[(st["state_code"] == state) & fr.free["stores"][: len(st)]]
    if len(src) == 0:
        return []
    base = int(pd.to_numeric(st["store_id"], errors="coerce").max())
    rows = []
    for j in range(max(need, 1)):
        r = st.loc[int(fr.choice(list(src)))].copy()
        r["store_id"] = str(base + 1 + j); r["store_code"] = f"CL-{state}-{int(counts[state]) + 1 + j:02d}"; r["store_name"] = f"CyberLife {state} {int(counts[state]) + 1 + j}"
        rows.append(r)
    fr.append("stores", pd.DataFrame(rows))
    return [("state_counts", "stores", "state_code", 1)]


@register("date_bad", "stores", "open_date", "flag", rate=(0.005, 0.03))
def p_open_bad(fr, n):
    idx = fr.pick("stores", n)
    fr.put("stores", "open_date", idx, [fr.choice(["2024-02-30", "", "N/A", "0000-00-00"]) for _ in idx])
    return [("date_bad", "stores", "open_date", len(idx))]


@register("domain_bad", "stores", "store_type", "flag", rate=(0.005, 0.03))
def p_store_type(fr, n):
    idx = fr.pick("stores", n)
    fr.put("stores", "store_type", idx, [fr.choice(["retail", "Outlet", "EXPERIENCE CENTER ", " Business Sales", "N/A"]) for _ in idx])
    return [("domain_bad", "stores", "store_type", len(idx))]


@register("dup_natural", "stores", "store_code", "quarantine", entity="stores")
def p_store_dup_code(fr, n):
    idx = fr.pick("stores", 2 * n); m = len(idx) // 2
    fr.put("stores", "store_code", idx[:m], fr.get("stores", "store_code", idx[m:2 * m]))
    return [("dup_natural", "stores", "store_code", 2 * m)]


@register("dup_surrogate", "stores", "store_id", "quarantine", entity="stores")
def p_store_dup_pk(fr, n):
    idx = fr.pick("stores", n)
    fr.append("stores", fr.t["stores"].loc[idx].copy())
    return [("dup_surrogate", "stores", "store_id", 2 * len(idx)), ("dup_natural", "stores", "store_code", 2 * len(idx))]


# ======================================================================================================================
# orders  (quarantine-type defects hit single-line orders, so one defect = one rejected sales row)
# ======================================================================================================================
@register("date_bad", "orders", "order_date", "quarantine", entity="sales")
def p_order_date_bad(fr, n):
    idx = fr.pick("orders", n, fr.single_line)
    fr.put("orders", "order_date", idx, [fr.choice(["2024-02-30", "", "N/A", "13/45/2025", "0000-00-00"]) for _ in idx])
    return [("date_bad", "orders", "order_date", len(idx))]


@register("date_future", "orders", "order_date", "quarantine", entity="sales")
def p_order_future(fr, n):
    idx = fr.pick("orders", n, fr.single_line)
    fr.put("orders", "order_date", idx, [(fr.as_of + dt.timedelta(days=int(fr.rng.integers(1, 400)))).isoformat() for _ in idx])
    return [("date_future", "orders", "order_date", len(idx))]


@register("fk_orphan", "orders", "customer_id", "flag", rate=(0.0003, 0.003))
def p_order_cust_orphan(fr, n):
    idx = fr.pick("orders", n)
    fr.put("orders", "customer_id", idx, [str(9_100_000 + i) for i in range(len(idx))])
    return [("fk_orphan", "orders", "customer_id", len(idx))]


@register("fk_orphan", "orders", "store_id", "flag", rate=(0.0003, 0.003))
def p_order_store_orphan(fr, n):
    idx = fr.pick("orders", n)
    fr.put("orders", "store_id", idx, [str(9_200_000 + i) for i in range(len(idx))])
    return [("fk_orphan", "orders", "store_id", len(idx))]


@register("missing_required", "orders", "customer_id", "quarantine", entity="sales")
def p_order_cust_missing(fr, n):
    idx = fr.pick("orders", n, fr.single_line)
    fr.put("orders", "customer_id", idx, [fr.choice(["", None]) for _ in idx])
    return [("missing_required", "orders", "customer_id", len(idx))]


@register("missing_required", "orders", "store_id", "quarantine", entity="sales")
def p_order_store_missing(fr, n):
    idx = fr.pick("orders", n, fr.single_line)
    fr.put("orders", "store_id", idx, [fr.choice(["", None]) for _ in idx])
    return [("missing_required", "orders", "store_id", len(idx))]


@register("dup_surrogate", "orders", "order_id", "flag", rate=(0.0005, 0.005))
def p_order_dup(fr, n):
    idx = fr.pick("orders", n)
    fr.append("orders", fr.t["orders"].loc[idx].copy())
    return [("dup_surrogate", "orders", "order_id", 2 * len(idx))]


def _mk_order_domain(col, values):
    def fn(fr, n):
        idx = fr.pick("orders", n)
        fr.put("orders", col, idx, [fr.choice(values) for _ in idx])
        return [("domain_bad", "orders", col, len(idx))]
    return fn


register("domain_bad", "orders", "sales_channel", "flag", rate=(0.001, 0.01))(_mk_order_domain("sales_channel", ["online", "IN-STORE ", "Walk-in", "N/A", "Business  Contract"]))
register("domain_bad", "orders", "payment_method", "flag", rate=(0.001, 0.01))(_mk_order_domain("payment_method", ["credit card", "Credit  Card", "Cash", "CC", "N/A"]))
register("domain_bad", "orders", "currency", "flag", rate=(0.001, 0.01))(_mk_order_domain("currency", ["usd", "US$", "USD ", "EUR", "N/A"]))


# ======================================================================================================================
# order_items
# ======================================================================================================================
@register("dup_surrogate", "order_items", "order_item_id", "quarantine", entity="sales")
def p_item_dup_pk(fr, n):
    idx = fr.pick("order_items", n)
    fr.append("order_items", fr.t["order_items"].loc[idx].copy())
    return [("dup_surrogate", "order_items", "order_item_id", 2 * len(idx)), ("grain_dup", "order_items", "order_id + line_number", 2 * len(idx))]


@register("grain_dup", "order_items", "order_id + line_number", "quarantine", entity="sales")
def p_item_grain_dup(fr, n):
    idx = fr.pick("order_items", n)
    rows = fr.t["order_items"].loc[idx].copy()
    base = int(pd.to_numeric(fr.t["order_items"]["order_item_id"], errors="coerce").max())
    rows["order_item_id"] = [str(base + 1 + i) for i in range(len(rows))]
    fr.append("order_items", rows)
    return [("grain_dup", "order_items", "order_id + line_number", 2 * len(idx))]


@register("fk_orphan", "order_items", "order_id", "quarantine", entity="sales")
def p_item_order_orphan(fr, n):
    idx = fr.pick("order_items", n)
    fr.put("order_items", "order_id", idx, [f"ORD-9{i:08d}" for i in range(len(idx))])
    return [("fk_orphan", "order_items", "order_id", len(idx))]


@register("fk_orphan", "order_items", "product_id", "flag", rate=(0.0003, 0.003))
def p_item_prod_orphan(fr, n):
    idx = fr.pick("order_items", n)
    fr.put("order_items", "product_id", idx, [str(9_300_000 + i) for i in range(len(idx))])
    return [("fk_orphan", "order_items", "product_id", len(idx))]


@register("missing_required", "order_items", "order_id", "quarantine", entity="sales")
def p_item_order_missing(fr, n):
    idx = fr.pick("order_items", n)
    fr.put("order_items", "order_id", idx, [fr.choice(["", None]) for _ in idx])
    return [("missing_required", "order_items", "order_id", len(idx))]


@register("missing_required", "order_items", "product_id", "quarantine", entity="sales")
def p_item_prod_missing(fr, n):
    idx = fr.pick("order_items", n)
    fr.put("order_items", "product_id", idx, [fr.choice(["", None]) for _ in idx])
    return [("missing_required", "order_items", "product_id", len(idx))]


def _mk_measure(col, values):
    def fn(fr, n):
        idx = fr.pick("order_items", n)
        fr.put("order_items", col, idx, [fr.choice(values) for _ in idx])
        return [("measure_bad", "order_items", col, len(idx))]
    return fn


register("measure_bad", "order_items", "quantity", "quarantine", entity="sales")(_mk_measure("quantity", ["0", "-1", "two", ""]))
register("measure_bad", "order_items", "unit_price", "quarantine", entity="sales")(_mk_measure("unit_price", ["-100.00", "N/A", ""]))
register("measure_bad", "order_items", "line_total", "quarantine", entity="sales")(_mk_measure("line_total", ["-5.00", "N/A", ""]))


@register("discount_bad", "order_items", "discount_pct", "quarantine", entity="sales")
def p_item_discount(fr, n):
    idx = fr.pick("order_items", n)
    fr.put("order_items", "discount_pct", idx, [fr.choice(["15", "-0.10", "1.50", "N/A", ""]) for _ in idx])
    return [("discount_bad", "order_items", "discount_pct", len(idx))]


@register("amount_mismatch", "order_items", "line_total", "quarantine", entity="sales")
def p_item_amount(fr, n):
    idx = fr.pick("order_items", n)
    vals = [float(v) for v in fr.get("order_items", "line_total", idx)]
    fr.put("order_items", "line_total", idx, [f"{v * 1.1 + float(fr.rng.uniform(5, 500)):.2f}" for v in vals])
    return [("amount_mismatch", "order_items", "line_total", len(idx))]


# ======================================================================================================================
# schema drift: the source starts sending a column nobody asked for
# ======================================================================================================================
EXTRA_COLUMNS = ["legacy_flag", "notes", "import_batch", "internal_ref"]


@register("schema_extra_column", "*", "*", "flag", rate=(0.0, 0.0))
def p_schema_extra(fr, n):
    table = fr.choice(list(fr.t)); col = fr.choice(EXTRA_COLUMNS)
    fr.t[table][col] = np.array(["x" if fr.rng.random() < 0.5 else None for _ in range(len(fr.t[table]))], dtype=object)
    return [("schema_extra_column", table, col, len(fr.t[table]))]


# ======================================================================================================================
# runner
# ======================================================================================================================
def inject(tables: dict[str, pd.DataFrame], rng: np.random.Generator, as_of: dt.date, mode: str = "random") -> list[dict]:
    """Add defects in place. mode: 'random' (default) | 'none' (clean extract) | 'all' (every problem type, for tests)."""
    if mode == "none":
        return []
    fr = Frames(tables, rng, as_of)
    rows = {"customers": len(tables["customers"]), "products": len(tables["products"]), "stores": len(tables["stores"]), "sales": len(tables["order_items"])}
    budget = {e: (None if mode == "all" else max(1, int(QUARANTINE_BUDGET_RATE * n))) for e, n in rows.items()}
    probs = list(REGISTRY)
    order = [probs[i] for i in rng.permutation(len(probs))]
    chosen = [p for p in order if mode == "all" or rng.random() < P_ACTIVE]
    if mode != "all":
        rest = [p for p in order if p not in chosen]
        chosen += rest[: max(0, MIN_ACTIVE + 4 - len(chosen))]          # a few spares: some active problems may find no budget left
    truth: list[dict] = []
    active = 0
    for p in chosen:
        if p.rule == "schema_extra_column":
            continue
        n_table = len(tables[p.table])
        if p.kind == "quarantine":
            if budget[p.entity] is None:
                n = int(rng.integers(2, 6))
            else:
                cap = min(budget[p.entity], max(2, int(0.003 * rows[p.entity])))
                if cap < 1:
                    continue
                n = int(rng.integers(1, cap + 1)); budget[p.entity] -= n
        else:
            n = int(rng.integers(2, 6)) if mode == "all" else max(1, int(round(float(rng.uniform(*p.rate)) * n_table)))
        for rule, table, column, count in p.fn(fr, n):
            if count:
                truth.append({"rule": rule, "table": table, "column": column, "rows": int(count), "kind": p.kind})
        active += 1
        if mode != "all" and active >= MIN_ACTIVE + int(rng.integers(0, 12)):
            break
    if mode == "all" or rng.random() < 0.35:
        for rule, table, column, count in REGISTRY[[q.rule for q in REGISTRY].index("schema_extra_column")].fn(fr, 1):
            truth.append({"rule": rule, "table": table, "column": column, "rows": int(count), "kind": "flag"})
    return truth
