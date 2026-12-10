"""
The mimicked source-system database: it keeps a persistent, clean, operational state (customers, addresses, products,
stores, orders, order lines) and moves it forward one business day at a time.  An extract is a full snapshot of that state
rendered the way a source system would export it (text values, mixed date formats ...).  Defects are added to the extract
by problems.py - never to the state - so the source stays internally consistent from one day to the next.
"""
from __future__ import annotations

import datetime as dt
import json
import unicodedata
from pathlib import Path

import numpy as np
import pandas as pd

from . import schema as S

STATE_FILES = ["customers", "addresses", "products", "stores", "orders", "items"]
WEEKDAY_FACTOR = np.array([1.00, 0.95, 0.95, 1.00, 1.15, 1.25, 0.90])
WEEKDAY_FACTOR = WEEKDAY_FACTOR / WEEKDAY_FACTOR.mean()


def _ascii(s: str) -> str:
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode()
    return "".join(ch for ch in s.lower() if ch.isalnum())


_ASCII = {n: _ascii(n) or "x" for n in S.FIRST_NAMES + S.LAST_NAMES}


class SourceDB:
    """Persistent state in `state_dir` (parquet + meta.json)."""

    def __init__(self, state_dir: str | Path):
        self.dir = Path(state_dir)
        self.meta: dict = {}
        self.t: dict[str, pd.DataFrame] = {}

    # ------------------------------------------------------------------ persistence
    def exists(self) -> bool:
        return (self.dir / "meta.json").exists() and all((self.dir / f"{f}.parquet").exists() for f in STATE_FILES)

    def load(self):
        self.meta = json.loads((self.dir / "meta.json").read_text())
        self.t = {f: pd.read_parquet(self.dir / f"{f}.parquet") for f in STATE_FILES}

    def save(self):
        self.dir.mkdir(parents=True, exist_ok=True)
        for f, df in self.t.items():
            df.to_parquet(self.dir / f"{f}.parquet", index=False)
        (self.dir / "meta.json").write_text(json.dumps(self.meta, indent=2, default=str))

    # ------------------------------------------------------------------ evolution
    def ensure(self, as_of: dt.date, *, customers: int, orders: int, products: int, history_days: int, seed: int):
        """Create the world on first use, then add every business day up to (and including) as_of - 1."""
        if self.exists():
            self.load()
        else:
            self._init(as_of, customers, orders, products, history_days, seed)
        last = dt.date.fromisoformat(self.meta["last_order_date"])
        first_new = last + dt.timedelta(days=1)
        last_new = as_of - dt.timedelta(days=1)
        if last_new >= first_new:
            days = pd.date_range(first_new, last_new, freq="D")
            rng = np.random.default_rng([self.meta["seed"], as_of.toordinal()])
            self._add_days(rng, days)
        self.meta["as_of_last_extract"] = as_of.isoformat()
        self.save()

    def _init(self, as_of, n_customers, n_orders, n_products, history_days, seed):
        rng = np.random.default_rng(seed)
        history_days = max(2, int(history_days))
        self.meta = {"seed": int(seed), "created_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                     "orders_per_day": n_orders / history_days, "customers_per_day": max(1.0, n_customers / 2500.0),
                     "next_customer_id": 1, "next_order_no": 1, "next_item_id": 1, "history_days": history_days}
        # products and stores are reference data: created once
        self.t["products"] = self._make_products(rng, n_products, as_of)
        self.t["stores"] = self._make_stores(rng, as_of)
        created = (np.datetime64(as_of, "D") - rng.integers(1, 2500, n_customers).astype("timedelta64[D]"))
        created = np.sort(created)
        created[0] = min(created[0], np.datetime64(as_of, "D") - np.timedelta64(history_days + 30, "D"))   # someone exists before the first order
        cust, addr = self._make_customers(rng, n_customers, created)
        self.t["customers"], self.t["addresses"] = cust, addr
        self.t["orders"] = pd.DataFrame({"order_id": pd.Series(dtype=str), "customer_id": pd.Series(dtype="int64"), "store_id": pd.Series(dtype="int64"),
                                         "order_date": pd.Series(dtype="datetime64[ns]"), "sales_channel": pd.Series(dtype=str),
                                         "payment_method": pd.Series(dtype=str), "currency": pd.Series(dtype=str), "ship_state": pd.Series(dtype=str)})
        self.t["items"] = pd.DataFrame({"order_item_id": pd.Series(dtype="int64"), "order_id": pd.Series(dtype=str), "line_number": pd.Series(dtype="int64"),
                                        "product_id": pd.Series(dtype="int64"), "quantity": pd.Series(dtype="int64"), "unit_price": pd.Series(dtype=float),
                                        "discount_pct": pd.Series(dtype=float), "line_total": pd.Series(dtype=float)})
        days = pd.date_range(as_of - dt.timedelta(days=history_days), as_of - dt.timedelta(days=1), freq="D")
        self._add_days(rng, days, new_customers=False)
        self.meta["last_order_date"] = str(days[-1].date())

    def _add_days(self, rng, days: pd.DatetimeIndex, new_customers: bool = True):
        m = self.meta
        if new_customers:
            counts = rng.poisson(m["customers_per_day"], len(days))
            if counts.sum():
                created = np.repeat(days.values.astype("datetime64[D]"), counts)
                cust, addr = self._make_customers(rng, int(counts.sum()), created, first_id=m["next_customer_id"])
                self.t["customers"] = pd.concat([self.t["customers"], cust], ignore_index=True)
                self.t["addresses"] = pd.concat([self.t["addresses"], addr], ignore_index=True)
        # customers sorted by creation date -> every order is placed by someone who already existed
        cu = self.t["customers"].sort_values("created_date", kind="stable")
        created_sorted = cu["created_date"].to_numpy(dtype="datetime64[D]")
        ids_sorted = cu["customer_id"].to_numpy()
        n_per_day = rng.poisson(m["orders_per_day"] * WEEKDAY_FACTOR[days.dayofweek.to_numpy()])
        n = int(n_per_day.sum())
        if n == 0:
            m["last_order_date"] = str(days[-1].date()); return
        dates = np.repeat(days.values.astype("datetime64[D]"), n_per_day)
        k = np.maximum(np.searchsorted(created_sorted, dates, side="right"), 1)
        cust_id = ids_sorted[(rng.random(n) * k).astype(np.int64)]
        stores = self.t["stores"]
        store_idx = rng.integers(0, len(stores), n)
        store_id = stores["store_id"].to_numpy()[store_idx]
        ship_state = stores["state_code"].to_numpy()[store_idx]
        order_no = np.arange(m["next_order_no"], m["next_order_no"] + n)
        order_id = np.char.add("ORD-", np.char.zfill(order_no.astype(str), 9))
        orders = pd.DataFrame({
            "order_id": order_id, "customer_id": cust_id.astype("int64"), "store_id": store_id.astype("int64"), "order_date": pd.to_datetime(dates),
            "sales_channel": rng.choice(S.SALES_CHANNELS, n, p=[.35, .50, .15]), "payment_method": rng.choice(S.PAYMENT_METHODS, n),
            "currency": "USD", "ship_state": ship_state})
        n_lines = rng.choice([1, 2, 3], n, p=[.65, .25, .10])
        total = int(n_lines.sum())
        rep = np.repeat(np.arange(n), n_lines)
        line_no = np.arange(total) - np.repeat(np.cumsum(n_lines) - n_lines, n_lines) + 1
        prod = self.t["products"]
        price_of = np.zeros(int(prod["product_id"].max()) + 1)
        price_of[prod["product_id"].to_numpy()] = prod["list_price"].to_numpy()
        pid = rng.choice(prod["product_id"].to_numpy(), total)
        qty = rng.choice([1, 2, 3], total, p=[.91, .08, .01])
        unit = np.round(price_of[pid], 2)
        disc = rng.choice([0.0, .03, .05, .10, .15], total, p=[.55, .15, .15, .10, .05])
        items = pd.DataFrame({
            "order_item_id": np.arange(m["next_item_id"], m["next_item_id"] + total, dtype="int64"), "order_id": order_id[rep],
            "line_number": line_no.astype("int64"), "product_id": pid.astype("int64"), "quantity": qty.astype("int64"),
            "unit_price": unit, "discount_pct": disc, "line_total": np.round(qty * unit * (1 - disc), 2)})
        self.t["orders"] = pd.concat([self.t["orders"], orders], ignore_index=True)
        self.t["items"] = pd.concat([self.t["items"], items], ignore_index=True)
        m["next_order_no"] += n
        m["next_item_id"] += total
        m["last_order_date"] = str(days[-1].date())

    # ------------------------------------------------------------------ generators for master data
    def _make_products(self, rng, n, as_of):
        codes = list(S.CATEGORIES)
        prefix = rng.choice(codes, n)
        low = np.array([S.CATEGORIES[p][2] for p in prefix], float)
        high = np.array([S.CATEGORIES[p][3] for p in prefix], float)
        ids = np.arange(1, n + 1)
        return pd.DataFrame({
            "product_id": ids, "sku": [f"{p}-{i:03d}" for p, i in zip(prefix, ids)],
            "product_name": [f"CyberLife {p} Series {i:03d}" for p, i in zip(prefix, ids)], "category_code": prefix,
            "description": [S.CATEGORIES[p][1] for p in prefix], "list_price": np.round(rng.uniform(low, high), 2),
            "launch_date": pd.to_datetime(np.datetime64(as_of, "D") - rng.integers(30, 3650, n).astype("timedelta64[D]")),
            "is_active": rng.random(n) < 0.92})

    def _make_stores(self, rng, as_of):
        rows, sid = [], 1
        for state, (lat, lon) in S.STATE_CENTERS.items():
            for j in range(int(rng.integers(1, 6))):
                rows.append({"store_id": sid, "store_code": f"CL-{state}-{j + 1:02d}", "store_name": f"CyberLife {state} {j + 1}", "state_code": state,
                             "latitude": round(lat + float(rng.uniform(-0.8, 0.8)), 5), "longitude": round(lon + float(rng.uniform(-0.8, 0.8)), 5),
                             "store_type": str(rng.choice(S.STORE_TYPES)), "open_date": pd.Timestamp(as_of) - pd.Timedelta(days=int(rng.integers(60, 3000)))})
                sid += 1
        return pd.DataFrame(rows)

    def _make_customers(self, rng, n, created: np.ndarray, first_id: int | None = None):
        first_id = first_id or self.meta["next_customer_id"]
        ids = np.arange(first_id, first_id + n)
        fn, ln = rng.choice(S.FIRST_NAMES, n), rng.choice(S.LAST_NAMES, n)
        dom = rng.choice(S.EMAIL_DOMAINS, n)
        email = [f"{_ASCII[a]}.{_ASCII[b]}{i}@{d}" for a, b, i, d in zip(fn, ln, ids, dom)]
        area, exch, line = rng.integers(201, 990, n), rng.integers(200, 990, n), rng.integers(0, 10000, n)
        style = rng.integers(0, 4, n)
        fmts = ["({a}) {e}-{l:04d}", "{a}-{e}-{l:04d}", "{a}.{e}.{l:04d}", "+1 {a} {e} {l:04d}"]
        phone = [fmts[s].format(a=a, e=e, l=l) for s, a, e, l in zip(style, area, exch, line)]
        age_at_creation = rng.integers(19, 73, n)                              # still 19..79 years old for the next ~7 years
        birth = created - (age_at_creation * 365.25 + rng.integers(0, 365, n)).astype("timedelta64[D]")
        cust = pd.DataFrame({
            "customer_id": ids.astype("int64"), "customer_code": [f"CUST-{i:07d}" for i in ids], "first_name": fn, "last_name": ln, "email": email,
            "phone": phone, "birth_date": pd.to_datetime(birth), "customer_type": rng.choice(S.CUSTOMER_TYPES, n, p=[.82, .18]),
            "created_date": pd.to_datetime(created)})
        # addresses: 1-3 per customer, first one is the primary
        na = rng.choice([1, 2, 3], n, p=[.70, .22, .08])
        cid = np.repeat(ids, na)
        addr_no = np.arange(len(cid)) - np.repeat(np.cumsum(na) - na, na) + 1
        anchor = np.repeat(rng.integers(0, len(S.CITY_ANCHORS), n), na)
        a_lat = np.array([S.CITY_ANCHORS[i][2] for i in anchor]); a_lon = np.array([S.CITY_ANCHORS[i][3] for i in anchor])
        m = len(cid)
        lat = np.clip(a_lat + rng.uniform(-0.18, 0.18, m), 24.5, 49.3)
        lon = np.clip(a_lon + rng.uniform(-0.22, 0.22, m), -124.7, -66.9)
        line2 = rng.random(m) < 0.25
        l2 = [rng.choice(S.LINE2).format(n=int(rng.integers(1, 400))) if f else "" for f in line2]
        l1 = [f"{int(a)} {s} {x}" for a, s, x in zip(rng.integers(1, 9999, m), rng.choice(S.STREETS, m), rng.choice(S.STREET_SUFFIXES, m))]
        addr = pd.DataFrame({
            "address_id": [f"customer_{c}-address_{a}" for c, a in zip(cid, addr_no)], "customer_id": cid.astype("int64"), "address_line1": l1,
            "address_line2": l2, "postal_code": [f"{int(z):05d}" for z in rng.integers(1000, 99999, m)], "latitude": np.round(lat, 6),
            "longitude": np.round(lon, 6), "is_primary": addr_no == 1})
        self.meta["next_customer_id"] = int(first_id + n)
        return cust, addr


# ====================================================================================================================
# rendering a snapshot as an export (everything becomes text, as in a flat-file extract)
# ====================================================================================================================
def _fmt_float(s: pd.Series, digits: int) -> pd.Series:
    return s.map(lambda v: f"{v:.{digits}f}")


def render_extract(db: SourceDB, as_of: dt.date, rng: np.random.Generator) -> dict[str, pd.DataFrame]:
    """Full snapshot of the source as string DataFrames, columns exactly as published in schema.COLUMNS."""
    t = db.t
    # ---- customers (birth dates are exported in a mix of formats: that is how this source behaves)
    c = t["customers"].copy()
    fmt_idx = rng.choice(len(S.BIRTH_FORMATS), len(c), p=np.array(S.BIRTH_FORMAT_WEIGHTS) / sum(S.BIRTH_FORMAT_WEIGHTS))
    bd = pd.Series([""] * len(c), index=c.index, dtype=object)
    for i, f in enumerate(S.BIRTH_FORMATS):
        mask = fmt_idx == i
        if mask.any():
            bd[mask] = c.loc[mask, "birth_date"].dt.strftime(f)
    customers = pd.DataFrame({
        "customer_id": c["customer_id"].astype(str), "customer_code": c["customer_code"], "first_name": c["first_name"], "last_name": c["last_name"],
        "email": c["email"], "phone": c["phone"], "birth_date": bd, "customer_type": c["customer_type"],
        "created_date": c["created_date"].dt.strftime("%Y-%m-%d")})
    a = t["addresses"]
    addresses = pd.DataFrame({
        "address_id": a["address_id"], "customer_id": a["customer_id"].astype(str), "address_line1": a["address_line1"], "address_line2": a["address_line2"],
        "postal_code": a["postal_code"], "latitude": _fmt_float(a["latitude"], 6), "longitude": _fmt_float(a["longitude"], 6),
        "is_primary": a["is_primary"].map({True: "true", False: "false"})})
    categories = pd.DataFrame([{"category_code": k, "category_name": v[0], "description": v[1]} for k, v in S.CATEGORIES.items()])
    p = t["products"]
    products = pd.DataFrame({
        "product_id": p["product_id"].astype(str), "sku": p["sku"], "product_name": p["product_name"], "category_code": p["category_code"],
        "description": p["description"], "list_price": _fmt_float(p["list_price"], 2), "launch_date": p["launch_date"].dt.strftime("%Y-%m-%d"),
        "is_active": p["is_active"].map({True: "true", False: "false"})})
    st = t["stores"]
    stores = pd.DataFrame({
        "store_id": st["store_id"].astype(str), "store_code": st["store_code"], "store_name": st["store_name"], "state_code": st["state_code"],
        "latitude": _fmt_float(st["latitude"], 5), "longitude": _fmt_float(st["longitude"], 5), "store_type": st["store_type"],
        "open_date": st["open_date"].dt.strftime("%Y-%m-%d")})
    o = t["orders"]
    orders = pd.DataFrame({
        "order_id": o["order_id"], "customer_id": o["customer_id"].astype(str), "store_id": o["store_id"].astype(str),
        "order_date": o["order_date"].dt.strftime("%Y-%m-%d"), "sales_channel": o["sales_channel"], "payment_method": o["payment_method"],
        "currency": o["currency"], "ship_state": o["ship_state"]})
    i = t["items"]
    items = pd.DataFrame({
        "order_item_id": i["order_item_id"].astype(str), "order_id": i["order_id"], "line_number": i["line_number"].astype(str),
        "product_id": i["product_id"].astype(str), "quantity": i["quantity"].astype(str), "unit_price": _fmt_float(i["unit_price"], 2),
        "discount_pct": _fmt_float(i["discount_pct"], 2), "line_total": _fmt_float(i["line_total"], 2)})
    frames = {"customers": customers, "customer_addresses": addresses, "product_categories": categories, "products": products,
              "stores": stores, "orders": orders, "order_items": items}
    for k, df in frames.items():
        frames[k] = df.reset_index(drop=True).astype(object)
        assert list(frames[k].columns) == S.COLUMNS[k], k
    return frames
