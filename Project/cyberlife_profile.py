# -*- coding: utf-8 -*-
"""
cyberlife_profile.py - the ingestion profile: PySpark, in memory, straight on the raw source files (no intermediate copy).

Every defect type that the source system can inject (source_system/problems.py) has a rule here, plus baseline rules for the
quirks the source always has (mixed birth-date formats, border-adjacent coordinates).  Rules only REPORT; they never change data.
Cleaning / quarantining is notebook 02, and the gates in notebook 03 decide whether the run may continue.

    res = profile(spark, raw, as_of)      # raw = {entity: Spark DataFrame with every column as string}
    res.issues        -> list of findings   (table, column, rule, severity, affected_rows, pct, description, action)
    res.columns       -> pandas DataFrame   column profile per table
    res.tables        -> pandas DataFrame   one row per table
"""
from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass, field

import pandas as pd

from cyberlife_common import SOURCE, MAINLAND, PREFIX_CATEGORY, DOMAINS, sp_iso_date, sp_strip, log

US_LAT, US_LON = (24.0, 50.0), (-125.0, -66.0)
EMAIL_RE = r"^[^\s@]+@[^\s@]+\.[^\s@]+$"
NAME_BAD_RE = "[^A-Za-z\u00C0-\u00FF'\u2019 .\\-]"
ADDR_ID_RE = r"^customer_\d+-address_\d+$"
SKU_RE = r"^[A-Z]{2}-\d{3}$"
ZIP_RE = r"^\d{5}(-\d{4})?$"

# rule key -> (severity, what it means, what the pipeline does about it)
RULES = {
    "dup_surrogate":        ("Critical", "primary key value occurs more than once", "02 quarantines the later copies"),
    "dup_natural":          ("Critical", "business key (code / sku / store code) occurs more than once", "02 quarantines the later copies"),
    "missing_required":     ("Critical", "required key or foreign key is empty", "02 quarantines the row"),
    "grain_dup":            ("Critical", "same order_id + line_number appears more than once", "02 quarantines the later copies"),
    "fk_orphan":            ("High",     "foreign key points at a parent row that does not exist", "kept; fact rows point at the Unknown member (05) - order lines without an order header are quarantined"),
    "measure_bad":          ("Critical", "quantity / price / amount empty, not numeric or not allowed", "02 quarantines the row"),
    "discount_bad":         ("Critical", "discount outside 0..1 or not numeric", "02 quarantines the row"),
    "amount_mismatch":      ("Critical", "line_total does not equal quantity x unit_price x (1 - discount)", "02 quarantines the row"),
    "date_bad":             ("High",     "date is empty or cannot be parsed", "02 sets it NULL (quarantines the row where the date is required)"),
    "date_future":          ("High",     "date is after the extract date", "02 quarantines the row"),
    "sku_bad":              ("Critical", "SKU does not match AA-999", "02 quarantines the row"),
    "price_bad":            ("Critical", "list price empty, not numeric or <= 0", "02 quarantines the row"),
    "state_bad":            ("High",     "state code is not one of the 48 contiguous states", "02 quarantines the row"),
    "store_coord":          ("High",     "store coordinates missing or outside the contiguous US", "02 quarantines the row"),
    "state_counts":         ("Medium",   "a state has no store, or more than 5 stores", "reported only"),
    "cat_mismatch":         ("Medium",   "category code disagrees with the SKU prefix", "02 derives the category from the SKU prefix and flags the row"),
    "bd_bad":               ("High",     "birth date is empty or cannot be parsed", "02 sets birth_date NULL"),
    "bd_ambiguous":         ("Medium",   "slash date parses as both day/month and month/day with different results", "02 reads it as month/day (first match wins) and counts it"),
    "bd_age":               ("High",     "age outside 18..79", "02 keeps the date and flags age_in_range = false"),
    "email_bad":            ("High",     "e-mail missing or malformed", "02 sets email_status = invalid, keeps the raw value"),
    "email_dup":            ("Medium",   "same e-mail on more than one customer", "reported only"),
    "phone_bad":            ("Medium",   "phone number missing, too short/long or contains text", "kept as delivered"),
    "name_special":         ("Medium",   "name contains characters outside letters, space ' . -", "02 removes them (raw value kept)"),
    "name_ws":              ("Low",      "leading / trailing / repeated whitespace in a name", "02 trims and collapses it"),
    "name_case":            ("Low",      "name is entirely upper or lower case", "02 proper-cases it"),
    "addr_id":              ("Medium",   "address id does not follow customer_<n>-address_<n>", "kept; address chosen by is_primary"),
    "cust_coord":           ("High",     "customer coordinates missing or outside the contiguous US box", "02 flags coord_in_bounds = false"),
    "cust_geo":             ("Medium",   "coordinates are inside the US box but reverse-geocode to another country", "reported (05 geocodes again)"),
    "postal_bad":           ("Medium",   "postal code is not a 5-digit (or ZIP+4) US ZIP", "kept as delivered"),
    "domain_bad":           ("Medium",   "categorical value outside the allowed list (case, spelling, whitespace)", "02 standardises case/spacing, anything else becomes 'Unknown'"),
    "schema_extra_column":  ("Medium",   "source sent a column that is not in the agreed contract", "ignored by 02; ask the source owner"),
}

# the rules that cover each defect type the source can inject; tests/test_problem_coverage.py checks this table stays complete
INJECTABLE_RULES = sorted(RULES)


@dataclass
class ProfileResult:
    issues: list = field(default_factory=list)
    columns: pd.DataFrame = None
    tables: pd.DataFrame = None
    baseline: dict = field(default_factory=dict)

    def find(self, rule, table=None, column=None):
        return [i for i in self.issues if i["rule"] == rule and (table is None or i["table"] == table) and (column is None or i["column"] == column)]


def profile(spark, raw: dict, as_of: dt.date, run_geocode: bool = True) -> ProfileResult:
    from pyspark.sql import functions as F, Window

    res = ProfileResult()
    n_rows = {}

    def S(c):
        return F.coalesce(F.col(c).cast("string"), F.lit(""))

    def T(c):                                   # trimmed text
        return sp_strip(S(c))

    def blank(c):
        return T(c) == ""

    def KEY(c):                                 # integer-like key as text ("12", "12.0" -> "12")
        return F.regexp_replace(T(c), r"\.0+$", "")

    def num(c):                                 # numeric value or NULL
        x = T(c).cast("double")
        return F.when(F.isnan(x), F.lit(None)).otherwise(x)

    def add(table, column, rule, affected, note=""):
        affected = int(affected or 0)
        if affected <= 0:
            return
        sev, desc, action = RULES[rule]
        n = n_rows.get(table) or 1
        res.issues.append({"table": table, "column": column, "rule": rule, "severity": sev, "affected_rows": affected,
                           "pct_of_table": round(100.0 * affected / n, 4), "description": desc + (f" ({note})" if note else ""), "action": action})

    def cnt(df, cond):
        return df.filter(cond).count()

    def dup_rows(df, col):
        nb = df.filter(~blank(col))
        g = nb.groupBy(KEY(col).alias("_k")).count().filter("count > 1")
        return g.agg(F.coalesce(F.sum("count"), F.lit(0))).first()[0]

    def orphans(df, col, parent, pcol):
        keys = parent.select(KEY(pcol).alias("_p")).distinct()
        return df.filter(~blank(col)).select(KEY(col).alias("_k")).join(keys, F.col("_k") == F.col("_p"), "left_anti").count()

    for t, df in raw.items():
        df.cache()
        n_rows[t] = df.count()

    # ---------------------------------------------------------------- schema contract
    for t, df in raw.items():
        extra = [c for c in df.columns if c not in SOURCE[t]["cols"]]
        for c in extra:
            add(t, c, "schema_extra_column", n_rows[t], "column not in the contract")
        missing = [c for c in SOURCE[t]["cols"] if c not in df.columns]
        if missing:
            raise ValueError(f"{t}: contract columns missing from the delivered file: {missing}")

    cu, ad, pr, st, od, it, ca = (raw[k] for k in ("customers", "customer_addresses", "products", "stores", "orders", "order_items", "product_categories"))

    # ================================================================ customers
    add("customers", "customer_id", "dup_surrogate", dup_rows(cu, "customer_id"))
    add("customers", "customer_code", "dup_natural", dup_rows(cu, "customer_code"))
    add("customers", "customer_code", "missing_required", cnt(cu, blank("customer_code")))
    for c in ("first_name", "last_name"):
        add("customers", c, "name_special", cnt(cu, S(c).rlike(NAME_BAD_RE)))
        add("customers", c, "name_ws", cnt(cu, (S(c) != T(c)) | S(c).rlike(r"(?U)\s{2,}")))
        add("customers", c, "name_case", cnt(cu, (F.length(T(c)) > 1) & ((T(c) == F.lower(T(c))) | (T(c) == F.upper(T(c))))))
    add("customers", "email", "email_bad", cnt(cu, ~S("email").rlike(EMAIL_RE)))
    ok_mail = cu.filter(S("email").rlike(EMAIL_RE)).groupBy(F.lower(T("email")).alias("_e")).count().filter("count > 1")
    add("customers", "email", "email_dup", ok_mail.agg(F.coalesce(F.sum("count"), F.lit(0))).first()[0])
    digits = F.length(F.regexp_replace(S("phone"), r"\D", ""))
    add("customers", "phone", "phone_bad", cnt(cu, (~digits.isin(10, 11)) | S("phone").rlike(r"[A-Za-z]")))
    add("customers", "customer_type", "domain_bad", cnt(cu, ~S("customer_type").isin(DOMAINS["customer_type"])))
    add("customers", "created_date", "date_bad", cnt(cu, sp_iso_date(F.col("created_date")).isNull()))

    # ---- birth dates: mixed formats are normal for this source; the rules below separate "unreadable", "ambiguous", "implausible"
    b = T("birth_date")
    asof = F.lit(as_of.isoformat()).cast("date")
    iso = F.when(b.rlike(r"^\d{4}[-/.]\d{1,2}[-/.]\d{1,2}$"), F.coalesce(F.to_date(b, "yyyy-M-d"), F.to_date(b, "yyyy/M/d"), F.to_date(b, "yyyy.M.d")))
    mdy4 = F.when(b.rlike(r"^\d{1,2}/\d{1,2}/\d{4}$"), F.to_date(b, "M/d/yyyy"))
    dmy4 = F.when(b.rlike(r"^\d{1,2}/\d{1,2}/\d{4}$"), F.to_date(b, "d/M/yyyy"))
    dmy4d = F.when(b.rlike(r"^\d{1,2}-\d{1,2}-\d{4}$"), F.to_date(b, "d-M-yyyy"))
    mon = F.when(b.rlike(r"^[A-Za-z]{3} \d{1,2}, \d{4}$"), F.to_date(b, "MMM d, yyyy"))
    yy = b.rlike(r"^\d{1,2}-\d{1,2}-\d{2}$")
    c20 = F.when(yy, F.to_date(F.concat(F.regexp_extract(b, r"^(\d{1,2}-\d{1,2}-)", 1), F.lit("20"), F.regexp_extract(b, r"(\d{2})$", 1)), "M-d-yyyy"))
    c19 = F.when(yy, F.to_date(F.concat(F.regexp_extract(b, r"^(\d{1,2}-\d{1,2}-)", 1), F.lit("19"), F.regexp_extract(b, r"(\d{2})$", 1)), "M-d-yyyy"))
    age = lambda d: F.months_between(asof, d) / 12.0
    in_rng = lambda d: d.isNotNull() & (age(d) >= 18) & (age(d) < 80)
    std = F.coalesce(iso, mdy4, dmy4, dmy4d, mon)
    bd = cu.select(std.alias("std"), c19.alias("c19"), c20.alias("c20"), yy.alias("yy"), mdy4.alias("mdy"), dmy4.alias("dmy"))
    add("customers", "birth_date", "bd_bad", bd.filter(F.col("std").isNull() & F.col("c19").isNull() & F.col("c20").isNull()).count())
    add("customers", "birth_date", "bd_ambiguous", bd.filter(F.col("mdy").isNotNull() & F.col("dmy").isNotNull() & (F.col("mdy") != F.col("dmy"))).count())
    bad_age = bd.filter(((F.col("std").isNotNull() & ~in_rng(F.col("std"))) |
                         (F.col("std").isNull() & F.col("yy") & (F.col("c19").isNotNull() | F.col("c20").isNotNull()) & ~in_rng(F.col("c19")) & ~in_rng(F.col("c20")))))
    add("customers", "birth_date", "bd_age", bad_age.count())

    # ================================================================ customer_addresses
    add("customer_addresses", "address_id", "dup_surrogate", dup_rows(ad, "address_id"))
    add("customer_addresses", "address_id", "addr_id", cnt(ad, ~S("address_id").rlike(ADDR_ID_RE)))
    add("customer_addresses", "customer_id", "fk_orphan", orphans(ad, "customer_id", cu, "customer_id"))
    add("customer_addresses", "customer_id", "missing_required", cnt(ad, blank("customer_id")))
    add("customer_addresses", "postal_code", "postal_bad", cnt(ad, ~T("postal_code").rlike(ZIP_RE)))
    lat, lon = num("latitude"), num("longitude")
    coord_ok = lat.isNotNull() & lon.isNotNull() & lat.between(*US_LAT) & lon.between(*US_LON)
    add("customer_addresses", "latitude/longitude", "cust_coord", cnt(ad, ~F.coalesce(coord_ok, F.lit(False))))
    if run_geocode:
        pts = ad.filter(coord_ok).select(lat.alias("lat"), lon.alias("lon")).toPandas()
        if len(pts):
            import reverse_geocoder as rg
            out = rg.search(list(zip(pts["lat"], pts["lon"])), mode=1, verbose=False)
            non_us = sum(1 for r in out if r["cc"] != "US")
            add("customer_addresses", "latitude/longitude", "cust_geo", non_us, "reverse geocoder resolves the point to another country")

    # ================================================================ products
    add("products", "product_id", "dup_surrogate", dup_rows(pr, "product_id"))
    add("products", "sku", "dup_natural", dup_rows(pr, "sku"))
    add("products", "sku", "sku_bad", cnt(pr, ~T("sku").rlike(SKU_RE)))
    pfx = F.substring(T("sku"), 1, 2)
    add("products", "category_code", "cat_mismatch", cnt(pr, pfx.isin(*PREFIX_CATEGORY) & T("sku").rlike(SKU_RE) & (T("category_code") != pfx)))
    add("products", "category_code", "fk_orphan", orphans(pr, "category_code", ca, "category_code"))
    price = num("list_price")
    add("products", "list_price", "price_bad", cnt(pr, price.isNull() | (price <= 0)))
    add("products", "launch_date", "date_bad", cnt(pr, sp_iso_date(F.col("launch_date")).isNull()))

    # ================================================================ stores
    add("stores", "store_id", "dup_surrogate", dup_rows(st, "store_id"))
    add("stores", "store_code", "dup_natural", dup_rows(st, "store_code"))
    add("stores", "state_code", "state_bad", cnt(st, ~S("state_code").isin(MAINLAND)))
    slat, slon = num("latitude"), num("longitude")
    add("stores", "latitude/longitude", "store_coord", cnt(st, ~F.coalesce(slat.isNotNull() & slon.isNotNull() & slat.between(*US_LAT) & slon.between(*US_LON), F.lit(False))))
    per_state = {r["state_code"]: r["n"] for r in st.filter(S("state_code").isin(MAINLAND)).groupBy("state_code").agg(F.countDistinct(KEY("store_id")).alias("n")).collect()}
    wrong = [s for s in MAINLAND if not 1 <= per_state.get(s, 0) <= 5]
    add("stores", "state_code", "state_counts", len(wrong), "states: " + ", ".join(f"{s}={per_state.get(s, 0)}" for s in wrong))
    add("stores", "open_date", "date_bad", cnt(st, sp_iso_date(F.col("open_date")).isNull()))
    add("stores", "store_type", "domain_bad", cnt(st, ~S("store_type").isin(DOMAINS["store_type"])))

    # ================================================================ orders
    add("orders", "order_id", "dup_surrogate", dup_rows(od, "order_id"))
    add("orders", "customer_id", "missing_required", cnt(od, blank("customer_id")))
    add("orders", "store_id", "missing_required", cnt(od, blank("store_id")))
    add("orders", "customer_id", "fk_orphan", orphans(od, "customer_id", cu, "customer_id"))
    add("orders", "store_id", "fk_orphan", orphans(od, "store_id", st, "store_id"))
    od_date = sp_iso_date(F.col("order_date"))
    add("orders", "order_date", "date_bad", cnt(od, od_date.isNull()))
    add("orders", "order_date", "date_future", cnt(od, od_date > asof))
    for c in ("sales_channel", "payment_method", "currency"):
        add("orders", c, "domain_bad", cnt(od, ~S(c).isin(DOMAINS[c])))

    # ================================================================ order_items
    add("order_items", "order_item_id", "dup_surrogate", dup_rows(it, "order_item_id"))
    grain = it.filter(~blank("order_id")).groupBy(T("order_id").alias("_o"), KEY("line_number").alias("_l")).count().filter("count > 1")
    add("order_items", "order_id + line_number", "grain_dup", grain.agg(F.coalesce(F.sum("count"), F.lit(0))).first()[0])
    add("order_items", "order_id", "missing_required", cnt(it, blank("order_id")))
    add("order_items", "product_id", "missing_required", cnt(it, blank("product_id")))
    add("order_items", "order_id", "fk_orphan", it.filter(~blank("order_id")).select(T("order_id").alias("_k")).join(od.select(T("order_id").alias("_p")).distinct(), F.col("_k") == F.col("_p"), "left_anti").count())
    add("order_items", "product_id", "fk_orphan", orphans(it, "product_id", pr, "product_id"))
    q, up, lt, dc = num("quantity"), num("unit_price"), num("line_total"), num("discount_pct")
    add("order_items", "quantity", "measure_bad", cnt(it, q.isNull() | (q <= 0)))
    add("order_items", "unit_price", "measure_bad", cnt(it, up.isNull() | (up < 0)))
    add("order_items", "line_total", "measure_bad", cnt(it, lt.isNull() | (lt < 0)))
    add("order_items", "discount_pct", "discount_bad", cnt(it, dc.isNull() | ~dc.between(0, 1)))
    ok = q.isNotNull() & (q > 0) & up.isNotNull() & (up >= 0) & lt.isNotNull() & (lt >= 0) & dc.isNotNull() & dc.between(0, 1)
    add("order_items", "line_total", "amount_mismatch", cnt(it, ok & (F.abs(F.round(q * up * (F.lit(1) - dc), 2) - lt) > 0.02)))

    # ---------------------------------------------------------------- column profile + table summary
    rows, tabs = [], []
    for t, df in raw.items():
        n = n_rows[t]
        aggs = []
        for c in df.columns:
            aggs += [F.sum(F.when(blank(c), 1).otherwise(0)).alias(f"{c}__nulls"), F.approx_count_distinct(F.col(c)).alias(f"{c}__nd"), F.min(F.col(c)).alias(f"{c}__min"), F.max(F.col(c)).alias(f"{c}__max")]
        r = df.agg(*aggs).first()
        for c in df.columns:
            rows.append({"table": t, "column": c, "in_contract": c in SOURCE[t]["cols"], "rows": n, "null_or_blank": int(r[f"{c}__nulls"] or 0),
                         "null_pct": round(100.0 * (r[f"{c}__nulls"] or 0) / max(n, 1), 3), "distinct_approx": int(r[f"{c}__nd"] or 0),
                         "min_text": r[f"{c}__min"], "max_text": r[f"{c}__max"]})
        tabs.append({"table": t, "format": SOURCE[t]["fmt"], "rows": n, "columns": len(df.columns), "findings": sum(1 for i in res.issues if i["table"] == t),
                     "rows_affected_max": max([i["affected_rows"] for i in res.issues if i["table"] == t] or [0])})
    res.columns, res.tables = pd.DataFrame(rows), pd.DataFrame(tabs)
    order = {"Critical": 0, "High": 1, "Medium": 2, "Low": 3}
    res.issues.sort(key=lambda i: (order[i["severity"]], i["table"], i["column"], i["rule"]))
    for df in raw.values():
        df.unpersist()
    return res
