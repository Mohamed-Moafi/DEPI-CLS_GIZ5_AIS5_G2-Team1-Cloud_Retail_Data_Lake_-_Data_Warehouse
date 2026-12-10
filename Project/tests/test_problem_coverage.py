"""
Proves that the ingestion profile catches every defect the source system can inject.

  python -m pytest tests/test_problem_coverage.py -s          (or: python tests/test_problem_coverage.py)

 1. 'all' mode  : every defect type is injected; each must show up in the profile with affected_rows >= injected rows.
 2. random mode : several different random extracts; same check, and the extracts must differ from each other.
 3. clean mode  : an extract without injected defects must produce only the baseline findings (no false alarms).
 4. contract    : the source schema and the pipeline's SOURCE contract agree; the control file carries no defect information.
The ground truth exists only in memory inside this test - the source never writes it anywhere.
"""
import datetime as dt
import json
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

TMP = tempfile.mkdtemp(prefix="cyberlife_test_")
os.environ.update({"CYBERLIFE_STORAGE_MODE": "localfs", "CYBERLIFE_LOCAL_FS_BASE": TMP, "AZURE_CONTAINER": "lake", "CYBERLIFE_ENV": "local",
                   "CYBERLIFE_DOTENV": os.path.join(TMP, "none.env"), "SPARK_DRIVER_MEMORY": "2g"})

import cyberlife_common as cc                       # noqa: E402
from cyberlife_common import connect                # noqa: E402
import cyberlife_ingest as ing                      # noqa: E402
import cyberlife_profile as prof                    # noqa: E402
from source_system import api, schema               # noqa: E402

SMALL = {"customers": 4000, "orders": 15000, "products": 200, "history_days": 150}
_ctx = None


def ctx():
    global _ctx
    if _ctx is None:
        _ctx = connect(spark=True, sql=False, probe=False)
    return _ctx


def _extract(mode, seed=None, state=None):
    cfg = {**SMALL, "problems": mode, "state_dir": state or tempfile.mkdtemp(dir=TMP), "seed": seed, "tz": "UTC"}
    control, truth = api.run_extraction(cfg, return_truth=True)
    return control, truth


def _profile(batch_id):
    c = ctx()
    manifest = ing.ingest_batch(c, batch_id)
    raw = ing.load_raw(c, manifest)
    return prof.profile(c.spark, raw, dt.date.fromisoformat(manifest["as_of_date"]))


def _coverage(res, truth):
    """every injected (rule, table, column) must be reported with at least the injected number of rows"""
    missing = []
    agg = {}
    for t in truth:
        k = (t["rule"], t["table"], t["column"]); agg[k] = agg.get(k, 0) + t["rows"]
    for (rule, table, column), rows in sorted(agg.items()):
        found = [i for i in res.issues if i["rule"] == rule and i["table"] == table and i["column"] == column]
        got = sum(i["affected_rows"] for i in found)
        if rule == "state_counts":
            ok = got >= 1
        else:
            ok = got >= rows
        if not ok:
            missing.append(f"{rule} {table}.{column}: injected {rows}, profile reports {got}")
    return agg, missing


def test_contract_matches_source():
    assert list(cc.SOURCE) == list(schema.ENTITY_FORMAT)
    for e, spec in cc.SOURCE.items():
        assert spec["cols"] == schema.COLUMNS[e], e
        assert spec["fmt"] == schema.ENTITY_FORMAT[e], e


def test_all_problem_types_are_caught():
    control, truth = _extract("all", seed=11)
    agg, missing = _coverage(_profile(control["batch_id"]), truth)
    rules_injected = {k[0] for k in agg}
    from source_system.problems import REGISTRY
    assert rules_injected == {p.rule for p in REGISTRY}, "'all' mode must inject every registered rule"
    assert not missing, "defects not caught by the profile:\n  " + "\n  ".join(missing)
    print(f"\nall mode: {len(agg)} (rule, table, column) defect types injected, all caught")
    keys = {(p.rule, p.table, p.column) for p in REGISTRY}
    assert {k[0] for k in agg} <= set(prof.RULES), "a registered defect has no rule in cyberlife_profile.RULES"
    # control file must not describe defects
    text = json.dumps(control).lower()
    for word in ("problem", "defect", "injected", "dirty", "corrupt"):
        assert word not in text, f"control file mentions '{word}'"


def test_random_runs_differ_and_are_caught():
    state = tempfile.mkdtemp(dir=TMP)
    seen = []
    for i in range(3):
        control, truth = _extract("random", state=state)
        agg, missing = _coverage(_profile(control["batch_id"]), truth)
        assert len(agg) >= 6, "a random run should contain several defect types"
        assert not missing, "defects not caught by the profile:\n  " + "\n  ".join(missing)
        seen.append(frozenset(agg))
        print(f"\nrandom run {i + 1}: {len(agg)} defect types, all caught")
    assert len(set(seen)) > 1, "random runs produced identical defect sets"


def test_clean_extract_has_only_baseline_findings():
    control, truth = _extract("none", seed=5)
    assert truth == []
    res = _profile(control["batch_id"])
    allowed = {"bd_ambiguous", "cust_geo"}               # baseline quirks of the source: mixed birth-date formats, border-city coordinates
    extra = [(i["rule"], i["table"], i["column"], i["affected_rows"]) for i in res.issues if i["rule"] not in allowed]
    assert not extra, f"false alarms on a clean extract: {extra}"


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            print(f"== {name}"); fn()
    print("\nALL OK")
    if _ctx: _ctx.close()
