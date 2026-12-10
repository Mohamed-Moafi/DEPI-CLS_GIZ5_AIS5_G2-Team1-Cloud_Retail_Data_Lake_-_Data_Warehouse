"""
CyberLife pipeline - runs notebooks 00-07 in order with papermill, orchestrated by Prefect.

Put this file in the SAME folder as the notebooks, cyberlife_common.py, cyberlife_ingest.py, cyberlife_profile.py and source_system/.

  python pipeline.py                      # start the scheduler/worker: keeps running, accepts "Run" clicks in the UI
  python pipeline.py --once               # run the whole pipeline once, right now, on the newest batch in landing, and exit
  python pipeline.py --once --generate-source   # first ask the source system for a fresh extract, then run everything
  python pipeline.py --once --start-at 05 # resume from a step (e.g. after fixing a failure)
  python pipeline.py --once --start-at 00 --stop-after 03-G1
  python pipeline.py --once --batch-id 20261210T070000Z   # process a specific batch instead of the newest one

Optional environment variables (shell or .env):
  PIPELINE_CRON            cron string for the schedule, e.g. "0 10 * * *" (evaluated in UTC). Empty = manual runs only.
  PIPELINE_KERNEL          Jupyter kernel name used to run the notebooks (default "python3").
  PIPELINE_SKIP_WAREHOUSE  1 = skip steps 06, 03-G3, 07 (they need the Synapse dedicated SQL pool). Default: skipped automatically
                           when CYBERLIFE_STORAGE_MODE=localfs, because a local folder has no warehouse.

Every notebook runs in its own kernel; a failing notebook (including a failed quality gate, which raises) fails
its Prefect task and stops the flow, so later steps never start. Executed copies of each notebook, with outputs
and the failing cell highlighted, are saved to runs/<UTC timestamp>/.
"""
import argparse
import datetime as dt
import os
import sys
from pathlib import Path
from typing import Optional

import papermill as pm
from prefect import flow, get_run_logger, task

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cyberlife_common as cc          # noqa: E402  (only used to read .env; notebooks run in their own kernels)
cc.load_dotenv()

NB_DIR = Path(__file__).resolve().parent
RUNS_DIR = NB_DIR / "runs"
KERNEL = os.environ.get("PIPELINE_KERNEL", "python3")

# (step id, notebook file without .ipynb, data-quality layer for notebook 03 or None)
STEPS = [
    ("00",    "00_connection_check",          None),
    ("00b",   "00b_step_ingest_profile",       None),
    ("01",    "01_dimensional_model_design",  None),
    ("02",    "02_raw_to_processed_cleaning", None),
    ("03-G1", "03_data_quality_checks",       "processed"),
    ("04",    "04_dim_date",                  None),
    ("05",    "05_processed_to_curated",      None),
    ("03-G2", "03_data_quality_checks",       "curated"),
    ("06",    "06_warehouse_ddl_and_load",    None),
    ("03-G3", "03_data_quality_checks",       "warehouse"),
    ("07",    "07_business_insights_and_erd", None),
]
STEP_IDS = [s[0] for s in STEPS]
WAREHOUSE_STEPS = {"06", "03-G3", "07"}          # need the dedicated SQL pool (Azure)


def skip_warehouse_default() -> bool:
    flag = os.environ.get("PIPELINE_SKIP_WAREHOUSE")
    if flag is not None and flag != "":
        return flag == "1"
    return os.environ.get("CYBERLIFE_STORAGE_MODE", "adls") == "localfs"


@task(task_run_name="source-system extract", retries=0)
def generate_source_batch() -> str:
    """Ask the (mimicked) source system for a fresh extract; it lands in landing/ exactly as a scheduled one would."""
    log = get_run_logger()
    from source_system import api
    control = api.run_extraction()
    log.info(f"source system delivered batch {control['batch_id']}: {sum(control['rows'].values()):,} rows")
    return control["batch_id"]


@task(task_run_name="{step_id} {notebook}", retries=0)
def run_notebook(step_id: str, notebook: str, layer: Optional[str], out_dir: str) -> str:
    log = get_run_logger()
    src = NB_DIR / f"{notebook}.ipynb"
    if not src.exists():
        raise FileNotFoundError(f"notebook not found: {src}")
    dst = Path(out_dir) / f"{step_id}_{notebook}.ipynb"

    # the kernel inherits this process's environment; notebook 03 reads CYBERLIFE_DQ_LAYER from it
    previous = os.environ.get("CYBERLIFE_DQ_LAYER")
    if layer:
        os.environ["CYBERLIFE_DQ_LAYER"] = layer
    log.info(f"running {src.name}" + (f" (layer={layer})" if layer else ""))
    try:
        pm.execute_notebook(str(src), str(dst), cwd=str(NB_DIR), kernel_name=KERNEL,
                            log_output=True, progress_bar=False)
    except pm.PapermillExecutionError as e:
        log.error(f"{src.name} failed in cell {e.exec_count}: {e.ename}: {str(e.evalue)[:500]}")
        log.error(f"executed copy with the error saved to {dst}")
        raise
    finally:
        if layer:
            if previous is None:
                os.environ.pop("CYBERLIFE_DQ_LAYER", None)
            else:
                os.environ["CYBERLIFE_DQ_LAYER"] = previous
    log.info(f"{src.name} finished; executed copy: {dst}")
    return str(dst)


@flow(name="cyberlife-pipeline", log_prints=True)
def cyberlife_pipeline(start_at: str = "00", stop_after: Optional[str] = None, generate_source: bool = False,
                       batch_id: Optional[str] = None, skip_warehouse: Optional[bool] = None):
    """Run the notebooks sequentially. start_at / stop_after take a step id: 00 01 02 03-G1 04 05 03-G2 06 03-G3 07."""
    if start_at not in STEP_IDS or (stop_after is not None and stop_after not in STEP_IDS):
        raise ValueError(f"step ids must be one of {STEP_IDS}; got start_at={start_at!r}, stop_after={stop_after!r}")
    if skip_warehouse is None:
        skip_warehouse = skip_warehouse_default()
    if generate_source:
        batch_id = generate_source_batch()
    if batch_id:
        os.environ["CYBERLIFE_BATCH_ID"] = batch_id          # notebook 00b picks this batch (the kernels inherit our environment)
    first = STEP_IDS.index(start_at)
    last = STEP_IDS.index(stop_after) if stop_after else len(STEPS) - 1
    if last < first:
        raise ValueError(f"stop_after {stop_after!r} comes before start_at {start_at!r}")

    out_dir = RUNS_DIR / dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"running steps {STEP_IDS[first]} .. {STEP_IDS[last]}; executed notebooks -> {out_dir}")
    for step_id, notebook, layer in STEPS[first:last + 1]:
        if skip_warehouse and step_id in WAREHOUSE_STEPS:
            print(f"skipping {step_id} {notebook}: it needs the Synapse dedicated SQL pool (set PIPELINE_SKIP_WAREHOUSE=0 to run it)")
            continue
        run_notebook(step_id, notebook, layer, str(out_dir))   # blocks; an exception stops the flow here
    print("pipeline finished")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="CyberLife pipeline (papermill + Prefect)")
    ap.add_argument("--once", action="store_true", help="run once now and exit instead of serving the schedule")
    ap.add_argument("--start-at", default="00", choices=STEP_IDS)
    ap.add_argument("--stop-after", default=None, choices=STEP_IDS)
    ap.add_argument("--generate-source", action="store_true", help="ask the source system for a fresh extract before running")
    ap.add_argument("--batch-id", default=None, help="process this landing batch instead of the newest one")
    ap.add_argument("--skip-warehouse", dest="skip_warehouse", action="store_true", default=None, help="skip steps 06, 03-G3 and 07")
    ap.add_argument("--with-warehouse", dest="skip_warehouse", action="store_false", help="force steps 06, 03-G3 and 07 even in localfs mode")
    args = ap.parse_args()
    if args.once:
        cyberlife_pipeline(start_at=args.start_at, stop_after=args.stop_after, generate_source=args.generate_source,
                           batch_id=args.batch_id, skip_warehouse=args.skip_warehouse)
    else:
        cron = os.environ.get("PIPELINE_CRON") or None
        cyberlife_pipeline.serve(name="cyberlife-local", cron=cron)
