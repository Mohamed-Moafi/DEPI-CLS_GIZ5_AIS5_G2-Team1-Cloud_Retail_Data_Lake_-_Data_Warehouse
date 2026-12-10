# CyberLife data lake + warehouse pipeline

source system (API mimic) -> `landing/` -> 00b ingest + PySpark profile -> `raw/` -> 02 clean -> `processed/` -> 05 star schema -> `curated/` -> `warehouse` (Synapse)

## Run with Docker
```
cp .env.example .env
docker compose build
docker compose run --rm source-api now                      # one extract into lake_local/<container>/landing
docker compose run --rm pipeline                            # 00 -> 03-G2 on the newest batch (warehouse steps need Azure)
docker compose up -d source-api                             # or: keep the source running, one extract daily at 09:00
curl localhost:8000/status ; curl -X POST localhost:8000/extract
```
Everything in one go: `docker compose run --rm pipeline python pipeline.py --once --generate-source`.
Executed notebooks (with outputs) are in `runs/<timestamp>/`; reports (incl. `ingest_profile_*.html`) in `lake_local/<container>/reports/`.

## Run without Docker
`pip install -r requirements.txt` (Java 17+ needed), copy `.env.example` to `.env`, then `python -m source_system.api now` and `python pipeline.py --once`.

## The source system
Normalized ERP tables (customers, customer_addresses, product_categories, products, stores, orders, order_items) in CSV/JSON/Excel. Each extract is a full snapshot; the source's state advances one business day per extract. Every extract gets a **different random set of defects** (~57 types, at least 10 per run); nothing records where they are. `00b` finds them (`reports/ingest_profile_<run>.html`, `issue_report_<run>.csv`).

## Tests
`python -m pytest tests -s` proves that every injectable defect is caught by the profile, that runs differ, and that a clean extract has no false alarms.

## Notes
- No `raw_parquet` zone and no serverless SQL: raw is profiled in memory with PySpark. Parquet starts at `processed/`.
- Gate G1 blocks above 1% quarantined rows per entity; the source caps blocking defects at 0.8%.
- Docker image was written but not built in my environment; the Python code and notebooks were tested natively in localfs mode. ADLS mode and notebooks 06/07/G3 were not run against the new schema.
