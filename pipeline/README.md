# Pipeline Repo

This repo contains the Dagster pipeline for ingestion, cleansing, and serving on Postgres.

## Inputs (simulated Oracle query outputs)

1. `users_data.csv`
2. `cards_data.csv`
3. `transactions_data_quick.csv` (default quick profile)
4. `fraud_labels_quick.csv` (matched to quick transactions)

Full-size alternatives are also available and can be enabled by changing config.

## Run locally

Run all commands below from the repository root.

```bash
docker compose up -d

# optional: regenerate derived source files
python3 pipeline/scripts/generate_fraud_labels_csv.py
python3 pipeline/scripts/create_dev_transactions_sample.py
python3 pipeline/scripts/create_dev_fraud_labels_sample.py
python3 pipeline/scripts/create_quick_dev_sources.py

pip install -e connectors
pip install -e pipeline

pytest pipeline/tests -q

export PIPELINE_CLIENT_CONFIG="$(pwd)/pipeline/configs/client_a.yaml"
dagster dev -m pipeline -p 3000
```

Then open `http://127.0.0.1:3000` and materialize the assets.

## Tests

- `pytest pipeline/tests -q` covers critical utility paths used by the pipeline (column normalization and deterministic row hashing).
- End-to-end behavior is validated by Dagster asset materialization into Postgres (Bronze -> Silver -> Gold).

## Asset layers

- Bronze: `bronze_users`, `bronze_cards`, `bronze_transactions`, `bronze_fraud_labels`
  - stores raw rows + `source_pk` + `row_hash` + `ingested_at`
  - appends only new/changed rows by `(source_pk, row_hash)`
- Silver:
  - normalizes names to snake_case
  - handles nulls (explicit defaults for categorical and numeric fields)
  - deduplicates by business key
  - stamps `pipeline_run_id` and `processed_at`
- Gold:
  - `gold_risk_customer_features`
  - `gold_analytics_monthly`

## Design decisions and tradeoffs

- I used asset-based Dagster orchestration so lineage and dependencies are visible by default.
- I kept source extraction behind `OracleClient` and used CSV files locally to mimic provided Oracle query outputs.
- I used hash-based incremental loading in Bronze (`source_pk` + `row_hash`) to avoid full reloads.
- I chose Postgres-native serving with SQLAlchemy/Pandas for simplicity and clear local reproducibility.
- I defaulted to quick-profile input files to keep assessment runtime practical on a laptop.

## What I would do with more time

- Add stronger data quality checks (null thresholds, distribution drift, freshness checks).
- Add migration/versioning support (Alembic) and stricter schema constraints.
- Add partitioning/index strategy for larger production volumes.
- Add more asset-level tests for failure modes and recovery behavior.

## Change detection strategy

- Hash each input row (`row_hash`) from deterministic business columns.
- For each load, insert into bronze only rows where `(source_pk, row_hash)` does not already exist.
- This avoids full historical rewrites and captures only new/changed records.
