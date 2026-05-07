# Rising Ahead Assessment

I implemented this assessment as a monorepo with two clear parts:

- `connectors/` for reusable Oracle/Postgres connectivity code
- `pipeline/` for Dagster assets, transformations, and serving datasets

## Quick start

Run all commands below from the repository root.

```bash
docker compose up -d
python3 pipeline/scripts/generate_fraud_labels_csv.py
python3 pipeline/scripts/create_quick_dev_sources.py
pip install -e connectors
pip install -e pipeline
pytest pipeline/tests -q
export PIPELINE_CLIENT_CONFIG="$(pwd)/pipeline/configs/client_a.yaml"
dagster dev -m pipeline -p 3000
```

Open Dagster at `http://127.0.0.1:3000` and materialize assets.

## Note on data size

By default, config points to quick-profile transaction/fraud files so local runs finish fast during review.  
If you want to test on larger input volume, just switch file paths in `pipeline/configs/client_a.yaml`.
