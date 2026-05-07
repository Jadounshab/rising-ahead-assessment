# Connectors Library

This package contains the reusable database connector layer used by the pipeline.

## What it contains

- `OracleClient`: interface for Oracle extraction
- `OracleCsvClient`: local dev implementation that reads query outputs from CSV
- `PostgresClient`: convenience wrapper for Postgres reads/writes

## Local install

```bash
cd connectors
python3 -m venv .venv
source .venv/bin/activate
pip install -e .
```

## Design decisions and tradeoffs

- I kept Oracle access behind `OracleClient` so the local CSV adapter can be replaced with a real Oracle driver later.
- I used a lightweight helper approach (instead of a full repository layer) to keep this assessment focused and readable.
- The tradeoff is less abstraction depth, but much faster setup and easier review.

## What I would do with more time

- Add a production Oracle implementation (for example using `oracledb`) with pooling.
- Add retries/timeouts and better error handling across both connectors.
- Add connector integration tests against ephemeral Postgres and mocked Oracle responses.

## Tests

- In this assessment, connector behavior is exercised through the pipeline tests and end-to-end Dagster runs.
- With more time, I would add dedicated connector integration tests as noted above.
