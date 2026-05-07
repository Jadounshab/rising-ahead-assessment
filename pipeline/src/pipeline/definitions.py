from __future__ import annotations

import os
from pathlib import Path

from dagster import AssetSelection, Definitions, RunRequest, ScheduleDefinition, SensorResult, sensor

from connectors.oracle import OracleCsvClient
from pipeline.assets.bronze import bronze_cards, bronze_fraud_labels, bronze_transactions, bronze_users
from pipeline.assets.checks import gold_analytics_has_rows
from pipeline.assets.gold import gold_analytics_monthly, gold_risk_customer_features
from pipeline.assets.silver import silver_cards, silver_fraud_labels, silver_transactions, silver_users
from pipeline.config import load_client_config
from pipeline.resources.db import PostgresResource


CONFIG_PATH = os.getenv(
    "PIPELINE_CLIENT_CONFIG",
    str(Path(__file__).resolve().parents[2] / "configs" / "client_a.yaml"),
)
cfg = load_client_config(CONFIG_PATH)

oracle_client = OracleCsvClient(query_to_path=cfg.query_files)


daily_materialization = ScheduleDefinition(
    name="daily_materialization",
    cron_schedule=cfg.schedule_cron,
    target=AssetSelection.all(),
)


@sensor(target=AssetSelection.assets("bronze_transactions"), minimum_interval_seconds=60)
def transactions_file_sensor():
    tx_path = Path(cfg.query_files["query_transactions"])
    if tx_path.exists():
        stat = tx_path.stat()
        cursor = f"{stat.st_mtime_ns}"
        return SensorResult(run_requests=[RunRequest(run_key=cursor)], cursor=cursor)
    return SensorResult(run_requests=[])


defs = Definitions(
    assets=[
        bronze_users,
        bronze_cards,
        bronze_transactions,
        bronze_fraud_labels,
        silver_users,
        silver_cards,
        silver_transactions,
        silver_fraud_labels,
        gold_risk_customer_features,
        gold_analytics_monthly,
    ],
    asset_checks=[gold_analytics_has_rows],
    schedules=[daily_materialization],
    sensors=[transactions_file_sensor],
    resources={
        "oracle_client": oracle_client,
        "postgres": PostgresResource(connection_string=cfg.postgres_conn_str),
    },
)
