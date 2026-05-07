from __future__ import annotations

import pandas as pd
from dagster import asset

from pipeline.utils.postgres_ops import ensure_schema


@asset(
    deps=["silver_users", "silver_cards", "silver_transactions", "silver_fraud_labels"],
    required_resource_keys={"postgres"},
    group_name="gold",
)
def gold_risk_customer_features(context) -> int:
    engine = context.resources.postgres.get_engine()
    ensure_schema(engine, "gold")
    features = pd.read_sql(
        """
        SELECT
          t.client_id,
          MAX(t.date::timestamp) AS last_txn_at,
          COUNT(*) AS txn_frequency,
          SUM(t.amount) AS monetary_total,
          AVG(t.amount) AS avg_ticket,
          SUM(CASE WHEN t.errors IS NULL OR t.errors = '' THEN 0 ELSE 1 END) AS decline_count,
          SUM(CASE WHEN f.fraud_label = 'Yes' THEN 1 ELSE 0 END) AS fraud_count,
          COUNT(DISTINCT c.id) AS total_cards,
          MAX(u.credit_score::int) AS credit_score
        FROM silver.transactions t
        LEFT JOIN silver.fraud_labels f ON t.id::text = f.transaction_id::text
        LEFT JOIN silver.cards c ON c.client_id::text = t.client_id::text
        LEFT JOIN silver.users u ON u.id::text = t.client_id::text
        GROUP BY t.client_id
        """,
        engine,
    )
    features.to_sql("risk_customer_features", engine, schema="gold", if_exists="replace", index=False)
    return len(features)


@asset(
    deps=["silver_users", "silver_cards", "silver_transactions", "silver_fraud_labels"],
    required_resource_keys={"postgres"},
    group_name="gold",
)
def gold_analytics_monthly(context) -> int:
    engine = context.resources.postgres.get_engine()
    ensure_schema(engine, "gold")
    monthly = pd.read_sql(
        """
        SELECT
          DATE_TRUNC('month', t.date::timestamp) AS year_month,
          t.client_id,
          COUNT(*) AS txn_count,
          SUM(t.amount) AS total_amount,
          AVG(t.amount) AS avg_amount,
          COUNT(DISTINCT t.merchant_id) AS distinct_merchants,
          SUM(CASE WHEN f.fraud_label = 'Yes' THEN 1 ELSE 0 END) AS fraud_txn_count,
          SUM(CASE WHEN t.errors IS NULL OR t.errors = '' THEN 0 ELSE 1 END) AS declined_txn_count,
          MAX(u.current_age::int) AS current_age,
          MAX(u.gender) AS gender,
          COUNT(DISTINCT c.id) AS card_count
        FROM silver.transactions t
        LEFT JOIN silver.fraud_labels f ON t.id::text = f.transaction_id::text
        LEFT JOIN silver.users u ON u.id::text = t.client_id::text
        LEFT JOIN silver.cards c ON c.client_id::text = t.client_id::text
        GROUP BY DATE_TRUNC('month', t.date::timestamp), t.client_id
        """,
        engine,
    )
    monthly.to_sql("analytics_monthly", engine, schema="gold", if_exists="replace", index=False)
    return len(monthly)
