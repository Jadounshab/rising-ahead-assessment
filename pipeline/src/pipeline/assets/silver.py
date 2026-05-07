from __future__ import annotations

import pandas as pd
from dagster import asset

from pipeline.utils.data_ops import add_pipeline_metadata, normalize_columns
from pipeline.utils.postgres_ops import ensure_schema


def _latest_snapshot(engine, table: str) -> pd.DataFrame:
    return pd.read_sql(
        f"""
        SELECT *
        FROM (
          SELECT *,
                 ROW_NUMBER() OVER (PARTITION BY source_pk ORDER BY ingested_at DESC) AS rn
          FROM bronze.{table}
        ) t
        WHERE rn = 1
        """,
        engine,
    )


def _clean_currency_series(series: pd.Series) -> pd.Series:
    return (
        series.astype(str)
        .str.replace("$", "", regex=False)
        .str.replace(",", "", regex=False)
        .replace({"": "0", "nan": "0", "None": "0"})
        .astype(float)
    )


@asset(deps=["bronze_users"], required_resource_keys={"postgres"}, group_name="silver")
def silver_users(context) -> int:
    engine = context.resources.postgres.get_engine()
    ensure_schema(engine, "silver")
    df = _latest_snapshot(engine, "users_raw")
    df = normalize_columns(df)
    df["gender"] = df["gender"].fillna("Unknown")
    df["credit_score"] = pd.to_numeric(df["credit_score"], errors="coerce").fillna(0).astype(int)
    df["yearly_income"] = _clean_currency_series(df["yearly_income"])
    df["total_debt"] = _clean_currency_series(df["total_debt"])
    df = df.drop_duplicates(subset=["id"])
    df = add_pipeline_metadata(df, context.run_id)
    df.to_sql("users", engine, schema="silver", if_exists="replace", index=False)
    return len(df)


@asset(deps=["bronze_cards"], required_resource_keys={"postgres"}, group_name="silver")
def silver_cards(context) -> int:
    engine = context.resources.postgres.get_engine()
    ensure_schema(engine, "silver")
    df = _latest_snapshot(engine, "cards_raw")
    df = normalize_columns(df)
    df["card_brand"] = df["card_brand"].fillna("Unknown")
    df["card_type"] = df["card_type"].fillna("Unknown")
    df["has_chip"] = df["has_chip"].fillna("NO")
    df["card_on_dark_web"] = df["card_on_dark_web"].fillna("No")
    df["credit_limit"] = _clean_currency_series(df["credit_limit"])
    df = df.drop_duplicates(subset=["id"])
    df = add_pipeline_metadata(df, context.run_id)
    df.to_sql("cards", engine, schema="silver", if_exists="replace", index=False)
    return len(df)


@asset(deps=["bronze_transactions"], required_resource_keys={"postgres"}, group_name="silver")
def silver_transactions(context) -> int:
    engine = context.resources.postgres.get_engine()
    ensure_schema(engine, "silver")
    df = _latest_snapshot(engine, "transactions_raw")
    df = normalize_columns(df)
    df["amount"] = _clean_currency_series(df["amount"])
    df["errors"] = df["errors"].fillna("")
    df["merchant_city"] = df["merchant_city"].fillna("UNKNOWN")
    df["merchant_state"] = df["merchant_state"].fillna("UNKNOWN")
    df["zip"] = df["zip"].fillna(0)
    df = df.drop_duplicates(subset=["id"])
    df = add_pipeline_metadata(df, context.run_id)
    df.to_sql("transactions", engine, schema="silver", if_exists="replace", index=False)
    return len(df)


@asset(deps=["bronze_fraud_labels"], required_resource_keys={"postgres"}, group_name="silver")
def silver_fraud_labels(context) -> int:
    engine = context.resources.postgres.get_engine()
    ensure_schema(engine, "silver")
    df = _latest_snapshot(engine, "fraud_labels_raw")
    df = normalize_columns(df)
    df["fraud_label"] = df["fraud_label"].fillna("No")
    df = df.drop_duplicates(subset=["transaction_id"])
    df = add_pipeline_metadata(df, context.run_id)
    df.to_sql("fraud_labels", engine, schema="silver", if_exists="replace", index=False)
    return len(df)
