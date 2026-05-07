from __future__ import annotations

import pandas as pd
from dagster import asset

from connectors.oracle import OracleCsvClient
from pipeline.utils.data_ops import add_row_hash
from pipeline.utils.postgres_ops import append_changed_rows


SOURCE_KEYS = {
    "query_users": ["id", "current_age", "retirement_age", "birth_year", "birth_month", "gender", "yearly_income", "total_debt", "credit_score"],
    "query_cards": ["id", "client_id", "card_brand", "card_type", "expires", "has_chip", "credit_limit", "card_on_dark_web"],
    "query_transactions": ["id", "date", "client_id", "card_id", "amount", "use_chip", "merchant_id", "mcc", "errors"],
    "query_fraud_labels": ["transaction_id", "fraud_label"],
}


def _pk_for_query(query_name: str) -> str:
    return "transaction_id" if query_name == "query_fraud_labels" else "id"


def _write_incremental(df: pd.DataFrame, query_name: str, table_name: str, context) -> int:
    df = df.copy()
    pk_col = _pk_for_query(query_name)
    df["source_pk"] = df[pk_col].astype(str)
    df = add_row_hash(df, SOURCE_KEYS[query_name])
    engine = context.resources.postgres.get_engine()
    return append_changed_rows(engine, "bronze", table_name, f"stg_{table_name}", df)


@asset(required_resource_keys={"oracle_client", "postgres"}, group_name="bronze")
def bronze_users(context) -> int:
    client: OracleCsvClient = context.resources.oracle_client
    df = client.extract_query_result("query_users")
    return _write_incremental(df, "query_users", "users_raw", context)


@asset(required_resource_keys={"oracle_client", "postgres"}, group_name="bronze")
def bronze_cards(context) -> int:
    client: OracleCsvClient = context.resources.oracle_client
    df = client.extract_query_result("query_cards")
    return _write_incremental(df, "query_cards", "cards_raw", context)


@asset(required_resource_keys={"oracle_client", "postgres"}, group_name="bronze")
def bronze_transactions(context) -> int:
    client: OracleCsvClient = context.resources.oracle_client
    inserted = 0
    for chunk in client.extract_query_chunks("query_transactions", chunksize=200_000):
        inserted += _write_incremental(chunk, "query_transactions", "transactions_raw", context)
    return inserted


@asset(required_resource_keys={"oracle_client", "postgres"}, group_name="bronze")
def bronze_fraud_labels(context) -> int:
    client: OracleCsvClient = context.resources.oracle_client
    df = client.extract_query_result("query_fraud_labels")
    return _write_incremental(df, "query_fraud_labels", "fraud_labels_raw", context)
