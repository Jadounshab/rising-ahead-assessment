from __future__ import annotations

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError


def ensure_schema(engine: Engine, schema: str) -> None:
    """
    Create schema safely under parallel execution.
    Uses advisory lock to avoid concurrent CREATE SCHEMA race.
    """
    with engine.begin() as conn:
        conn.execute(text("SELECT pg_advisory_lock(hashtext(:schema));"), {"schema": schema})
        try:
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema};"))
        except IntegrityError as exc:
            # Under highly concurrent startup, Postgres can still raise duplicate namespace race.
            if "pg_namespace_nspname_index" not in str(exc):
                raise
        finally:
            conn.execute(text("SELECT pg_advisory_unlock(hashtext(:schema));"), {"schema": schema})


def append_changed_rows(
    engine: Engine,
    schema: str,
    table: str,
    staging_table: str,
    df: pd.DataFrame,
) -> int:
    if df.empty:
        return 0

    full_target = f"{schema}.{table}"
    full_staging = f"{schema}.{staging_table}"

    ensure_schema(engine, schema)

    df.to_sql(staging_table, engine, schema=schema, if_exists="replace", index=False, method="multi", chunksize=10_000)

    with engine.begin() as conn:
        conn.execute(
            text(
                f"""
                CREATE TABLE IF NOT EXISTS {full_target} AS
                SELECT * FROM {full_staging} WHERE 1 = 0;
                """
            )
        )
        conn.execute(
            text(
                f"""
                CREATE INDEX IF NOT EXISTS idx_{table}_source_pk_row_hash
                ON {full_target} (source_pk, row_hash);
                """
            )
        )
        inserted = conn.execute(
            text(
                f"""
                INSERT INTO {full_target}
                SELECT s.*
                FROM {full_staging} s
                LEFT JOIN {full_target} t
                  ON s.source_pk = t.source_pk
                 AND s.row_hash = t.row_hash
                WHERE t.source_pk IS NULL;
                """
            )
        )
    return inserted.rowcount or 0
