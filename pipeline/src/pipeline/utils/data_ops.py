from __future__ import annotations

import hashlib
from datetime import datetime, timezone

import pandas as pd


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    renamed = {c: c.strip().lower().replace(" ", "_") for c in df.columns}
    return df.rename(columns=renamed)


def add_row_hash(df: pd.DataFrame, key_columns: list[str]) -> pd.DataFrame:
    out = df.copy()

    def row_digest(row: pd.Series) -> str:
        payload = "||".join(str(row.get(col, "")) for col in key_columns)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    out["row_hash"] = out.apply(row_digest, axis=1)
    out["ingested_at"] = datetime.now(timezone.utc)
    return out


def add_pipeline_metadata(df: pd.DataFrame, run_id: str) -> pd.DataFrame:
    out = df.copy()
    out["pipeline_run_id"] = run_id
    out["processed_at"] = datetime.now(timezone.utc)
    return out
