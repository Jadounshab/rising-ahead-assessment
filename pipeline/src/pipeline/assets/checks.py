from __future__ import annotations

from dagster import AssetCheckResult, asset_check
from sqlalchemy import text


@asset_check(asset="gold_analytics_monthly", required_resource_keys={"postgres"})
def gold_analytics_has_rows(context) -> AssetCheckResult:
    engine = context.resources.postgres.get_engine()
    with engine.begin() as conn:
        count = conn.execute(text("SELECT COUNT(*) FROM gold.analytics_monthly")).scalar_one()
    return AssetCheckResult(passed=count > 0, metadata={"row_count": count})
