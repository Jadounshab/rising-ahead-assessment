from __future__ import annotations

from dataclasses import dataclass

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine


@dataclass
class PostgresClient:
    connection_string: str

    def engine(self) -> Engine:
        return create_engine(self.connection_string, future=True)

    def write_dataframe(self, df: pd.DataFrame, schema: str, table: str, if_exists: str = "append") -> None:
        df.to_sql(table, self.engine(), schema=schema, if_exists=if_exists, index=False, method="multi", chunksize=10_000)

    def execute_sql(self, sql: str) -> None:
        with self.engine().begin() as conn:
            conn.execute(text(sql))
