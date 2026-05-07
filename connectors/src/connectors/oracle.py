from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path

import pandas as pd


class OracleClient(ABC):
    """Abstraction for Oracle query extraction."""

    @abstractmethod
    def extract_query_result(self, query_name: str) -> pd.DataFrame:
        raise NotImplementedError

    @abstractmethod
    def extract_query_chunks(self, query_name: str, chunksize: int):
        raise NotImplementedError


class OracleCsvClient(OracleClient):
    """
    Local development implementation:
    maps query_name -> CSV path and reads query outputs as if from Oracle.
    """

    def __init__(self, query_to_path: dict[str, str], chunksize: int | None = None):
        self.query_to_path = query_to_path
        self.chunksize = chunksize

    def extract_query_result(self, query_name: str) -> pd.DataFrame:
        if query_name not in self.query_to_path:
            raise KeyError(f"Unknown query name: {query_name}")
        csv_path = Path(self.query_to_path[query_name])
        if not csv_path.exists():
            raise FileNotFoundError(f"CSV for {query_name} not found at {csv_path}")
        return pd.read_csv(csv_path)

    def extract_query_chunks(self, query_name: str, chunksize: int):
        if query_name not in self.query_to_path:
            raise KeyError(f"Unknown query name: {query_name}")
        csv_path = Path(self.query_to_path[query_name])
        if not csv_path.exists():
            raise FileNotFoundError(f"CSV for {query_name} not found at {csv_path}")
        return pd.read_csv(csv_path, chunksize=chunksize)
