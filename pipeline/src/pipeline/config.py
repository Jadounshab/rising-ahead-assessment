from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass
class ClientConfig:
    postgres_conn_str: str
    schedule_cron: str
    query_files: dict[str, str]
    enabled_queries: list[str]


def load_client_config(config_path: str | Path) -> ClientConfig:
    with open(config_path, "r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    return ClientConfig(
        postgres_conn_str=data["postgres"]["connection_string"],
        schedule_cron=data["orchestration"]["daily_cron"],
        query_files=data["sources"]["query_files"],
        enabled_queries=data["sources"]["enabled_queries"],
    )
