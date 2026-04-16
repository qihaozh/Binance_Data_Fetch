from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


@dataclass
class AppConfig:
    raw: dict[str, Any]

    @property
    def symbol(self) -> str:
        return self.raw["market"]["symbol"].upper()

    @property
    def futures_base_url(self) -> str:
        return self.raw["market"]["futures_base_url"].rstrip("/")

    @property
    def futures_ws_base_url(self) -> str:
        return self.raw["market"]["futures_ws_base_url"].rstrip("/")

    @property
    def kline_interval(self) -> str:
        return self.raw["backfill"]["interval"]

    @property
    def backfill_days(self) -> int:
        return int(self.raw["backfill"]["days"])

    @property
    def backfill_limit(self) -> int:
        return int(self.raw["backfill"]["limit_per_call"])

    @property
    def depth_levels(self) -> int:
        return int(self.raw["orderbook"]["depth_levels"])

    @property
    def depth_snapshot_interval_seconds(self) -> int:
        return int(self.raw["orderbook"]["snapshot_interval_seconds"])

    @property
    def data_dir(self) -> Path:
        return Path(self.raw["storage"]["data_dir"])

    @property
    def sqlite_path(self) -> Path:
        return Path(self.raw["storage"]["sqlite_path"])

    @property
    def flush_rows(self) -> int:
        return int(self.raw["storage"]["flush_rows"])

    @property
    def http_timeout_seconds(self) -> int:
        return int(self.raw["runtime"]["http_timeout_seconds"])

    @property
    def ws_reconnect_max_seconds(self) -> int:
        return int(self.raw["runtime"]["ws_reconnect_max_seconds"])

    @property
    def log_level(self) -> str:
        return str(self.raw["runtime"]["log_level"])


def load_config(config_path: str | Path) -> AppConfig:
    path = Path(config_path)
    with path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    return AppConfig(raw=raw)
