from __future__ import annotations

import logging
import time
from typing import Any

from clients.rest_client import RestClient
from models.schemas import KLINE_SCHEMA
from storage.parquet_writer import ParquetWriter
from storage.sqlite_index import SQLiteIndex


class KlineCollector:
    def __init__(
        self,
        symbol: str,
        interval: str,
        backfill_days: int,
        backfill_limit: int,
        rest_client: RestClient,
        writer: ParquetWriter,
        sqlite_index: SQLiteIndex,
    ) -> None:
        self.symbol = symbol
        self.interval = interval
        self.backfill_days = backfill_days
        self.backfill_limit = backfill_limit
        self.rest_client = rest_client
        self.writer = writer
        self.sqlite_index = sqlite_index
        self.logger = logging.getLogger(__name__)

    def backfill(self) -> None:
        now_ms = int(time.time() * 1000)
        start_ms = now_ms - self.backfill_days * 24 * 60 * 60 * 1000

        checkpoint = self.sqlite_index.get_checkpoint("ohlcv", self.symbol)
        if checkpoint is not None and checkpoint > start_ms:
            start_ms = checkpoint + 60_000

        cursor = start_ms
        total_rows = 0

        while cursor < now_ms:
            klines = self.rest_client.get_klines(
                symbol=self.symbol,
                interval=self.interval,
                start_time_ms=cursor,
                limit=self.backfill_limit,
            )
            if not klines:
                break

            rows = [self._map_rest_row(k) for k in klines]
            self.writer.write_rows("ohlcv", self.symbol, rows, KLINE_SCHEMA)
            total_rows += len(rows)

            last_open_time = int(klines[-1][0])
            if last_open_time < cursor:
                break
            cursor = last_open_time + 60_000

            self.sqlite_index.set_checkpoint(
                dataset="ohlcv",
                symbol=self.symbol,
                checkpoint_ts_ms=last_open_time,
                updated_at_ms=int(time.time() * 1000),
            )

        self.logger.info("Kline backfill finished, rows=%s", total_rows)

    def on_ws_message(self, msg: dict[str, Any]) -> None:
        if msg.get("e") != "kline":
            return

        k = msg.get("k", {})
        if str(k.get("s", "")).upper() != self.symbol:
            return

        row = {
            "exchangeTimestamp": int(k["t"]),
            "open": float(k["o"]),
            "high": float(k["h"]),
            "low": float(k["l"]),
            "close": float(k["c"]),
            "volume": float(k["v"]),
        }
        self.writer.write_rows("ohlcv", self.symbol, [row], KLINE_SCHEMA)

        if bool(k["x"]):
            self.sqlite_index.set_checkpoint(
                dataset="ohlcv",
                symbol=self.symbol,
                checkpoint_ts_ms=int(k["t"]),
                updated_at_ms=int(time.time() * 1000),
            )

    @staticmethod
    def _map_rest_row(kline: list[Any]) -> dict[str, Any]:
        return {
            "exchangeTimestamp": int(kline[0]),
            "open": float(kline[1]),
            "high": float(kline[2]),
            "low": float(kline[3]),
            "close": float(kline[4]),
            "volume": float(kline[5]),
        }
