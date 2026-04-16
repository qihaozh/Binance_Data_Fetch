from __future__ import annotations

import logging
import time
from typing import Any

from clients.rest_client import RestClient
from models.schemas import TRADE_SCHEMA
from storage.parquet_writer import ParquetWriter


class TradeCollector:
    def __init__(
        self,
        symbol: str,
        rest_client: RestClient,
        writer: ParquetWriter,
    ) -> None:
        self.symbol = symbol
        self.rest_client = rest_client
        self.writer = writer
        self.logger = logging.getLogger(__name__)

    def bootstrap(self) -> None:
        ticker = self.rest_client.get_book_ticker(self.symbol)
        row = self._map_ticker_row(
            ticker=ticker,
            exchange_ts=int(time.time() * 1000),
        )
        self.writer.write_rows("trade", self.symbol, [row], TRADE_SCHEMA)

    def on_ws_message(self, msg: dict[str, Any]) -> None:
        if msg.get("e") != "bookTicker":
            return
        if str(msg.get("s", "")).upper() != self.symbol:
            return

        exchange_ts = int(msg.get("E") or msg.get("T") or int(time.time() * 1000))
        row = self._map_ticker_row(ticker=msg, exchange_ts=exchange_ts)
        self.writer.write_rows("trade", self.symbol, [row], TRADE_SCHEMA)

    @staticmethod
    def _map_ticker_row(ticker: dict[str, Any], exchange_ts: int) -> dict[str, Any]:
        ask_price = TradeCollector._pick_numeric(ticker, "a", "askPrice")
        ask_volume = TradeCollector._pick_numeric(ticker, "A", "askQty")
        bid_price = TradeCollector._pick_numeric(ticker, "b", "bidPrice")
        bid_volume = TradeCollector._pick_numeric(ticker, "B", "bidQty")

        # Binance bookTicker does not provide per-side order counts.
        return {
            "exchangeTimestamp": int(exchange_ts),
            "ask_price": ask_price,
            "ask_volume": ask_volume,
            "ask_numOrders": 0,
            "bid_price": bid_price,
            "bid_volume": bid_volume,
            "bid_numOrders": 0,
        }

    @staticmethod
    def _pick_numeric(payload: dict[str, Any], *keys: str) -> float:
        for key in keys:
            if key in payload and payload[key] is not None:
                return float(payload[key])
        raise KeyError(f"Missing required price/qty field. Expected one of: {', '.join(keys)}")