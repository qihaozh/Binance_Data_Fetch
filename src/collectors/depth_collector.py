from __future__ import annotations

import logging
import time
from typing import Any

from clients.rest_client import RestClient
from models.schemas import DEPTH_SCHEMA
from storage.parquet_writer import ParquetWriter


class DepthCollector:
    def __init__(
        self,
        symbol: str,
        depth_levels: int,
        snapshot_interval_seconds: int,
        rest_client: RestClient,
        writer: ParquetWriter,
    ) -> None:
        self.symbol = symbol
        self.depth_levels = depth_levels
        self.snapshot_interval_seconds = snapshot_interval_seconds
        self.rest_client = rest_client
        self.writer = writer
        self.logger = logging.getLogger(__name__)

        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.last_update_id = 0
        self.stream_synced = False
        self.current_bucket: int | None = None

    def bootstrap(self) -> None:
        snapshot = self.rest_client.get_depth(self.symbol, limit=max(self.depth_levels, 20))
        self.last_update_id = int(snapshot["lastUpdateId"])
        self.stream_synced = False
        self.bids = {float(price): float(qty) for price, qty in snapshot["bids"] if float(qty) > 0}
        self.asks = {float(price): float(qty) for price, qty in snapshot["asks"] if float(qty) > 0}
        self.logger.info("Depth bootstrap completed, lastUpdateId=%s", self.last_update_id)

    def on_ws_message(self, msg: dict[str, Any]) -> None:
        if msg.get("e") != "depthUpdate":
            return
        if str(msg.get("s", "")).upper() != self.symbol:
            return

        u = int(msg["u"])
        U = int(msg["U"])
        if u <= self.last_update_id:
            return

        # Initial sync after REST snapshot: wait for the bridging event.
        if not self.stream_synced:
            if not (U <= self.last_update_id + 1 <= u):
                return
            self.stream_synced = True
        else:
            pu = msg.get("pu")
            if pu is not None and int(pu) != self.last_update_id:
                self.logger.warning("Depth continuity broken (pu=%s, last=%s), resync", pu, self.last_update_id)
                self.bootstrap()
                return

        for price, qty in msg.get("b", []):
            self._apply_level(self.bids, float(price), float(qty))
        for price, qty in msg.get("a", []):
            self._apply_level(self.asks, float(price), float(qty))

        self.last_update_id = u
        event_bucket = int(msg["E"]) // (self.snapshot_interval_seconds * 1000)

        if self.current_bucket is None:
            self.current_bucket = event_bucket
            return

        if event_bucket > self.current_bucket:
            self._emit_snapshot(self.current_bucket)
            self.current_bucket = event_bucket

    def flush_pending(self) -> None:
        if self.current_bucket is not None:
            self._emit_snapshot(self.current_bucket)

    def _emit_snapshot(self, bucket: int) -> None:
        top_bids = sorted(self.bids.items(), key=lambda x: x[0], reverse=True)[: self.depth_levels]
        top_asks = sorted(self.asks.items(), key=lambda x: x[0])[: self.depth_levels]

        if not top_bids or not top_asks:
            return

        exchange_ts = bucket * self.snapshot_interval_seconds * 1000

        rows: list[dict[str, Any]] = []
        rows.extend(
            {
                "exchangeTimestamp": exchange_ts,
                "isBuySide": True,
                "price": float(price),
                "volume": float(qty),
            }
            for price, qty in top_bids
        )
        rows.extend(
            {
                "exchangeTimestamp": exchange_ts,
                "isBuySide": False,
                "price": float(price),
                "volume": float(qty),
            }
            for price, qty in top_asks
        )

        self.writer.write_rows("order_book", self.symbol, rows, DEPTH_SCHEMA)

    @staticmethod
    def _apply_level(side: dict[float, float], price: float, qty: float) -> None:
        if qty <= 0:
            side.pop(price, None)
            return
        side[price] = qty
