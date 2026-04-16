from __future__ import annotations

import asyncio
import logging
import signal
import sys
import time

from clients.rest_client import RestClient
from clients.ws_client import WsClient
from collectors.depth_collector import DepthCollector
from collectors.kline_collector import KlineCollector
from collectors.trade_collector import TradeCollector
from config_loader import load_config
from models.schemas import DEPTH_SCHEMA, KLINE_SCHEMA, TRADE_SCHEMA
from storage.parquet_writer import ParquetWriter
from storage.sqlite_index import SQLiteIndex


def setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )


async def run_realtime(
    symbol: str,
    ws_client: WsClient,
    kline_collector: KlineCollector,
    depth_collector: DepthCollector,
    trade_collector: TradeCollector,
) -> None:
    streams = [
        f"{symbol.lower()}@kline_1m",
        f"{symbol.lower()}@depth@100ms",
        f"{symbol.lower()}@bookTicker",
    ]

    async for msg in ws_client.subscribe_streams(streams):
        event_type = msg.get("e")
        if event_type == "kline":
            kline_collector.on_ws_message(msg)
        elif event_type == "depthUpdate":
            depth_collector.on_ws_message(msg)
        elif event_type == "bookTicker":
            trade_collector.on_ws_message(msg)


async def async_main() -> None:
    config = load_config("src/config/settings.yaml")
    setup_logging(config.log_level)
    logger = logging.getLogger(__name__)

    sqlite_index = SQLiteIndex(config.sqlite_path)
    writer = ParquetWriter(config.data_dir, config.flush_rows, sqlite_index)
    rest_client = RestClient(config.futures_base_url, timeout_seconds=config.http_timeout_seconds)
    ws_client = WsClient(config.futures_ws_base_url, reconnect_max_seconds=config.ws_reconnect_max_seconds)

    kline_collector = KlineCollector(
        symbol=config.symbol,
        interval=config.kline_interval,
        backfill_days=config.backfill_days,
        backfill_limit=config.backfill_limit,
        rest_client=rest_client,
        writer=writer,
        sqlite_index=sqlite_index,
    )
    depth_collector = DepthCollector(
        symbol=config.symbol,
        depth_levels=config.depth_levels,
        snapshot_interval_seconds=config.depth_snapshot_interval_seconds,
        rest_client=rest_client,
        writer=writer,
    )
    trade_collector = TradeCollector(
        symbol=config.symbol,
        rest_client=rest_client,
        writer=writer,
    )

    realtime_task: asyncio.Task | None = None
    stop_event = asyncio.Event()

    def _stop() -> None:
        logger.info("Shutdown signal received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _stop)
        except NotImplementedError:
            # Windows may not support add_signal_handler for all signal types.
            pass

    try:
        logger.info("Sync server time: %s", rest_client.get_server_time())
        logger.info("Starting kline backfill...")
        kline_collector.backfill()
        logger.info("Starting depth bootstrap...")
        depth_collector.bootstrap()
        logger.info("Starting trade bootstrap...")
        trade_collector.bootstrap()

        realtime_task = asyncio.create_task(
            run_realtime(
                symbol=config.symbol,
                ws_client=ws_client,
                kline_collector=kline_collector,
                depth_collector=depth_collector,
                trade_collector=trade_collector,
            )
        )

        while not stop_event.is_set():
            await asyncio.sleep(1)
    finally:
        if realtime_task is not None:
            realtime_task.cancel()
            try:
                await realtime_task
            except asyncio.CancelledError:
                pass

        depth_collector.flush_pending()
        writer.flush_all({"ohlcv": KLINE_SCHEMA, "order_book": DEPTH_SCHEMA, "trade": TRADE_SCHEMA})
        writer.close()
        sqlite_index.set_checkpoint("runtime", config.symbol, int(time.time() * 1000), int(time.time() * 1000))

        rest_client.close()
        sqlite_index.close()
        logger.info("Graceful shutdown completed")


def main() -> None:
    # Windows Proactor loop can emit noisy SSL/pending-task logs on Ctrl+C.
    if sys.platform.startswith("win"):
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    try:
        asyncio.run(async_main())
    except KeyboardInterrupt:
        logging.getLogger(__name__).info("Interrupted by user")


if __name__ == "__main__":
    main()
