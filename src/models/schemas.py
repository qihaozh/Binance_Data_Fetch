from __future__ import annotations

import pyarrow as pa


KLINE_SCHEMA = pa.schema(
    [
        ("exchangeTimestamp", pa.int64()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
    ]
)


DEPTH_SCHEMA = pa.schema(
    [
        ("exchangeTimestamp", pa.int64()),
        ("isBuySide", pa.bool_()),
        ("price", pa.float64()),
        ("volume", pa.float64()),
    ]
)


TRADE_SCHEMA = pa.schema(
    [
        ("exchangeTimestamp", pa.int64()),
        ("ask_price", pa.float64()),
        ("ask_volume", pa.float64()),
        ("ask_numOrders", pa.int64()),
        ("bid_price", pa.float64()),
        ("bid_volume", pa.float64()),
        ("bid_numOrders", pa.int64()),
    ]
)
