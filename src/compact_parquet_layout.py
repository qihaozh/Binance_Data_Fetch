from __future__ import annotations

import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq


def format_symbol(symbol: str) -> str:
    symbol_upper = symbol.upper()
    quote_candidates = ["USDT", "USDC", "FDUSD", "BUSD", "BTC", "ETH", "BNB", "USD"]
    for quote in quote_candidates:
        if symbol_upper.endswith(quote) and len(symbol_upper) > len(quote):
            base = symbol_upper[: -len(quote)]
            return f"{base.lower()}_{quote.lower()}"
    return symbol.lower()


def get_ts_ms(row: dict[str, Any]) -> int:
    if "exchangeTimestamp" in row:
        return int(row["exchangeTimestamp"])
    if "timestamp" in row:
        return int(row["timestamp"])
    raise KeyError("Row is missing exchangeTimestamp/timestamp")


def target_name(dataset: str, symbol_name: str, ts_ms: int) -> str:
    if dataset == "ohlcv":
        return f"{symbol_name}.parquet"
    hour = time.strftime("%H", time.gmtime(ts_ms / 1000))
    return f"{symbol_name}_T{hour}00.parquet"


def compact_dataset(base_dir: Path, dataset: str, symbol: str) -> None:
    dataset_dir = base_dir / dataset
    if not dataset_dir.exists():
        return

    symbol_name = format_symbol(symbol)

    for date_dir in sorted(p for p in dataset_dir.iterdir() if p.is_dir() and p.name.startswith("date=")):
        source_files = sorted(p for p in date_dir.glob("*.parquet"))
        if not source_files:
            continue

        rows_by_target: dict[str, list[dict[str, object]]] = defaultdict(list)
        schema_by_target: dict[str, pa.Schema] = {}

        for src in source_files:
            table = pq.read_table(src)
            rows = table.to_pylist()
            if not rows:
                continue

            for row in rows:
                ts_ms = get_ts_ms(row)
                name = target_name(dataset=dataset, symbol_name=symbol_name, ts_ms=ts_ms)
                rows_by_target[name].append(row)
                if name not in schema_by_target:
                    schema_by_target[name] = table.schema

        for out_name, out_rows in rows_by_target.items():
            if not out_rows:
                continue
            out_path = date_dir / out_name
            out_table = pa.Table.from_pylist(out_rows, schema=schema_by_target[out_name])
            pq.write_table(out_table, out_path)

        for src in source_files:
            src.unlink(missing_ok=True)


def main() -> None:
    base_dir = Path("data")
    symbol = "ETHUSDT"
    for dataset in ("ohlcv", "order_book", "trade"):
        compact_dataset(base_dir=base_dir, dataset=dataset, symbol=symbol)
    print("Compaction finished")


if __name__ == "__main__":
    main()
