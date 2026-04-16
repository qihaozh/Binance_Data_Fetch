from __future__ import annotations

import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from storage.sqlite_index import SQLiteIndex


class ParquetWriter:
    def __init__(self, base_dir: Path, flush_rows: int, sqlite_index: SQLiteIndex) -> None:
        self.base_dir = base_dir
        self.flush_rows = flush_rows
        self.sqlite_index = sqlite_index
        self.buffers: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        self._open_writers: dict[tuple[str, str, str, str], pq.ParquetWriter] = {}
        self._open_paths: dict[tuple[str, str, str, str], Path] = {}
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def write_rows(self, dataset: str, symbol: str, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
        if not rows:
            return
        key = (dataset, symbol)
        self.buffers[key].extend(rows)
        if len(self.buffers[key]) >= self.flush_rows:
            self._flush_key(key, schema)

    def flush_all(self, schema_map: dict[str, pa.Schema]) -> None:
        for key, rows in list(self.buffers.items()):
            if not rows:
                continue
            dataset, _ = key
            self._flush_key(key, schema_map[dataset])

    def close(self) -> None:
        for writer in self._open_writers.values():
            writer.close()
        self._open_writers.clear()
        self._open_paths.clear()

    def _flush_key(self, key: tuple[str, str], schema: pa.Schema) -> None:
        dataset, symbol = key
        rows = self.buffers[key]
        if not rows:
            return

        rows_by_bucket: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            ts_ms = self._extract_ts_ms(row)
            date_str = time.strftime("%Y-%m-%d", time.gmtime(ts_ms / 1000))
            hour_str = time.strftime("%H", time.gmtime(ts_ms / 1000))
            slot = "daily"
            if dataset in {"order_book", "trade"}:
                slot = f"T{hour_str}00"
            rows_by_bucket[(date_str, slot)].append(row)

        now_ms = int(time.time() * 1000)
        for (date_str, slot), bucket_rows in rows_by_bucket.items():
            writer_key = (dataset, symbol, date_str, slot)
            writer = self._open_writers.get(writer_key)

            if writer is None:
                out_path = self._build_out_path(dataset=dataset, symbol=symbol, date_str=date_str, slot=slot)
                out_path.parent.mkdir(parents=True, exist_ok=True)
                writer = pq.ParquetWriter(out_path, schema=schema)
                self._open_writers[writer_key] = writer
                self._open_paths[writer_key] = out_path

            table = pa.Table.from_pylist(bucket_rows, schema=schema)
            writer.write_table(table)

            ts_values = [self._extract_ts_ms(r) for r in bucket_rows]
            self.sqlite_index.record_file(
                dataset=dataset,
                symbol=symbol,
                file_path=str(self._open_paths[writer_key]),
                start_ts_ms=min(ts_values),
                end_ts_ms=max(ts_values),
                row_count=len(bucket_rows),
                created_at_ms=now_ms,
            )

        self.buffers[key] = []

    def _build_out_path(self, dataset: str, symbol: str, date_str: str, slot: str) -> Path:
        symbol_name = self._format_symbol(symbol)
        if dataset == "ohlcv":
            file_name = f"{symbol_name}.parquet"
        elif dataset in {"order_book", "trade"}:
            file_name = f"{symbol_name}_{slot}.parquet"
        else:
            file_name = f"{dataset}_{symbol_name}.parquet"
        return self.base_dir / dataset / f"date={date_str}" / file_name

    @staticmethod
    def _format_symbol(symbol: str) -> str:
        symbol_upper = symbol.upper()
        quote_candidates = ["USDT", "USDC", "FDUSD", "BUSD", "BTC", "ETH", "BNB", "USD"]
        for quote in quote_candidates:
            if symbol_upper.endswith(quote) and len(symbol_upper) > len(quote):
                base = symbol_upper[: -len(quote)]
                return f"{base.lower()}_{quote.lower()}"
        return symbol.lower()

    @staticmethod
    def _extract_ts_ms(row: dict[str, Any]) -> int:
        if "exchangeTimestamp" in row:
            return int(row["exchangeTimestamp"])
        if "timestamp" in row:
            return int(row["timestamp"])
        raise KeyError("Row is missing exchangeTimestamp/timestamp")
