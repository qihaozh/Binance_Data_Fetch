from __future__ import annotations

import sqlite3
from pathlib import Path


class SQLiteIndex:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.db_path)
        self._init_tables()

    def _init_tables(self) -> None:
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS files_index (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                dataset TEXT NOT NULL,
                symbol TEXT NOT NULL,
                file_path TEXT NOT NULL,
                start_ts_ms INTEGER,
                end_ts_ms INTEGER,
                row_count INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS checkpoints (
                dataset TEXT NOT NULL,
                symbol TEXT NOT NULL,
                checkpoint_ts_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                PRIMARY KEY (dataset, symbol)
            )
            """
        )
        self.conn.commit()

    def record_file(
        self,
        dataset: str,
        symbol: str,
        file_path: str,
        start_ts_ms: int | None,
        end_ts_ms: int | None,
        row_count: int,
        created_at_ms: int,
    ) -> None:
        self.conn.execute(
            """
            INSERT INTO files_index (
                dataset, symbol, file_path, start_ts_ms, end_ts_ms, row_count, created_at_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (dataset, symbol, file_path, start_ts_ms, end_ts_ms, row_count, created_at_ms),
        )
        self.conn.commit()

    def set_checkpoint(self, dataset: str, symbol: str, checkpoint_ts_ms: int, updated_at_ms: int) -> None:
        self.conn.execute(
            """
            INSERT INTO checkpoints (dataset, symbol, checkpoint_ts_ms, updated_at_ms)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(dataset, symbol)
            DO UPDATE SET checkpoint_ts_ms=excluded.checkpoint_ts_ms, updated_at_ms=excluded.updated_at_ms
            """,
            (dataset, symbol, checkpoint_ts_ms, updated_at_ms),
        )
        self.conn.commit()

    def get_checkpoint(self, dataset: str, symbol: str) -> int | None:
        row = self.conn.execute(
            "SELECT checkpoint_ts_ms FROM checkpoints WHERE dataset=? AND symbol=?",
            (dataset, symbol),
        ).fetchone()
        return None if row is None else int(row[0])

    def close(self) -> None:
        self.conn.close()
