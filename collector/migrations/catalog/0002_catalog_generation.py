"""Add catalog_state generation tracking and source column on dim_items_history."""

from __future__ import annotations

import sqlite3

from collector.migrations import table_columns

VERSION = 2
NAME = "catalog_generation_and_history_source"


def upgrade(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS catalog_state (
            singleton_id                 INTEGER PRIMARY KEY CHECK (singleton_id = 1),
            dim_items_generation         INTEGER NOT NULL DEFAULT 0,
            dim_items_parquet_generation INTEGER NOT NULL DEFAULT 0
        )
        """
    )
    item_count = int(conn.execute("SELECT COUNT(*) FROM dim_items").fetchone()[0])
    initial_gen = 1 if item_count > 0 else 0
    conn.execute(
        """
        INSERT OR IGNORE INTO catalog_state
            (singleton_id, dim_items_generation, dim_items_parquet_generation)
        VALUES (1, ?, 0)
        """,
        (initial_gen,),
    )

    hist_cols = table_columns(conn, "dim_items_history")
    if "source" not in hist_cols:
        conn.execute("ALTER TABLE dim_items_history ADD COLUMN source TEXT")

