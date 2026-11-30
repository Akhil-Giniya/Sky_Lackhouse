"""Add v3 runes_json, snapshot invariant counts, and compaction batch source bounds."""

from __future__ import annotations

import sqlite3

from collector.migrations import table_columns

VERSION = 5
NAME = "v021_variant_v3_and_bounds"


def upgrade(conn: sqlite3.Connection) -> None:
    sales_cols = table_columns(conn, "ah_sales")
    if "runes_json" not in sales_cols:
        conn.execute("ALTER TABLE ah_sales ADD COLUMN runes_json TEXT")

    stage_sales_cols = table_columns(conn, "stage_ah_sales")
    if "runes_json" not in stage_sales_cols:
        conn.execute("ALTER TABLE stage_ah_sales ADD COLUMN runes_json TEXT")

    snap_cols = table_columns(conn, "ah_snapshot_runs")
    for col_name, col_def in (
        ("bytes_received", "INTEGER NOT NULL DEFAULT 0"),
        ("auctions_invalid", "INTEGER NOT NULL DEFAULT 0"),
        ("auctions_duplicate_id", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if col_name not in snap_cols:
            conn.execute(f"ALTER TABLE ah_snapshot_runs ADD COLUMN {col_name} {col_def}")

    batch_cols = table_columns(conn, "compaction_batches")
    for col_name, col_def in (
        ("source_min_ts", "INTEGER"),
        ("source_max_ts", "INTEGER"),
    ):
        if col_name not in batch_cols:
            conn.execute(f"ALTER TABLE compaction_batches ADD COLUMN {col_name} {col_def}")
