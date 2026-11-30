"""Separate metadata_source from observed market source on dim_items & dim_items_history."""

from __future__ import annotations

import sqlite3

from collector.migrations import table_columns

VERSION = 4
NAME = "v021_catalog_metadata_source"


def upgrade(conn: sqlite3.Connection) -> None:
    dim_cols = table_columns(conn, "dim_items")
    if "metadata_source" not in dim_cols:
        conn.execute("ALTER TABLE dim_items ADD COLUMN metadata_source TEXT")
        conn.execute(
            """
            UPDATE dim_items
            SET metadata_source = 'RESOURCES_ITEMS'
            WHERE display_name IS NOT NULL OR tier IS NOT NULL OR category IS NOT NULL OR npc_sell_price IS NOT NULL
            """
        )

    hist_cols = table_columns(conn, "dim_items_history")
    if "metadata_source" not in hist_cols:
        conn.execute("ALTER TABLE dim_items_history ADD COLUMN metadata_source TEXT")
