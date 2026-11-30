"""Upgrade ah_sales with v2 canonical variant identity and missing upgrade columns."""

from __future__ import annotations

import sqlite3

from collector.migrations import table_columns

VERSION = 2
NAME = "ah_sales_variant_identity_v2"

NEW_COLUMNS: tuple[tuple[str, str], ...] = (
    ("variant_schema_version", "INTEGER NOT NULL DEFAULT 1"),
    ("variant_fingerprint", "TEXT"),
    ("variant_payload_json", "TEXT"),
    ("hot_potato_count", "INTEGER NOT NULL DEFAULT 0"),
    ("art_of_war_count", "INTEGER NOT NULL DEFAULT 0"),
    ("pet_candy_used", "INTEGER"),
    ("pet_held_item", "TEXT"),
)


def upgrade(conn: sqlite3.Connection) -> None:
    existing = table_columns(conn, "ah_sales")
    for col_name, col_def in NEW_COLUMNS:
        if col_name not in existing:
            conn.execute(f"ALTER TABLE ah_sales ADD COLUMN {col_name} {col_def}")

    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_ah_sales_variant_fp
            ON ah_sales (item_key, variant_schema_version, variant_fingerprint, ended_ts)
        """
    )

