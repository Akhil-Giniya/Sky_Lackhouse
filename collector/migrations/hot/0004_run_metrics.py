"""Add ah_snapshot_runs table for all-or-nothing active AH sweep manifests."""

from __future__ import annotations

import sqlite3

VERSION = 4
NAME = "ah_snapshot_runs"

SQL = """
CREATE TABLE IF NOT EXISTS ah_snapshot_runs (
    run_id                 TEXT PRIMARY KEY,
    last_updated_ms        INTEGER NOT NULL,
    started_ts             INTEGER NOT NULL,
    completed_ts           INTEGER,
    total_pages            INTEGER NOT NULL,
    fetched_pages          INTEGER NOT NULL,
    auctions_received      INTEGER NOT NULL,
    auctions_decoded       INTEGER NOT NULL,
    auctions_rejected      INTEGER NOT NULL,
    auctions_missing_bytes INTEGER NOT NULL DEFAULT 0,
    items_aggregated       INTEGER NOT NULL DEFAULT 0,
    status                 TEXT NOT NULL,
    error_message          TEXT
);

CREATE INDEX IF NOT EXISTS idx_ah_snapshot_runs_ts
    ON ah_snapshot_runs (started_ts);
"""


def upgrade(conn: sqlite3.Connection) -> None:
    for stmt in [s.strip() for s in SQL.split(";") if s.strip()]:
        conn.execute(stmt)

