"""Add structured collector_runs metrics and heartbeat summary rollups."""

from __future__ import annotations

import sqlite3

VERSION = 3
NAME = "collector_runs_and_rollups"

SQL = """
CREATE TABLE IF NOT EXISTS collector_runs (
    run_id                 TEXT PRIMARY KEY,
    stream_name            TEXT NOT NULL,
    started_ts             INTEGER NOT NULL,
    finished_ts            INTEGER NOT NULL,
    status                 TEXT NOT NULL,
    http_status            INTEGER,
    latency_ms             INTEGER,
    pages_expected         INTEGER DEFAULT 0,
    pages_received         INTEGER DEFAULT 0,
    records_received       INTEGER DEFAULT 0,
    records_decoded        INTEGER DEFAULT 0,
    records_rejected       INTEGER DEFAULT 0,
    rows_inserted          INTEGER DEFAULT 0,
    rows_ignored_duplicate INTEGER DEFAULT 0,
    error_category         TEXT,
    error_message          TEXT
);

CREATE INDEX IF NOT EXISTS idx_collector_runs_stream_ts
    ON collector_runs (stream_name, finished_ts);

CREATE TABLE IF NOT EXISTS collector_heartbeat_rollups (
    day_utc       TEXT NOT NULL,
    stream_name   TEXT NOT NULL,
    status        TEXT NOT NULL,
    poll_count    INTEGER NOT NULL DEFAULT 0,
    rows_written  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (day_utc, stream_name, status)
);
"""


def upgrade(conn: sqlite3.Connection) -> None:
    for stmt in [s.strip() for s in SQL.split(";") if s.strip()]:
        conn.execute(stmt)

