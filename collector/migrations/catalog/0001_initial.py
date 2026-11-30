"""Initial v0.1 catalog.db schema."""

from __future__ import annotations

import sqlite3

VERSION = 1
NAME = "initial_catalog_schema"

SQL = """
CREATE TABLE IF NOT EXISTS dim_items (
    item_key       INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id        TEXT UNIQUE NOT NULL,
    source         TEXT NOT NULL,
    display_name   TEXT,
    tier           TEXT,
    category       TEXT,
    npc_sell_price REAL,
    first_seen_ts  INTEGER NOT NULL,
    last_seen_ts   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_items_history (
    version_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    item_key       INTEGER NOT NULL,
    item_id        TEXT NOT NULL,
    display_name   TEXT,
    tier           TEXT,
    category       TEXT,
    npc_sell_price REAL,
    recorded_ts    INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dim_items_history_item_key
    ON dim_items_history (item_key, recorded_ts);

CREATE TABLE IF NOT EXISTS stream_state (
    stream_name     TEXT PRIMARY KEY,
    last_updated_ms INTEGER,
    payload_hash    TEXT,
    updated_ts      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS collector_heartbeats (
    ts                 INTEGER NOT NULL,
    stream_name        TEXT NOT NULL,
    status             TEXT NOT NULL,
    latency_ms         INTEGER,
    rows_written       INTEGER DEFAULT 0,
    error_msg          TEXT,
    PRIMARY KEY (ts, stream_name)
);

CREATE INDEX IF NOT EXISTS idx_heartbeats_stream_ts
    ON collector_heartbeats (stream_name, ts);
"""


def upgrade(conn: sqlite3.Connection) -> None:
    for stmt in [s.strip() for s in SQL.split(";") if s.strip()]:
        conn.execute(stmt)

