"""Initial v0.1 hot_buffer.db schema."""

from __future__ import annotations

import sqlite3

VERSION = 1
NAME = "initial_hot_schema"

SQL = """
CREATE TABLE IF NOT EXISTS bz_ticks (
    ts                 INTEGER NOT NULL,
    item_key           INTEGER NOT NULL,
    buy_price          REAL,
    sell_price         REAL,
    buy_volume         INTEGER,
    sell_volume        INTEGER,
    buy_moving_week    INTEGER,
    sell_moving_week   INTEGER,
    buy_orders         INTEGER,
    sell_orders        INTEGER,
    top5_buy_vol       INTEGER,
    top5_sell_vol      INTEGER,
    top5_buy_vwap      REAL,
    top5_sell_vwap     REAL,
    PRIMARY KEY (ts, item_key)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS ah_sales (
    auction_id         TEXT PRIMARY KEY,
    ended_ts           INTEGER NOT NULL,
    item_key           INTEGER NOT NULL,
    variant_hash       INTEGER NOT NULL,
    is_bin             INTEGER NOT NULL,
    price              INTEGER NOT NULL,
    item_count         INTEGER NOT NULL DEFAULT 1,
    recomb             INTEGER NOT NULL DEFAULT 0,
    stars              INTEGER NOT NULL DEFAULT 0,
    pet_level          INTEGER,
    reforge            TEXT,
    skin               TEXT,
    enchants_json      TEXT,
    attributes_json    TEXT,
    gems_json          TEXT
);

CREATE INDEX IF NOT EXISTS idx_ah_sales_ended_ts
    ON ah_sales (ended_ts);

CREATE INDEX IF NOT EXISTS idx_ah_sales_item_variant
    ON ah_sales (item_key, variant_hash, ended_ts);

CREATE TABLE IF NOT EXISTS ah_supply_snapshots (
    ts                 INTEGER NOT NULL,
    item_key           INTEGER NOT NULL,
    bin_count          INTEGER NOT NULL,
    bid_count          INTEGER NOT NULL,
    lbin_1             INTEGER,
    lbin_2             INTEGER,
    lbin_3             INTEGER,
    median_bin         INTEGER,
    clean_lbin_1       INTEGER,
    PRIMARY KEY (ts, item_key)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS event_mayor_states (
    ts                 INTEGER NOT NULL,
    sb_year            INTEGER NOT NULL,
    mayor_name         TEXT NOT NULL,
    mayor_perks_json   TEXT NOT NULL,
    minister_name      TEXT,
    minister_perk      TEXT,
    election_open      INTEGER NOT NULL,
    candidates_json    TEXT,
    payload_hash       TEXT NOT NULL,
    PRIMARY KEY (ts)
);

CREATE TABLE IF NOT EXISTS event_external (
    event_id           TEXT PRIMARY KEY,
    detected_ts        INTEGER NOT NULL,
    event_start_ts     INTEGER,
    event_end_ts       INTEGER,
    event_type         TEXT NOT NULL,
    title              TEXT NOT NULL,
    metadata_json      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_event_external_detected_ts
    ON event_external (detected_ts);
"""


def upgrade(conn: sqlite3.Connection) -> None:
    for stmt in [s.strip() for s in SQL.split(";") if s.strip()]:
        conn.execute(stmt)

