"""Add durable compaction_batches manifest and immutable staging tables."""

from __future__ import annotations

import sqlite3

VERSION = 3
NAME = "compaction_batches_and_staging"

SQL = """
CREATE TABLE IF NOT EXISTS compaction_batches (
    batch_id             TEXT PRIMARY KEY,
    table_name           TEXT NOT NULL,
    partition_date       TEXT NOT NULL,
    status               TEXT NOT NULL,
    source_row_count     INTEGER NOT NULL DEFAULT 0,
    output_relative_path TEXT NOT NULL,
    output_sha256        TEXT,
    created_ts           INTEGER NOT NULL,
    exported_ts          INTEGER,
    verified_ts          INTEGER,
    committed_ts         INTEGER,
    cleaned_ts           INTEGER,
    last_error           TEXT
);

CREATE INDEX IF NOT EXISTS idx_compaction_batches_status
    ON compaction_batches (status, table_name, partition_date);

CREATE TABLE IF NOT EXISTS stage_bz_ticks (
    batch_id           TEXT NOT NULL,
    row_fingerprint    TEXT NOT NULL,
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
    PRIMARY KEY (batch_id, ts, item_key)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS stage_ah_sales (
    batch_id               TEXT NOT NULL,
    row_fingerprint        TEXT NOT NULL,
    auction_id             TEXT NOT NULL,
    ended_ts               INTEGER NOT NULL,
    item_key               INTEGER NOT NULL,
    variant_hash           INTEGER NOT NULL,
    variant_schema_version INTEGER NOT NULL,
    variant_fingerprint    TEXT,
    variant_payload_json   TEXT,
    is_bin                 INTEGER NOT NULL,
    price                  INTEGER NOT NULL,
    item_count             INTEGER NOT NULL,
    recomb                 INTEGER NOT NULL,
    stars                  INTEGER NOT NULL,
    hot_potato_count       INTEGER NOT NULL,
    art_of_war_count       INTEGER NOT NULL,
    pet_level              INTEGER,
    pet_candy_used         INTEGER,
    pet_held_item          TEXT,
    reforge                TEXT,
    skin                   TEXT,
    enchants_json          TEXT,
    attributes_json        TEXT,
    gems_json              TEXT,
    PRIMARY KEY (batch_id, auction_id)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS stage_ah_supply_snapshots (
    batch_id           TEXT NOT NULL,
    row_fingerprint    TEXT NOT NULL,
    ts                 INTEGER NOT NULL,
    item_key           INTEGER NOT NULL,
    bin_count          INTEGER NOT NULL,
    bid_count          INTEGER NOT NULL,
    lbin_1             INTEGER,
    lbin_2             INTEGER,
    lbin_3             INTEGER,
    median_bin         INTEGER,
    clean_lbin_1       INTEGER,
    PRIMARY KEY (batch_id, ts, item_key)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS stage_event_mayor_states (
    batch_id           TEXT NOT NULL,
    row_fingerprint    TEXT NOT NULL,
    ts                 INTEGER NOT NULL,
    sb_year            INTEGER NOT NULL,
    mayor_name         TEXT NOT NULL,
    mayor_perks_json   TEXT NOT NULL,
    minister_name      TEXT,
    minister_perk      TEXT,
    election_open      INTEGER NOT NULL,
    candidates_json    TEXT,
    payload_hash       TEXT NOT NULL,
    PRIMARY KEY (batch_id, ts)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS stage_event_external (
    batch_id           TEXT NOT NULL,
    row_fingerprint    TEXT NOT NULL,
    event_id           TEXT NOT NULL,
    detected_ts        INTEGER NOT NULL,
    event_start_ts     INTEGER,
    event_end_ts       INTEGER,
    event_type         TEXT NOT NULL,
    title              TEXT NOT NULL,
    metadata_json      TEXT NOT NULL,
    PRIMARY KEY (batch_id, event_id)
) WITHOUT ROWID;
"""


def upgrade(conn: sqlite3.Connection) -> None:
    for stmt in [s.strip() for s in SQL.split(";") if s.strip()]:
        conn.execute(stmt)

