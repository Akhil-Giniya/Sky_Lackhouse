"""SQLite database initialization, WAL pragmas, and transaction helpers."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from .config import Settings

WAL_PRAGMAS: tuple[str, ...] = (
    "PRAGMA journal_mode=WAL;",
    "PRAGMA synchronous=NORMAL;",
    "PRAGMA busy_timeout=5000;",
    "PRAGMA cache_size=-32000;",
)

CATALOG_SCHEMA_SQL = """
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

HOT_BUFFER_SCHEMA_SQL = """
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


def connect_sqlite(db_path: Path) -> sqlite3.Connection:
    """Open a SQLite connection configured with WAL and lakehouse pragmas."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(db_path),
        timeout=30.0,
        isolation_level=None,  # Explicit BEGIN IMMEDIATE / COMMIT control
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    apply_wal_pragmas(conn)
    return conn


def apply_wal_pragmas(conn: sqlite3.Connection) -> dict[str, object]:
    """Apply required WAL, synchronization, timeout, and cache pragmas."""
    for pragma in WAL_PRAGMAS:
        conn.execute(pragma)
    return read_pragmas(conn)


def read_pragmas(conn: sqlite3.Connection) -> dict[str, object]:
    """Read back active SQLite pragmas for verification."""
    return {
        "journal_mode": conn.execute("PRAGMA journal_mode;").fetchone()[0],
        "synchronous": conn.execute("PRAGMA synchronous;").fetchone()[0],
        "busy_timeout": conn.execute("PRAGMA busy_timeout;").fetchone()[0],
        "cache_size": conn.execute("PRAGMA cache_size;").fetchone()[0],
    }


@contextmanager
def write_tx(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Execute a write batch inside a single BEGIN IMMEDIATE ... COMMIT transaction."""
    conn.execute("BEGIN IMMEDIATE;")
    try:
        yield conn
        conn.execute("COMMIT;")
    except Exception:
        conn.execute("ROLLBACK;")
        raise


def init_databases(settings: Settings) -> dict[str, dict[str, object]]:
    """Create storage directories, initialize both SQLite DBs, and verify pragmas."""
    settings.ensure_directories()

    catalog_conn = connect_sqlite(settings.catalog_db_path)
    try:
        catalog_conn.executescript(CATALOG_SCHEMA_SQL)
        catalog_pragmas = read_pragmas(catalog_conn)
    finally:
        catalog_conn.close()

    hot_conn = connect_sqlite(settings.hot_db_path)
    try:
        hot_conn.executescript(HOT_BUFFER_SCHEMA_SQL)
        hot_pragmas = read_pragmas(hot_conn)
    finally:
        hot_conn.close()

    return {
        "catalog": catalog_pragmas,
        "hot": hot_pragmas,
    }

