"""Tests for SQLite schema migrations, including upgrading real v0.1 database copies."""

from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path

import pytest

from collector.config import Settings
from collector.db import connect_sqlite, init_databases
from collector.migrations import get_migration_status, table_columns

V01_BACKUP_DIR = Path(__file__).resolve().parent.parent / "backups" / "v0.1-baseline"


def _seed_minimal_v01_dbs(settings: Settings) -> None:
    """Create a synthetic v0.1-layout DB pair if local backups directory is absent."""
    settings.ensure_directories()
    cat = sqlite3.connect(settings.catalog_db_path)
    cat.executescript(
        """
        CREATE TABLE dim_items (
            item_key INTEGER PRIMARY KEY AUTOINCREMENT,
            item_id TEXT UNIQUE NOT NULL,
            source TEXT NOT NULL,
            display_name TEXT,
            tier TEXT,
            category TEXT,
            npc_sell_price REAL,
            first_seen_ts INTEGER NOT NULL,
            last_seen_ts INTEGER NOT NULL
        );
        CREATE TABLE dim_items_history (
            version_id INTEGER PRIMARY KEY AUTOINCREMENT,
            item_key INTEGER NOT NULL,
            item_id TEXT NOT NULL,
            display_name TEXT,
            tier TEXT,
            category TEXT,
            npc_sell_price REAL,
            recorded_ts INTEGER NOT NULL
        );
        CREATE TABLE stream_state (
            stream_name TEXT PRIMARY KEY,
            last_updated_ms INTEGER,
            payload_hash TEXT,
            updated_ts INTEGER NOT NULL
        );
        CREATE TABLE collector_heartbeats (
            ts INTEGER NOT NULL,
            stream_name TEXT NOT NULL,
            status TEXT NOT NULL,
            latency_ms INTEGER,
            rows_written INTEGER DEFAULT 0,
            error_msg TEXT,
            PRIMARY KEY (ts, stream_name)
        );
        INSERT INTO dim_items (item_id, source, first_seen_ts, last_seen_ts)
            VALUES ('HYPERION', 'AH', 1000, 1000);
        """
    )
    cat.close()

    hot = sqlite3.connect(settings.hot_db_path)
    hot.executescript(
        """
        CREATE TABLE bz_ticks (
            ts INTEGER NOT NULL, item_key INTEGER NOT NULL,
            buy_price REAL, sell_price REAL,
            buy_volume INTEGER, sell_volume INTEGER,
            buy_moving_week INTEGER, sell_moving_week INTEGER,
            buy_orders INTEGER, sell_orders INTEGER,
            top5_buy_vol INTEGER, top5_sell_vol INTEGER,
            top5_buy_vwap REAL, top5_sell_vwap REAL,
            PRIMARY KEY (ts, item_key)
        ) WITHOUT ROWID;
        CREATE TABLE ah_sales (
            auction_id TEXT PRIMARY KEY, ended_ts INTEGER NOT NULL,
            item_key INTEGER NOT NULL, variant_hash INTEGER NOT NULL,
            is_bin INTEGER NOT NULL, price INTEGER NOT NULL,
            item_count INTEGER NOT NULL DEFAULT 1,
            recomb INTEGER NOT NULL DEFAULT 0, stars INTEGER NOT NULL DEFAULT 0,
            pet_level INTEGER, reforge TEXT, skin TEXT,
            enchants_json TEXT, attributes_json TEXT, gems_json TEXT
        );
        CREATE TABLE ah_supply_snapshots (
            ts INTEGER NOT NULL, item_key INTEGER NOT NULL,
            bin_count INTEGER NOT NULL, bid_count INTEGER NOT NULL,
            lbin_1 INTEGER, lbin_2 INTEGER, lbin_3 INTEGER,
            median_bin INTEGER, clean_lbin_1 INTEGER,
            PRIMARY KEY (ts, item_key)
        ) WITHOUT ROWID;
        CREATE TABLE event_mayor_states (
            ts INTEGER NOT NULL, sb_year INTEGER NOT NULL,
            mayor_name TEXT NOT NULL, mayor_perks_json TEXT NOT NULL,
            minister_name TEXT, minister_perk TEXT,
            election_open INTEGER NOT NULL, candidates_json TEXT,
            payload_hash TEXT NOT NULL, PRIMARY KEY (ts)
        );
        CREATE TABLE event_external (
            event_id TEXT PRIMARY KEY, detected_ts INTEGER NOT NULL,
            event_start_ts INTEGER, event_end_ts INTEGER,
            event_type TEXT NOT NULL, title TEXT NOT NULL, metadata_json TEXT NOT NULL
        );
        INSERT INTO ah_sales (auction_id, ended_ts, item_key, variant_hash, is_bin, price)
            VALUES ('auc_legacy_1', 1700000000, 1, 99999, 1, 1000000000);
        """
    )
    hot.close()


def test_upgrade_from_v01_preserves_data_and_is_idempotent(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    settings = Settings(data_dir=data_dir)
    settings.ensure_directories()

    using_real_backup = (V01_BACKUP_DIR / "hot" / "hot_buffer.db").exists() and (
        V01_BACKUP_DIR / "catalog" / "catalog.db"
    ).exists()

    if using_real_backup:
        shutil.copy2(V01_BACKUP_DIR / "catalog" / "catalog.db", settings.catalog_db_path)
        shutil.copy2(V01_BACKUP_DIR / "hot" / "hot_buffer.db", settings.hot_db_path)
    else:
        _seed_minimal_v01_dbs(settings)

    cat_before = sqlite3.connect(settings.catalog_db_path)
    hot_before = sqlite3.connect(settings.hot_db_path)
    pre_items = cat_before.execute("SELECT COUNT(*) FROM dim_items").fetchone()[0]
    pre_sales = hot_before.execute("SELECT COUNT(*) FROM ah_sales").fetchone()[0]
    pre_bz = hot_before.execute("SELECT COUNT(*) FROM bz_ticks").fetchone()[0]
    cat_before.close()
    hot_before.close()

    # Run migrations
    first = init_databases(settings)
    assert first["catalog"]["schema_version"] == 3
    assert first["hot"]["schema_version"] == 4
    assert len(first["catalog"]["applied_now"]) == 3
    assert len(first["hot"]["applied_now"]) == 4

    # Re-running is a strict no-op
    second = init_databases(settings)
    assert second["catalog"]["applied_now"] == []
    assert second["hot"]["applied_now"] == []

    cat = connect_sqlite(settings.catalog_db_path)
    hot = connect_sqlite(settings.hot_db_path)
    try:
        assert cat.execute("PRAGMA integrity_check;").fetchone()[0] == "ok"
        assert hot.execute("PRAGMA integrity_check;").fetchone()[0] == "ok"
        assert cat.execute("SELECT COUNT(*) FROM dim_items").fetchone()[0] == pre_items
        assert hot.execute("SELECT COUNT(*) FROM ah_sales").fetchone()[0] == pre_sales
        assert hot.execute("SELECT COUNT(*) FROM bz_ticks").fetchone()[0] == pre_bz

        # Legacy ah_sales rows explicitly retain variant_schema_version = 1 and NULL v2 fingerprint
        legacy_versions = {
            r[0]
            for r in hot.execute(
                "SELECT DISTINCT variant_schema_version FROM ah_sales"
            ).fetchall()
        }
        assert legacy_versions == {1}
        assert (
            hot.execute(
                "SELECT COUNT(*) FROM ah_sales WHERE variant_fingerprint IS NOT NULL"
            ).fetchone()[0]
            == 0
        )

        # Verify expected new columns and tables
        assert {
            "variant_schema_version",
            "variant_fingerprint",
            "variant_payload_json",
            "hot_potato_count",
            "art_of_war_count",
            "pet_candy_used",
            "pet_held_item",
        } <= table_columns(hot, "ah_sales")

        hot_tables = {
            r[0]
            for r in hot.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {
            "schema_migrations",
            "compaction_batches",
            "ah_snapshot_runs",
            "stage_bz_ticks",
            "stage_ah_sales",
            "stage_ah_supply_snapshots",
            "stage_event_mayor_states",
            "stage_event_external",
        } <= hot_tables

        cat_tables = {
            r[0]
            for r in cat.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {
            "schema_migrations",
            "catalog_state",
            "collector_runs",
            "collector_heartbeat_rollups",
        } <= cat_tables

        assert get_migration_status(cat, "catalog").pending == ()
        assert get_migration_status(hot, "hot").pending == ()
    finally:
        cat.close()
        hot.close()

