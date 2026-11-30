"""Tests for migrations, checksum tampering detection, and fail-closed version checks."""

from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path

import pytest

from collector.config import Settings
from collector.db import connect_sqlite, init_databases
from collector.main import MigrationRequiredError, run_collector
from collector.migrations import (
    MigrationIntegrityError,
    get_migration_status,
    table_columns,
)

V01_BACKUP_DIR = Path(__file__).resolve().parent.parent / "backups" / "v0.1-baseline"


def _seed_minimal_v01_dbs(settings: Settings) -> None:
    settings.ensure_directories()
    cat = sqlite3.connect(settings.catalog_db_path)
    cat.executescript(
        """
        CREATE TABLE dim_items (
            item_key INTEGER PRIMARY KEY AUTOINCREMENT,
            item_id TEXT UNIQUE NOT NULL, source TEXT NOT NULL,
            display_name TEXT, tier TEXT, category TEXT, npc_sell_price REAL,
            first_seen_ts INTEGER NOT NULL, last_seen_ts INTEGER NOT NULL
        );
        CREATE TABLE dim_items_history (
            version_id INTEGER PRIMARY KEY AUTOINCREMENT,
            item_key INTEGER NOT NULL, item_id TEXT NOT NULL,
            display_name TEXT, tier TEXT, category TEXT, npc_sell_price REAL,
            recorded_ts INTEGER NOT NULL
        );
        CREATE TABLE stream_state (
            stream_name TEXT PRIMARY KEY, last_updated_ms INTEGER,
            payload_hash TEXT, updated_ts INTEGER NOT NULL
        );
        CREATE TABLE collector_heartbeats (
            ts INTEGER NOT NULL, stream_name TEXT NOT NULL, status TEXT NOT NULL,
            latency_ms INTEGER, rows_written INTEGER DEFAULT 0, error_msg TEXT,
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
    settings = Settings(data_dir=tmp_path / "data")
    settings.ensure_directories()

    if (V01_BACKUP_DIR / "hot" / "hot_buffer.db").exists():
        shutil.copy2(V01_BACKUP_DIR / "catalog" / "catalog.db", settings.catalog_db_path)
        shutil.copy2(V01_BACKUP_DIR / "hot" / "hot_buffer.db", settings.hot_db_path)
    else:
        _seed_minimal_v01_dbs(settings)

    cat_before = sqlite3.connect(settings.catalog_db_path)
    hot_before = sqlite3.connect(settings.hot_db_path)
    pre_items = cat_before.execute("SELECT COUNT(*) FROM dim_items").fetchone()[0]
    pre_sales = hot_before.execute("SELECT COUNT(*) FROM ah_sales").fetchone()[0]
    cat_before.close()
    hot_before.close()

    first = init_databases(settings)
    assert first["catalog"]["schema_version"] == 4
    assert first["hot"]["schema_version"] == 5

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
        assert "runes_json" in table_columns(hot, "ah_sales")
        assert "metadata_source" in table_columns(cat, "dim_items")
        assert get_migration_status(cat, "catalog").pending == ()
        assert get_migration_status(hot, "hot").pending == ()
    finally:
        cat.close()
        hot.close()


def test_migration_fails_closed_on_future_version_and_checksum_mismatch(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat = connect_sqlite(tmp_settings.catalog_db_path)
    try:
        # Simulate unknown future migration version in DB
        cat.execute(
            "INSERT INTO schema_migrations (version, name, applied_at, checksum) VALUES (99, 'future', 1000, 'abc')"
        )
        with pytest.raises(MigrationIntegrityError, match="unknown/future"):
            get_migration_status(cat, "catalog")

        cat.execute("DELETE FROM schema_migrations WHERE version = 99")
        cat.execute("UPDATE schema_migrations SET checksum = 'tampered' WHERE version = 1")
        with pytest.raises(MigrationIntegrityError, match="checksum mismatch"):
            get_migration_status(cat, "catalog")
    finally:
        cat.close()


@pytest.mark.asyncio
async def test_collector_startup_refuses_unmigrated_db_without_auto_migrate(tmp_settings) -> None:
    with pytest.raises(MigrationRequiredError, match="db_init.py --migrate"):
        await run_collector(tmp_settings, once=True, auto_migrate=False)
