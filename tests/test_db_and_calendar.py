"""Tests for DB init, catalog source separation, rollback safety, mirror recovery, and calendar."""

from __future__ import annotations

import sqlite3

import pytest

from collector.calendar import (
    SB_DAY_SEC,
    SB_YEAR_SEC,
    generate_calendar_events,
    sb_timestamp,
    skyblock_date_at,
)
from collector.catalog import CatalogManager, merge_source
from collector.config import SKYBLOCK_EPOCH_UTC, _resolve_data_dir
from collector.db import connect_sqlite, init_databases
from scripts.verify_lakehouse import verify_lakehouse


def test_require_env_fails_fast_when_missing(monkeypatch) -> None:
    monkeypatch.setenv("SKYBLOCK_REQUIRE_ENV", "1")
    monkeypatch.delenv("LAKEHOUSE_DATA_DIR", raising=False)
    with pytest.raises(RuntimeError, match="LAKEHOUSE_DATA_DIR"):
        _resolve_data_dir()


def test_init_databases_and_wal_pragmas(tmp_settings) -> None:
    pragmas = init_databases(tmp_settings)
    assert pragmas["catalog"]["journal_mode"] == "wal"
    assert pragmas["catalog"]["schema_version"] == 4
    assert pragmas["hot"]["journal_mode"] == "wal"
    assert pragmas["hot"]["schema_version"] == 5


def test_merge_source_separates_catalog_from_market_sources(tmp_settings) -> None:
    assert merge_source(None, "CATALOG") == "CATALOG"
    assert merge_source("CATALOG", "BZ") == "BZ"
    assert merge_source("CATALOG", "AH") == "AH"
    assert merge_source("BZ", "CATALOG") == "BZ"
    assert merge_source("BZ", "AH") == "BOTH"
    assert merge_source("AH", "BZ") == "BOTH"
    assert merge_source("BOTH", "CATALOG") == "BOTH"

    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    try:
        catalog = CatalogManager(cat_conn, tmp_settings)
        catalog.ensure_items(["BOOSTER_COOKIE"], "BZ", 1000)

        # Resource items sync updates metadata_source without falsely changing BZ -> BOTH
        changed = catalog.sync_resource_items(
            [
                {
                    "id": "BOOSTER_COOKIE",
                    "name": "Booster Cookie",
                    "tier": "LEGENDARY",
                    "category": "CONSUMABLE",
                    "npc_sell_price": 0.0,
                },
                {
                    "id": "HYPERION",
                    "name": "Hyperion",
                    "tier": "LEGENDARY",
                    "category": "SWORD",
                    "npc_sell_price": 100.0,
                },
            ],
            now_ts=1100,
        )
        assert changed == 2

        cookie = cat_conn.execute(
            "SELECT source, metadata_source FROM dim_items WHERE item_id = 'BOOSTER_COOKIE'"
        ).fetchone()
        assert cookie["source"] == "BZ"
        assert cookie["metadata_source"] == "RESOURCES_ITEMS"

        hyp = cat_conn.execute(
            "SELECT source, metadata_source FROM dim_items WHERE item_id = 'HYPERION'"
        ).fetchone()
        assert hyp["source"] == "CATALOG"
        assert hyp["metadata_source"] == "RESOURCES_ITEMS"

        # Seeing HYPERION on AH promotes CATALOG -> AH
        catalog.ensure_items(["HYPERION"], "AH", 1200)
        hyp2 = cat_conn.execute(
            "SELECT source FROM dim_items WHERE item_id = 'HYPERION'"
        ).fetchone()
        assert hyp2["source"] == "AH"
    finally:
        cat_conn.close()


def test_catalog_rollback_does_not_mutate_in_memory_cache(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    try:
        catalog = CatalogManager(cat_conn, tmp_settings)
        catalog.sync_resource_items(
            [{"id": "HYPERION", "name": "Hyperion", "tier": "LEGENDARY", "npc_sell_price": 100.0}],
            now_ts=1000,
        )

        # Add a SQLite trigger that forces dim_items_history INSERT to fail mid-transaction
        cat_conn.execute(
            """
            CREATE TRIGGER fail_history_insert BEFORE INSERT ON dim_items_history
            BEGIN
                SELECT RAISE(ABORT, 'simulated history failure');
            END;
            """
        )

        with pytest.raises(sqlite3.DatabaseError, match="simulated history failure"):
            catalog.sync_resource_items(
                [
                    {
                        "id": "HYPERION",
                        "name": "Hyperion v2",
                        "tier": "MYTHIC",
                        "npc_sell_price": 999.0,
                    },
                    {"id": "NEW_ITEM_ROLLBACK", "name": "Should Rollback", "tier": "RARE"},
                ],
                now_ts=1100,
            )

        # Verify DB rolled back AND in-memory cache still matches the original DB state
        assert catalog.get_key("NEW_ITEM_ROLLBACK") is None
        assert catalog._items["HYPERION"].display_name == "Hyperion"
        assert catalog._items["HYPERION"].npc_sell_price == 100.0

        # Drop trigger and retry: update is NOT skipped by stale cache!
        cat_conn.execute("DROP TRIGGER fail_history_insert;")
        changed = catalog.sync_resource_items(
            [
                {
                    "id": "HYPERION",
                    "name": "Hyperion v2",
                    "tier": "MYTHIC",
                    "npc_sell_price": 999.0,
                }
            ],
            now_ts=1200,
        )
        assert changed == 1
        assert catalog._items["HYPERION"].display_name == "Hyperion v2"
    finally:
        cat_conn.close()


def test_dirty_parquet_mirror_recovery_and_metric_pruning(tmp_settings, monkeypatch) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    try:
        catalog = CatalogManager(cat_conn, tmp_settings)

        def boom(*_args, **_kwargs):
            raise OSError("Simulated disk full during mirror")

        monkeypatch.setattr(catalog, "mirror_dim_items_to_parquet", boom)
        with pytest.raises(OSError, match="Simulated disk full"):
            catalog.sync_resource_items(
                [{"id": "DIVAN_ALLOY", "name": "Divan's Alloy", "tier": "LEGENDARY"}],
                now_ts=2000,
                mirror_now=True,
            )

        assert verify_lakehouse(tmp_settings, check_compaction_lag=False)["healthy"] is False

        monkeypatch.undo()
        assert catalog.sync_parquet_mirror_if_dirty() is not None
        assert verify_lakehouse(tmp_settings, check_compaction_lag=False)["healthy"] is True
    finally:
        cat_conn.close()


def test_skyblock_calendar_is_labeled_predicted() -> None:
    d0 = skyblock_date_at(SKYBLOCK_EPOCH_UTC)
    assert (d0.year, d0.month_index, d0.month_name, d0.day, d0.hour) == (
        1, 0, "Early Spring", 1, 0,
    )
    assert skyblock_date_at(SKYBLOCK_EPOCH_UTC + SB_YEAR_SEC).year == 2

    spooky_start = sb_timestamp(300, 8, 29, 0)
    events = generate_calendar_events(spooky_start, lookback_sec=3600, lookahead_sec=86400)
    assert all(ev.metadata.get("is_predicted") is True for ev in events)
    dark_auctions = [ev for ev in events if ev.title == "Dark Auction"]
    assert dark_auctions[1].event_start_ts - dark_auctions[0].event_start_ts == 3 * SB_DAY_SEC
