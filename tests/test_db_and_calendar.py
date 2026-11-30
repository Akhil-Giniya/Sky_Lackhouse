"""Tests for SQLite DB initialization, WAL pragmas, CatalogManager, and SkyBlock calendar."""

from __future__ import annotations

from collector.calendar import (
    SB_DAY_SEC,
    SB_YEAR_SEC,
    generate_calendar_events,
    sb_timestamp,
    skyblock_date_at,
)
from collector.catalog import CatalogManager
from collector.config import SKYBLOCK_EPOCH_UTC
from collector.db import connect_sqlite, init_databases


def test_init_databases_and_wal_pragmas(tmp_settings) -> None:
    pragmas = init_databases(tmp_settings)
    assert pragmas["catalog"]["journal_mode"] == "wal"
    assert pragmas["catalog"]["synchronous"] == 1
    assert pragmas["catalog"]["busy_timeout"] == 5000
    assert pragmas["catalog"]["cache_size"] == -32000

    assert pragmas["hot"]["journal_mode"] == "wal"
    assert pragmas["hot"]["synchronous"] == 1
    assert pragmas["hot"]["busy_timeout"] == 5000
    assert pragmas["hot"]["cache_size"] == -32000

    cat = connect_sqlite(tmp_settings.catalog_db_path)
    hot = connect_sqlite(tmp_settings.hot_db_path)
    try:
        cat_tables = {
            r[0]
            for r in cat.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        hot_tables = {
            r[0]
            for r in hot.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        assert {"dim_items", "dim_items_history", "stream_state", "collector_heartbeats"} <= cat_tables
        assert {
            "bz_ticks",
            "ah_sales",
            "ah_supply_snapshots",
            "event_mayor_states",
            "event_external",
        } <= hot_tables
    finally:
        cat.close()
        hot.close()


def test_catalog_ensure_items_and_version_history(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    try:
        catalog = CatalogManager(cat_conn, tmp_settings)
        bz_keys = catalog.ensure_items(["ENCHANTED_DIAMOND", "BOOSTER_COOKIE"], "BZ", 1000)
        assert bz_keys["ENCHANTED_DIAMOND"] != bz_keys["BOOSTER_COOKIE"]

        # Seeing BOOSTER_COOKIE on AH upgrades its source to BOTH while preserving key
        ah_keys = catalog.ensure_items(["BOOSTER_COOKIE", "HYPERION"], "AH", 1050)
        assert ah_keys["BOOSTER_COOKIE"] == bz_keys["BOOSTER_COOKIE"]
        src_row = cat_conn.execute(
            "SELECT source FROM dim_items WHERE item_id = 'BOOSTER_COOKIE'"
        ).fetchone()
        assert src_row["source"] == "BOTH"

        # Sync resource items: initial insert creates history rows
        changed1 = catalog.sync_resource_items(
            [
                {
                    "id": "HYPERION",
                    "name": "Hyperion",
                    "tier": "LEGENDARY",
                    "category": "SWORD",
                    "npc_sell_price": 100.0,
                }
            ],
            now_ts=1100,
        )
        assert changed1 == 1
        assert (tmp_settings.lake_dir / "dim_items" / "part-000.parquet").exists()

        # Re-syncing identical price creates 0 new history rows
        changed2 = catalog.sync_resource_items(
            [
                {
                    "id": "HYPERION",
                    "name": "Hyperion",
                    "tier": "LEGENDARY",
                    "category": "SWORD",
                    "npc_sell_price": 100.0,
                }
            ],
            now_ts=1200,
        )
        assert changed2 == 0

        # Updating NPC sell price appends a new versioned row
        changed3 = catalog.sync_resource_items(
            [
                {
                    "id": "HYPERION",
                    "name": "Hyperion",
                    "tier": "LEGENDARY",
                    "category": "SWORD",
                    "npc_sell_price": 250.0,
                }
            ],
            now_ts=1300,
        )
        assert changed3 == 1
        hist_count = cat_conn.execute(
            "SELECT COUNT(*) FROM dim_items_history WHERE item_id = 'HYPERION'"
        ).fetchone()[0]
        assert hist_count == 2
    finally:
        cat_conn.close()


def test_skyblock_calendar_determinism() -> None:
    d0 = skyblock_date_at(SKYBLOCK_EPOCH_UTC)
    assert (d0.year, d0.month_index, d0.month_name, d0.day, d0.hour) == (
        1,
        0,
        "Early Spring",
        1,
        0,
    )

    d_y2 = skyblock_date_at(SKYBLOCK_EPOCH_UTC + SB_YEAR_SEC)
    assert (d_y2.year, d_y2.month_index, d_y2.day) == (2, 0, 1)

    spooky_start = sb_timestamp(300, 8, 29, 0)
    events = generate_calendar_events(spooky_start, lookback_sec=3600, lookahead_sec=86400)
    titles = {ev.title for ev in events}
    assert "Spooky Festival" in titles
    assert "Dark Auction" in titles
    assert "Jacob's Farming Contest" in titles
    # Dark Auction runs every 3 SB days (3600s)
    dark_auctions = [ev for ev in events if ev.title == "Dark Auction"]
    assert len(dark_auctions) >= 24
    assert dark_auctions[1].event_start_ts - dark_auctions[0].event_start_ts == 3 * SB_DAY_SEC

