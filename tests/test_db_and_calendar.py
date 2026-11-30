"""Tests for DB init, catalog source merge, metadata history, dirty mirror recovery, and calendar."""

from __future__ import annotations

import pytest

from collector.calendar import (
    SB_DAY_SEC,
    SB_YEAR_SEC,
    generate_calendar_events,
    sb_timestamp,
    skyblock_date_at,
)
from collector.catalog import CatalogManager, merge_source
from collector.config import SKYBLOCK_EPOCH_UTC
from collector.db import connect_sqlite, init_databases
from scripts.verify_lakehouse import verify_lakehouse


def test_init_databases_and_wal_pragmas(tmp_settings) -> None:
    pragmas = init_databases(tmp_settings)
    assert pragmas["catalog"]["journal_mode"] == "wal"
    assert pragmas["catalog"]["synchronous"] == 1
    assert pragmas["catalog"]["busy_timeout"] == 5000
    assert pragmas["catalog"]["cache_size"] == -32000
    assert pragmas["catalog"]["schema_version"] == 3

    assert pragmas["hot"]["journal_mode"] == "wal"
    assert pragmas["hot"]["synchronous"] == 1
    assert pragmas["hot"]["busy_timeout"] == 5000
    assert pragmas["hot"]["cache_size"] == -32000
    assert pragmas["hot"]["schema_version"] == 4


def test_merge_source_matrix_and_metadata_history(tmp_settings) -> None:
    assert merge_source(None, "BZ") == "BZ"
    assert merge_source("BZ", "BZ") == "BZ"
    assert merge_source("BZ", "AH") == "BOTH"
    assert merge_source("AH", "BZ") == "BOTH"
    assert merge_source("BOTH", "AH") == "BOTH"
    assert merge_source("BOTH", "BZ") == "BOTH"

    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    try:
        catalog = CatalogManager(cat_conn, tmp_settings)

        # Item seen on BZ first -> resource items sync must merge BZ + AH -> BOTH!
        bz_keys = catalog.ensure_items(["ENCHANTED_DIAMOND", "BOOSTER_COOKIE"], "BZ", 1000)
        assert bz_keys["ENCHANTED_DIAMOND"] != bz_keys["BOOSTER_COOKIE"]

        changed1 = catalog.sync_resource_items(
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
        assert changed1 == 2

        cookie_row = cat_conn.execute(
            "SELECT source FROM dim_items WHERE item_id = 'BOOSTER_COOKIE'"
        ).fetchone()
        assert cookie_row["source"] == "BOTH"

        # Identical sync creates 0 new history rows
        assert (
            catalog.sync_resource_items(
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
            == 0
        )

        # Display name or tier change records history even when price is unchanged
        assert (
            catalog.sync_resource_items(
                [
                    {
                        "id": "HYPERION",
                        "name": "Hyperion (Reforged)",
                        "tier": "MYTHIC",
                        "category": "SWORD",
                        "npc_sell_price": 100.0,
                    }
                ],
                now_ts=1300,
            )
            == 1
        )
        hist_count = cat_conn.execute(
            "SELECT COUNT(*) FROM dim_items_history WHERE item_id = 'HYPERION'"
        ).fetchone()[0]
        assert hist_count == 2
    finally:
        cat_conn.close()


def test_dirty_parquet_mirror_recovery_and_metric_pruning(tmp_settings, monkeypatch) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    try:
        catalog = CatalogManager(cat_conn, tmp_settings)

        # Simulate mirror failure after SQLite commit
        def boom(*_args, **_kwargs):
            raise OSError("Simulated disk full during mirror")

        monkeypatch.setattr(catalog, "mirror_dim_items_to_parquet", boom)
        with pytest.raises(OSError, match="Simulated disk full"):
            catalog.sync_resource_items(
                [{"id": "DIVAN_ALLOY", "name": "Divan's Alloy", "tier": "LEGENDARY"}],
                now_ts=2000,
                mirror_now=True,
            )

        db_gen, pq_gen = catalog.get_mirror_generations()
        assert db_gen > pq_gen

        # Health check explicitly detects stale mirror
        health_bad = verify_lakehouse(tmp_settings)
        assert health_bad["healthy"] is False
        assert any("stale" in f for f in health_bad["failures"])

        # Restore mirror method and recover
        monkeypatch.undo()
        repaired_path = catalog.sync_parquet_mirror_if_dirty()
        assert repaired_path is not None and repaired_path.exists()
        db_gen2, pq_gen2 = catalog.get_mirror_generations()
        assert db_gen2 == pq_gen2

        health_ok = verify_lakehouse(tmp_settings)
        assert health_ok["healthy"] is True

        # Test metric retention rollup & pruning
        old_ts = 1_700_000_000
        recent_ts = old_ts + 20 * 86400
        catalog.record_run(
            stream_name="bazaar",
            started_ts=old_ts,
            finished_ts=old_ts,
            status="OK",
            rows_inserted=500,
        )
        catalog.record_run(
            stream_name="bazaar",
            started_ts=recent_ts,
            finished_ts=recent_ts,
            status="OK",
            rows_inserted=600,
        )
        pruned = catalog.prune_old_metrics(recent_ts, retention_days=14)
        assert pruned >= 2
        assert (
            cat_conn.execute("SELECT COUNT(*) FROM collector_heartbeats").fetchone()[0] == 1
        )
        rollup = cat_conn.execute(
            "SELECT poll_count, rows_written FROM collector_heartbeat_rollups WHERE stream_name='bazaar'"
        ).fetchone()
        assert rollup["poll_count"] == 1
        assert rollup["rows_written"] == 500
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
    dark_auctions = [ev for ev in events if ev.title == "Dark Auction"]
    assert len(dark_auctions) >= 24
    assert dark_auctions[1].event_start_ts - dark_auctions[0].event_start_ts == 3 * SB_DAY_SEC
