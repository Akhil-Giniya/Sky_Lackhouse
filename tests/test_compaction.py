"""End-to-end tests for DuckDB nightly Parquet compaction, verification, and SQLite pruning."""

from __future__ import annotations

from datetime import datetime, timezone

import duckdb

from collector.catalog import CatalogManager
from collector.db import connect_sqlite, init_databases, write_tx
from scripts.compact_to_parquet import compact_completed_days
from scripts.verify_lakehouse import verify_lakehouse


def _ts(dt_str: str) -> int:
    return int(datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp())


def test_nightly_compaction_and_pruning(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    hot_conn = connect_sqlite(tmp_settings.hot_db_path)

    try:
        catalog = CatalogManager(cat_conn, tmp_settings)
        keys = catalog.ensure_items(["ENCHANTED_DIAMOND", "HYPERION"], "BOTH", _ts("2026-11-28 01:00:00"))

        d28 = _ts("2026-11-28 12:00:00")
        d29 = _ts("2026-11-29 18:30:00")
        d30 = _ts("2026-11-30 05:00:00")

        with write_tx(hot_conn):
            hot_conn.executemany(
                """
                INSERT INTO bz_ticks (
                    ts, item_key, buy_price, sell_price, buy_volume, sell_volume,
                    buy_moving_week, sell_moving_week, buy_orders, sell_orders,
                    top5_buy_vol, top5_sell_vol, top5_buy_vwap, top5_sell_vwap
                ) VALUES (?, ?, 100.0, 95.0, 10, 10, 100, 100, 2, 2, 5, 5, 100.0, 95.0)
                """,
                [
                    (d28, keys["ENCHANTED_DIAMOND"]),
                    (d29, keys["ENCHANTED_DIAMOND"]),
                    (d30, keys["ENCHANTED_DIAMOND"]),
                ],
            )
            hot_conn.executemany(
                """
                INSERT INTO ah_sales (
                    auction_id, ended_ts, item_key, variant_hash, is_bin, price
                ) VALUES (?, ?, ?, 123456789, 1, 1500000000)
                """,
                [
                    ("auc_28", d28, keys["HYPERION"]),
                    ("auc_29", d29, keys["HYPERION"]),
                    ("auc_30", d30, keys["HYPERION"]),
                ],
            )
            hot_conn.execute(
                """
                INSERT INTO ah_supply_snapshots (
                    ts, item_key, bin_count, bid_count, lbin_1, lbin_2, lbin_3, median_bin, clean_lbin_1
                ) VALUES (?, ?, 10, 2, 100, 110, 120, 115, 100)
                """,
                (d29, keys["HYPERION"]),
            )
            hot_conn.execute(
                """
                INSERT INTO event_mayor_states (
                    ts, sb_year, mayor_name, mayor_perks_json, minister_name,
                    minister_perk, election_open, candidates_json, payload_hash
                ) VALUES (?, 380, 'Diana', '["Mythological Ritual"]', NULL, NULL, 0, NULL, 'hash1')
                """,
                (d28,),
            )
            hot_conn.execute(
                """
                INSERT INTO event_external (
                    event_id, detected_ts, event_start_ts, event_end_ts,
                    event_type, title, metadata_json
                ) VALUES ('NEWS:1', ?, NULL, NULL, 'NEWS', 'Update', '{}')
                """,
                (d29,),
            )
    finally:
        cat_conn.close()
        hot_conn.close()

    cutoff = _ts("2026-11-30 00:00:00")
    result = compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff)
    assert result["total_rows_compacted"] == 7
    assert result["wal_checkpointed"] is True

    # Verify Parquet files & Zstd compression via DuckDB
    bz_glob = (tmp_settings.lake_dir / "bz_ticks" / "**" / "*.parquet").as_posix()
    duck = duckdb.connect(":memory:")
    try:
        rows = duck.execute(
            f"SELECT dt, COUNT(*) FROM read_parquet('{bz_glob}', hive_partitioning=true) GROUP BY dt ORDER BY dt"
        ).fetchall()
        assert [(str(r[0]), r[1]) for r in rows] == [("2026-11-28", 1), ("2026-11-29", 1)]
        comp = duck.execute(
            f"SELECT DISTINCT compression FROM parquet_metadata('{bz_glob}')"
        ).fetchall()
        assert [c[0] for c in comp] == ["ZSTD"]
    finally:
        duck.close()

    # Verify today's (2026-11-30) rows stayed in hot_buffer.db and older rows were pruned
    hot_check = connect_sqlite(tmp_settings.hot_db_path)
    try:
        assert hot_check.execute("SELECT COUNT(*) FROM bz_ticks").fetchone()[0] == 1
        assert hot_check.execute("SELECT COUNT(*) FROM ah_sales").fetchone()[0] == 1
        assert hot_check.execute("SELECT COUNT(*) FROM ah_supply_snapshots").fetchone()[0] == 0
    finally:
        hot_check.close()

    # Late-arriving row on 2026-11-29 creates part-001.parquet without overwriting part-000.parquet
    hot_late = connect_sqlite(tmp_settings.hot_db_path)
    try:
        with write_tx(hot_late):
            hot_late.execute(
                """
                INSERT INTO ah_sales (
                    auction_id, ended_ts, item_key, variant_hash, is_bin, price
                ) VALUES ('auc_29_late', ?, 2, 999, 1, 1600000000)
                """,
                (_ts("2026-11-29 23:59:00"),),
            )
    finally:
        hot_late.close()

    result2 = compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff)
    assert result2["total_rows_compacted"] == 1
    assert (tmp_settings.lake_dir / "ah_sales" / "dt=2026-11-29" / "part-000.parquet").exists()
    assert (tmp_settings.lake_dir / "ah_sales" / "dt=2026-11-29" / "part-001.parquet").exists()

    summary = verify_lakehouse(tmp_settings)
    assert summary["parquet_tables"]["ah_sales"]["rows"] == 3
    assert summary["parquet_tables"]["dim_items"]["rows"] == 2

