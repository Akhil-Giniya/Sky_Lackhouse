"""Tests for crash-safe staged Parquet compaction, compare-and-delete, and locking."""

from __future__ import annotations

from datetime import datetime, timezone

import duckdb
import pytest

from collector.catalog import CatalogManager
from collector.compaction import (
    CompactionLockError,
    audit_parquet_duplicates,
    compact_completed_days,
)
from collector.db import connect_sqlite, init_databases, write_tx
from collector.nbt_normalizer import VARIANT_SCHEMA_VERSION


def _ts(dt_str: str) -> int:
    return int(
        datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S")
        .replace(tzinfo=timezone.utc)
        .timestamp()
    )


def _seed_sample_data(settings) -> dict[str, int]:
    init_databases(settings)
    cat_conn = connect_sqlite(settings.catalog_db_path)
    hot_conn = connect_sqlite(settings.hot_db_path)
    try:
        catalog = CatalogManager(cat_conn, settings)
        keys = catalog.ensure_items(
            ["ENCHANTED_DIAMOND", "HYPERION"], "BOTH", _ts("2026-11-28 01:00:00")
        )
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
                    auction_id, ended_ts, item_key, variant_hash,
                    variant_schema_version, variant_fingerprint, variant_payload_json,
                    is_bin, price, hot_potato_count, art_of_war_count
                ) VALUES (?, ?, ?, 123456789, ?, 'fp_test', '{}', 1, 1500000000, 10, 1)
                """,
                [
                    ("auc_28", d28, keys["HYPERION"], VARIANT_SCHEMA_VERSION),
                    ("auc_29", d29, keys["HYPERION"], VARIANT_SCHEMA_VERSION),
                    ("auc_30", d30, keys["HYPERION"], VARIANT_SCHEMA_VERSION),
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
        return keys
    finally:
        cat_conn.close()
        hot_conn.close()


def test_normal_compaction_late_row_and_compare_and_delete(tmp_settings) -> None:
    keys = _seed_sample_data(tmp_settings)
    cutoff = _ts("2026-11-30 00:00:00")
    res = compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff)
    assert res["total_rows_compacted"] == 7
    assert res["wal_checkpoint_result"] is not None

    # Verify today's rows stayed intact and completed days are CLEANED
    hot = connect_sqlite(tmp_settings.hot_db_path)
    try:
        assert hot.execute("SELECT COUNT(*) FROM bz_ticks").fetchone()[0] == 1
        assert hot.execute("SELECT COUNT(*) FROM ah_sales").fetchone()[0] == 1
        assert hot.execute("SELECT COUNT(*) FROM ah_supply_snapshots").fetchone()[0] == 0
        assert (
            hot.execute(
                "SELECT COUNT(*) FROM compaction_batches WHERE status != 'CLEANED'"
            ).fetchone()[0]
            == 0
        )
    finally:
        hot.close()

    # Check Zstd Parquet schema preserves v2 ah_sales columns
    ah_glob = (tmp_settings.lake_dir / "ah_sales" / "**" / "*.parquet").as_posix()
    duck = duckdb.connect(":memory:")
    try:
        cols = {
            r[0]
            for r in duck.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{ah_glob}', hive_partitioning=true)"
            ).fetchall()
        }
        assert {"variant_schema_version", "variant_fingerprint", "hot_potato_count", "art_of_war_count"} <= cols
        comp = duck.execute(
            f"SELECT DISTINCT compression FROM parquet_metadata('{ah_glob}')"
        ).fetchall()
        assert [c[0] for c in comp] == ["ZSTD"]
    finally:
        duck.close()

    # Late-arriving row on 2026-11-29 compacts into a separate batch without duplicating old rows
    hot = connect_sqlite(tmp_settings.hot_db_path)
    try:
        with write_tx(hot):
            hot.execute(
                """
                INSERT INTO ah_sales (
                    auction_id, ended_ts, item_key, variant_hash,
                    variant_schema_version, variant_fingerprint, is_bin, price
                ) VALUES ('auc_29_late', ?, ?, 999, 2, 'fp_late', 1, 1600000000)
                """,
                (_ts("2026-11-29 23:59:00"), keys["HYPERION"]),
            )
    finally:
        hot.close()

    res2 = compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff)
    assert res2["total_rows_compacted"] == 1
    dup_audit = audit_parquet_duplicates(tmp_settings)
    assert all(v["duplicates"] == 0 for v in dup_audit.values())
    assert dup_audit["ah_sales"]["total_rows"] == 3


@pytest.mark.parametrize(
    "crash_stage",
    [
        "AFTER_STAGING",
        "DURING_TEMP_WRITE",
        "AFTER_RENAME",
        "AFTER_VERIFY",
        "DURING_DELETE",
        "AFTER_DELETE",
    ],
)
def test_compaction_crash_recovery_at_every_stage(tmp_settings, crash_stage: str) -> None:
    _seed_sample_data(tmp_settings)
    cutoff = _ts("2026-11-30 00:00:00")

    crashed_once = False

    def hook(stage: str) -> None:
        nonlocal crashed_once
        if stage == crash_stage and not crashed_once:
            crashed_once = True
            raise RuntimeError(f"Simulated crash at {stage}")

    with pytest.raises(RuntimeError, match="Simulated crash"):
        compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff, fault_hook=hook)

    # Recovery run without fault hook completes cleanly with ZERO duplicate rows
    compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff)

    dup_audit = audit_parquet_duplicates(tmp_settings)
    assert dup_audit["bz_ticks"]["total_rows"] == 2
    assert dup_audit["ah_sales"]["total_rows"] == 2
    assert dup_audit["ah_supply_snapshots"]["total_rows"] == 1
    assert dup_audit["event_mayor_states"]["total_rows"] == 1
    assert dup_audit["event_external"]["total_rows"] == 1
    assert all(v["duplicates"] == 0 for v in dup_audit.values())

    hot = connect_sqlite(tmp_settings.hot_db_path)
    try:
        assert hot.execute("SELECT COUNT(*) FROM bz_ticks").fetchone()[0] == 1
        assert hot.execute("SELECT COUNT(*) FROM ah_sales").fetchone()[0] == 1
        assert (
            hot.execute(
                "SELECT COUNT(*) FROM compaction_batches WHERE status != 'CLEANED'"
            ).fetchone()[0]
            == 0
        )
    finally:
        hot.close()


def test_compare_and_delete_preserves_modified_source_row(tmp_settings) -> None:
    keys = _seed_sample_data(tmp_settings)
    cutoff = _ts("2026-11-30 00:00:00")

    # Simulate a live row modification occurring right after STAGING (during AFTER_STAGING hook)
    modified = False

    def modify_after_staging(stage: str) -> None:
        nonlocal modified
        if stage == "AFTER_STAGING" and not modified:
            modified = True
            conn = connect_sqlite(tmp_settings.hot_db_path)
            try:
                with write_tx(conn):
                    conn.execute(
                        "UPDATE bz_ticks SET buy_price = 999.0 WHERE ts = ? AND item_key = ?",
                        (_ts("2026-11-28 12:00:00"), keys["ENCHANTED_DIAMOND"]),
                    )
            finally:
                conn.close()

    compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff, fault_hook=modify_after_staging)

    # Because buy_price changed from 100.0 -> 999.0 after staging, compare-and-delete MUST preserve it!
    hot = connect_sqlite(tmp_settings.hot_db_path)
    try:
        preserved = hot.execute(
            "SELECT buy_price FROM bz_ticks WHERE ts = ? AND item_key = ?",
            (_ts("2026-11-28 12:00:00"), keys["ENCHANTED_DIAMOND"]),
        ).fetchone()
        assert preserved is not None
        assert preserved["buy_price"] == 999.0
    finally:
        hot.close()


def test_concurrent_compaction_lock_prevents_overlap(tmp_settings) -> None:
    _seed_sample_data(tmp_settings)
    cutoff = _ts("2026-11-30 00:00:00")

    def try_overlap(stage: str) -> None:
        if stage == "AFTER_STAGING":
            with pytest.raises(CompactionLockError):
                compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff)

    compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff, fault_hook=try_overlap)
