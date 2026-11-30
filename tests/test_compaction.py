"""Tests for crash-safe staged compaction, manifest verification, lag detection, and backups."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pytest

from collector.catalog import CatalogManager
from collector.compaction import (
    CompactionLockError,
    audit_parquet_duplicates,
    compact_completed_days,
)
from collector.config import Settings
from collector.db import connect_sqlite, init_databases, write_tx
from collector.nbt_normalizer import VARIANT_SCHEMA_VERSION
from scripts.backup_databases import backup_all, restore_backup
from scripts.verify_lakehouse import verify_lakehouse


def _ts(dt_str: str) -> int:
    return int(
        datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S")
        .replace(tzinfo=timezone.utc)
        .timestamp()
    )


def _seed_sample_data(settings: Settings) -> dict[str, int]:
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
                    is_bin, price, hot_potato_count, art_of_war_count, runes_json
                ) VALUES (?, ?, ?, 123456789, ?, 'fp_test', '{}', 1, 1500000000, 10, 1, '{"MUSIC":3}')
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


def test_normal_compaction_verifier_and_archive_tamper_detection(tmp_settings) -> None:
    _seed_sample_data(tmp_settings)
    cutoff = _ts("2026-11-30 00:00:00")

    # Before compaction: verifier detects compaction lag on 2026-11-28/29 rows!
    lag_report = verify_lakehouse(tmp_settings, check_compaction_lag=True, now_ts=_ts("2026-11-30 12:00:00"))
    assert lag_report["healthy"] is False
    assert any("Compaction lag" in f for f in lag_report["failures"])

    res = compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff)
    assert res["total_rows_compacted"] == 7

    # After compaction: verifier passes with full manifest checksum + row reconciliation!
    ok_report = verify_lakehouse(tmp_settings, check_compaction_lag=True, now_ts=_ts("2026-11-30 12:00:00"))
    assert ok_report["healthy"] is True
    assert ok_report["manifest_audit"]["files_verified"] == 7

    # Verify runes_json reached ah_sales Parquet
    ah_glob = (tmp_settings.lake_dir / "ah_sales" / "**" / "*.parquet").as_posix()
    duck = duckdb.connect(":memory:")
    try:
        cols = {
            r[0]
            for r in duck.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{ah_glob}', hive_partitioning=true)"
            ).fetchall()
        }
        assert {"runes_json", "variant_schema_version", "variant_fingerprint"} <= cols
    finally:
        duck.close()

    # Corrupt an archived Parquet file -> verifier MUST detect checksum mismatch or invalid file!
    pq_file = next((tmp_settings.lake_dir / "bz_ticks").rglob("*.parquet"))
    orig_bytes = pq_file.read_bytes()
    pq_file.write_bytes(b"corrupted")
    bad_report = verify_lakehouse(tmp_settings, check_compaction_lag=False)
    assert bad_report["healthy"] is False

    # Delete an archived Parquet file -> verifier MUST detect missing file!
    pq_file.unlink()
    missing_report = verify_lakehouse(tmp_settings, check_compaction_lag=False)
    assert missing_report["healthy"] is False
    assert any("missing" in f.lower() for f in missing_report["failures"])

    # Restore file for cleanliness check
    pq_file.write_bytes(orig_bytes)
    assert verify_lakehouse(tmp_settings, check_compaction_lag=False)["healthy"] is True

    # Orphan staging row detection
    hot = connect_sqlite(tmp_settings.hot_db_path)
    try:
        with write_tx(hot):
            hot.execute(
                """
                INSERT INTO stage_bz_ticks (batch_id, row_fingerprint, ts, item_key)
                VALUES ('orphan_batch', 'fp', 1700000000, 1)
                """
            )
    finally:
        hot.close()
    orphan_report = verify_lakehouse(tmp_settings, check_compaction_lag=False)
    assert orphan_report["healthy"] is False
    assert any("Orphan staging" in f for f in orphan_report["failures"])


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

    compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff)
    dup_audit = audit_parquet_duplicates(tmp_settings)
    assert all(v["duplicates"] == 0 for v in dup_audit.values())
    assert dup_audit["bz_ticks"]["total_rows"] == 2
    assert verify_lakehouse(tmp_settings, check_compaction_lag=False)["healthy"] is True


def test_preparing_crash_preserves_partial_day_bounds(tmp_settings) -> None:
    keys = _seed_sample_data(tmp_settings)
    partial_cutoff = _ts("2026-11-29 19:00:00")
    # Insert a row on 2026-11-29 AFTER partial_cutoff (at 22:00:00)
    hot = connect_sqlite(tmp_settings.hot_db_path)
    try:
        with write_tx(hot):
            hot.execute(
                """
                INSERT INTO bz_ticks (ts, item_key, buy_price, sell_price)
                VALUES (?, ?, 105.0, 99.0)
                """,
                (_ts("2026-11-29 22:00:00"), keys["ENCHANTED_DIAMOND"]),
            )
            # Simulate an interrupted PREPARING batch with source_max_ts = partial_cutoff
            hot.execute(
                """
                INSERT INTO compaction_batches (
                    batch_id, table_name, partition_date, status,
                    source_row_count, output_relative_path, created_ts,
                    source_min_ts, source_max_ts
                ) VALUES (
                    'partial_batch_1', 'bz_ticks', '2026-11-29', 'PREPARING',
                    0, 'bz_ticks/dt=2026-11-29/batch-partial_batch_1.parquet', 1000,
                    ?, ?
                )
                """,
                (_ts("2026-11-29 00:00:00"), partial_cutoff),
            )
    finally:
        hot.close()

    # Resume using the SAME partial_cutoff -> the 22:00 row must remain in hot_buffer.db!
    compact_completed_days(tmp_settings, cutoff_utc_ts=partial_cutoff)
    hot2 = connect_sqlite(tmp_settings.hot_db_path)
    try:
        remaining = hot2.execute(
            "SELECT ts FROM bz_ticks WHERE ts >= ? ORDER BY ts",
            (_ts("2026-11-29 00:00:00"),),
        ).fetchall()
        assert [r[0] for r in remaining] == [
            _ts("2026-11-29 22:00:00"),
            _ts("2026-11-30 05:00:00"),
        ]
    finally:
        hot2.close()


def test_backup_lock_and_verified_restore_drill(tmp_settings, tmp_path: Path) -> None:
    _seed_sample_data(tmp_settings)
    cutoff = _ts("2026-11-30 00:00:00")

    # Backup blocked while compaction holds the lock
    def try_backup_during_compaction(stage: str) -> None:
        if stage == "AFTER_STAGING":
            with pytest.raises(CompactionLockError):
                backup_all(tmp_settings, tmp_path / "blocked_backup")

    compact_completed_days(tmp_settings, cutoff_utc_ts=cutoff, fault_hook=try_backup_during_compaction)

    # Consistent backup + verified restore to a fresh data directory
    backup_dir = tmp_path / "good_backup"
    manifest = backup_all(tmp_settings, backup_dir)
    assert (backup_dir / "manifest.json").exists()
    assert len(manifest["files"]) >= 7

    restored_dir = tmp_path / "restored_data"
    restore_res = restore_backup(backup_dir, restored_dir)
    assert restore_res["verified_files"] == len(manifest["files"])
    restored_settings = Settings(
        data_dir=restored_dir,
        duckdb_extension_dir=tmp_settings.duckdb_extension_dir,
    )
    assert verify_lakehouse(restored_settings, check_compaction_lag=False)["healthy"] is True
