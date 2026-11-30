#!/usr/bin/env python3
"""Nightly atomic compaction from SQLite hot_buffer.db to Zstd Hive-partitioned Parquet."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sqlite3
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from collector.catalog import CatalogManager
from collector.config import Settings
from collector.db import connect_sqlite, write_tx

logger = logging.getLogger("skyblock_compact")


@dataclass(frozen=True)
class TableCompactionSpec:
    name: str
    ts_col: str
    select_sql: str


COMPACTION_SPECS: tuple[TableCompactionSpec, ...] = (
    TableCompactionSpec(
        name="bz_ticks",
        ts_col="ts",
        select_sql="""
            CAST(ts AS BIGINT) AS ts,
            CAST(item_key AS INTEGER) AS item_key,
            CAST(buy_price AS DOUBLE) AS buy_price,
            CAST(sell_price AS DOUBLE) AS sell_price,
            CAST(buy_volume AS BIGINT) AS buy_volume,
            CAST(sell_volume AS BIGINT) AS sell_volume,
            CAST(buy_moving_week AS BIGINT) AS buy_moving_week,
            CAST(sell_moving_week AS BIGINT) AS sell_moving_week,
            CAST(buy_orders AS INTEGER) AS buy_orders,
            CAST(sell_orders AS INTEGER) AS sell_orders,
            CAST(top5_buy_vol AS BIGINT) AS top5_buy_vol,
            CAST(top5_sell_vol AS BIGINT) AS top5_sell_vol,
            CAST(top5_buy_vwap AS DOUBLE) AS top5_buy_vwap,
            CAST(top5_sell_vwap AS DOUBLE) AS top5_sell_vwap
        """,
    ),
    TableCompactionSpec(
        name="ah_sales",
        ts_col="ended_ts",
        select_sql="""
            auction_id,
            CAST(ended_ts AS BIGINT) AS ended_ts,
            CAST(item_key AS INTEGER) AS item_key,
            CAST(variant_hash AS BIGINT) AS variant_hash,
            CAST(is_bin AS TINYINT) AS is_bin,
            CAST(price AS BIGINT) AS price,
            CAST(item_count AS INTEGER) AS item_count,
            CAST(recomb AS TINYINT) AS recomb,
            CAST(stars AS TINYINT) AS stars,
            CAST(pet_level AS INTEGER) AS pet_level,
            reforge,
            skin,
            enchants_json,
            attributes_json,
            gems_json
        """,
    ),
    TableCompactionSpec(
        name="ah_supply_snapshots",
        ts_col="ts",
        select_sql="""
            CAST(ts AS BIGINT) AS ts,
            CAST(item_key AS INTEGER) AS item_key,
            CAST(bin_count AS INTEGER) AS bin_count,
            CAST(bid_count AS INTEGER) AS bid_count,
            CAST(lbin_1 AS BIGINT) AS lbin_1,
            CAST(lbin_2 AS BIGINT) AS lbin_2,
            CAST(lbin_3 AS BIGINT) AS lbin_3,
            CAST(median_bin AS BIGINT) AS median_bin,
            CAST(clean_lbin_1 AS BIGINT) AS clean_lbin_1
        """,
    ),
    TableCompactionSpec(
        name="event_mayor_states",
        ts_col="ts",
        select_sql="""
            CAST(ts AS BIGINT) AS ts,
            CAST(sb_year AS INTEGER) AS sb_year,
            mayor_name,
            mayor_perks_json,
            minister_name,
            minister_perk,
            CAST(election_open AS TINYINT) AS election_open,
            candidates_json,
            payload_hash
        """,
    ),
    TableCompactionSpec(
        name="event_external",
        ts_col="detected_ts",
        select_sql="""
            event_id,
            CAST(detected_ts AS BIGINT) AS detected_ts,
            CAST(event_start_ts AS BIGINT) AS event_start_ts,
            CAST(event_end_ts AS BIGINT) AS event_end_ts,
            event_type,
            title,
            metadata_json
        """,
    ),
)


def _next_part_path(partition_dir: Path) -> Path:
    idx = 0
    while True:
        candidate = partition_dir / f"part-{idx:03d}.parquet"
        if not candidate.exists():
            return candidate
        idx += 1


def _utc_day_bounds(dt_str: str) -> tuple[int, int]:
    day_start = datetime.strptime(dt_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    day_end = day_start + timedelta(days=1)
    return int(day_start.timestamp()), int(day_end.timestamp())


def compact_completed_days(
    settings: Settings,
    *,
    cutoff_utc_ts: int | None = None,
) -> dict[str, object]:
    """Export all completed UTC days (< start_of_today_utc) to Zstd Parquet and prune SQLite."""
    if cutoff_utc_ts is None:
        today_utc = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        cutoff_utc_ts = int(today_utc.timestamp())

    if not settings.hot_db_path.exists():
        raise FileNotFoundError(f"hot_buffer.db not found at {settings.hot_db_path}")

    hot_conn = connect_sqlite(settings.hot_db_path)
    duck = duckdb.connect(":memory:")
    report: dict[str, object] = {
        "cutoff_utc_ts": cutoff_utc_ts,
        "tables": {},
        "total_rows_compacted": 0,
        "wal_checkpointed": False,
    }
    total_deleted = 0

    try:
        if settings.duckdb_extension_dir:
            duck.execute(
                f"SET extension_directory='{settings.duckdb_extension_dir.as_posix()}'"
            )
        duck.execute("LOAD sqlite")
        hot_escaped = settings.hot_db_path.as_posix().replace("'", "''")
        duck.execute(f"ATTACH '{hot_escaped}' AS hot (TYPE SQLITE, READ_ONLY)")

        table_reports: dict[str, list[dict[str, object]]] = {}

        for spec in COMPACTION_SPECS:
            dt_rows = hot_conn.execute(
                f"""
                SELECT DISTINCT strftime('%Y-%m-%d', {spec.ts_col}, 'unixepoch') AS dt
                FROM {spec.name}
                WHERE {spec.ts_col} < ?
                ORDER BY dt
                """,
                (cutoff_utc_ts,),
            ).fetchall()

            table_reports[spec.name] = []
            for row in dt_rows:
                dt_str = str(row["dt"])
                day_start, day_end = _utc_day_bounds(dt_str)
                upper_bound = min(day_end, cutoff_utc_ts)

                sqlite_count = int(
                    hot_conn.execute(
                        f"SELECT COUNT(*) FROM {spec.name} "
                        f"WHERE {spec.ts_col} >= ? AND {spec.ts_col} < ?",
                        (day_start, upper_bound),
                    ).fetchone()[0]
                )
                if sqlite_count == 0:
                    continue

                part_dir = settings.lake_dir / spec.name / f"dt={dt_str}"
                part_dir.mkdir(parents=True, exist_ok=True)
                final_path = _next_part_path(part_dir)
                tmp_path = part_dir / f".{final_path.name}.tmp"
                tmp_escaped = tmp_path.as_posix().replace("'", "''")

                try:
                    duck.execute(
                        f"""
                        COPY (
                            SELECT {spec.select_sql}
                            FROM hot.{spec.name}
                            WHERE {spec.ts_col} >= {day_start}
                              AND {spec.ts_col} < {upper_bound}
                        ) TO '{tmp_escaped}' (
                            FORMAT PARQUET,
                            COMPRESSION ZSTD,
                            COMPRESSION_LEVEL 6,
                            ROW_GROUP_SIZE 100000
                        )
                        """
                    )

                    parquet_count = int(
                        duck.execute(
                            f"SELECT COUNT(*) FROM read_parquet('{tmp_escaped}')"
                        ).fetchone()[0]
                    )
                    if parquet_count != sqlite_count:
                        raise RuntimeError(
                            f"Row count mismatch for {spec.name} dt={dt_str}: "
                            f"sqlite={sqlite_count}, parquet={parquet_count}"
                        )

                    os.replace(tmp_path, final_path)
                except Exception:
                    if tmp_path.exists():
                        tmp_path.unlink()
                    raise

                with write_tx(hot_conn):
                    cur = hot_conn.execute(
                        f"DELETE FROM {spec.name} "
                        f"WHERE {spec.ts_col} >= ? AND {spec.ts_col} < ?",
                        (day_start, upper_bound),
                    )
                    deleted_count = cur.rowcount

                if deleted_count != sqlite_count:
                    logger.warning(
                        "Deleted %d rows for %s dt=%s (expected %d)",
                        deleted_count,
                        spec.name,
                        dt_str,
                        sqlite_count,
                    )

                total_deleted += sqlite_count
                table_reports[spec.name].append(
                    {
                        "dt": dt_str,
                        "rows": sqlite_count,
                        "file": str(final_path),
                    }
                )
                logger.info(
                    "Compacted table=%s dt=%s rows=%d path=%s",
                    spec.name,
                    dt_str,
                    sqlite_count,
                    final_path,
                )

        if total_deleted > 0:
            checkpoint = hot_conn.execute("PRAGMA wal_checkpoint(TRUNCATE);").fetchone()
            report["wal_checkpointed"] = True
            report["wal_checkpoint_result"] = tuple(checkpoint) if checkpoint else None

        # Mirror dim_items to Parquet if catalog.db exists
        if settings.catalog_db_path.exists():
            cat_conn = connect_sqlite(settings.catalog_db_path)
            try:
                catalog = CatalogManager(cat_conn, settings)
                dim_path = catalog.mirror_dim_items_to_parquet()
                report["dim_items_parquet"] = str(dim_path)
            finally:
                cat_conn.close()

        report["tables"] = table_reports
        report["total_rows_compacted"] = total_deleted
        return report
    finally:
        duck.close()
        hot_conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Compact completed UTC days from hot_buffer.db to Zstd Parquet."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Optional override for data directory.",
    )
    parser.add_argument(
        "--before-date",
        type=str,
        default=None,
        help="Compact rows strictly before YYYY-MM-DD 00:00:00 UTC (defaults to today UTC).",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        stream=sys.stdout,
    )

    cutoff_ts: int | None = None
    if args.before_date:
        cutoff_ts = int(
            datetime.strptime(args.before_date, "%Y-%m-%d")
            .replace(tzinfo=timezone.utc)
            .timestamp()
        )

    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    result = compact_completed_days(settings, cutoff_utc_ts=cutoff_ts)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

