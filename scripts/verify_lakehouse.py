#!/usr/bin/env python3
"""Integrity verification for SQLite WAL buffer, catalog, heartbeats, and cold Parquet lake."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from collector.config import Settings
from collector.db import connect_sqlite, read_pragmas


def verify_lakehouse(settings: Settings) -> dict[str, object]:
    report: dict[str, object] = {
        "catalog_exists": settings.catalog_db_path.exists(),
        "hot_exists": settings.hot_db_path.exists(),
        "dead_letter_lines": 0,
        "sqlite_pragmas": {},
        "hot_row_counts": {},
        "catalog_counts": {},
        "parquet_tables": {},
    }

    if settings.nbt_dead_letter_path.exists():
        with settings.nbt_dead_letter_path.open("rb") as fh:
            report["dead_letter_lines"] = sum(1 for _ in fh)

    if settings.catalog_db_path.exists():
        cat = connect_sqlite(settings.catalog_db_path)
        try:
            report["sqlite_pragmas"]["catalog"] = read_pragmas(cat)
            report["catalog_counts"] = {
                "dim_items": cat.execute("SELECT COUNT(*) FROM dim_items").fetchone()[0],
                "dim_items_history": cat.execute(
                    "SELECT COUNT(*) FROM dim_items_history"
                ).fetchone()[0],
                "collector_heartbeats": cat.execute(
                    "SELECT COUNT(*) FROM collector_heartbeats"
                ).fetchone()[0],
            }
        finally:
            cat.close()

    if settings.hot_db_path.exists():
        hot = connect_sqlite(settings.hot_db_path)
        try:
            report["sqlite_pragmas"]["hot"] = read_pragmas(hot)
            for tbl in (
                "bz_ticks",
                "ah_sales",
                "ah_supply_snapshots",
                "event_mayor_states",
                "event_external",
            ):
                report["hot_row_counts"][tbl] = hot.execute(
                    f"SELECT COUNT(*) FROM {tbl}"
                ).fetchone()[0]
        finally:
            hot.close()

    duck = duckdb.connect(":memory:")
    try:
        for tbl in (
            "bz_ticks",
            "ah_sales",
            "ah_supply_snapshots",
            "event_mayor_states",
            "event_external",
            "dim_items",
        ):
            tbl_dir = settings.lake_dir / tbl
            files = sorted(tbl_dir.rglob("*.parquet")) if tbl_dir.exists() else []
            if not files:
                report["parquet_tables"][tbl] = {"files": 0, "rows": 0}
                continue
            glob_expr = (tbl_dir / "**" / "*.parquet").as_posix().replace("'", "''")
            use_hive = "true" if tbl != "dim_items" else "false"
            row_count = int(
                duck.execute(
                    f"SELECT COUNT(*) FROM read_parquet('{glob_expr}', hive_partitioning={use_hive})"
                ).fetchone()[0]
            )
            meta = duck.execute(
                f"SELECT DISTINCT compression FROM parquet_metadata('{glob_expr}')"
            ).fetchall()
            report["parquet_tables"][tbl] = {
                "files": len(files),
                "rows": row_count,
                "compressions": [r[0] for r in meta],
            }
    finally:
        duck.close()

    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify SkyBlock Lakehouse integrity.")
    parser.add_argument("--data-dir", type=Path, default=None)
    args = parser.parse_args()

    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    print(json.dumps(verify_lakehouse(settings), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

