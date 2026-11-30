#!/usr/bin/env python3
"""Initialize, inspect, or migrate the SkyBlock Lakehouse SQLite databases."""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from collector.config import Settings
from collector.db import connect_sqlite, init_databases, read_pragmas
from collector.migrations import get_migration_status


def _status_report(settings: Settings) -> dict[str, object]:
    report: dict[str, object] = {
        "catalog_db": str(settings.catalog_db_path),
        "hot_db": str(settings.hot_db_path),
        "databases": {},
    }
    for key, path in (
        ("catalog", settings.catalog_db_path),
        ("hot", settings.hot_db_path),
    ):
        if not path.exists():
            report["databases"][key] = {"exists": False}
            continue
        conn = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)
        try:
            st = get_migration_status(conn, key)  # type: ignore[arg-type]
            integrity = conn.execute("PRAGMA integrity_check;").fetchone()[0]
            report["databases"][key] = {
                "exists": True,
                "integrity_check": integrity,
                "current_version": st.current_version,
                "latest_version": st.latest_version,
                "applied": [{"version": v, "name": n, "applied_at": ts} for v, n, ts in st.applied],
                "pending": [{"version": v, "name": n} for v, n in st.pending],
                "pragmas": read_pragmas(conn),
            }
        finally:
            conn.close()
    return report


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Initialize, inspect, or migrate SkyBlock Lakehouse SQLite databases."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Optional override for data directory (defaults to ./data or LAKEHOUSE_DATA_DIR).",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="Inspect schema versions and pending migrations read-only without modifying DBs.",
    )
    parser.add_argument(
        "--migrate",
        action="store_true",
        help="Apply all pending migrations and initialize directories/pragmas.",
    )
    args = parser.parse_args()

    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    if args.status and not args.migrate:
        print(json.dumps(_status_report(settings), indent=2))
        return 0

    pragmas = init_databases(settings, apply_pending_migrations=True)
    print(
        json.dumps(
            {
                "status": "migrated",
                "catalog_db": str(settings.catalog_db_path),
                "hot_db": str(settings.hot_db_path),
                "lake_dir": str(settings.lake_dir),
                "pragmas": pragmas,
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
