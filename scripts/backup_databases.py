#!/usr/bin/env python3
"""Consistent online SQLite backup helper using sqlite3.Connection.backup()."""

from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from collector.config import Settings


def backup_sqlite(source: Path, destination: Path) -> dict[str, object]:
    """Perform an online SQLite backup and verify PRAGMA integrity_check == ok."""
    if not source.exists():
        raise FileNotFoundError(f"Source database does not exist: {source}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_dest = destination.with_suffix(destination.suffix + ".tmp")
    if tmp_dest.exists():
        tmp_dest.unlink()

    src_conn = sqlite3.connect(str(source), timeout=30.0)
    dst_conn = sqlite3.connect(str(tmp_dest))
    try:
        src_conn.backup(dst_conn)
        integrity = dst_conn.execute("PRAGMA integrity_check;").fetchone()[0]
        if integrity != "ok":
            raise RuntimeError(f"Backup integrity check failed for {destination}: {integrity}")
    finally:
        dst_conn.close()
        src_conn.close()

    tmp_dest.replace(destination)
    return {
        "source": str(source),
        "destination": str(destination),
        "bytes": destination.stat().st_size,
        "integrity_check": "ok",
    }


def backup_all(settings: Settings, backup_root: Path) -> dict[str, object]:
    """Back up catalog.db, hot_buffer.db, lake, and dead_letter into backup_root."""
    backup_root.mkdir(parents=True, exist_ok=True)
    results: dict[str, object] = {
        "backup_dir": str(backup_root),
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "databases": {},
    }

    if settings.catalog_db_path.exists():
        results["databases"]["catalog"] = backup_sqlite(
            settings.catalog_db_path, backup_root / "catalog" / "catalog.db"
        )
    if settings.hot_db_path.exists():
        results["databases"]["hot"] = backup_sqlite(
            settings.hot_db_path, backup_root / "hot" / "hot_buffer.db"
        )
    if settings.lake_dir.exists():
        lake_dst = backup_root / "lake"
        if lake_dst.exists():
            shutil.rmtree(lake_dst)
        shutil.copytree(settings.lake_dir, lake_dst)
        results["lake_copied"] = True
    if settings.dead_letter_dir.exists():
        dl_dst = backup_root / "dead_letter"
        if dl_dst.exists():
            shutil.rmtree(dl_dst)
        shutil.copytree(settings.dead_letter_dir, dl_dst)
        results["dead_letter_copied"] = True

    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Create verified online SQLite backups.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--dest-dir", type=Path, default=None)
    args = parser.parse_args()

    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest = args.dest_dir or (settings.project_root / "backups" / f"backup-{stamp}")
    report = backup_all(settings, dest)
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

