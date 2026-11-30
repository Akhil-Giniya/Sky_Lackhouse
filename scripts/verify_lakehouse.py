#!/usr/bin/env python3
"""Cross-layer lakehouse health, archive-manifest checksum, lag, and integrity verification."""

from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from collector.compaction import (
    COMPACTION_SPECS,
    audit_parquet_duplicates,
    validate_parquet_file,
)
from collector.config import POLL_INTERVALS_SEC, Settings
from collector.db import read_pragmas
from collector.migrations import MigrationIntegrityError, get_migration_status


def _file_size(path: Path) -> int:
    return path.stat().st_size if path.exists() else 0


def verify_lakehouse(
    settings: Settings,
    *,
    check_staleness: bool = False,
    check_compaction_lag: bool = True,
    now_ts: int | None = None,
) -> dict[str, Any]:
    """Audit SQLite integrity, migrations, manifest checksums, orphan staging, lag, and Parquet."""
    now = now_ts if now_ts is not None else int(time.time())
    today_utc_start = int(
        datetime.fromtimestamp(now, tz=timezone.utc)
        .replace(hour=0, minute=0, second=0, microsecond=0)
        .timestamp()
    )
    failures: list[str] = []
    warnings: list[str] = []

    report: dict[str, Any] = {
        "healthy": True,
        "failures": failures,
        "warnings": warnings,
        "catalog_exists": settings.catalog_db_path.exists(),
        "hot_exists": settings.hot_db_path.exists(),
        "schema_versions": {},
        "sqlite_integrity": {},
        "diagnostic_connection_pragmas": {},
        "sqlite_page_stats": {},
        "storage_bytes": {
            "catalog_db": _file_size(settings.catalog_db_path),
            "catalog_wal": _file_size(settings.catalog_db_path.with_name("catalog.db-wal")),
            "hot_db": _file_size(settings.hot_db_path),
            "hot_wal": _file_size(settings.hot_db_path.with_name("hot_buffer.db-wal")),
            "dead_letter": _file_size(settings.nbt_dead_letter_path),
        },
        "hot_tables": {},
        "compaction_lag": {},
        "orphan_staging_rows": {},
        "manifest_audit": {},
        "catalog_counts": {},
        "catalog_mirror": {},
        "stream_health": {},
        "snapshot_runs": {},
        "compaction_batches": {},
        "parquet_tables": {},
        "parquet_duplicates": {},
    }

    if settings.data_dir.exists():
        usage = shutil.disk_usage(settings.data_dir)
        free_pct = round(100.0 * usage.free / usage.total, 2) if usage.total else 0.0
        report["disk"] = {
            "total_bytes": usage.total,
            "free_bytes": usage.free,
            "free_pct": free_pct,
        }
        if free_pct < 10.0:
            failures.append(f"Low disk free space: {free_pct}%")
        elif free_pct < 20.0:
            warnings.append(f"Disk free space below 20%: {free_pct}%")

    if not settings.catalog_db_path.exists():
        failures.append(f"Missing catalog.db at {settings.catalog_db_path}")
    if not settings.hot_db_path.exists():
        failures.append(f"Missing hot_buffer.db at {settings.hot_db_path}")

    # 1. Inspect catalog.db
    if settings.catalog_db_path.exists():
        cat = sqlite3.connect(f"file:{settings.catalog_db_path.as_posix()}?mode=ro", uri=True)
        cat.row_factory = sqlite3.Row
        try:
            integrity = cat.execute("PRAGMA integrity_check;").fetchone()[0]
            report["sqlite_integrity"]["catalog"] = integrity
            if integrity != "ok":
                failures.append(f"catalog.db integrity_check failed: {integrity}")

            report["diagnostic_connection_pragmas"]["catalog"] = read_pragmas(cat)
            report["sqlite_page_stats"]["catalog"] = {
                "page_count": cat.execute("PRAGMA page_count;").fetchone()[0],
                "freelist_count": cat.execute("PRAGMA freelist_count;").fetchone()[0],
            }
            try:
                st = get_migration_status(cat, "catalog")
                report["schema_versions"]["catalog"] = {
                    "current": st.current_version,
                    "latest": st.latest_version,
                    "pending": [f"{v}:{n}" for v, n in st.pending],
                }
                if st.pending:
                    failures.append(f"catalog.db has pending migrations: {st.pending}")
            except MigrationIntegrityError as exc:
                failures.append(str(exc))

            report["catalog_counts"] = {
                "dim_items": cat.execute("SELECT COUNT(*) FROM dim_items").fetchone()[0],
                "dim_items_history": cat.execute("SELECT COUNT(*) FROM dim_items_history").fetchone()[0],
                "collector_heartbeats": cat.execute("SELECT COUNT(*) FROM collector_heartbeats").fetchone()[0],
            }

            has_cat_state = (
                cat.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='catalog_state'"
                ).fetchone()
                is not None
            )
            if has_cat_state:
                cs = cat.execute(
                    "SELECT dim_items_generation, dim_items_parquet_generation FROM catalog_state WHERE singleton_id = 1"
                ).fetchone()
                db_gen = int(cs[0]) if cs else 0
                pq_gen = int(cs[1]) if cs else 0
                pq_file = settings.lake_dir / "dim_items" / "part-000.parquet"
                report["catalog_mirror"] = {
                    "dim_items_generation": db_gen,
                    "dim_items_parquet_generation": pq_gen,
                    "parquet_exists": pq_file.exists(),
                }
                if db_gen > pq_gen:
                    failures.append(
                        f"dim_items Parquet mirror is stale: db_gen={db_gen} > pq_gen={pq_gen}"
                    )
                if db_gen > 0 and not pq_file.exists():
                    failures.append("dim_items Parquet file missing despite non-zero catalog generation")

            has_runs = (
                cat.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='collector_runs'"
                ).fetchone()
                is not None
            )
            if has_runs:
                report["catalog_counts"]["collector_runs"] = cat.execute(
                    "SELECT COUNT(*) FROM collector_runs"
                ).fetchone()[0]
                for stream_name, interval in POLL_INTERVALS_SEC.items():
                    last_ok = cat.execute(
                        """
                        SELECT MAX(finished_ts) FROM collector_runs
                        WHERE stream_name = ? AND status IN ('OK', 'SKIPPED_CACHED', 'SKIPPED_NO_NEW_ROWS')
                        """,
                        (stream_name,),
                    ).fetchone()[0]
                    bad_recent = cat.execute(
                        """
                        SELECT COUNT(*) FROM collector_runs
                        WHERE stream_name = ? AND finished_ts >= ? AND status IN ('ERROR', 'HTTP_429', 'DEGRADED')
                        """,
                        (stream_name, now - 3600),
                    ).fetchone()[0]
                    age_sec = (now - int(last_ok)) if last_ok else None
                    report["stream_health"][stream_name] = {
                        "last_success_ts": last_ok,
                        "age_sec": age_sec,
                        "bad_runs_last_1h": bad_recent,
                    }
                    if bad_recent > 0:
                        warnings.append(f"Stream {stream_name} had {bad_recent} error/degraded runs in last 1h")
                    if check_staleness:
                        max_age = int(interval * settings.stale_stream_grace_multiplier)
                        if age_sec is None or age_sec > max_age:
                            failures.append(
                                f"Stream {stream_name} is stale (age={age_sec}s > max={max_age}s)"
                            )
        finally:
            cat.close()

    # 2. Inspect hot_buffer.db & verify every manifest batch against Parquet files
    manifest_expected_rows: dict[str, int] = {k: 0 for k in COMPACTION_SPECS}
    duck = duckdb.connect(":memory:")
    try:
        if settings.hot_db_path.exists():
            hot = sqlite3.connect(f"file:{settings.hot_db_path.as_posix()}?mode=ro", uri=True)
            hot.row_factory = sqlite3.Row
            try:
                integrity = hot.execute("PRAGMA integrity_check;").fetchone()[0]
                report["sqlite_integrity"]["hot"] = integrity
                if integrity != "ok":
                    failures.append(f"hot_buffer.db integrity_check failed: {integrity}")

                report["diagnostic_connection_pragmas"]["hot"] = read_pragmas(hot)
                report["sqlite_page_stats"]["hot"] = {
                    "page_count": hot.execute("PRAGMA page_count;").fetchone()[0],
                    "freelist_count": hot.execute("PRAGMA freelist_count;").fetchone()[0],
                }
                try:
                    st = get_migration_status(hot, "hot")
                    report["schema_versions"]["hot"] = {
                        "current": st.current_version,
                        "latest": st.latest_version,
                        "pending": [f"{v}:{n}" for v, n in st.pending],
                    }
                    if st.pending:
                        failures.append(f"hot_buffer.db has pending migrations: {st.pending}")
                except MigrationIntegrityError as exc:
                    failures.append(str(exc))

                lag_cutoff = today_utc_start - settings.compaction_lag_alert_hours * 3600
                for name, spec in COMPACTION_SPECS.items():
                    row = hot.execute(
                        f"SELECT COUNT(*) AS cnt, MIN({spec.ts_col}) AS min_ts, MAX({spec.ts_col}) AS max_ts FROM {name}"
                    ).fetchone()
                    report["hot_tables"][name] = {
                        "rows": int(row["cnt"]),
                        "min_ts": row["min_ts"],
                        "max_ts": row["max_ts"],
                    }
                    overdue_cnt = int(
                        hot.execute(
                            f"SELECT COUNT(*) FROM {name} WHERE {spec.ts_col} < ?",
                            (min(today_utc_start, lag_cutoff),),
                        ).fetchone()[0]
                    )
                    report["compaction_lag"][name] = overdue_cnt
                    if check_compaction_lag and overdue_cnt > 0:
                        failures.append(
                            f"Compaction lag: {name} still holds {overdue_cnt} uncompacted rows older than completed-day cutoff"
                        )

                has_snap_runs = (
                    hot.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='ah_snapshot_runs'"
                    ).fetchone()
                    is not None
                )
                if has_snap_runs:
                    report["snapshot_runs"] = {
                        str(r[0]): int(r[1])
                        for r in hot.execute(
                            "SELECT status, COUNT(*) FROM ah_snapshot_runs GROUP BY status"
                        ).fetchall()
                    }

                has_batches = (
                    hot.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='compaction_batches'"
                    ).fetchone()
                    is not None
                )
                if has_batches:
                    batch_counts = {
                        str(r[0]): int(r[1])
                        for r in hot.execute(
                            "SELECT status, COUNT(*) FROM compaction_batches GROUP BY status"
                        ).fetchall()
                    }
                    stuck = sum(cnt for st_name, cnt in batch_counts.items() if st_name != "CLEANED")
                    report["compaction_batches"] = batch_counts
                    if stuck > 0:
                        failures.append(f"{stuck} compaction_batches stuck in non-CLEANED state")

                    # Verify every COMMITTED / CLEANED batch file, SHA-256, row count, and schema
                    verified_files = 0
                    manifest_errors = 0
                    committed_rows = hot.execute(
                        """
                        SELECT batch_id, table_name, source_row_count, output_relative_path, output_sha256, status
                        FROM compaction_batches
                        WHERE status IN ('VERIFIED', 'COMMITTED', 'CLEANED')
                        """
                    ).fetchall()
                    for b in committed_rows:
                        tbl = str(b["table_name"])
                        spec = COMPACTION_SPECS.get(tbl)
                        if spec is None:
                            manifest_errors += 1
                            failures.append(f"Unknown table in manifest: {tbl}")
                            continue
                        exp_rows = int(b["source_row_count"])
                        if exp_rows == 0:
                            continue
                        pq_path = settings.lake_dir / str(b["output_relative_path"])
                        if not pq_path.exists():
                            manifest_errors += 1
                            failures.append(
                                f"Archived Parquet missing for batch {b['batch_id']} ({b['status']}): {pq_path}"
                            )
                            continue
                        try:
                            actual_sha = validate_parquet_file(duck, pq_path, spec, exp_rows)
                            if b["output_sha256"] and actual_sha != b["output_sha256"]:
                                manifest_errors += 1
                                failures.append(
                                    f"Archive SHA-256 mismatch for {pq_path}: "
                                    f"manifest={b['output_sha256']}, actual={actual_sha}"
                                )
                                continue
                            if b["status"] in ("COMMITTED", "CLEANED"):
                                manifest_expected_rows[tbl] += exp_rows
                            verified_files += 1
                        except Exception as exc:
                            manifest_errors += 1
                            failures.append(f"Archive validation failed for {pq_path}: {exc}")

                    report["manifest_audit"] = {
                        "batches_checked": len(committed_rows),
                        "files_verified": verified_files,
                        "errors": manifest_errors,
                    }

                    # Detect orphan staging rows (missing batch or already CLEANED)
                    for name, spec in COMPACTION_SPECS.items():
                        orphan_cnt = int(
                            hot.execute(
                                f"""
                                SELECT COUNT(*) FROM {spec.stage_name} stg
                                WHERE NOT EXISTS (
                                    SELECT 1 FROM compaction_batches b
                                    WHERE b.batch_id = stg.batch_id AND b.status != 'CLEANED'
                                )
                                """
                            ).fetchone()[0]
                        )
                        report["orphan_staging_rows"][name] = orphan_cnt
                        if orphan_cnt > 0:
                            failures.append(
                                f"Orphan staging rows detected in {spec.stage_name}: {orphan_cnt}"
                            )
            finally:
                hot.close()

        # 3. Inspect Parquet lake + reconcile manifest row totals + duplicate audit
        for tbl in (*COMPACTION_SPECS.keys(), "dim_items"):
            tbl_dir = settings.lake_dir / tbl
            files = sorted(tbl_dir.rglob("*.parquet")) if tbl_dir.exists() else []
            if not files:
                report["parquet_tables"][tbl] = {"files": 0, "rows": 0}
                if tbl in manifest_expected_rows and manifest_expected_rows[tbl] > 0:
                    failures.append(
                        f"Parquet files missing for {tbl} despite {manifest_expected_rows[tbl]} committed manifest rows"
                    )
                continue
            glob_expr = (tbl_dir / "**" / "*.parquet").as_posix().replace("'", "''")
            use_hive = "true" if tbl != "dim_items" else "false"
            try:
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
                if tbl in manifest_expected_rows and row_count != manifest_expected_rows[tbl]:
                    failures.append(
                        f"Parquet row count reconciliation mismatch for {tbl}: "
                        f"parquet={row_count} != committed_manifest={manifest_expected_rows[tbl]}"
                    )
            except Exception as exc:
                report["parquet_tables"][tbl] = {"files": len(files), "error": str(exc)}
                failures.append(f"Parquet read failed for {tbl}: {exc}")
    finally:
        duck.close()

    try:
        dup_audit = audit_parquet_duplicates(settings)
        report["parquet_duplicates"] = dup_audit
        for tbl, info in dup_audit.items():
            if info["duplicates"] > 0:
                failures.append(f"Parquet table {tbl} has {info['duplicates']} duplicate primary keys")
    except Exception as exc:
        report["parquet_duplicates"] = {"error": str(exc)}
        failures.append(f"Parquet duplicate audit failed: {exc}")

    dl_lines = 0
    if settings.nbt_dead_letter_path.exists():
        with settings.nbt_dead_letter_path.open("rb") as fh:
            dl_lines = sum(1 for _ in fh)
    report["dead_letter_lines"] = dl_lines

    report["healthy"] = len(failures) == 0
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify SkyBlock Lakehouse health and integrity.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument(
        "--check-staleness",
        action="store_true",
        help="Fail if any polling stream has exceeded its staleness threshold.",
    )
    parser.add_argument(
        "--ignore-compaction-lag",
        action="store_true",
        help="Skip failing on uncompacted completed UTC days in hot_buffer.db.",
    )
    args = parser.parse_args(argv)

    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    report = verify_lakehouse(
        settings,
        check_staleness=args.check_staleness,
        check_compaction_lag=not args.ignore_compaction_lag,
    )
    print(json.dumps(report, indent=2))
    return 0 if report["healthy"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
