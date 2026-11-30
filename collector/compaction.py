"""Crash-safe staged Parquet compaction with exact bounds, fsync durability, and compare-delete."""

from __future__ import annotations

import fcntl
import hashlib
import logging
import os
import sqlite3
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import orjson

from .catalog import CatalogManager
from .config import Settings
from .db import connect_sqlite, write_tx
from .migrations import get_migration_status

logger = logging.getLogger(__name__)

VALID_BATCH_STATUSES: frozenset[str] = frozenset(
    {"PREPARING", "STAGED", "EXPORTED", "VERIFIED", "COMMITTED", "CLEANED"}
)


class CompactionLockError(RuntimeError):
    """Raised when another compaction/backup worker already holds the process lock."""


@dataclass(frozen=True)
class TableCompactionSpec:
    name: str
    stage_name: str
    ts_col: str
    pk_cols: tuple[str, ...]
    data_cols: tuple[str, ...]
    select_sql: str


COMPACTION_SPECS: dict[str, TableCompactionSpec] = {
    "bz_ticks": TableCompactionSpec(
        name="bz_ticks",
        stage_name="stage_bz_ticks",
        ts_col="ts",
        pk_cols=("ts", "item_key"),
        data_cols=(
            "ts", "item_key", "buy_price", "sell_price",
            "buy_volume", "sell_volume", "buy_moving_week", "sell_moving_week",
            "buy_orders", "sell_orders", "top5_buy_vol", "top5_sell_vol",
            "top5_buy_vwap", "top5_sell_vwap",
        ),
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
    "ah_sales": TableCompactionSpec(
        name="ah_sales",
        stage_name="stage_ah_sales",
        ts_col="ended_ts",
        pk_cols=("auction_id",),
        data_cols=(
            "auction_id", "ended_ts", "item_key", "variant_hash",
            "variant_schema_version", "variant_fingerprint", "variant_payload_json",
            "is_bin", "price", "item_count", "recomb", "stars",
            "hot_potato_count", "art_of_war_count",
            "pet_level", "pet_candy_used", "pet_held_item",
            "reforge", "skin", "enchants_json", "attributes_json", "gems_json", "runes_json",
        ),
        select_sql="""
            auction_id,
            CAST(ended_ts AS BIGINT) AS ended_ts,
            CAST(item_key AS INTEGER) AS item_key,
            CAST(variant_hash AS BIGINT) AS variant_hash,
            CAST(variant_schema_version AS INTEGER) AS variant_schema_version,
            variant_fingerprint,
            variant_payload_json,
            CAST(is_bin AS TINYINT) AS is_bin,
            CAST(price AS BIGINT) AS price,
            CAST(item_count AS INTEGER) AS item_count,
            CAST(recomb AS TINYINT) AS recomb,
            CAST(stars AS TINYINT) AS stars,
            CAST(hot_potato_count AS INTEGER) AS hot_potato_count,
            CAST(art_of_war_count AS INTEGER) AS art_of_war_count,
            CAST(pet_level AS INTEGER) AS pet_level,
            CAST(pet_candy_used AS INTEGER) AS pet_candy_used,
            pet_held_item,
            reforge,
            skin,
            enchants_json,
            attributes_json,
            gems_json,
            runes_json
        """,
    ),
    "ah_supply_snapshots": TableCompactionSpec(
        name="ah_supply_snapshots",
        stage_name="stage_ah_supply_snapshots",
        ts_col="ts",
        pk_cols=("ts", "item_key"),
        data_cols=(
            "ts", "item_key", "bin_count", "bid_count",
            "lbin_1", "lbin_2", "lbin_3", "median_bin", "clean_lbin_1",
        ),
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
    "event_mayor_states": TableCompactionSpec(
        name="event_mayor_states",
        stage_name="stage_event_mayor_states",
        ts_col="ts",
        pk_cols=("ts",),
        data_cols=(
            "ts", "sb_year", "mayor_name", "mayor_perks_json",
            "minister_name", "minister_perk", "election_open",
            "candidates_json", "payload_hash",
        ),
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
    "event_external": TableCompactionSpec(
        name="event_external",
        stage_name="stage_event_external",
        ts_col="detected_ts",
        pk_cols=("event_id",),
        data_cols=(
            "event_id", "detected_ts", "event_start_ts", "event_end_ts",
            "event_type", "title", "metadata_json",
        ),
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
}


def _row_fingerprint_udf(*values: Any) -> str:
    return hashlib.sha256(orjson.dumps(values)).hexdigest()


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _fsync_file_and_dir(path: Path) -> None:
    """Flush file bytes and directory entry to stable storage."""
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    dir_fd = os.open(str(path.parent), os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def _utc_day_bounds(dt_str: str) -> tuple[int, int]:
    day_start = datetime.strptime(dt_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    day_end = day_start + timedelta(days=1)
    return int(day_start.timestamp()), int(day_end.timestamp())


def _connect_duck(settings: Settings) -> duckdb.DuckDBPyConnection:
    duck = duckdb.connect(":memory:")
    if settings.duckdb_extension_dir:
        duck.execute(f"SET extension_directory='{settings.duckdb_extension_dir.as_posix()}'")
    duck.execute("LOAD sqlite")
    hot_escaped = settings.hot_db_path.as_posix().replace("'", "''")
    duck.execute(f"ATTACH '{hot_escaped}' AS hot (TYPE SQLITE, READ_ONLY)")
    return duck


def validate_parquet_file(
    duck: duckdb.DuckDBPyConnection,
    parquet_path: Path,
    spec: TableCompactionSpec,
    expected_count: int,
) -> str:
    escaped = parquet_path.as_posix().replace("'", "''")
    pq_count = int(
        duck.execute(f"SELECT COUNT(*) FROM read_parquet('{escaped}')").fetchone()[0]
    )
    if pq_count != expected_count:
        raise RuntimeError(
            f"Parquet row count mismatch for {parquet_path}: expected={expected_count}, got={pq_count}"
        )

    pk_expr = ", ".join(spec.pk_cols)
    if len(spec.pk_cols) == 1:
        distinct_pks = int(
            duck.execute(
                f"SELECT COUNT(DISTINCT {pk_expr}) FROM read_parquet('{escaped}')"
            ).fetchone()[0]
        )
    else:
        distinct_pks = int(
            duck.execute(
                f"SELECT COUNT(*) FROM (SELECT DISTINCT {pk_expr} FROM read_parquet('{escaped}'))"
            ).fetchone()[0]
        )
    if distinct_pks != pq_count:
        raise RuntimeError(
            f"Duplicate PKs inside batch Parquet {parquet_path}: rows={pq_count}, distinct={distinct_pks}"
        )

    cols = {
        str(r[0])
        for r in duck.execute(f"DESCRIBE SELECT * FROM read_parquet('{escaped}')").fetchall()
    }
    missing_cols = set(spec.data_cols) - cols
    if missing_cols:
        raise RuntimeError(
            f"Parquet {parquet_path} missing expected columns: {sorted(missing_cols)}"
        )

    return file_sha256(parquet_path)


def _stage_batch_chunks(
    hot_conn: sqlite3.Connection,
    spec: TableCompactionSpec,
    *,
    batch_id: str,
    lower_bound: int,
    upper_bound: int,
    chunk_size: int,
) -> int:
    cols_csv = ", ".join(spec.data_cols)
    src_cols_csv = ", ".join(f"src.{c}" for c in spec.data_cols)
    pk_join = " AND ".join(f"stg.{pk} = src.{pk}" for pk in spec.pk_cols)

    total_staged = int(
        hot_conn.execute(
            f"SELECT COUNT(*) FROM {spec.stage_name} WHERE batch_id = ?",
            (batch_id,),
        ).fetchone()[0]
    )

    while True:
        with write_tx(hot_conn):
            before = hot_conn.total_changes
            hot_conn.execute(
                f"""
                INSERT INTO {spec.stage_name} (batch_id, row_fingerprint, {cols_csv})
                SELECT ?, row_fp({src_cols_csv}), {src_cols_csv}
                FROM {spec.name} AS src
                WHERE src.{spec.ts_col} >= ? AND src.{spec.ts_col} < ?
                  AND NOT EXISTS (
                      SELECT 1 FROM {spec.stage_name} AS stg
                      WHERE stg.batch_id = ? AND {pk_join}
                  )
                LIMIT ?
                """,
                (batch_id, lower_bound, upper_bound, batch_id, chunk_size),
            )
            inserted = hot_conn.total_changes - before
            total_staged += inserted
            hot_conn.execute(
                "UPDATE compaction_batches SET source_row_count = ? WHERE batch_id = ?",
                (total_staged, batch_id),
            )
        if inserted == 0:
            break

    return total_staged


def _process_batch(
    hot_conn: sqlite3.Connection,
    duck: duckdb.DuckDBPyConnection,
    settings: Settings,
    batch_row: sqlite3.Row,
    *,
    fault_hook: Callable[[str], None] | None = None,
) -> dict[str, object] | None:
    batch_id = str(batch_row["batch_id"])
    table_name = str(batch_row["table_name"])
    dt_str = str(batch_row["partition_date"])
    status = str(batch_row["status"])
    if status not in VALID_BATCH_STATUSES:
        raise RuntimeError(f"Unsupported compaction batch status {status!r} for {batch_id}")

    spec = COMPACTION_SPECS[table_name]
    rel_path = str(batch_row["output_relative_path"])
    final_path = settings.lake_dir / rel_path
    tmp_path = final_path.with_name(f".{final_path.name}.tmp")
    day_start, day_end = _utc_day_bounds(dt_str)
    lower_bound = int(batch_row["source_min_ts"]) if batch_row["source_min_ts"] is not None else day_start
    upper_bound = int(batch_row["source_max_ts"]) if batch_row["source_max_ts"] is not None else day_end

    def _maybe_fault(stage: str) -> None:
        if fault_hook is not None:
            fault_hook(stage)

    if status == "PREPARING":
        staged_count = _stage_batch_chunks(
            hot_conn,
            spec,
            batch_id=batch_id,
            lower_bound=lower_bound,
            upper_bound=upper_bound,
            chunk_size=settings.compaction_chunk_size,
        )
        if staged_count == 0:
            with write_tx(hot_conn):
                hot_conn.execute(
                    "UPDATE compaction_batches SET status = 'CLEANED', cleaned_ts = ? WHERE batch_id = ?",
                    (int(time.time()), batch_id),
                )
            return None
        with write_tx(hot_conn):
            hot_conn.execute(
                "UPDATE compaction_batches SET status = 'STAGED', source_row_count = ? WHERE batch_id = ?",
                (staged_count, batch_id),
            )
        status = "STAGED"
        _maybe_fault("AFTER_STAGING")

    staged_count = int(
        hot_conn.execute(
            f"SELECT COUNT(*) FROM {spec.stage_name} WHERE batch_id = ?",
            (batch_id,),
        ).fetchone()[0]
    )

    if status == "STAGED":
        final_path.parent.mkdir(parents=True, exist_ok=True)
        if tmp_path.exists():
            tmp_path.unlink()

        if not final_path.exists():
            tmp_escaped = tmp_path.as_posix().replace("'", "''")
            try:
                duck.execute(
                    f"""
                    COPY (
                        SELECT {spec.select_sql}
                        FROM hot.{spec.stage_name}
                        WHERE batch_id = '{batch_id}'
                    ) TO '{tmp_escaped}' (
                        FORMAT PARQUET,
                        COMPRESSION ZSTD,
                        COMPRESSION_LEVEL 6,
                        ROW_GROUP_SIZE 100000
                    )
                    """
                )
                _maybe_fault("DURING_TEMP_WRITE")
                validate_parquet_file(duck, tmp_path, spec, staged_count)
                _fsync_file_and_dir(tmp_path)
                os.replace(tmp_path, final_path)
                _fsync_file_and_dir(final_path)
            except Exception as exc:
                if tmp_path.exists():
                    tmp_path.unlink()
                with write_tx(hot_conn):
                    hot_conn.execute(
                        "UPDATE compaction_batches SET last_error = ? WHERE batch_id = ?",
                        (f"{type(exc).__name__}: {exc}", batch_id),
                    )
                raise

        _maybe_fault("AFTER_RENAME")
        with write_tx(hot_conn):
            hot_conn.execute(
                """
                UPDATE compaction_batches
                SET status = 'EXPORTED', exported_ts = ?, last_error = NULL
                WHERE batch_id = ?
                """,
                (int(time.time()), batch_id),
            )
        status = "EXPORTED"

    if status == "EXPORTED":
        if not final_path.exists():
            with write_tx(hot_conn):
                hot_conn.execute(
                    "UPDATE compaction_batches SET status = 'STAGED' WHERE batch_id = ?",
                    (batch_id,),
                )
            raise RuntimeError(
                f"Expected Parquet file missing for EXPORTED batch {batch_id}: {final_path}"
            )

        sha256 = validate_parquet_file(duck, final_path, spec, staged_count)
        with write_tx(hot_conn):
            hot_conn.execute(
                """
                UPDATE compaction_batches
                SET status = 'VERIFIED', output_sha256 = ?, verified_ts = ?, last_error = NULL
                WHERE batch_id = ?
                """,
                (sha256, int(time.time()), batch_id),
            )
        status = "VERIFIED"
        _maybe_fault("AFTER_VERIFY")

    deleted_count = 0
    if status == "VERIFIED":
        row = hot_conn.execute(
            "SELECT output_sha256 FROM compaction_batches WHERE batch_id = ?",
            (batch_id,),
        ).fetchone()
        recorded_sha = row["output_sha256"] if row else None
        actual_sha = validate_parquet_file(duck, final_path, spec, staged_count)
        if recorded_sha and actual_sha != recorded_sha:
            raise RuntimeError(
                f"Checksum mismatch for {final_path}: expected={recorded_sha}, got={actual_sha}"
            )

        _maybe_fault("DURING_DELETE")

        src_cols_csv = ", ".join(f"{spec.name}.{c}" for c in spec.data_cols)
        pk_match = " AND ".join(f"stg.{pk} = {spec.name}.{pk}" for pk in spec.pk_cols)
        with write_tx(hot_conn):
            before = hot_conn.total_changes
            hot_conn.execute(
                f"""
                DELETE FROM {spec.name}
                WHERE EXISTS (
                    SELECT 1 FROM {spec.stage_name} AS stg
                    WHERE stg.batch_id = ?
                      AND {pk_match}
                      AND stg.row_fingerprint = row_fp({src_cols_csv})
                )
                """,
                (batch_id,),
            )
            deleted_count = hot_conn.total_changes - before
            hot_conn.execute(
                """
                UPDATE compaction_batches
                SET status = 'COMMITTED', committed_ts = ?, last_error = NULL
                WHERE batch_id = ?
                """,
                (int(time.time()), batch_id),
            )
        status = "COMMITTED"
        _maybe_fault("AFTER_DELETE")

    if status == "COMMITTED":
        with write_tx(hot_conn):
            hot_conn.execute(
                f"DELETE FROM {spec.stage_name} WHERE batch_id = ?",
                (batch_id,),
            )
            hot_conn.execute(
                """
                UPDATE compaction_batches
                SET status = 'CLEANED', cleaned_ts = ?
                WHERE batch_id = ?
                """,
                (int(time.time()), batch_id),
            )

    return {
        "batch_id": batch_id,
        "table": table_name,
        "dt": dt_str,
        "rows_staged": staged_count,
        "rows_deleted": deleted_count,
        "file": str(final_path),
    }


def audit_parquet_duplicates(settings: Settings) -> dict[str, dict[str, int]]:
    """Audit Parquet partitions per table for duplicate primary keys across batches."""
    duck = duckdb.connect(":memory:")
    report: dict[str, dict[str, int]] = {}
    try:
        for name, spec in COMPACTION_SPECS.items():
            tbl_dir = settings.lake_dir / name
            files = sorted(tbl_dir.rglob("*.parquet")) if tbl_dir.exists() else []
            if not files:
                report[name] = {"files": 0, "total_rows": 0, "distinct_pks": 0, "duplicates": 0}
                continue
            glob_expr = (tbl_dir / "**" / "*.parquet").as_posix().replace("'", "''")
            total = int(
                duck.execute(
                    f"SELECT COUNT(*) FROM read_parquet('{glob_expr}', hive_partitioning=true)"
                ).fetchone()[0]
            )
            pk_expr = ", ".join(spec.pk_cols)
            if len(spec.pk_cols) == 1:
                distinct = int(
                    duck.execute(
                        f"SELECT COUNT(DISTINCT {pk_expr}) FROM read_parquet('{glob_expr}', hive_partitioning=true)"
                    ).fetchone()[0]
                )
            else:
                distinct = int(
                    duck.execute(
                        f"SELECT COUNT(*) FROM (SELECT DISTINCT {pk_expr} FROM read_parquet('{glob_expr}', hive_partitioning=true))"
                    ).fetchone()[0]
                )
            report[name] = {
                "files": len(files),
                "total_rows": total,
                "distinct_pks": distinct,
                "duplicates": total - distinct,
            }
    finally:
        duck.close()
    return report


def compact_completed_days(
    settings: Settings,
    *,
    cutoff_utc_ts: int | None = None,
    fault_hook: Callable[[str], None] | None = None,
) -> dict[str, object]:
    """Crash-safe staged compaction for completed UTC days (< start_of_today_utc)."""
    if cutoff_utc_ts is None:
        today_utc = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        cutoff_utc_ts = int(today_utc.timestamp())

    if not settings.hot_db_path.exists():
        raise FileNotFoundError(f"hot_buffer.db not found at {settings.hot_db_path}")

    settings.ensure_directories()
    lock_fh = settings.compaction_lock_path.open("a+")
    try:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise CompactionLockError(
                f"Compaction lock already held: {settings.compaction_lock_path}"
            ) from exc

        hot_conn = connect_sqlite(settings.hot_db_path)
        if get_migration_status(hot_conn, "hot").pending:
            hot_conn.close()
            raise RuntimeError("hot_buffer.db has pending migrations; run db_init.py --migrate")
        hot_conn.create_function("row_fp", -1, _row_fingerprint_udf)

        duck = _connect_duck(settings)
        batches_processed: list[dict[str, object]] = []
        total_compacted = 0

        try:
            # 1. Resume any non-terminal batches using their persisted immutable bounds
            pending_rows = hot_conn.execute(
                """
                SELECT * FROM compaction_batches
                WHERE status != 'CLEANED'
                ORDER BY created_ts ASC
                """
            ).fetchall()
            for b_row in pending_rows:
                res = _process_batch(
                    hot_conn, duck, settings, b_row, fault_hook=fault_hook
                )
                if res is not None:
                    batches_processed.append(res)
                    total_compacted += int(res["rows_staged"])

            # 2. Discover new completed UTC dates per table (< cutoff_utc_ts)
            for spec in COMPACTION_SPECS.values():
                dt_rows = hot_conn.execute(
                    f"""
                    SELECT DISTINCT strftime('%Y-%m-%d', {spec.ts_col}, 'unixepoch') AS dt
                    FROM {spec.name}
                    WHERE {spec.ts_col} < ?
                    ORDER BY dt
                    """,
                    (cutoff_utc_ts,),
                ).fetchall()

                for dt_row in dt_rows:
                    dt_str = str(dt_row["dt"])
                    day_start, day_end = _utc_day_bounds(dt_str)
                    upper_bound = min(day_end, cutoff_utc_ts)
                    eligible = int(
                        hot_conn.execute(
                            f"SELECT COUNT(*) FROM {spec.name} "
                            f"WHERE {spec.ts_col} >= ? AND {spec.ts_col} < ?",
                            (day_start, upper_bound),
                        ).fetchone()[0]
                    )
                    if eligible == 0:
                        continue

                    batch_id = uuid.uuid4().hex
                    rel_path = f"{spec.name}/dt={dt_str}/batch-{batch_id}.parquet"
                    now_ts = int(time.time())
                    with write_tx(hot_conn):
                        hot_conn.execute(
                            """
                            INSERT INTO compaction_batches (
                                batch_id, table_name, partition_date, status,
                                source_row_count, output_relative_path, created_ts,
                                source_min_ts, source_max_ts
                            ) VALUES (?, ?, ?, 'PREPARING', 0, ?, ?, ?, ?)
                            """,
                            (batch_id, spec.name, dt_str, rel_path, now_ts, day_start, upper_bound),
                        )

                    staged_count = _stage_batch_chunks(
                        hot_conn,
                        spec,
                        batch_id=batch_id,
                        lower_bound=day_start,
                        upper_bound=upper_bound,
                        chunk_size=settings.compaction_chunk_size,
                    )
                    if staged_count == 0:
                        with write_tx(hot_conn):
                            hot_conn.execute(
                                "UPDATE compaction_batches SET status = 'CLEANED', cleaned_ts = ? WHERE batch_id = ?",
                                (int(time.time()), batch_id),
                            )
                        continue

                    with write_tx(hot_conn):
                        hot_conn.execute(
                            "UPDATE compaction_batches SET status = 'STAGED', source_row_count = ? WHERE batch_id = ?",
                            (staged_count, batch_id),
                        )
                    if fault_hook is not None:
                        fault_hook("AFTER_STAGING")

                    b_row = hot_conn.execute(
                        "SELECT * FROM compaction_batches WHERE batch_id = ?",
                        (batch_id,),
                    ).fetchone()
                    res = _process_batch(
                        hot_conn, duck, settings, b_row, fault_hook=fault_hook
                    )
                    if res is not None:
                        batches_processed.append(res)
                        total_compacted += int(res["rows_staged"])

            wal_result = None
            if total_compacted > 0:
                wal_row = hot_conn.execute("PRAGMA wal_checkpoint(TRUNCATE);").fetchone()
                wal_result = tuple(wal_row) if wal_row else None

            dim_path: Path | None = None
            if settings.catalog_db_path.exists():
                cat_conn = connect_sqlite(settings.catalog_db_path)
                try:
                    if not get_migration_status(cat_conn, "catalog").pending:
                        catalog = CatalogManager(cat_conn, settings)
                        dim_path = catalog.sync_parquet_mirror_if_dirty()
                finally:
                    cat_conn.close()

            dup_audit = audit_parquet_duplicates(settings)
            return {
                "cutoff_utc_ts": cutoff_utc_ts,
                "batches_processed": batches_processed,
                "total_rows_compacted": total_compacted,
                "wal_checkpoint_result": wal_result,
                "dim_items_parquet": str(dim_path) if dim_path else None,
                "duplicate_audit": dup_audit,
            }
        finally:
            duck.close()
            hot_conn.close()
    finally:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        lock_fh.close()
