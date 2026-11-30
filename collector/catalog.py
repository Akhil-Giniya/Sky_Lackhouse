"""Reference catalog manager, source provenance merging, dirty Parquet mirror, and run metrics."""

from __future__ import annotations

import logging
import os
import sqlite3
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from .config import Settings
from .db import write_tx

logger = logging.getLogger(__name__)


def merge_source(existing: str | None, incoming: str) -> str:
    """Merge item source provenance consistently across all catalog write paths."""
    if not existing:
        return incoming
    if existing == incoming or existing == "BOTH":
        return existing
    return "BOTH"


@dataclass(frozen=True)
class _ItemSnapshot:
    item_key: int
    source: str
    display_name: str | None
    tier: str | None
    category: str | None
    npc_sell_price: float | None


class CatalogManager:
    """Manages catalog.db mappings, versioned item metadata, mirror generations, and run telemetry."""

    def __init__(self, conn: sqlite3.Connection, settings: Settings) -> None:
        self.conn = conn
        self.settings = settings
        self._items: dict[str, _ItemSnapshot] = {}
        self._load_cache()

    def _load_cache(self) -> None:
        self._items.clear()
        rows = self.conn.execute(
            """
            SELECT item_key, item_id, source, display_name, tier, category, npc_sell_price
            FROM dim_items
            """
        ).fetchall()
        for row in rows:
            self._items[str(row["item_id"])] = _ItemSnapshot(
                item_key=int(row["item_key"]),
                source=str(row["source"]),
                display_name=row["display_name"],
                tier=row["tier"],
                category=row["category"],
                npc_sell_price=row["npc_sell_price"],
            )

    def get_key(self, item_id: str) -> int | None:
        snap = self._items.get(item_id)
        return snap.item_key if snap else None

    def _bump_generation_in_tx(self) -> None:
        self.conn.execute(
            """
            INSERT INTO catalog_state
                (singleton_id, dim_items_generation, dim_items_parquet_generation)
            VALUES (1, 1, 0)
            ON CONFLICT(singleton_id) DO UPDATE SET
                dim_items_generation = catalog_state.dim_items_generation + 1
            """
        )

    def get_mirror_generations(self) -> tuple[int, int]:
        row = self.conn.execute(
            """
            SELECT dim_items_generation, dim_items_parquet_generation
            FROM catalog_state WHERE singleton_id = 1
            """
        ).fetchone()
        if row is None:
            return 0, 0
        return int(row[0]), int(row[1])

    def ensure_items(self, item_ids: Iterable[str], source: str, now_ts: int) -> dict[str, int]:
        """Ensure all item_ids exist in dim_items, merging source provenance."""
        unique_ids = list(dict.fromkeys(i for i in item_ids if i))
        to_insert: list[tuple[str, str, int, int]] = []
        to_update_source: list[tuple[str, int, str]] = []

        for item_id in unique_ids:
            snap = self._items.get(item_id)
            if snap is None:
                to_insert.append((item_id, source, now_ts, now_ts))
            else:
                merged = merge_source(snap.source, source)
                if merged != snap.source:
                    to_update_source.append((merged, now_ts, item_id))

        if to_insert or to_update_source:
            with write_tx(self.conn):
                if to_insert:
                    self.conn.executemany(
                        """
                        INSERT OR IGNORE INTO dim_items
                            (item_id, source, first_seen_ts, last_seen_ts)
                        VALUES (?, ?, ?, ?)
                        """,
                        to_insert,
                    )
                if to_update_source:
                    self.conn.executemany(
                        """
                        UPDATE dim_items
                        SET source = ?, last_seen_ts = ?
                        WHERE item_id = ?
                        """,
                        to_update_source,
                    )
                self._bump_generation_in_tx()

            self._load_cache()

        return {item_id: self._items[item_id].item_key for item_id in unique_ids}

    def sync_resource_items(
        self,
        items: list[dict[str, Any]],
        now_ts: int,
        *,
        mirror_now: bool = True,
    ) -> int:
        """Upsert /v2/resources/skyblock/items with source merging and full metadata history."""
        changed_versions: list[
            tuple[str, str, str | None, str | None, str | None, float | None]
        ] = []
        upserts: list[tuple[Any, ...]] = []

        for item in items:
            item_id = item.get("id")
            if not item_id:
                continue
            item_id_str = str(item_id)
            display_name = str(item["name"]) if item.get("name") is not None else None
            tier = str(item["tier"]) if item.get("tier") is not None else None
            category = str(item["category"]) if item.get("category") is not None else None
            raw_npc = item.get("npc_sell_price")
            npc_price = float(raw_npc) if raw_npc is not None else None

            existing = self._items.get(item_id_str)
            merged_source = merge_source(existing.source if existing else None, "AH")

            if existing is None:
                changed = True
            else:
                changed = (
                    existing.source != merged_source
                    or existing.display_name != display_name
                    or existing.tier != tier
                    or existing.category != category
                    or existing.npc_sell_price != npc_price
                )

            upserts.append(
                (
                    item_id_str,
                    merged_source,
                    display_name,
                    tier,
                    category,
                    npc_price,
                    now_ts,
                    now_ts,
                )
            )
            if changed:
                changed_versions.append(
                    (item_id_str, merged_source, display_name, tier, category, npc_price)
                )

        if not upserts:
            return 0

        if changed_versions:
            with write_tx(self.conn):
                self.conn.executemany(
                    """
                    INSERT INTO dim_items
                        (item_id, source, display_name, tier, category, npc_sell_price,
                         first_seen_ts, last_seen_ts)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(item_id) DO UPDATE SET
                        source = excluded.source,
                        display_name = excluded.display_name,
                        tier = excluded.tier,
                        category = excluded.category,
                        npc_sell_price = excluded.npc_sell_price,
                        last_seen_ts = excluded.last_seen_ts
                    """,
                    upserts,
                )
                self._load_cache()
                history_rows = [
                    (
                        self._items[item_id_str].item_key,
                        item_id_str,
                        src,
                        display_name,
                        tier,
                        category,
                        npc_price,
                        now_ts,
                    )
                    for item_id_str, src, display_name, tier, category, npc_price in changed_versions
                ]
                self.conn.executemany(
                    """
                    INSERT INTO dim_items_history
                        (item_key, item_id, source, display_name, tier, category, npc_sell_price, recorded_ts)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    history_rows,
                )
                self._bump_generation_in_tx()
        else:
            # Refresh last_seen_ts without bumping mirror generation when no metadata changed
            with write_tx(self.conn):
                self.conn.executemany(
                    "UPDATE dim_items SET last_seen_ts = ? WHERE item_id = ?",
                    [(now_ts, row[0]) for row in upserts],
                )

        if mirror_now:
            self.sync_parquet_mirror_if_dirty()

        return len(changed_versions)

    def sync_parquet_mirror_if_dirty(self, *, force: bool = False) -> Path | None:
        """Rebuild dim_items Parquet mirror if generation is dirty or file is missing."""
        db_gen, pq_gen = self.get_mirror_generations()
        final_path = self.settings.lake_dir / "dim_items" / "part-000.parquet"
        if not force and db_gen <= pq_gen and final_path.exists():
            return None
        return self.mirror_dim_items_to_parquet(target_generation=db_gen)

    def mirror_dim_items_to_parquet(self, *, target_generation: int | None = None) -> Path:
        """Mirror dim_items to Parquet (Zstd level 6), validate, and advance mirror generation."""
        if target_generation is None:
            target_generation, _ = self.get_mirror_generations()

        out_dir = self.settings.lake_dir / "dim_items"
        out_dir.mkdir(parents=True, exist_ok=True)
        final_path = out_dir / "part-000.parquet"
        tmp_path = out_dir / ".part-000.parquet.tmp"

        expected_count = int(self.conn.execute("SELECT COUNT(*) FROM dim_items").fetchone()[0])

        con = duckdb.connect(":memory:")
        try:
            if self.settings.duckdb_extension_dir:
                con.execute(
                    f"SET extension_directory='{self.settings.duckdb_extension_dir.as_posix()}'"
                )
            con.execute("LOAD sqlite")
            db_escaped = self.settings.catalog_db_path.as_posix().replace("'", "''")
            tmp_escaped = tmp_path.as_posix().replace("'", "''")
            con.execute(f"ATTACH '{db_escaped}' AS cat (TYPE SQLITE, READ_ONLY)")
            con.execute(
                f"""
                COPY (
                    SELECT
                        CAST(item_key AS INTEGER) AS item_key,
                        item_id,
                        source,
                        display_name,
                        tier,
                        category,
                        CAST(npc_sell_price AS DOUBLE) AS npc_sell_price,
                        CAST(first_seen_ts AS BIGINT) AS first_seen_ts,
                        CAST(last_seen_ts AS BIGINT) AS last_seen_ts
                    FROM cat.dim_items
                    ORDER BY item_key
                ) TO '{tmp_escaped}' (
                    FORMAT PARQUET,
                    COMPRESSION ZSTD,
                    COMPRESSION_LEVEL 6,
                    ROW_GROUP_SIZE 100000
                )
                """
            )
            pq_count = int(
                con.execute(f"SELECT COUNT(*) FROM read_parquet('{tmp_escaped}')").fetchone()[0]
            )
            if pq_count != expected_count:
                raise RuntimeError(
                    f"dim_items Parquet mirror count mismatch: db={expected_count}, parquet={pq_count}"
                )
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink()
            raise
        finally:
            con.close()

        os.replace(tmp_path, final_path)

        with write_tx(self.conn):
            self.conn.execute(
                """
                INSERT INTO catalog_state
                    (singleton_id, dim_items_generation, dim_items_parquet_generation)
                VALUES (1, ?, ?)
                ON CONFLICT(singleton_id) DO UPDATE SET
                    dim_items_parquet_generation = MAX(
                        catalog_state.dim_items_parquet_generation,
                        excluded.dim_items_parquet_generation
                    )
                """,
                (target_generation, target_generation),
            )
        return final_path

    def get_stream_state(self, stream_name: str) -> tuple[int | None, str | None]:
        row = self.conn.execute(
            "SELECT last_updated_ms, payload_hash FROM stream_state WHERE stream_name = ?",
            (stream_name,),
        ).fetchone()
        if row is None:
            return None, None
        return row["last_updated_ms"], row["payload_hash"]

    def set_stream_state(
        self,
        stream_name: str,
        *,
        last_updated_ms: int | None,
        payload_hash: str | None,
        updated_ts: int,
    ) -> None:
        with write_tx(self.conn):
            self.conn.execute(
                """
                INSERT INTO stream_state (stream_name, last_updated_ms, payload_hash, updated_ts)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(stream_name) DO UPDATE SET
                    last_updated_ms = excluded.last_updated_ms,
                    payload_hash = excluded.payload_hash,
                    updated_ts = excluded.updated_ts
                """,
                (stream_name, last_updated_ms, payload_hash, updated_ts),
            )

    def record_heartbeat(
        self,
        ts: int,
        stream_name: str,
        status: str,
        latency_ms: int | None = None,
        rows_written: int = 0,
        error_msg: str | None = None,
    ) -> None:
        with write_tx(self.conn):
            self.conn.execute(
                """
                INSERT OR REPLACE INTO collector_heartbeats
                    (ts, stream_name, status, latency_ms, rows_written, error_msg)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (ts, stream_name, status, latency_ms, rows_written, error_msg),
            )

    def record_run(
        self,
        *,
        stream_name: str,
        started_ts: int,
        finished_ts: int,
        status: str,
        http_status: int | None = None,
        latency_ms: int | None = None,
        pages_expected: int = 0,
        pages_received: int = 0,
        records_received: int = 0,
        records_decoded: int = 0,
        records_rejected: int = 0,
        rows_inserted: int = 0,
        rows_ignored_duplicate: int = 0,
        error_category: str | None = None,
        error_message: str | None = None,
        run_id: str | None = None,
    ) -> str:
        """Persist structured per-run telemetry and mirrored heartbeat row atomically."""
        rid = run_id or uuid.uuid4().hex
        with write_tx(self.conn):
            self.conn.execute(
                """
                INSERT INTO collector_runs (
                    run_id, stream_name, started_ts, finished_ts, status,
                    http_status, latency_ms, pages_expected, pages_received,
                    records_received, records_decoded, records_rejected,
                    rows_inserted, rows_ignored_duplicate, error_category, error_message
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    rid,
                    stream_name,
                    started_ts,
                    finished_ts,
                    status,
                    http_status,
                    latency_ms,
                    pages_expected,
                    pages_received,
                    records_received,
                    records_decoded,
                    records_rejected,
                    rows_inserted,
                    rows_ignored_duplicate,
                    error_category,
                    error_message,
                ),
            )
            self.conn.execute(
                """
                INSERT OR REPLACE INTO collector_heartbeats
                    (ts, stream_name, status, latency_ms, rows_written, error_msg)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    finished_ts,
                    stream_name,
                    status,
                    latency_ms,
                    rows_inserted,
                    error_message,
                ),
            )
        return rid

    def prune_old_metrics(self, now_ts: int, *, retention_days: int | None = None) -> int:
        """Roll up old heartbeats into daily summaries and prune expired detail rows."""
        days = retention_days if retention_days is not None else self.settings.heartbeat_retention_days
        cutoff = now_ts - days * 86400
        with write_tx(self.conn):
            self.conn.execute(
                """
                INSERT INTO collector_heartbeat_rollups
                    (day_utc, stream_name, status, poll_count, rows_written)
                SELECT
                    strftime('%Y-%m-%d', ts, 'unixepoch') AS day_utc,
                    stream_name,
                    status,
                    COUNT(*) AS poll_count,
                    SUM(COALESCE(rows_written, 0)) AS rows_written
                FROM collector_heartbeats
                WHERE ts < ?
                GROUP BY day_utc, stream_name, status
                ON CONFLICT(day_utc, stream_name, status) DO UPDATE SET
                    poll_count = collector_heartbeat_rollups.poll_count + excluded.poll_count,
                    rows_written = collector_heartbeat_rollups.rows_written + excluded.rows_written
                """,
                (cutoff,),
            )
            cur_hb = self.conn.execute(
                "DELETE FROM collector_heartbeats WHERE ts < ?", (cutoff,)
            )
            cur_runs = self.conn.execute(
                "DELETE FROM collector_runs WHERE finished_ts < ?", (cutoff,)
            )
            return (cur_hb.rowcount or 0) + (cur_runs.rowcount or 0)
