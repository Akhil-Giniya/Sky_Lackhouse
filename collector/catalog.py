"""Reference catalog manager (dim_items, version history, stream state, heartbeats)."""

from __future__ import annotations

import logging
import os
import sqlite3
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import duckdb

from .config import Settings
from .db import write_tx

logger = logging.getLogger(__name__)


class CatalogManager:
    """Manages catalog.db mappings, versioned item metadata, state hashes, and heartbeats."""

    def __init__(self, conn: sqlite3.Connection, settings: Settings) -> None:
        self.conn = conn
        self.settings = settings
        self._id_to_key: dict[str, int] = {}
        self._id_to_source: dict[str, str] = {}
        self._id_to_npc_price: dict[str, float | None] = {}
        self._load_cache()

    def _load_cache(self) -> None:
        rows = self.conn.execute(
            "SELECT item_key, item_id, source, npc_sell_price FROM dim_items"
        ).fetchall()
        for row in rows:
            item_id = row["item_id"]
            self._id_to_key[item_id] = int(row["item_key"])
            self._id_to_source[item_id] = str(row["source"])
            self._id_to_npc_price[item_id] = row["npc_sell_price"]

    def get_key(self, item_id: str) -> int | None:
        return self._id_to_key.get(item_id)

    def ensure_items(self, item_ids: Iterable[str], source: str, now_ts: int) -> dict[str, int]:
        """Ensure all item_ids exist in dim_items and return {item_id: item_key}."""
        unique_ids = list(dict.fromkeys(i for i in item_ids if i))
        to_insert: list[tuple[str, str, int, int]] = []
        to_upgrade_both: list[tuple[int, str]] = []

        for item_id in unique_ids:
            existing_src = self._id_to_source.get(item_id)
            if existing_src is None:
                to_insert.append((item_id, source, now_ts, now_ts))
            elif existing_src != source and existing_src != "BOTH":
                to_upgrade_both.append((now_ts, item_id))

        if to_insert or to_upgrade_both:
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
                if to_upgrade_both:
                    self.conn.executemany(
                        """
                        UPDATE dim_items
                        SET source = 'BOTH', last_seen_ts = ?
                        WHERE item_id = ? AND source != 'BOTH'
                        """,
                        to_upgrade_both,
                    )

            missing_or_upgraded = [i for i, _, _, _ in to_insert] + [
                i for _, i in to_upgrade_both
            ]
            if missing_or_upgraded:
                placeholders = ",".join("?" for _ in missing_or_upgraded)
                rows = self.conn.execute(
                    f"SELECT item_key, item_id, source, npc_sell_price FROM dim_items "
                    f"WHERE item_id IN ({placeholders})",
                    missing_or_upgraded,
                ).fetchall()
                for row in rows:
                    item_id = row["item_id"]
                    self._id_to_key[item_id] = int(row["item_key"])
                    self._id_to_source[item_id] = str(row["source"])
                    self._id_to_npc_price[item_id] = row["npc_sell_price"]

        return {item_id: self._id_to_key[item_id] for item_id in unique_ids}

    def sync_resource_items(self, items: list[dict[str, Any]], now_ts: int) -> int:
        """Upsert /v2/resources/skyblock/items and append versioned rows on add/price change."""
        changed_versions: list[tuple[str, str | None, str | None, str | None, float | None]] = []
        upserts: list[tuple[Any, ...]] = []

        for item in items:
            item_id = item.get("id")
            if not item_id:
                continue
            display_name = item.get("name")
            tier = item.get("tier")
            category = item.get("category")
            raw_npc = item.get("npc_sell_price")
            npc_price = float(raw_npc) if raw_npc is not None else None

            is_new = item_id not in self._id_to_key
            old_npc = self._id_to_npc_price.get(item_id)
            price_changed = (not is_new) and (old_npc != npc_price)

            upserts.append(
                (
                    item_id,
                    "AH",
                    display_name,
                    tier,
                    category,
                    npc_price,
                    now_ts,
                    now_ts,
                )
            )
            if is_new or price_changed:
                changed_versions.append((item_id, display_name, tier, category, npc_price))

        if not upserts:
            return 0

        with write_tx(self.conn):
            self.conn.executemany(
                """
                INSERT INTO dim_items
                    (item_id, source, display_name, tier, category, npc_sell_price,
                     first_seen_ts, last_seen_ts)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(item_id) DO UPDATE SET
                    display_name = COALESCE(excluded.display_name, dim_items.display_name),
                    tier = COALESCE(excluded.tier, dim_items.tier),
                    category = COALESCE(excluded.category, dim_items.category),
                    npc_sell_price = COALESCE(excluded.npc_sell_price, dim_items.npc_sell_price),
                    last_seen_ts = excluded.last_seen_ts
                """,
                upserts,
            )

            self._load_cache()

            if changed_versions:
                history_rows = [
                    (
                        self._id_to_key[item_id],
                        item_id,
                        display_name,
                        tier,
                        category,
                        npc_price,
                        now_ts,
                    )
                    for item_id, display_name, tier, category, npc_price in changed_versions
                ]
                self.conn.executemany(
                    """
                    INSERT INTO dim_items_history
                        (item_key, item_id, display_name, tier, category, npc_sell_price, recorded_ts)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    history_rows,
                )

        if changed_versions:
            self.mirror_dim_items_to_parquet()

        return len(changed_versions)

    def mirror_dim_items_to_parquet(self) -> Path:
        """Mirror dim_items to Parquet (Zstd level 6) on catalog change."""
        out_dir = self.settings.lake_dir / "dim_items"
        out_dir.mkdir(parents=True, exist_ok=True)
        final_path = out_dir / "part-000.parquet"
        tmp_path = out_dir / ".part-000.parquet.tmp"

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
        finally:
            con.close()

        os.replace(tmp_path, final_path)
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

