"""Auction House pollers (/v2/skyblock/auctions_ended and /v2/skyblock/auctions)."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import statistics
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from ..catalog import CatalogManager
from ..config import HYPIXEL_ENDPOINTS, Settings
from ..db import write_tx
from ..http_client import HttpFetchError, ResilientHttpClient
from ..nbt_normalizer import NormalizedItem, parse_item_bytes, quarantine_nbt_error

logger = logging.getLogger(__name__)


def _decode_auction_batch(
    auctions: list[dict[str, Any]],
    dead_letter_path: Path,
) -> list[tuple[dict[str, Any], NormalizedItem]]:
    """Decode item_bytes for a batch of auctions in a worker thread."""
    decoded: list[tuple[dict[str, Any], NormalizedItem]] = []
    for auc in auctions:
        auction_id = str(auc.get("auction_id") or auc.get("uuid") or "unknown")
        item_bytes = auc.get("item_bytes")
        if item_bytes is None:
            quarantine_nbt_error(
                dead_letter_path,
                auction_id,
                None,
                ValueError("Missing item_bytes field"),
            )
            continue
        try:
            norm = parse_item_bytes(item_bytes)
        except Exception as exc:
            quarantine_nbt_error(dead_letter_path, auction_id, item_bytes, exc)
            continue
        decoded.append((auc, norm))
    return decoded


class EndedAuctionsPoller:
    """Polls /v2/skyblock/auctions_ended every 45s with rolling 5-minute TTL dedupe."""

    stream_name = "ah_ended"

    def __init__(
        self,
        http: ResilientHttpClient,
        catalog: CatalogManager,
        hot_conn: sqlite3.Connection,
        settings: Settings,
        executor: ThreadPoolExecutor,
        endpoint_url: str | None = None,
    ) -> None:
        self.http = http
        self.catalog = catalog
        self.hot_conn = hot_conn
        self.settings = settings
        self.executor = executor
        self.endpoint_url = endpoint_url or HYPIXEL_ENDPOINTS["ah_ended"]
        self._seen_ids: dict[str, float] = {}

    def _prune_seen(self, now_mono: float) -> None:
        cutoff = now_mono - self.settings.ah_ended_dedup_ttl_sec
        expired = [aid for aid, ts in self._seen_ids.items() if ts < cutoff]
        for aid in expired:
            del self._seen_ids[aid]

    async def poll_once(self) -> int:
        now_ts = int(time.time())
        now_mono = time.monotonic()
        self._prune_seen(now_mono)

        try:
            payload, latency_ms = await self.http.fetch_json(
                self.endpoint_url, stream_name=self.stream_name
            )
        except HttpFetchError as exc:
            self.catalog.record_heartbeat(
                now_ts,
                self.stream_name,
                exc.status,
                latency_ms=exc.latency_ms,
                rows_written=0,
                error_msg=exc.message,
            )
            return 0

        if not payload.get("success", False):
            self.catalog.record_heartbeat(
                now_ts,
                self.stream_name,
                "ERROR",
                latency_ms=latency_ms,
                rows_written=0,
                error_msg=f"API success=false: {payload.get('cause', 'unknown')}",
            )
            return 0

        raw_auctions: list[dict[str, Any]] = payload.get("auctions") or []
        unseen: list[dict[str, Any]] = []
        for auc in raw_auctions:
            aid = str(auc.get("auction_id") or "")
            if not aid or aid in self._seen_ids:
                continue
            self._seen_ids[aid] = now_mono
            unseen.append(auc)

        if not unseen:
            self.catalog.record_heartbeat(
                now_ts,
                self.stream_name,
                "SKIPPED_CACHED",
                latency_ms=latency_ms,
                rows_written=0,
            )
            return 0

        loop = asyncio.get_running_loop()
        decoded = await loop.run_in_executor(
            self.executor,
            _decode_auction_batch,
            unseen,
            self.settings.nbt_dead_letter_path,
        )

        if not decoded:
            self.catalog.record_heartbeat(
                now_ts,
                self.stream_name,
                "OK",
                latency_ms=latency_ms,
                rows_written=0,
            )
            return 0

        item_keys = self.catalog.ensure_items(
            (norm.item_id for _, norm in decoded), source="AH", now_ts=now_ts
        )

        rows: list[tuple[Any, ...]] = []
        for auc, norm in decoded:
            ended_ms = int(auc.get("timestamp") or 0)
            ended_ts = ended_ms // 1000 if ended_ms else now_ts
            rows.append(
                (
                    str(auc["auction_id"]),
                    ended_ts,
                    item_keys[norm.item_id],
                    norm.variant_hash,
                    1 if auc.get("bin") else 0,
                    int(auc.get("price") or 0),
                    norm.item_count,
                    norm.recomb,
                    norm.stars,
                    norm.pet_level,
                    norm.reforge,
                    norm.skin,
                    norm.enchants_json,
                    norm.attributes_json,
                    norm.gems_json,
                )
            )

        with write_tx(self.hot_conn):
            self.hot_conn.executemany(
                """
                INSERT OR IGNORE INTO ah_sales (
                    auction_id, ended_ts, item_key, variant_hash,
                    is_bin, price, item_count, recomb, stars,
                    pet_level, reforge, skin, enchants_json,
                    attributes_json, gems_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )

        self.catalog.record_heartbeat(
            now_ts,
            self.stream_name,
            "OK",
            latency_ms=latency_ms,
            rows_written=len(rows),
        )
        return len(rows)


def _aggregate_active_pages(
    pages: list[list[dict[str, Any]]],
    dead_letter_path: Path,
) -> dict[str, dict[str, Any]]:
    """Decode and aggregate active AH pages into per-item supply snapshots."""
    grouped: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"bin_prices": [], "clean_bin_prices": [], "bid_count": 0}
    )
    for page_auctions in pages:
        for auc, norm in _decode_auction_batch(page_auctions, dead_letter_path):
            bucket = grouped[norm.item_id]
            if auc.get("bin"):
                price = int(auc.get("starting_bid") or 0)
                bucket["bin_prices"].append(price)
                if norm.stars == 0 and norm.recomb == 0:
                    bucket["clean_bin_prices"].append(price)
            else:
                bucket["bid_count"] += 1
    return dict(grouped)


class ActiveAuctionsPoller:
    """Polls /v2/skyblock/auctions?page=N every 5m into ah_supply_snapshots."""

    stream_name = "ah_active"

    def __init__(
        self,
        http: ResilientHttpClient,
        catalog: CatalogManager,
        hot_conn: sqlite3.Connection,
        settings: Settings,
        executor: ThreadPoolExecutor,
        endpoint_url: str | None = None,
    ) -> None:
        self.http = http
        self.catalog = catalog
        self.hot_conn = hot_conn
        self.settings = settings
        self.executor = executor
        self.endpoint_url = endpoint_url or HYPIXEL_ENDPOINTS["ah_active"]

    async def poll_once(self) -> int:
        now_ts = int(time.time())
        start_mono = time.monotonic()

        try:
            page0, _ = await self.http.fetch_json(
                self.endpoint_url, params={"page": 0}, stream_name=self.stream_name
            )
        except HttpFetchError as exc:
            self.catalog.record_heartbeat(
                now_ts,
                self.stream_name,
                exc.status,
                latency_ms=exc.latency_ms,
                rows_written=0,
                error_msg=exc.message,
            )
            return 0

        if not page0.get("success", False):
            latency_ms = int((time.monotonic() - start_mono) * 1000)
            self.catalog.record_heartbeat(
                now_ts,
                self.stream_name,
                "ERROR",
                latency_ms=latency_ms,
                rows_written=0,
                error_msg=f"API success=false: {page0.get('cause', 'unknown')}",
            )
            return 0

        last_updated_ms = int(page0.get("lastUpdated") or 0)
        prev_ms, _ = self.catalog.get_stream_state(self.stream_name)
        if last_updated_ms and prev_ms == last_updated_ms:
            latency_ms = int((time.monotonic() - start_mono) * 1000)
            self.catalog.record_heartbeat(
                now_ts,
                self.stream_name,
                "SKIPPED_CACHED",
                latency_ms=latency_ms,
                rows_written=0,
            )
            return 0

        total_pages = max(1, int(page0.get("totalPages") or 1))
        pages_auctions: list[list[dict[str, Any]]] = [page0.get("auctions") or []]
        failed_pages = 0

        if total_pages > 1:
            sem = asyncio.Semaphore(self.settings.ah_active_max_concurrency)

            async def fetch_page(page_idx: int) -> list[dict[str, Any]] | None:
                async with sem:
                    try:
                        p_data, _ = await self.http.fetch_json(
                            self.endpoint_url,
                            params={"page": page_idx},
                            stream_name=f"{self.stream_name}:p{page_idx}",
                        )
                        if not p_data.get("success", False):
                            return None
                        return p_data.get("auctions") or []
                    except HttpFetchError:
                        return None

            results = await asyncio.gather(*(fetch_page(i) for i in range(1, total_pages)))
            for res in results:
                if res is None:
                    failed_pages += 1
                else:
                    pages_auctions.append(res)

        fail_ratio = failed_pages / total_pages
        if fail_ratio > self.settings.ah_active_max_fail_ratio:
            latency_ms = int((time.monotonic() - start_mono) * 1000)
            self.catalog.record_heartbeat(
                now_ts,
                self.stream_name,
                "ERROR",
                latency_ms=latency_ms,
                rows_written=0,
                error_msg=(
                    f"Aborted active AH sweep: {failed_pages}/{total_pages} pages failed "
                    f"({fail_ratio:.1%} > {self.settings.ah_active_max_fail_ratio:.1%})"
                ),
            )
            return 0

        loop = asyncio.get_running_loop()
        grouped = await loop.run_in_executor(
            self.executor,
            _aggregate_active_pages,
            pages_auctions,
            self.settings.nbt_dead_letter_path,
        )

        snap_ts = last_updated_ms // 1000 if last_updated_ms else now_ts
        item_keys = self.catalog.ensure_items(grouped.keys(), source="AH", now_ts=snap_ts)

        rows: list[tuple[Any, ...]] = []
        for item_id, stats in grouped.items():
            bin_prices: list[int] = sorted(stats["bin_prices"])
            clean_prices: list[int] = stats["clean_bin_prices"]
            bin_count = len(bin_prices)
            bid_count = int(stats["bid_count"])

            lbin_1 = bin_prices[0] if bin_count >= 1 else None
            lbin_2 = bin_prices[1] if bin_count >= 2 else None
            lbin_3 = bin_prices[2] if bin_count >= 3 else None
            median_bin = int(round(statistics.median(bin_prices))) if bin_count >= 1 else None
            clean_lbin_1 = min(clean_prices) if clean_prices else None

            rows.append(
                (
                    snap_ts,
                    item_keys[item_id],
                    bin_count,
                    bid_count,
                    lbin_1,
                    lbin_2,
                    lbin_3,
                    median_bin,
                    clean_lbin_1,
                )
            )

        with write_tx(self.hot_conn):
            self.hot_conn.executemany(
                """
                INSERT OR REPLACE INTO ah_supply_snapshots (
                    ts, item_key, bin_count, bid_count,
                    lbin_1, lbin_2, lbin_3, median_bin, clean_lbin_1
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )

        self.catalog.set_stream_state(
            self.stream_name,
            last_updated_ms=last_updated_ms or None,
            payload_hash=None,
            updated_ts=now_ts,
        )
        latency_ms = int((time.monotonic() - start_mono) * 1000)
        self.catalog.record_heartbeat(
            now_ts,
            self.stream_name,
            "OK",
            latency_ms=latency_ms,
            rows_written=len(rows),
        )
        return len(rows)

