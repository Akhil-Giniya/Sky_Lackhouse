"""Hardened Auction House pollers: durable ended-AH dedupe and all-or-nothing active sweeps."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import statistics
import time
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..catalog import CatalogManager
from ..config import HYPIXEL_ENDPOINTS, Settings
from ..db import write_tx
from ..http_client import HttpFetchError, ResilientHttpClient
from ..nbt_normalizer import (
    NbtParseError,
    NormalizedItem,
    parse_item_bytes,
    quarantine_nbt_error,
)

logger = logging.getLogger(__name__)


class SnapshotValidationError(Exception):
    """Raised when an active-auction page fails contract or metadata consistency checks."""

    def __init__(self, category: str, message: str) -> None:
        super().__init__(message)
        self.category = category


@dataclass(frozen=True)
class DecodeBatchStats:
    decoded: list[tuple[dict[str, Any], NormalizedItem]]
    received: int
    decoded_count: int
    rejected_count: int
    missing_bytes_count: int
    error_categories: dict[str, int]


def _decode_auction_batch(
    auctions: list[dict[str, Any]],
    settings: Settings,
) -> DecodeBatchStats:
    """Decode item_bytes for a batch of auctions with explicit parse accounting."""
    decoded: list[tuple[dict[str, Any], NormalizedItem]] = []
    rejected = 0
    missing_bytes = 0
    categories: Counter[str] = Counter()

    for auc in auctions:
        auction_id = str(auc.get("auction_id") or auc.get("uuid") or "unknown")
        item_bytes = auc.get("item_bytes")
        if item_bytes is None:
            missing_bytes += 1
            rejected += 1
            categories["MISSING_ITEM_BYTES"] += 1
            quarantine_nbt_error(
                settings.nbt_dead_letter_path,
                auction_id,
                None,
                NbtParseError("MISSING_ITEM_BYTES", "Missing item_bytes field"),
                max_file_bytes=settings.dead_letter_max_file_bytes,
                max_rotated_files=settings.dead_letter_max_rotated_files,
                retention_days=settings.dead_letter_retention_days,
                inline_payload_max_bytes=settings.dead_letter_inline_payload_max_bytes,
            )
            continue

        try:
            norm = parse_item_bytes(
                item_bytes,
                max_compressed_bytes=settings.nbt_max_compressed_bytes,
                max_uncompressed_bytes=settings.nbt_max_uncompressed_bytes,
            )
        except Exception as exc:
            rejected += 1
            cat = exc.category if isinstance(exc, NbtParseError) else type(exc).__name__
            categories[cat] += 1
            quarantine_nbt_error(
                settings.nbt_dead_letter_path,
                auction_id,
                item_bytes,
                exc,
                max_file_bytes=settings.dead_letter_max_file_bytes,
                max_rotated_files=settings.dead_letter_max_rotated_files,
                retention_days=settings.dead_letter_retention_days,
                inline_payload_max_bytes=settings.dead_letter_inline_payload_max_bytes,
            )
            continue

        decoded.append((auc, norm))

    return DecodeBatchStats(
        decoded=decoded,
        received=len(auctions),
        decoded_count=len(decoded),
        rejected_count=rejected,
        missing_bytes_count=missing_bytes,
        error_categories=dict(categories),
    )


def validate_page_response(
    payload: dict[str, Any],
    *,
    requested_page: int,
    expected_last_updated: int | None = None,
    expected_total_pages: int | None = None,
    max_pages: int = 250,
) -> tuple[int, int, list[dict[str, Any]]]:
    """Validate Hypixel /auctions page schema and cross-page snapshot consistency."""
    if not isinstance(payload, dict) or not payload.get("success", False):
        cause = payload.get("cause", "unknown") if isinstance(payload, dict) else "non-dict"
        raise SnapshotValidationError("API_SUCCESS_FALSE", f"Page {requested_page} success=false: {cause}")

    raw_lu = payload.get("lastUpdated")
    if not isinstance(raw_lu, int) or raw_lu <= 0:
        raise SnapshotValidationError("INVALID_LAST_UPDATED", f"Page {requested_page} invalid lastUpdated: {raw_lu!r}")

    raw_tp = payload.get("totalPages")
    if not isinstance(raw_tp, int) or raw_tp <= 0 or raw_tp > max_pages:
        raise SnapshotValidationError("INVALID_TOTAL_PAGES", f"Page {requested_page} invalid totalPages: {raw_tp!r}")

    if expected_last_updated is not None and raw_lu != expected_last_updated:
        raise SnapshotValidationError(
            "LAST_UPDATED_MISMATCH",
            f"Page {requested_page} lastUpdated={raw_lu} != page0 {expected_last_updated}",
        )
    if expected_total_pages is not None and raw_tp != expected_total_pages:
        raise SnapshotValidationError(
            "TOTAL_PAGES_MISMATCH",
            f"Page {requested_page} totalPages={raw_tp} != page0 {expected_total_pages}",
        )

    if "page" in payload and payload["page"] != requested_page:
        raise SnapshotValidationError(
            "PAGE_INDEX_MISMATCH",
            f"Requested page={requested_page}, got page={payload['page']!r}",
        )

    auctions = payload.get("auctions")
    if not isinstance(auctions, list) or any(not isinstance(a, dict) for a in auctions):
        raise SnapshotValidationError(
            "INVALID_AUCTIONS_LIST",
            f"Page {requested_page} missing valid list 'auctions'",
        )

    return raw_lu, raw_tp, auctions


class EndedAuctionsPoller:
    """Polls /v2/skyblock/auctions_ended with SQLite-authoritative deduplication and loss accounting."""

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

    def _existing_auction_ids(self, auction_ids: list[str]) -> set[str]:
        if not auction_ids:
            return set()
        existing: set[str] = set()
        chunk_size = 500
        for idx in range(0, len(auction_ids), chunk_size):
            chunk = auction_ids[idx : idx + chunk_size]
            placeholders = ",".join("?" for _ in chunk)
            rows = self.hot_conn.execute(
                f"SELECT auction_id FROM ah_sales WHERE auction_id IN ({placeholders})",
                chunk,
            ).fetchall()
            existing.update(str(r[0]) for r in rows)
        return existing

    async def poll_once(self) -> int:
        started_ts = int(time.time())
        try:
            payload, latency_ms = await self.http.fetch_json(
                self.endpoint_url,
                stream_name=self.stream_name,
                retry_budget_sec=self.settings.ah_ended_retry_budget_sec,
            )
        except HttpFetchError as exc:
            finished_ts = int(time.time())
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=finished_ts,
                status=exc.status,
                http_status=exc.http_status,
                latency_ms=exc.latency_ms,
                error_category=exc.error_category,
                error_message=exc.message,
            )
            return 0

        if not payload.get("success", False) or not isinstance(payload.get("auctions"), list):
            finished_ts = int(time.time())
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=finished_ts,
                status="ERROR",
                http_status=200,
                latency_ms=latency_ms,
                error_category="INVALID_SCHEMA",
                error_message=f"Invalid auctions_ended response: {payload.get('cause', 'bad schema')}",
            )
            return 0

        raw_auctions: list[dict[str, Any]] = payload["auctions"]
        records_received = len(raw_auctions)
        missing_id_count = 0
        deduped_in_payload: dict[str, dict[str, Any]] = {}

        for auc in raw_auctions:
            if not isinstance(auc, dict):
                missing_id_count += 1
                continue
            aid = str(auc.get("auction_id") or "").strip()
            if not aid:
                missing_id_count += 1
                continue
            deduped_in_payload.setdefault(aid, auc)

        existing_ids = self._existing_auction_ids(list(deduped_in_payload.keys()))
        candidates = [
            auc for aid, auc in deduped_in_payload.items() if aid not in existing_ids
        ]
        pre_existing_dups = records_received - missing_id_count - len(candidates)

        if not candidates and missing_id_count == 0:
            finished_ts = int(time.time())
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=finished_ts,
                status="SKIPPED_NO_NEW_ROWS",
                http_status=200,
                latency_ms=latency_ms,
                records_received=records_received,
                rows_ignored_duplicate=pre_existing_dups,
            )
            return 0

        loop = asyncio.get_running_loop()
        stats = await loop.run_in_executor(
            self.executor,
            _decode_auction_batch,
            candidates,
            self.settings,
        )

        rows_inserted = 0
        insert_dups = 0
        if stats.decoded:
            item_keys = self.catalog.ensure_items(
                (norm.item_id for _, norm in stats.decoded), source="AH", now_ts=started_ts
            )
            rows: list[tuple[Any, ...]] = []
            for auc, norm in stats.decoded:
                ended_ms = int(auc.get("timestamp") or 0)
                ended_ts = ended_ms // 1000 if ended_ms else started_ts
                rows.append(
                    (
                        str(auc["auction_id"]).strip(),
                        ended_ts,
                        item_keys[norm.item_id],
                        norm.variant_hash,
                        norm.variant_schema_version,
                        norm.variant_fingerprint,
                        norm.variant_payload_json,
                        1 if auc.get("bin") else 0,
                        int(auc.get("price") or 0),
                        norm.item_count,
                        norm.recomb,
                        norm.stars,
                        norm.hot_potato_count,
                        norm.art_of_war_count,
                        norm.pet_level,
                        norm.pet_candy_used,
                        norm.pet_held_item,
                        norm.reforge,
                        norm.skin,
                        norm.enchants_json,
                        norm.attributes_json,
                        norm.gems_json,
                    )
                )

            try:
                with write_tx(self.hot_conn):
                    before_changes = self.hot_conn.total_changes
                    self.hot_conn.executemany(
                        """
                        INSERT INTO ah_sales (
                            auction_id, ended_ts, item_key, variant_hash,
                            variant_schema_version, variant_fingerprint, variant_payload_json,
                            is_bin, price, item_count, recomb, stars,
                            hot_potato_count, art_of_war_count,
                            pet_level, pet_candy_used, pet_held_item,
                            reforge, skin, enchants_json, attributes_json, gems_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(auction_id) DO NOTHING
                        """,
                        rows,
                    )
                    rows_inserted = self.hot_conn.total_changes - before_changes
                    insert_dups = len(rows) - rows_inserted
            except sqlite3.Error as exc:
                finished_ts = int(time.time())
                self.catalog.record_run(
                    stream_name=self.stream_name,
                    started_ts=started_ts,
                    finished_ts=finished_ts,
                    status="ERROR",
                    http_status=200,
                    latency_ms=latency_ms,
                    records_received=records_received,
                    records_decoded=stats.decoded_count,
                    records_rejected=stats.rejected_count + missing_id_count,
                    rows_ignored_duplicate=pre_existing_dups,
                    error_category="SQLITE_WRITE_ERROR",
                    error_message=f"{type(exc).__name__}: {exc}",
                )
                raise

        total_rejected = stats.rejected_count + missing_id_count
        total_dups = pre_existing_dups + insert_dups
        if total_rejected > 0:
            status = "DEGRADED"
            err_cat = "PARTIAL_REJECTED"
            err_msg = f"rejected={total_rejected}, categories={stats.error_categories}"
        elif rows_inserted == 0:
            status = "SKIPPED_NO_NEW_ROWS"
            err_cat = None
            err_msg = None
        else:
            status = "OK"
            err_cat = None
            err_msg = None

        finished_ts = int(time.time())
        self.catalog.record_run(
            stream_name=self.stream_name,
            started_ts=started_ts,
            finished_ts=finished_ts,
            status=status,
            http_status=200,
            latency_ms=latency_ms,
            records_received=records_received,
            records_decoded=stats.decoded_count,
            records_rejected=total_rejected,
            rows_inserted=rows_inserted,
            rows_ignored_duplicate=total_dups,
            error_category=err_cat,
            error_message=err_msg,
        )
        return rows_inserted


def _aggregate_active_pages(
    pages: list[list[dict[str, Any]]],
    settings: Settings,
) -> tuple[dict[str, dict[str, Any]], DecodeBatchStats]:
    """Decode and aggregate all active AH pages, returning snapshots + exact parse stats."""
    all_auctions: list[dict[str, Any]] = []
    for p in pages:
        all_auctions.extend(p)

    stats = _decode_auction_batch(all_auctions, settings)
    grouped: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"bin_prices": [], "clean_bin_prices": [], "bid_count": 0}
    )
    for auc, norm in stats.decoded:
        bucket = grouped[norm.item_id]
        if auc.get("bin"):
            price = int(auc.get("starting_bid") or 0)
            bucket["bin_prices"].append(price)
            if norm.is_clean_variant:
                bucket["clean_bin_prices"].append(price)
        else:
            bucket["bid_count"] += 1

    return dict(grouped), stats


class ActiveAuctionsPoller:
    """All-or-nothing /v2/skyblock/auctions?page=N poller with snapshot-run manifests."""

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
        self._sweep_lock = asyncio.Lock()

    def _record_snapshot_run(
        self,
        *,
        run_id: str,
        last_updated_ms: int,
        started_ts: int,
        completed_ts: int,
        total_pages: int,
        fetched_pages: int,
        auctions_received: int,
        auctions_decoded: int,
        auctions_rejected: int,
        auctions_missing_bytes: int,
        items_aggregated: int,
        status: str,
        error_message: str | None,
    ) -> None:
        with write_tx(self.hot_conn):
            self.hot_conn.execute(
                """
                INSERT INTO ah_snapshot_runs (
                    run_id, last_updated_ms, started_ts, completed_ts,
                    total_pages, fetched_pages, auctions_received,
                    auctions_decoded, auctions_rejected, auctions_missing_bytes,
                    items_aggregated, status, error_message
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    last_updated_ms,
                    started_ts,
                    completed_ts,
                    total_pages,
                    fetched_pages,
                    auctions_received,
                    auctions_decoded,
                    auctions_rejected,
                    auctions_missing_bytes,
                    items_aggregated,
                    status,
                    error_message,
                ),
            )

    async def poll_once(self) -> int:
        if self._sweep_lock.locked():
            logger.warning("Skipping ah_active poll: prior sweep still in progress")
            return 0

        async with self._sweep_lock:
            return await self._poll_once_locked()

    async def _poll_once_locked(self) -> int:
        started_ts = int(time.time())
        start_mono = time.monotonic()
        run_id = uuid.uuid4().hex

        try:
            page0_payload, _ = await self.http.fetch_json(
                self.endpoint_url,
                params={"page": 0},
                stream_name=f"{self.stream_name}:p0",
            )
            last_updated_ms, total_pages, page0_auctions = validate_page_response(
                page0_payload,
                requested_page=0,
                max_pages=self.settings.ah_active_max_pages,
            )
        except HttpFetchError as exc:
            finished_ts = int(time.time())
            self._record_snapshot_run(
                run_id=run_id,
                last_updated_ms=0,
                started_ts=started_ts,
                completed_ts=finished_ts,
                total_pages=0,
                fetched_pages=0,
                auctions_received=0,
                auctions_decoded=0,
                auctions_rejected=0,
                auctions_missing_bytes=0,
                items_aggregated=0,
                status="FAILED",
                error_message=exc.message,
            )
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=finished_ts,
                status=exc.status,
                http_status=exc.http_status,
                latency_ms=exc.latency_ms,
                error_category=exc.error_category,
                error_message=exc.message,
                run_id=run_id,
            )
            return 0
        except SnapshotValidationError as exc:
            finished_ts = int(time.time())
            latency_ms = int((time.monotonic() - start_mono) * 1000)
            self._record_snapshot_run(
                run_id=run_id,
                last_updated_ms=0,
                started_ts=started_ts,
                completed_ts=finished_ts,
                total_pages=0,
                fetched_pages=0,
                auctions_received=0,
                auctions_decoded=0,
                auctions_rejected=0,
                auctions_missing_bytes=0,
                items_aggregated=0,
                status="FAILED",
                error_message=str(exc),
            )
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=finished_ts,
                status="ERROR",
                http_status=200,
                latency_ms=latency_ms,
                error_category=exc.category,
                error_message=str(exc),
                run_id=run_id,
            )
            return 0

        prev_ms, _ = self.catalog.get_stream_state(self.stream_name)
        if prev_ms == last_updated_ms:
            finished_ts = int(time.time())
            latency_ms = int((time.monotonic() - start_mono) * 1000)
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=finished_ts,
                status="SKIPPED_CACHED",
                http_status=200,
                latency_ms=latency_ms,
                pages_expected=total_pages,
                pages_received=1,
                run_id=run_id,
            )
            return 0

        pages_auctions: dict[int, list[dict[str, Any]]] = {0: page0_auctions}
        page_errors: list[str] = []

        if total_pages > 1:
            sem = asyncio.Semaphore(self.settings.ah_active_max_concurrency)
            deadline_mono = start_mono + self.settings.ah_active_sweep_deadline_sec

            async def fetch_one_page(page_idx: int) -> tuple[int, list[dict[str, Any]] | None, str | None]:
                async with sem:
                    attempts = max(1, self.settings.ah_active_page_retries + 1)
                    last_err = "unknown"
                    for attempt in range(attempts):
                        rem = deadline_mono - time.monotonic()
                        if rem <= 0:
                            return page_idx, None, f"Page {page_idx} sweep deadline exceeded"
                        try:
                            p_data, _ = await self.http.fetch_json(
                                self.endpoint_url,
                                params={"page": page_idx},
                                stream_name=f"{self.stream_name}:p{page_idx}",
                                retry_budget_sec=min(rem, 15.0),
                                max_retries=1,
                            )
                            _, _, p_auctions = validate_page_response(
                                p_data,
                                requested_page=page_idx,
                                expected_last_updated=last_updated_ms,
                                expected_total_pages=total_pages,
                                max_pages=self.settings.ah_active_max_pages,
                            )
                            return page_idx, p_auctions, None
                        except (HttpFetchError, SnapshotValidationError) as exc:
                            last_err = f"{type(exc).__name__}: {exc}"
                            if isinstance(exc, SnapshotValidationError) and exc.category in (
                                "LAST_UPDATED_MISMATCH",
                                "TOTAL_PAGES_MISMATCH",
                                "PAGE_INDEX_MISMATCH",
                            ):
                                break
                            if attempt < attempts - 1:
                                await asyncio.sleep(min(1.0 * (attempt + 1), max(0.0, deadline_mono - time.monotonic())))
                    return page_idx, None, last_err

            results = await asyncio.gather(*(fetch_one_page(i) for i in range(1, total_pages)))
            for idx, p_auctions, err in results:
                if p_auctions is not None:
                    pages_auctions[idx] = p_auctions
                else:
                    page_errors.append(f"page={idx}: {err}")

        fetched_pages = len(pages_auctions)
        if fetched_pages != total_pages:
            finished_ts = int(time.time())
            latency_ms = int((time.monotonic() - start_mono) * 1000)
            msg = (
                f"Incomplete active AH sweep ({fetched_pages}/{total_pages} pages): "
                + "; ".join(page_errors[:5])
            )
            self._record_snapshot_run(
                run_id=run_id,
                last_updated_ms=last_updated_ms,
                started_ts=started_ts,
                completed_ts=finished_ts,
                total_pages=total_pages,
                fetched_pages=fetched_pages,
                auctions_received=sum(len(v) for v in pages_auctions.values()),
                auctions_decoded=0,
                auctions_rejected=0,
                auctions_missing_bytes=0,
                items_aggregated=0,
                status="FAILED",
                error_message=msg,
            )
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=finished_ts,
                status="ERROR",
                http_status=200,
                latency_ms=latency_ms,
                pages_expected=total_pages,
                pages_received=fetched_pages,
                error_category="INCOMPLETE_SWEEP",
                error_message=msg,
                run_id=run_id,
            )
            return 0

        ordered_pages = [pages_auctions[i] for i in range(total_pages)]
        loop = asyncio.get_running_loop()
        grouped, stats = await loop.run_in_executor(
            self.executor,
            _aggregate_active_pages,
            ordered_pages,
            self.settings,
        )

        if self.settings.ah_active_strict_nbt and stats.rejected_count > 0:
            finished_ts = int(time.time())
            latency_ms = int((time.monotonic() - start_mono) * 1000)
            msg = (
                f"Strict NBT policy rejected sweep: decoded={stats.decoded_count}, "
                f"rejected={stats.rejected_count}, categories={stats.error_categories}"
            )
            self._record_snapshot_run(
                run_id=run_id,
                last_updated_ms=last_updated_ms,
                started_ts=started_ts,
                completed_ts=finished_ts,
                total_pages=total_pages,
                fetched_pages=fetched_pages,
                auctions_received=stats.received,
                auctions_decoded=stats.decoded_count,
                auctions_rejected=stats.rejected_count,
                auctions_missing_bytes=stats.missing_bytes_count,
                items_aggregated=0,
                status="DEGRADED",
                error_message=msg,
            )
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=finished_ts,
                status="DEGRADED",
                http_status=200,
                latency_ms=latency_ms,
                pages_expected=total_pages,
                pages_received=fetched_pages,
                records_received=stats.received,
                records_decoded=stats.decoded_count,
                records_rejected=stats.rejected_count,
                error_category="NBT_PARSE_REJECTED",
                error_message=msg,
                run_id=run_id,
            )
            return 0

        snap_ts = last_updated_ms // 1000
        item_keys = self.catalog.ensure_items(grouped.keys(), source="AH", now_ts=snap_ts)

        rows: list[tuple[Any, ...]] = []
        for item_id, agg in grouped.items():
            bin_prices: list[int] = sorted(agg["bin_prices"])
            clean_prices: list[int] = agg["clean_bin_prices"]
            bin_count = len(bin_prices)
            bid_count = int(agg["bid_count"])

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

        finished_ts = int(time.time())
        run_status = "COMPLETE" if stats.rejected_count == 0 else "DEGRADED"

        # Publish snapshot rows + run manifest in hot_buffer.db BEFORE advancing catalog checkpoint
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
            self.hot_conn.execute(
                """
                INSERT INTO ah_snapshot_runs (
                    run_id, last_updated_ms, started_ts, completed_ts,
                    total_pages, fetched_pages, auctions_received,
                    auctions_decoded, auctions_rejected, auctions_missing_bytes,
                    items_aggregated, status, error_message
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    last_updated_ms,
                    started_ts,
                    finished_ts,
                    total_pages,
                    fetched_pages,
                    stats.received,
                    stats.decoded_count,
                    stats.rejected_count,
                    stats.missing_bytes_count,
                    len(rows),
                    run_status,
                    None,
                ),
            )

        # Advance checkpoint ONLY after hot commit succeeded
        self.catalog.set_stream_state(
            self.stream_name,
            last_updated_ms=last_updated_ms,
            payload_hash=None,
            updated_ts=finished_ts,
        )
        latency_ms = int((time.monotonic() - start_mono) * 1000)
        self.catalog.record_run(
            stream_name=self.stream_name,
            started_ts=started_ts,
            finished_ts=finished_ts,
            status="OK" if run_status == "COMPLETE" else "DEGRADED",
            http_status=200,
            latency_ms=latency_ms,
            pages_expected=total_pages,
            pages_received=fetched_pages,
            records_received=stats.received,
            records_decoded=stats.decoded_count,
            records_rejected=stats.rejected_count,
            rows_inserted=len(rows),
            run_id=run_id,
        )
        return len(rows)
