"""Bazaar ticks poller (/v2/skyblock/bazaar) with strict timestamp & product validation."""

from __future__ import annotations

import logging
import sqlite3
import time
from typing import Any

from ..catalog import CatalogManager
from ..config import HYPIXEL_ENDPOINTS
from ..db import write_tx
from ..http_client import HttpFetchError, ResilientHttpClient
from .base import PollResult

logger = logging.getLogger(__name__)


def _top5_depth(summary: list[dict[str, Any]] | None) -> tuple[int, float | None]:
    if not summary:
        return 0, None
    top5 = summary[:5]
    total_vol = 0
    weighted_sum = 0.0
    for level in top5:
        if not isinstance(level, dict):
            continue
        amount = int(level.get("amount", 0) or 0)
        price = float(level.get("pricePerUnit", 0.0) or 0.0)
        if amount > 0:
            total_vol += amount
            weighted_sum += amount * price
    if total_vol <= 0:
        return 0, None
    return total_vol, weighted_sum / total_vol


class BazaarPoller:
    """Polls /v2/skyblock/bazaar every 30s and writes bz_ticks on valid lastUpdated change."""

    stream_name = "bazaar"

    def __init__(
        self,
        http: ResilientHttpClient,
        catalog: CatalogManager,
        hot_conn: sqlite3.Connection,
        endpoint_url: str | None = None,
    ) -> None:
        self.http = http
        self.catalog = catalog
        self.hot_conn = hot_conn
        self.endpoint_url = endpoint_url or HYPIXEL_ENDPOINTS["bazaar"]

    async def poll_once(self) -> PollResult:
        started_ts = int(time.time())
        try:
            payload, latency_ms = await self.http.fetch_json(
                self.endpoint_url, stream_name=self.stream_name
            )
        except HttpFetchError as exc:
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status=exc.status,
                http_status=exc.http_status,
                latency_ms=exc.latency_ms,
                error_category=exc.error_category,
                error_message=exc.message,
            )
            return PollResult(
                status=exc.status,
                rows_written=0,
                error_category=exc.error_category,
                retry_after_sec=exc.retry_after_sec,
            )

        raw_lu = payload.get("lastUpdated")
        products = payload.get("products")
        if (
            not payload.get("success", False)
            or not isinstance(raw_lu, int)
            or isinstance(raw_lu, bool)
            or raw_lu <= 0
            or not isinstance(products, dict)
        ):
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="ERROR",
                http_status=200,
                latency_ms=latency_ms,
                error_category="INVALID_SCHEMA",
                error_message=(
                    f"Invalid bazaar response: success={payload.get('success')!r}, "
                    f"lastUpdated={raw_lu!r}"
                ),
            )
            return PollResult(status="ERROR", rows_written=0, error_category="INVALID_SCHEMA")

        last_updated_ms = raw_lu
        prev_ms, _ = self.catalog.get_stream_state(self.stream_name)
        if prev_ms == last_updated_ms:
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="SKIPPED_CACHED",
                http_status=200,
                latency_ms=latency_ms,
            )
            return PollResult(status="SKIPPED_CACHED", rows_written=0)

        # Validate product quick_status payloads before writing any ticks
        valid_products: dict[str, dict[str, Any]] = {}
        invalid_count = 0
        for item_id, prod in products.items():
            if not isinstance(item_id, str) or not item_id or not isinstance(prod, dict):
                invalid_count += 1
                continue
            qs = prod.get("quick_status")
            if (
                not isinstance(qs, dict)
                or not isinstance(qs.get("buyPrice"), (int, float))
                or not isinstance(qs.get("sellPrice"), (int, float))
            ):
                invalid_count += 1
                continue
            valid_products[item_id] = prod

        if invalid_count > 0:
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="ERROR",
                http_status=200,
                latency_ms=latency_ms,
                records_received=len(products),
                records_rejected=invalid_count,
                error_category="INVALID_SCHEMA",
                error_message=f"Rejected bazaar payload: {invalid_count} invalid product entries",
            )
            return PollResult(status="ERROR", rows_written=0, error_category="INVALID_SCHEMA")

        tick_ts = last_updated_ms // 1000
        item_keys = self.catalog.ensure_items(valid_products.keys(), source="BZ", now_ts=tick_ts)

        rows: list[tuple[Any, ...]] = []
        for item_id, prod in valid_products.items():
            qs = prod["quick_status"]
            top5_buy_vol, top5_buy_vwap = _top5_depth(prod.get("buy_summary"))
            top5_sell_vol, top5_sell_vwap = _top5_depth(prod.get("sell_summary"))
            rows.append(
                (
                    tick_ts,
                    item_keys[item_id],
                    float(qs["buyPrice"]),
                    float(qs["sellPrice"]),
                    int(qs.get("buyVolume", 0) or 0),
                    int(qs.get("sellVolume", 0) or 0),
                    int(qs.get("buyMovingWeek", 0) or 0),
                    int(qs.get("sellMovingWeek", 0) or 0),
                    int(qs.get("buyOrders", 0) or 0),
                    int(qs.get("sellOrders", 0) or 0),
                    top5_buy_vol,
                    top5_sell_vol,
                    top5_buy_vwap,
                    top5_sell_vwap,
                )
            )

        with write_tx(self.hot_conn):
            self.hot_conn.executemany(
                """
                INSERT OR REPLACE INTO bz_ticks (
                    ts, item_key, buy_price, sell_price,
                    buy_volume, sell_volume, buy_moving_week, sell_moving_week,
                    buy_orders, sell_orders, top5_buy_vol, top5_sell_vol,
                    top5_buy_vwap, top5_sell_vwap
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                rows,
            )

        finished_ts = int(time.time())
        self.catalog.set_stream_state(
            self.stream_name,
            last_updated_ms=last_updated_ms,
            payload_hash=None,
            updated_ts=finished_ts,
        )
        self.catalog.record_run(
            stream_name=self.stream_name,
            started_ts=started_ts,
            finished_ts=finished_ts,
            status="OK",
            http_status=200,
            latency_ms=latency_ms,
            records_received=len(products),
            records_decoded=len(rows),
            rows_inserted=len(rows),
        )
        return PollResult(status="OK", rows_written=len(rows))
