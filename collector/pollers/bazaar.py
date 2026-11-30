"""Bazaar ticks poller (/v2/skyblock/bazaar)."""

from __future__ import annotations

import logging
import sqlite3
import time
from typing import Any

from ..catalog import CatalogManager
from ..config import HYPIXEL_ENDPOINTS
from ..db import write_tx
from ..http_client import HttpFetchError, ResilientHttpClient

logger = logging.getLogger(__name__)


def _top5_depth(summary: list[dict[str, Any]] | None) -> tuple[int, float | None]:
    if not summary:
        return 0, None
    top5 = summary[:5]
    total_vol = 0
    weighted_sum = 0.0
    for level in top5:
        amount = int(level.get("amount", 0) or 0)
        price = float(level.get("pricePerUnit", 0.0) or 0.0)
        if amount > 0:
            total_vol += amount
            weighted_sum += amount * price
    if total_vol <= 0:
        return 0, None
    return total_vol, weighted_sum / total_vol


class BazaarPoller:
    """Polls /v2/skyblock/bazaar every 30s and writes bz_ticks on lastUpdated change."""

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

    async def poll_once(self) -> int:
        now_ts = int(time.time())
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

        last_updated_ms = int(payload.get("lastUpdated") or 0)
        prev_ms, _ = self.catalog.get_stream_state(self.stream_name)
        if last_updated_ms and prev_ms == last_updated_ms:
            self.catalog.record_heartbeat(
                now_ts,
                self.stream_name,
                "SKIPPED_CACHED",
                latency_ms=latency_ms,
                rows_written=0,
            )
            return 0

        products: dict[str, dict[str, Any]] = payload.get("products") or {}
        tick_ts = last_updated_ms // 1000 if last_updated_ms else now_ts
        item_keys = self.catalog.ensure_items(products.keys(), source="BZ", now_ts=tick_ts)

        rows: list[tuple[Any, ...]] = []
        for item_id, prod in products.items():
            qs = prod.get("quick_status") or {}
            top5_buy_vol, top5_buy_vwap = _top5_depth(prod.get("buy_summary"))
            top5_sell_vol, top5_sell_vwap = _top5_depth(prod.get("sell_summary"))
            rows.append(
                (
                    tick_ts,
                    item_keys[item_id],
                    qs.get("buyPrice"),
                    qs.get("sellPrice"),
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

        self.catalog.set_stream_state(
            self.stream_name,
            last_updated_ms=last_updated_ms or None,
            payload_hash=None,
            updated_ts=now_ts,
        )
        self.catalog.record_heartbeat(
            now_ts,
            self.stream_name,
            "OK",
            latency_ms=latency_ms,
            rows_written=len(rows),
        )
        return len(rows)

