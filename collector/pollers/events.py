"""Event, idempotent Election, Fire Sale, News, Bingo, Items Catalog, and Calendar pollers."""

from __future__ import annotations

import sqlite3
import time
from typing import Any

import orjson
import xxhash

from ..calendar import generate_calendar_events, skyblock_date_at
from ..catalog import CatalogManager
from ..config import HYPIXEL_ENDPOINTS
from ..db import write_tx
from ..http_client import HttpFetchError, ResilientHttpClient
from .base import PollResult


def _canonical_hash(obj: Any) -> str:
    return xxhash.xxh64(orjson.dumps(obj, option=orjson.OPT_SORT_KEYS)).hexdigest()


def _error_poll_result(exc: HttpFetchError) -> PollResult:
    return PollResult(
        status=exc.status,
        rows_written=0,
        error_category=exc.error_category,
        retry_after_sec=exc.retry_after_sec,
    )


class ElectionPoller:
    """Polls /v2/resources/skyblock/election with idempotent hot-DB replay protection."""

    stream_name = "election"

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
        self.endpoint_url = endpoint_url or HYPIXEL_ENDPOINTS["election"]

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
            return _error_poll_result(exc)

        if not payload.get("success", False) or not isinstance(payload.get("mayor"), dict):
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="ERROR",
                http_status=200,
                latency_ms=latency_ms,
                error_category="INVALID_SCHEMA",
                error_message=f"Invalid election payload: {payload.get('cause', 'missing mayor')}",
            )
            return PollResult(status="ERROR", rows_written=0, error_category="INVALID_SCHEMA")

        mayor = payload["mayor"]
        current = payload.get("current")
        state_obj = {"mayor": mayor, "current": current}
        payload_hash = _canonical_hash(state_obj)

        _, prev_hash = self.catalog.get_stream_state(self.stream_name)
        if prev_hash == payload_hash:
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="SKIPPED_CACHED",
                http_status=200,
                latency_ms=latency_ms,
            )
            return PollResult(status="SKIPPED_CACHED", rows_written=0)

        # Idempotency guard inside hot_buffer.db against crash between hot commit & catalog checkpoint
        latest_row = self.hot_conn.execute(
            "SELECT payload_hash FROM event_mayor_states ORDER BY ts DESC LIMIT 1"
        ).fetchone()
        if latest_row is not None and str(latest_row["payload_hash"]) == payload_hash:
            finished_ts = int(time.time())
            self.catalog.set_stream_state(
                self.stream_name,
                last_updated_ms=None,
                payload_hash=payload_hash,
                updated_ts=finished_ts,
            )
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=finished_ts,
                status="SKIPPED_CACHED",
                http_status=200,
                latency_ms=latency_ms,
                rows_ignored_duplicate=1,
            )
            return PollResult(status="SKIPPED_CACHED", rows_written=0)

        election_info = mayor.get("election") or {}
        sb_year = int(
            (current or {}).get("year")
            or election_info.get("year")
            or skyblock_date_at(started_ts).year
        )
        mayor_name = str(mayor.get("name") or "UNKNOWN")
        mayor_perks = [
            p.get("name", str(p)) if isinstance(p, dict) else str(p)
            for p in (mayor.get("perks") or [])
        ]
        minister = mayor.get("minister") or {}
        minister_name = minister.get("name")
        minister_perk_obj = minister.get("perk")
        minister_perk = (
            minister_perk_obj.get("name")
            if isinstance(minister_perk_obj, dict)
            else minister_perk_obj
        )
        election_open = 1 if current else 0
        candidates_json = (
            orjson.dumps(current.get("candidates") or [], option=orjson.OPT_SORT_KEYS).decode(
                "utf-8"
            )
            if current
            else None
        )

        with write_tx(self.hot_conn):
            self.hot_conn.execute(
                """
                INSERT OR REPLACE INTO event_mayor_states (
                    ts, sb_year, mayor_name, mayor_perks_json,
                    minister_name, minister_perk, election_open,
                    candidates_json, payload_hash
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    started_ts,
                    sb_year,
                    mayor_name,
                    orjson.dumps(mayor_perks).decode("utf-8"),
                    minister_name,
                    minister_perk,
                    election_open,
                    candidates_json,
                    payload_hash,
                ),
            )

        finished_ts = int(time.time())
        self.catalog.set_stream_state(
            self.stream_name,
            last_updated_ms=None,
            payload_hash=payload_hash,
            updated_ts=finished_ts,
        )
        self.catalog.record_run(
            stream_name=self.stream_name,
            started_ts=started_ts,
            finished_ts=finished_ts,
            status="OK",
            http_status=200,
            latency_ms=latency_ms,
            records_received=1,
            records_decoded=1,
            rows_inserted=1,
        )
        return PollResult(status="OK", rows_written=1)


class FireSalesPoller:
    """Polls /v2/skyblock/firesales every 10m; writes on new sales or stock changes."""

    stream_name = "firesales"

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
        self.endpoint_url = endpoint_url or HYPIXEL_ENDPOINTS["firesales"]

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
            return _error_poll_result(exc)

        sales = payload.get("sales")
        if not payload.get("success", False) or not isinstance(sales, list):
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="ERROR",
                http_status=200,
                latency_ms=latency_ms,
                error_category="INVALID_SCHEMA",
                error_message=f"Invalid firesales response: {payload.get('cause', 'bad schema')}",
            )
            return PollResult(status="ERROR", rows_written=0, error_category="INVALID_SCHEMA")

        payload_hash = _canonical_hash(sales)
        _, prev_hash = self.catalog.get_stream_state(self.stream_name)
        if prev_hash == payload_hash:
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="SKIPPED_CACHED",
                http_status=200,
                latency_ms=latency_ms,
                records_received=len(sales),
            )
            return PollResult(status="SKIPPED_CACHED", rows_written=0)

        rows: list[tuple[Any, ...]] = []
        for sale in sales:
            if not isinstance(sale, dict):
                continue
            item_id = str(sale.get("item_id") or "UNKNOWN")
            start_ms = int(sale.get("start") or 0)
            end_ms = int(sale.get("end") or 0)
            start_ts = start_ms // 1000 if start_ms else None
            end_ts = end_ms // 1000 if end_ms else None
            sale_hash = _canonical_hash(sale)
            event_id = f"FIRESALE:{item_id}:{start_ts or 0}:{sale_hash}"
            rows.append(
                (
                    event_id,
                    started_ts,
                    start_ts,
                    end_ts,
                    "FIRESALE",
                    f"Fire Sale: {item_id}",
                    orjson.dumps(sale, option=orjson.OPT_SORT_KEYS).decode("utf-8"),
                )
            )

        written = 0
        if rows:
            with write_tx(self.hot_conn):
                before = self.hot_conn.total_changes
                self.hot_conn.executemany(
                    """
                    INSERT OR IGNORE INTO event_external (
                        event_id, detected_ts, event_start_ts, event_end_ts,
                        event_type, title, metadata_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    rows,
                )
                written = self.hot_conn.total_changes - before

        finished_ts = int(time.time())
        self.catalog.set_stream_state(
            self.stream_name,
            last_updated_ms=None,
            payload_hash=payload_hash,
            updated_ts=finished_ts,
        )
        self.catalog.record_run(
            stream_name=self.stream_name,
            started_ts=started_ts,
            finished_ts=finished_ts,
            status="OK",
            http_status=200,
            latency_ms=latency_ms,
            records_received=len(sales),
            records_decoded=len(rows),
            rows_inserted=written,
            rows_ignored_duplicate=len(rows) - written,
        )
        return PollResult(status="OK", rows_written=written)


class NewsPoller:
    """Polls /v2/skyblock/news every 15m and dedupes by (title, text) hash."""

    stream_name = "news"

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
        self.endpoint_url = endpoint_url or HYPIXEL_ENDPOINTS["news"]

    async def poll_once(self) -> PollResult:
        started_ts = int(time.time())
        try:
            payload, latency_ms = await self.http.fetch_json(
                self.endpoint_url,
                use_api_key=True,
                stream_name=self.stream_name,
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
            return _error_poll_result(exc)

        items = payload.get("items")
        if not payload.get("success", False) or not isinstance(items, list):
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="ERROR",
                http_status=200,
                latency_ms=latency_ms,
                error_category="INVALID_SCHEMA",
                error_message=f"Invalid news payload: {payload.get('cause', 'bad schema')}",
            )
            return PollResult(status="ERROR", rows_written=0, error_category="INVALID_SCHEMA")

        rows: list[tuple[Any, ...]] = []
        for entry in items:
            if not isinstance(entry, dict):
                continue
            title = str(entry.get("title") or "")
            text = str(entry.get("text") or "")
            digest = _canonical_hash((title, text))
            event_id = f"NEWS:{digest}"
            rows.append(
                (
                    event_id,
                    started_ts,
                    None,
                    None,
                    "NEWS",
                    title or "SkyBlock News",
                    orjson.dumps(entry, option=orjson.OPT_SORT_KEYS).decode("utf-8"),
                )
            )

        written = 0
        if rows:
            with write_tx(self.hot_conn):
                before = self.hot_conn.total_changes
                self.hot_conn.executemany(
                    """
                    INSERT OR IGNORE INTO event_external (
                        event_id, detected_ts, event_start_ts, event_end_ts,
                        event_type, title, metadata_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    rows,
                )
                written = self.hot_conn.total_changes - before

        status = "OK" if written > 0 else "SKIPPED_CACHED"
        self.catalog.record_run(
            stream_name=self.stream_name,
            started_ts=started_ts,
            finished_ts=int(time.time()),
            status=status,
            http_status=200,
            latency_ms=latency_ms,
            records_received=len(items),
            records_decoded=len(rows),
            rows_inserted=written,
            rows_ignored_duplicate=len(rows) - written,
        )
        return PollResult(status=status, rows_written=written)


class BingoPoller:
    """Polls /v2/resources/skyblock/bingo every 30m; writes when ID or goals change."""

    stream_name = "bingo"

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
        self.endpoint_url = endpoint_url or HYPIXEL_ENDPOINTS["bingo"]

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
            return _error_poll_result(exc)

        goals = payload.get("goals")
        if (
            not payload.get("success", False)
            or payload.get("id") is None
            or not isinstance(goals, list)
        ):
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="ERROR",
                http_status=200,
                latency_ms=latency_ms,
                error_category="INVALID_SCHEMA",
                error_message=f"Invalid bingo payload: {payload.get('cause', 'bad schema')}",
            )
            return PollResult(status="ERROR", rows_written=0, error_category="INVALID_SCHEMA")

        bingo_id = payload["id"]
        state_obj = {
            "id": bingo_id,
            "name": payload.get("name"),
            "modifier": payload.get("modifier"),
            "goals": goals,
        }
        payload_hash = _canonical_hash(state_obj)
        _, prev_hash = self.catalog.get_stream_state(self.stream_name)
        if prev_hash == payload_hash:
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="SKIPPED_CACHED",
                http_status=200,
                latency_ms=latency_ms,
            )
            return PollResult(status="SKIPPED_CACHED", rows_written=0)

        start_ms = int(payload.get("start") or 0)
        end_ms = int(payload.get("end") or 0)
        event_id = f"BINGO:{bingo_id}:{payload_hash}"
        title = str(payload.get("name") or f"Bingo #{bingo_id}")
        metadata = {
            "id": bingo_id,
            "modifier": payload.get("modifier"),
            "goals": goals,
        }

        with write_tx(self.hot_conn):
            before = self.hot_conn.total_changes
            self.hot_conn.execute(
                """
                INSERT OR IGNORE INTO event_external (
                    event_id, detected_ts, event_start_ts, event_end_ts,
                    event_type, title, metadata_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    started_ts,
                    start_ms // 1000 if start_ms else None,
                    end_ms // 1000 if end_ms else None,
                    "BINGO",
                    title,
                    orjson.dumps(metadata, option=orjson.OPT_SORT_KEYS).decode("utf-8"),
                ),
            )
            written = self.hot_conn.total_changes - before

        finished_ts = int(time.time())
        self.catalog.set_stream_state(
            self.stream_name,
            last_updated_ms=None,
            payload_hash=payload_hash,
            updated_ts=finished_ts,
        )
        self.catalog.record_run(
            stream_name=self.stream_name,
            started_ts=started_ts,
            finished_ts=finished_ts,
            status="OK",
            http_status=200,
            latency_ms=latency_ms,
            records_received=1,
            records_decoded=1,
            rows_inserted=written,
            rows_ignored_duplicate=1 - written,
        )
        return PollResult(status="OK", rows_written=written)


class ItemsCatalogPoller:
    """Polls /v2/resources/skyblock/items every 6h with strict schema checks."""

    stream_name = "items"

    def __init__(
        self,
        http: ResilientHttpClient,
        catalog: CatalogManager,
        endpoint_url: str | None = None,
    ) -> None:
        self.http = http
        self.catalog = catalog
        self.endpoint_url = endpoint_url or HYPIXEL_ENDPOINTS["items"]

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
            return _error_poll_result(exc)

        raw_lu = payload.get("lastUpdated")
        items = payload.get("items")
        if (
            not payload.get("success", False)
            or not isinstance(raw_lu, int)
            or isinstance(raw_lu, bool)
            or raw_lu <= 0
            or not isinstance(items, list)
        ):
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="ERROR",
                http_status=200,
                latency_ms=latency_ms,
                error_category="INVALID_SCHEMA",
                error_message=f"Invalid items payload: lastUpdated={raw_lu!r}",
            )
            return PollResult(status="ERROR", rows_written=0, error_category="INVALID_SCHEMA")

        last_updated_ms = raw_lu
        prev_ms, _ = self.catalog.get_stream_state(self.stream_name)
        if prev_ms == last_updated_ms:
            self.catalog.sync_parquet_mirror_if_dirty()
            self.catalog.record_run(
                stream_name=self.stream_name,
                started_ts=started_ts,
                finished_ts=int(time.time()),
                status="SKIPPED_CACHED",
                http_status=200,
                latency_ms=latency_ms,
            )
            return PollResult(status="SKIPPED_CACHED", rows_written=0)

        versioned = self.catalog.sync_resource_items(items, now_ts=started_ts)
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
            records_received=len(items),
            records_decoded=len(items),
            rows_inserted=versioned,
        )
        return PollResult(status="OK", rows_written=versioned)


class CalendarPoller:
    """Local predicted SkyBlock Clock generator (every 5m)."""

    stream_name = "calendar"

    def __init__(
        self,
        catalog: CatalogManager,
        hot_conn: sqlite3.Connection,
    ) -> None:
        self.catalog = catalog
        self.hot_conn = hot_conn

    async def poll_once(self, now_ts: int | None = None) -> PollResult:
        ts = now_ts if now_ts is not None else int(time.time())
        events = generate_calendar_events(ts)
        rows = [
            (
                ev.event_id,
                ts,
                ev.event_start_ts,
                ev.event_end_ts,
                "CALENDAR",
                ev.title,
                orjson.dumps(ev.metadata, option=orjson.OPT_SORT_KEYS).decode("utf-8"),
            )
            for ev in events
        ]

        written = 0
        if rows:
            with write_tx(self.hot_conn):
                before = self.hot_conn.total_changes
                self.hot_conn.executemany(
                    """
                    INSERT OR IGNORE INTO event_external (
                        event_id, detected_ts, event_start_ts, event_end_ts,
                        event_type, title, metadata_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    rows,
                )
                written = self.hot_conn.total_changes - before

        status = "OK" if written > 0 else "SKIPPED_CACHED"
        self.catalog.record_run(
            stream_name=self.stream_name,
            started_ts=ts,
            finished_ts=ts,
            status=status,
            latency_ms=0,
            records_received=len(events),
            records_decoded=len(rows),
            rows_inserted=written,
            rows_ignored_duplicate=len(rows) - written,
        )
        return PollResult(status=status, rows_written=written)
