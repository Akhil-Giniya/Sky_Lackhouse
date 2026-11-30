"""Adversarial and integration tests for HTTP client, auction failure modes, and pollers."""

from __future__ import annotations

import asyncio
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from aiohttp import web

from collector.catalog import CatalogManager
from collector.config import Settings
from collector.db import connect_sqlite, init_databases
from collector.http_client import HttpFetchError, ResilientHttpClient, parse_retry_after
from collector.main import _run_periodic
from collector.nbt_normalizer import VARIANT_SCHEMA_VERSION
from collector.pollers import (
    ActiveAuctionsPoller,
    BazaarPoller,
    BingoPoller,
    CalendarPoller,
    ElectionPoller,
    EndedAuctionsPoller,
    FireSalesPoller,
    ItemsCatalogPoller,
    NewsPoller,
)
from scripts.verify_lakehouse import verify_lakehouse
from tests.conftest import make_item_bytes


def test_parse_retry_after_numeric_and_http_date() -> None:
    now = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)
    assert parse_retry_after("7.5") == 7.5
    assert parse_retry_after("500", max_delay_sec=30.0) == 30.0
    http_date = "Mon, 30 Nov 2026 12:00:15 GMT"
    assert parse_retry_after(http_date, now_utc=now) == pytest.approx(15.0)
    past_date = (now - timedelta(seconds=10)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    assert parse_retry_after(past_date, now_utc=now) == 0.0
    assert parse_retry_after("not-a-date") is None


@pytest.mark.asyncio
async def test_http_backoff_api_key_and_response_size_limit(tmp_settings) -> None:
    calls = {"count": 0, "api_key": None}

    async def handler(request: web.Request) -> web.Response:
        calls["count"] += 1
        calls["api_key"] = request.headers.get("API-Key")
        if calls["count"] < 3:
            return web.Response(status=429, text="rate limited")
        return web.json_response({"success": True, "ok": 1})

    async def huge_handler(_req: web.Request) -> web.Response:
        return web.json_response({"success": True, "blob": "X" * 5000})

    async def always_429(_req: web.Request) -> web.Response:
        return web.Response(status=429, text="still limited")

    app = web.Application()
    app.router.add_get("/test", handler)
    app.router.add_get("/huge", huge_handler)
    app.router.add_get("/429", always_429)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    try:
        async with ResilientHttpClient(tmp_settings) as http:
            data, _ = await http.fetch_json(
                f"http://127.0.0.1:{port}/test",
                use_api_key=True,
                stream_name="test_stream",
            )
            assert data == {"success": True, "ok": 1}
            assert calls["count"] == 3
            assert calls["api_key"] == "test-api-key-123"

            with pytest.raises(HttpFetchError) as exc_big:
                await http.fetch_json(
                    f"http://127.0.0.1:{port}/huge",
                    max_response_bytes=1024,
                    stream_name="size_test",
                )
            assert exc_big.value.error_category == "RESPONSE_TOO_LARGE"

            with pytest.raises(HttpFetchError) as exc_429:
                await http.fetch_json(
                    f"http://127.0.0.1:{port}/429", stream_name="limit_test"
                )
            assert exc_429.value.status == "HTTP_429"
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_active_auctions_all_or_nothing_and_crash_replay(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    hot_conn = connect_sqlite(tmp_settings.hot_db_path)
    executor = ThreadPoolExecutor(max_workers=2)

    clean_b64 = make_item_bytes(item_id="NECRON_CHESTPLATE")
    recomb_b64 = make_item_bytes(item_id="NECRON_CHESTPLATE", recomb=1)

    mode = {"scenario": "fail_page_19", "total_pages": 20}

    async def ah_active_h(req: web.Request) -> web.Response:
        page = int(req.query.get("page", "0"))
        lu = 1764500100000
        tp = mode["total_pages"]
        item = clean_b64

        if mode["scenario"] == "fail_page_19" and page == 19:
            return web.Response(status=400, text="page error")
        if mode["scenario"] == "mismatch_lu" and page == 1:
            lu = 1764500199999
        if mode["scenario"] == "mismatch_tp" and page == 1:
            tp = 21
        if mode["scenario"] == "mismatch_page_idx" and page == 1:
            return web.json_response(
                {"success": True, "page": 99, "totalPages": tp, "lastUpdated": lu, "auctions": []}
            )
        if mode["scenario"] == "bad_auctions_type" and page == 1:
            return web.json_response(
                {"success": True, "page": 1, "totalPages": tp, "lastUpdated": lu, "auctions": "oops"}
            )
        if mode["scenario"] == "bad_nbt" and page == 1:
            item = "INVALID_BASE64!!!"
        if mode["scenario"] == "ok_2pages" and page == 1:
            item = recomb_b64

        return web.json_response(
            {
                "success": True,
                "page": page,
                "totalPages": tp,
                "lastUpdated": lu,
                "auctions": [
                    {
                        "uuid": f"auc_p{page}",
                        "bin": True,
                        "starting_bid": 40_000_000 + page * 1_000_000,
                        "item_bytes": item,
                    }
                ],
            }
        )

    app = web.Application()
    app.router.add_get("/ah_active", ah_active_h)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    try:
        async with ResilientHttpClient(tmp_settings) as http:
            catalog = CatalogManager(cat_conn, tmp_settings)
            poller = ActiveAuctionsPoller(
                http, catalog, hot_conn, tmp_settings, executor, f"http://127.0.0.1:{port}/ah_active"
            )

            # 1) 1 page fails out of 20 -> rejected (all-or-nothing), no snapshot, no checkpoint
            for scen in (
                "fail_page_19",
                "mismatch_lu",
                "mismatch_tp",
                "mismatch_page_idx",
                "bad_auctions_type",
                "bad_nbt",
            ):
                mode["scenario"] = scen
                mode["total_pages"] = 20 if scen == "fail_page_19" else 2
                assert await poller.poll_once() == 0
                assert hot_conn.execute("SELECT COUNT(*) FROM ah_supply_snapshots").fetchone()[0] == 0
                assert catalog.get_stream_state("ah_active") == (None, None)

            # 2) Valid 2-page sweep publishes cleanly and sets clean_lbin_1 using v2 cleanliness
            mode["scenario"] = "ok_2pages"
            mode["total_pages"] = 2
            assert await poller.poll_once() == 1
            snap = hot_conn.execute("SELECT * FROM ah_supply_snapshots").fetchone()
            assert snap["bin_count"] == 2
            assert snap["lbin_1"] == 40_000_000
            assert snap["lbin_2"] == 41_000_000
            assert snap["clean_lbin_1"] == 40_000_000
            assert catalog.get_stream_state("ah_active")[0] == 1764500100000

            # 3) Crash simulation: hot committed, catalog checkpoint rolled back -> idempotent replay
            catalog.set_stream_state("ah_active", last_updated_ms=None, payload_hash=None, updated_ts=0)
            assert await poller.poll_once() == 1
            assert hot_conn.execute("SELECT COUNT(*) FROM ah_supply_snapshots").fetchone()[0] == 1
            assert catalog.get_stream_state("ah_active")[0] == 1764500100000

            # 4) Cached replay skips
            assert await poller.poll_once() == 0
    finally:
        await runner.cleanup()
        executor.shutdown(wait=True)
        hot_conn.close()
        cat_conn.close()


@pytest.mark.asyncio
async def test_ended_auctions_durable_dedupe_retry_and_accounting(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    hot_conn = connect_sqlite(tmp_settings.hot_db_path)
    executor = ThreadPoolExecutor(max_workers=2)

    good_b64 = make_item_bytes(
        item_id="HYPERION", recomb=1, upgrade_level=5, hot_potato_count=15, art_of_war_count=1
    )
    payload_state = {
        "auctions": [
            {
                "auction_id": "auc_good_1",
                "timestamp": 1764500040000,
                "price": 1_500_000_000,
                "bin": True,
                "item_bytes": good_b64,
            },
            {
                "auction_id": "auc_fixable_2",
                "timestamp": 1764500041000,
                "price": 500_000_000,
                "bin": True,
                "item_bytes": "CORRUPT_ON_FIRST_POLL",
            },
        ]
    }

    async def ah_ended_h(_req: web.Request) -> web.Response:
        return web.json_response({"success": True, "auctions": payload_state["auctions"]})

    app = web.Application()
    app.router.add_get("/ah_ended", ah_ended_h)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    try:
        async with ResilientHttpClient(tmp_settings) as http:
            catalog = CatalogManager(cat_conn, tmp_settings)
            poller = EndedAuctionsPoller(
                http, catalog, hot_conn, tmp_settings, executor, f"http://127.0.0.1:{port}/ah_ended"
            )

            # Poll 1: 1 valid inserted, 1 rejected -> DEGRADED run, auc_fixable_2 NOT poisoned in cache
            assert await poller.poll_once() == 1
            run1 = cat_conn.execute(
                "SELECT * FROM collector_runs ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
            assert run1["status"] == "DEGRADED"
            assert run1["records_received"] == 2
            assert run1["records_decoded"] == 1
            assert run1["records_rejected"] == 1
            assert run1["rows_inserted"] == 1

            # Verify v2 fields persisted in ah_sales
            sale_row = hot_conn.execute(
                "SELECT * FROM ah_sales WHERE auction_id = 'auc_good_1'"
            ).fetchone()
            assert sale_row["variant_schema_version"] == VARIANT_SCHEMA_VERSION
            assert sale_row["hot_potato_count"] == 15
            assert sale_row["art_of_war_count"] == 1
            assert len(sale_row["variant_fingerprint"]) == 64

            # Poll 2: fix payload for auc_fixable_2 -> now inserted while auc_good_1 is counted as duplicate
            payload_state["auctions"][1]["item_bytes"] = good_b64
            assert await poller.poll_once() == 1
            run2 = cat_conn.execute(
                "SELECT * FROM collector_runs ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
            assert run2["status"] == "OK"
            assert run2["rows_inserted"] == 1
            assert run2["rows_ignored_duplicate"] == 1

            # Poll 3: new poller instance (simulates process restart) -> SQLite dedupe still prevents duplicates
            restarted_poller = EndedAuctionsPoller(
                http, catalog, hot_conn, tmp_settings, executor, f"http://127.0.0.1:{port}/ah_ended"
            )
            assert await restarted_poller.poll_once() == 0
            run3 = cat_conn.execute(
                "SELECT * FROM collector_runs ORDER BY rowid DESC LIMIT 1"
            ).fetchone()
            assert run3["status"] == "SKIPPED_NO_NEW_ROWS"
            assert run3["rows_ignored_duplicate"] == 2
            assert hot_conn.execute("SELECT COUNT(*) FROM ah_sales").fetchone()[0] == 2
    finally:
        await runner.cleanup()
        executor.shutdown(wait=True)
        hot_conn.close()
        cat_conn.close()


@pytest.mark.asyncio
async def test_other_pollers_supervisor_and_health_check(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    hot_conn = connect_sqlite(tmp_settings.hot_db_path)

    async def bazaar_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "lastUpdated": 1764500000000,
                "products": {
                    "ENCHANTED_DIAMOND": {
                        "quick_status": {"buyPrice": 100.0, "sellPrice": 90.0},
                        "buy_summary": [{"amount": 10, "pricePerUnit": 100.0}],
                        "sell_summary": [{"amount": 10, "pricePerUnit": 90.0}],
                    }
                },
            }
        )

    async def election_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "mayor": {"name": "Diana", "perks": [{"name": "Mythological Ritual"}]},
                "current": None,
            }
        )

    async def firesales_h(_req: web.Request) -> web.Response:
        return web.json_response({"success": True, "sales": []})

    async def news_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {"success": True, "items": [{"title": "Patch 0.27", "text": "Details"}]}
        )

    async def bingo_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {"success": True, "id": 60, "name": "Dec Bingo", "goals": []}
        )

    async def items_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "lastUpdated": 1764500000000,
                "items": [{"id": "HYPERION", "name": "Hyperion", "tier": "LEGENDARY"}],
            }
        )

    app = web.Application()
    app.router.add_get("/bazaar", bazaar_h)
    app.router.add_get("/election", election_h)
    app.router.add_get("/firesales", firesales_h)
    app.router.add_get("/news", news_h)
    app.router.add_get("/bingo", bingo_h)
    app.router.add_get("/items", items_h)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    base = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"

    try:
        async with ResilientHttpClient(tmp_settings) as http:
            catalog = CatalogManager(cat_conn, tmp_settings)
            assert await BazaarPoller(http, catalog, hot_conn, f"{base}/bazaar").poll_once() == 1
            assert await ElectionPoller(http, catalog, hot_conn, f"{base}/election").poll_once() == 1
            assert await FireSalesPoller(http, catalog, hot_conn, f"{base}/firesales").poll_once() == 0
            assert await NewsPoller(http, catalog, hot_conn, f"{base}/news").poll_once() == 1
            assert await BingoPoller(http, catalog, hot_conn, f"{base}/bingo").poll_once() == 1
            assert await ItemsCatalogPoller(http, catalog, f"{base}/items").poll_once() == 1
            assert await CalendarPoller(catalog, hot_conn).poll_once(now_ts=1764500000) > 0

        # Supervisor overrun + unhandled exception recording test
        class FlakyPoller:
            stream_name = "flaky"

            async def poll_once(self) -> int:
                raise RuntimeError("boom")

        stop = asyncio.Event()
        st = await _run_periodic(FlakyPoller(), 1, stop, catalog, max_polls=1)
        assert st.failure_streak == 1
        err_row = cat_conn.execute(
            "SELECT status, error_category FROM collector_runs WHERE stream_name = 'flaky'"
        ).fetchone()
        assert err_row["status"] == "ERROR"
        assert err_row["error_category"] == "UNHANDLED_EXCEPTION"

        # Health check passes structurally and catches stale ah_active/ah_ended when check_staleness=True
        h_struct = verify_lakehouse(tmp_settings, check_staleness=False)
        assert h_struct["healthy"] is True
        h_stale = verify_lakehouse(tmp_settings, check_staleness=True)
        assert h_stale["healthy"] is False
    finally:
        await runner.cleanup()
        hot_conn.close()
        cat_conn.close()
