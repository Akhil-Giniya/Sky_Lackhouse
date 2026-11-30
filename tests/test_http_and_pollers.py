"""Integration tests for HTTP client backoff, heartbeats, and all 9 stream pollers."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import orjson
import pytest
from aiohttp import web

from collector.catalog import CatalogManager
from collector.db import connect_sqlite, init_databases
from collector.http_client import HttpFetchError, ResilientHttpClient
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
from tests.conftest import make_item_bytes


@pytest.mark.asyncio
async def test_http_backoff_and_api_key_header(tmp_settings) -> None:
    calls = {"count": 0, "api_key": None}

    async def handler(request: web.Request) -> web.Response:
        calls["count"] += 1
        calls["api_key"] = request.headers.get("API-Key")
        if calls["count"] < 3:
            return web.Response(status=429, text="rate limited")
        return web.json_response({"success": True, "ok": 1})

    app = web.Application()
    app.router.add_get("/test", handler)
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

        # Test permanent 429 exhaustion raises HTTP_429 status
        async def always_429(_request: web.Request) -> web.Response:
            return web.Response(status=429, text="still limited")

        app2 = web.Application()
        app2.router.add_get("/429", always_429)
        runner2 = web.AppRunner(app2)
        await runner2.setup()
        site2 = web.TCPSite(runner2, "127.0.0.1", 0)
        await site2.start()
        port2 = site2._server.sockets[0].getsockname()[1]
        try:
            async with ResilientHttpClient(tmp_settings) as http:
                with pytest.raises(HttpFetchError) as exc_info:
                    await http.fetch_json(
                        f"http://127.0.0.1:{port2}/429", stream_name="limit_test"
                    )
                assert exc_info.value.status == "HTTP_429"
        finally:
            await runner2.cleanup()
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_all_pollers_end_to_end(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    hot_conn = connect_sqlite(tmp_settings.hot_db_path)
    executor = ThreadPoolExecutor(max_workers=2)

    state = {
        "bazaar_ts": 1764500000000,
        "fail_page_2": False,
        "ah_active_ts": 1764500100000,
        "firesale_amount": 500,
    }

    hyperion_b64 = make_item_bytes(
        item_id="HYPERION", recomb=1, upgrade_level=5, modifier="heroic"
    )
    clean_necron_b64 = make_item_bytes(item_id="NECRON_CHESTPLATE", recomb=0, upgrade_level=0)
    starred_necron_b64 = make_item_bytes(item_id="NECRON_CHESTPLATE", recomb=0, upgrade_level=5)

    async def bazaar_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "lastUpdated": state["bazaar_ts"],
                "products": {
                    "ENCHANTED_DIAMOND": {
                        "quick_status": {
                            "buyPrice": 1280.5,
                            "sellPrice": 1250.0,
                            "buyVolume": 50000,
                            "sellVolume": 60000,
                            "buyMovingWeek": 1000000,
                            "sellMovingWeek": 1200000,
                            "buyOrders": 45,
                            "sellOrders": 50,
                        },
                        "buy_summary": [
                            {"amount": 100, "pricePerUnit": 1280.0, "orders": 1},
                            {"amount": 100, "pricePerUnit": 1290.0, "orders": 2},
                        ],
                        "sell_summary": [
                            {"amount": 200, "pricePerUnit": 1250.0, "orders": 2},
                        ],
                    }
                },
            }
        )

    async def ah_ended_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "lastUpdated": 1764500050000,
                "auctions": [
                    {
                        "auction_id": "auc_ok_1",
                        "timestamp": 1764500040000,
                        "price": 1500000000,
                        "bin": True,
                        "item_bytes": hyperion_b64,
                    },
                    {
                        "auction_id": "auc_bad_1",
                        "timestamp": 1764500041000,
                        "price": 100,
                        "bin": True,
                        "item_bytes": "INVALID_NBT",
                    },
                ],
            }
        )

    async def ah_active_h(req: web.Request) -> web.Response:
        page = int(req.query.get("page", "0"))
        if page == 0:
            return web.json_response(
                {
                    "success": True,
                    "page": 0,
                    "totalPages": 2,
                    "lastUpdated": state["ah_active_ts"],
                    "auctions": [
                        {
                            "uuid": "a1",
                            "bin": True,
                            "starting_bid": 40_000_000,
                            "item_bytes": clean_necron_b64,
                        },
                        {
                            "uuid": "a2",
                            "bin": True,
                            "starting_bid": 55_000_000,
                            "item_bytes": starred_necron_b64,
                        },
                    ],
                }
            )
        if state["fail_page_2"]:
            return web.Response(status=400, text="bad page")
        return web.json_response(
            {
                "success": True,
                "page": 1,
                "totalPages": 2,
                "lastUpdated": state["ah_active_ts"],
                "auctions": [
                    {
                        "uuid": "a3",
                        "bin": True,
                        "starting_bid": 42_000_000,
                        "item_bytes": clean_necron_b64,
                    },
                    {
                        "uuid": "a4",
                        "bin": False,
                        "starting_bid": 10_000_000,
                        "item_bytes": clean_necron_b64,
                    },
                ],
            }
        )

    async def election_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "mayor": {
                    "name": "Diana",
                    "perks": [{"name": "Mythological Ritual"}],
                    "minister": {"name": "Cole", "perk": {"name": "Mining Fiesta"}},
                    "election": {"year": 380},
                },
                "current": {
                    "year": 381,
                    "candidates": [{"name": "Marina", "votes": 12345}],
                },
            }
        )

    async def firesales_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "sales": [
                    {
                        "item_id": "PET_SKIN_TEST",
                        "start": 1764500000000,
                        "end": 1764503600000,
                        "amount": state["firesale_amount"],
                        "price": 650,
                    }
                ],
            }
        )

    async def news_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "items": [{"title": "Patch 0.21", "text": "New items"}],
            }
        )

    async def bingo_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "id": 42,
                "name": "December Bingo",
                "modifier": "NORMAL",
                "start": 1764500000000,
                "end": 1765000000000,
                "goals": [{"id": "g1", "name": "Collect Diamond"}],
            }
        )

    async def items_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "lastUpdated": 1764500000000,
                "items": [
                    {
                        "id": "NECRON_CHESTPLATE",
                        "name": "Necron's Chestplate",
                        "tier": "LEGENDARY",
                        "category": "CHESTPLATE",
                        "npc_sell_price": 5000.0,
                    }
                ],
            }
        )

    app = web.Application()
    app.router.add_get("/bazaar", bazaar_h)
    app.router.add_get("/ah_ended", ah_ended_h)
    app.router.add_get("/ah_active", ah_active_h)
    app.router.add_get("/election", election_h)
    app.router.add_get("/firesales", firesales_h)
    app.router.add_get("/news", news_h)
    app.router.add_get("/bingo", bingo_h)
    app.router.add_get("/items", items_h)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    base = f"http://127.0.0.1:{port}"

    try:
        async with ResilientHttpClient(tmp_settings) as http:
            catalog = CatalogManager(cat_conn, tmp_settings)

            bz = BazaarPoller(http, catalog, hot_conn, f"{base}/bazaar")
            assert await bz.poll_once() == 1
            assert await bz.poll_once() == 0  # Same lastUpdated skipped!
            bz_row = hot_conn.execute("SELECT * FROM bz_ticks").fetchone()
            assert bz_row["top5_buy_vol"] == 200
            assert bz_row["top5_buy_vwap"] == pytest.approx(1285.0)

            ah_end = EndedAuctionsPoller(
                http, catalog, hot_conn, tmp_settings, executor, f"{base}/ah_ended"
            )
            assert await ah_end.poll_once() == 1
            assert await ah_end.poll_once() == 0  # Rolling TTL dedupe skips!
            assert tmp_settings.nbt_dead_letter_path.exists()
            assert hot_conn.execute("SELECT COUNT(*) FROM ah_sales").fetchone()[0] == 1

            ah_act = ActiveAuctionsPoller(
                http, catalog, hot_conn, tmp_settings, executor, f"{base}/ah_active"
            )
            # Test >5% failure abort first
            state["fail_page_2"] = True
            assert await ah_act.poll_once() == 0
            assert (
                hot_conn.execute("SELECT COUNT(*) FROM ah_supply_snapshots").fetchone()[0]
                == 0
            )
            err_hb = cat_conn.execute(
                "SELECT status, error_msg FROM collector_heartbeats WHERE stream_name = 'ah_active'"
            ).fetchone()
            assert err_hb["status"] == "ERROR"
            assert "Aborted active AH sweep" in err_hb["error_msg"]

            # Recover page 2 and verify market-depth snapshot
            state["fail_page_2"] = False
            assert await ah_act.poll_once() == 1
            snap = hot_conn.execute("SELECT * FROM ah_supply_snapshots").fetchone()
            assert (snap["bin_count"], snap["bid_count"]) == (3, 1)
            assert (snap["lbin_1"], snap["lbin_2"], snap["lbin_3"]) == (
                40_000_000,
                42_000_000,
                55_000_000,
            )
            assert snap["median_bin"] == 42_000_000
            assert snap["clean_lbin_1"] == 40_000_000

            el = ElectionPoller(http, catalog, hot_conn, f"{base}/election")
            assert await el.poll_once() == 1
            assert await el.poll_once() == 0
            mayor_row = hot_conn.execute("SELECT * FROM event_mayor_states").fetchone()
            assert mayor_row["mayor_name"] == "Diana"
            assert mayor_row["minister_name"] == "Cole"
            assert mayor_row["election_open"] == 1

            fs = FireSalesPoller(http, catalog, hot_conn, f"{base}/firesales")
            assert await fs.poll_once() == 1
            assert await fs.poll_once() == 0
            state["firesale_amount"] = 250
            assert await fs.poll_once() == 1  # Stock changed -> new snapshot written

            nw = NewsPoller(http, catalog, hot_conn, f"{base}/news")
            assert await nw.poll_once() == 1
            assert await nw.poll_once() == 0

            bg = BingoPoller(http, catalog, hot_conn, f"{base}/bingo")
            assert await bg.poll_once() == 1
            assert await bg.poll_once() == 0

            it = ItemsCatalogPoller(http, catalog, f"{base}/items")
            assert await it.poll_once() == 1
            assert await it.poll_once() == 0

            cal = CalendarPoller(catalog, hot_conn)
            cal_written = await cal.poll_once(now_ts=1764500000)
            assert cal_written > 0
            assert await cal.poll_once(now_ts=1764500000) == 0

            hb_statuses = {
                r[0]
                for r in cat_conn.execute(
                    "SELECT DISTINCT status FROM collector_heartbeats"
                ).fetchall()
            }
            assert {"OK", "SKIPPED_CACHED"} <= hb_statuses
    finally:
        await runner.cleanup()
        executor.shutdown(wait=True)
        hot_conn.close()
        cat_conn.close()
