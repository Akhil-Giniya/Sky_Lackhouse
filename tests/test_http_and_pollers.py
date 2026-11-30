"""Adversarial tests for HTTP deadlines/429 cooldown, auction invariants, election replay, and supervisor."""

from __future__ import annotations

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from aiohttp import web

from collector.catalog import CatalogManager
from collector.config import Settings
from collector.db import connect_sqlite, init_databases
from collector.http_client import HttpFetchError, ResilientHttpClient, parse_retry_after
from collector.main import CollectorLockError, _run_periodic, run_collector
from collector.nbt_normalizer import VARIANT_SCHEMA_VERSION
from collector.pollers import (
    ActiveAuctionsPoller,
    BazaarPoller,
    ElectionPoller,
    EndedAuctionsPoller,
    ItemsCatalogPoller,
)
from tests.conftest import make_item_bytes


def test_parse_retry_after_numeric_and_http_date() -> None:
    now = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)
    assert parse_retry_after("7.5") == 7.5
    assert parse_retry_after("500") == 500.0  # Never clamped downward
    http_date = "Mon, 30 Nov 2026 12:00:15 GMT"
    assert parse_retry_after(http_date, now_utc=now) == pytest.approx(15.0)
    past_date = (now - timedelta(seconds=10)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    assert parse_retry_after(past_date, now_utc=now) == 0.0
    assert parse_retry_after("not-a-date") is None


@pytest.mark.asyncio
async def test_http_hard_deadline_and_shared_429_cooldown(tmp_settings) -> None:
    hit_times: list[float] = []

    async def slow_handler(_req: web.Request) -> web.Response:
        await asyncio.sleep(0.8)
        return web.json_response({"success": True})

    async def rate_limited_handler(_req: web.Request) -> web.Response:
        hit_times.append(time.monotonic())
        if len(hit_times) == 1:
            return web.Response(status=429, headers={"Retry-After": "0.35"}, text="slow down")
        return web.json_response({"success": True, "ok": 1})

    async def long_retry_after(_req: web.Request) -> web.Response:
        return web.Response(status=429, headers={"Retry-After": "120"}, text="blocked")

    app = web.Application()
    app.router.add_get("/slow", slow_handler)
    app.router.add_get("/rl", rate_limited_handler)
    app.router.add_get("/long_rl", long_retry_after)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]

    try:
        async with ResilientHttpClient(tmp_settings) as http:
            # 1) Hard deadline cuts off slow request within retry_budget_sec
            t0 = time.monotonic()
            with pytest.raises(HttpFetchError) as exc_dl:
                await http.fetch_json(
                    f"http://127.0.0.1:{port}/slow",
                    retry_budget_sec=0.25,
                    stream_name="deadline_test",
                )
            elapsed = time.monotonic() - t0
            assert elapsed < 0.65
            assert exc_dl.value.error_category == "TIMEOUT"

            # 2) Server Retry-After exceeding policy ceiling does NOT clamp & retry early
            with pytest.raises(HttpFetchError) as exc_long:
                await http.fetch_json(
                    f"http://127.0.0.1:{port}/long_rl",
                    stream_name="long_rl",
                )
            assert exc_long.value.error_category == "RATE_LIMITED_COOLDOWN"

            # 3) Shared host cooldown pauses sibling request for Retry-After duration
            http._host_cooldown_until_mono = 0.0
            res_pair = await asyncio.gather(
                http.fetch_json(f"http://127.0.0.1:{port}/rl", stream_name="s1"),
                http.fetch_json(f"http://127.0.0.1:{port}/rl", stream_name="s2"),
            )
            assert res_pair[0][0]["ok"] == 1 and res_pair[1][0]["ok"] == 1
            assert len(hit_times) >= 2
            assert (hit_times[-1] - hit_times[0]) >= 0.30
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_active_auctions_caps_duplicates_and_pet_clean_lbin(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    hot_conn = connect_sqlite(tmp_settings.hot_db_path)
    executor = ThreadPoolExecutor(max_workers=2)

    lv1_pet = make_item_bytes(
        item_id="PET",
        pet_info='{"type":"GOLDEN_DRAGON","tier":"LEGENDARY","exp":0,"candyUsed":0}',
    )
    lv100_pet = make_item_bytes(
        item_id="PET",
        pet_info='{"type":"GOLDEN_DRAGON","tier":"LEGENDARY","exp":30000000,"candyUsed":0}',
    )

    mode = {"scenario": "dup_id"}

    async def ah_active_h(req: web.Request) -> web.Response:
        page = int(req.query.get("page", "0"))
        if mode["scenario"] == "dup_id":
            return web.json_response(
                {
                    "success": True, "page": page, "totalPages": 2, "lastUpdated": 1764500100000,
                    "auctions": [{"uuid": "same_uuid", "bin": True, "starting_bid": 1000, "item_bytes": lv1_pet}],
                }
            )
        if mode["scenario"] == "bad_price":
            return web.json_response(
                {
                    "success": True, "page": 0, "totalPages": 1, "lastUpdated": 1764500100000,
                    "auctions": [{"uuid": "u1", "bin": True, "starting_bid": 0, "item_bytes": lv1_pet}],
                }
            )
        if mode["scenario"] == "too_many_auctions":
            return web.json_response(
                {
                    "success": True, "page": 0, "totalPages": 1, "lastUpdated": 1764500100000,
                    "auctions": [
                        {"uuid": f"u{i}", "bin": True, "starting_bid": 1000, "item_bytes": lv1_pet}
                        for i in range(10)
                    ],
                }
            )
        # Clean pet baseline check: Lv100 is cheaper (500M) vs Lv1 (600M), clean_lbin_1 MUST be Lv1 (600M)!
        return web.json_response(
            {
                "success": True, "page": 0, "totalPages": 1, "lastUpdated": 1764500200000,
                "auctions": [
                    {"uuid": "pet_lv100", "bin": True, "starting_bid": 500_000_000, "item_bytes": lv100_pet},
                    {"uuid": "pet_lv1", "bin": True, "starting_bid": 600_000_000, "item_bytes": lv1_pet},
                ],
            }
        )

    app = web.Application()
    app.router.add_get("/ah_active", ah_active_h)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    url = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/ah_active"

    try:
        async with ResilientHttpClient(tmp_settings) as http:
            catalog = CatalogManager(cat_conn, tmp_settings)
            poller = ActiveAuctionsPoller(http, catalog, hot_conn, tmp_settings, executor, url)

            for scen in ("dup_id", "bad_price"):
                mode["scenario"] = scen
                res = await poller.poll_once()
                assert res.status == "DEGRADED"
                assert hot_conn.execute("SELECT COUNT(*) FROM ah_supply_snapshots").fetchone()[0] == 0

            # Total auction cap rejection
            capped_settings = Settings(
                data_dir=tmp_settings.data_dir,
                ah_active_max_auctions=5,
                backoff_schedule_sec=(0.01,),
            )
            capped_poller = ActiveAuctionsPoller(http, catalog, hot_conn, capped_settings, executor, url)
            mode["scenario"] = "too_many_auctions"
            res_cap = await capped_poller.poll_once()
            assert res_cap.status == "ERROR"

            # Pet clean_lbin_1 excludes Lv100 pet
            mode["scenario"] = "pet_clean"
            res_ok = await poller.poll_once()
            assert res_ok.status == "OK"
            snap = hot_conn.execute("SELECT lbin_1, clean_lbin_1 FROM ah_supply_snapshots").fetchone()
            assert snap["lbin_1"] == 500_000_000
            assert snap["clean_lbin_1"] == 600_000_000
    finally:
        await runner.cleanup()
        executor.shutdown(wait=True)
        hot_conn.close()
        cat_conn.close()


@pytest.mark.asyncio
async def test_bazaar_missing_fields_and_election_crash_replay_idempotency(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    hot_conn = connect_sqlite(tmp_settings.hot_db_path)

    async def bad_bazaar(_req: web.Request) -> web.Response:
        return web.json_response({"success": True, "products": {}})  # Missing lastUpdated

    async def bad_items(_req: web.Request) -> web.Response:
        return web.json_response({"success": True, "lastUpdated": 0, "items": []})

    async def election_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "mayor": {"name": "Diana", "perks": [{"name": "Mythological"}]},
                "current": None,
            }
        )

    app = web.Application()
    app.router.add_get("/bad_bazaar", bad_bazaar)
    app.router.add_get("/bad_items", bad_items)
    app.router.add_get("/election", election_h)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    base = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"

    try:
        async with ResilientHttpClient(tmp_settings) as http:
            catalog = CatalogManager(cat_conn, tmp_settings)
            bz = BazaarPoller(http, catalog, hot_conn, f"{base}/bad_bazaar")
            assert (await bz.poll_once()).status == "ERROR"
            assert hot_conn.execute("SELECT COUNT(*) FROM bz_ticks").fetchone()[0] == 0

            it = ItemsCatalogPoller(http, catalog, f"{base}/bad_items")
            assert (await it.poll_once()).status == "ERROR"

            el = ElectionPoller(http, catalog, hot_conn, f"{base}/election")
            assert (await el.poll_once()).status == "OK"
            # Simulate crash between hot_conn commit and catalog checkpoint (wipe stream_state)
            catalog.set_stream_state("election", last_updated_ms=None, payload_hash=None, updated_ts=0)
            res2 = await el.poll_once()
            assert res2.status == "SKIPPED_CACHED"
            assert hot_conn.execute("SELECT COUNT(*) FROM event_mayor_states").fetchone()[0] == 1
    finally:
        await runner.cleanup()
        hot_conn.close()
        cat_conn.close()


@pytest.mark.asyncio
async def test_supervisor_reacts_to_poll_errors_and_single_instance_lock(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    try:
        catalog = CatalogManager(cat_conn, tmp_settings)

        class ErrorReturningPoller:
            stream_name = "bazaar"

            async def poll_once(self):
                from collector.pollers.base import PollResult
                return PollResult(status="ERROR", rows_written=0, error_category="HTTP_5XX")

        stop = asyncio.Event()
        st = await _run_periodic(ErrorReturningPoller(), 1, stop, catalog, max_polls=1)
        assert st.failure_streak == 1
        assert st.last_success_ts is None
    finally:
        cat_conn.close()

    # Single-instance collector lock rejects concurrent collector
    with tmp_settings.collector_lock_path.open("a+") as lock_fh:
        import fcntl
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            with pytest.raises(CollectorLockError):
                await run_collector(tmp_settings, once=True)
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


@pytest.mark.asyncio
async def test_ended_auctions_v3_persistence(tmp_settings) -> None:
    init_databases(tmp_settings)
    cat_conn = connect_sqlite(tmp_settings.catalog_db_path)
    hot_conn = connect_sqlite(tmp_settings.hot_db_path)
    executor = ThreadPoolExecutor(max_workers=2)
    rune_b64 = make_item_bytes(item_id="RUNE", runes={"MUSIC": 3, "SPIRIT": 1})

    async def ah_ended_h(_req: web.Request) -> web.Response:
        return web.json_response(
            {
                "success": True,
                "auctions": [
                    {
                        "auction_id": "auc_rune_1",
                        "timestamp": 1764500040000,
                        "price": 12_000_000,
                        "bin": True,
                        "item_bytes": rune_b64,
                    }
                ],
            }
        )

    app = web.Application()
    app.router.add_get("/ah_ended", ah_ended_h)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    url = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/ah_ended"

    try:
        async with ResilientHttpClient(tmp_settings) as http:
            catalog = CatalogManager(cat_conn, tmp_settings)
            poller = EndedAuctionsPoller(http, catalog, hot_conn, tmp_settings, executor, url)
            res = await poller.poll_once()
            assert res.status == "OK" and res.rows_written == 1
            row = hot_conn.execute("SELECT * FROM ah_sales WHERE auction_id='auc_rune_1'").fetchone()
            assert row["variant_schema_version"] == VARIANT_SCHEMA_VERSION == 3
            assert row["runes_json"] is not None
    finally:
        await runner.cleanup()
        executor.shutdown(wait=True)
        hot_conn.close()
        cat_conn.close()
