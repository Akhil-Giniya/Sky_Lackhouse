"""Single-process async supervisor for the SkyBlock Hot/Cold Local Lakehouse."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Protocol

from .catalog import CatalogManager
from .config import POLL_INTERVALS_SEC, Settings
from .db import connect_sqlite, init_databases
from .http_client import ResilientHttpClient
from .pollers import (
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

logger = logging.getLogger("skyblock_lakehouse")


class PollerProtocol(Protocol):
    stream_name: str

    async def poll_once(self) -> int: ...


async def _run_periodic(
    poller: PollerProtocol,
    interval_sec: int,
    stop_event: asyncio.Event,
    initial_delay_sec: float = 0.0,
) -> None:
    if initial_delay_sec > 0:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=initial_delay_sec)
            return
        except asyncio.TimeoutError:
            pass

    while not stop_event.is_set():
        loop_start = asyncio.get_running_loop().time()
        try:
            written = await poller.poll_once()
            logger.info("stream=%s rows_written=%d", poller.stream_name, written)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Unhandled error in poller %s", poller.stream_name)

        elapsed = asyncio.get_running_loop().time() - loop_start
        sleep_for = max(1.0, interval_sec - elapsed)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=sleep_for)
            break
        except asyncio.TimeoutError:
            continue


async def run_collector(
    settings: Settings,
    *,
    once: bool = False,
    only_streams: set[str] | None = None,
    duration_sec: float | None = None,
) -> None:
    """Initialize DBs, build all pollers, and run until shutdown (or one cycle if once=True)."""
    init_databases(settings)
    catalog_conn = connect_sqlite(settings.catalog_db_path)
    hot_conn = connect_sqlite(settings.hot_db_path)
    executor = ThreadPoolExecutor(
        max_workers=settings.nbt_worker_threads, thread_name_prefix="nbt"
    )
    http = ResilientHttpClient(settings)
    await http.start()

    try:
        catalog = CatalogManager(catalog_conn, settings)
        pollers: list[PollerProtocol] = [
            ItemsCatalogPoller(http, catalog),
            BazaarPoller(http, catalog, hot_conn),
            EndedAuctionsPoller(http, catalog, hot_conn, settings, executor),
            ActiveAuctionsPoller(http, catalog, hot_conn, settings, executor),
            ElectionPoller(http, catalog, hot_conn),
            FireSalesPoller(http, catalog, hot_conn),
            NewsPoller(http, catalog, hot_conn),
            BingoPoller(http, catalog, hot_conn),
            CalendarPoller(catalog, hot_conn),
        ]

        if only_streams:
            pollers = [p for p in pollers if p.stream_name in only_streams]

        if once:
            for poller in pollers:
                written = await poller.poll_once()
                logger.info("stream=%s rows_written=%d", poller.stream_name, written)
            return

        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass

        # Stagger startup slightly so initial requests don't burst at t=0
        tasks = [
            asyncio.create_task(
                _run_periodic(
                    poller,
                    POLL_INTERVALS_SEC[poller.stream_name],
                    stop_event,
                    initial_delay_sec=idx * 1.5,
                ),
                name=f"poller:{poller.stream_name}",
            )
            for idx, poller in enumerate(pollers)
        ]

        if duration_sec is not None and duration_sec > 0:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=duration_sec)
            except asyncio.TimeoutError:
                logger.info("Configured duration %.1fs reached; shutting down...", duration_sec)
                stop_event.set()
        else:
            await stop_event.wait()
        logger.info("Shutdown signal received; stopping %d pollers...", len(tasks))
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        await http.close()
        executor.shutdown(wait=True)
        hot_conn.close()
        catalog_conn.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the SkyBlock Lakehouse collector.")
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Override data directory path.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single poll cycle per selected stream and exit.",
    )
    parser.add_argument(
        "--streams",
        type=str,
        default="",
        help="Comma-separated subset of streams to run (e.g. bazaar,calendar).",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Optional run duration in seconds before graceful shutdown.",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        help="Logging level (DEBUG, INFO, WARNING, ERROR).",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        stream=sys.stdout,
    )

    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    only = {s.strip() for s in args.streams.split(",") if s.strip()} or None
    asyncio.run(
        run_collector(
            settings,
            once=args.once,
            only_streams=only,
            duration_sec=args.duration,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

