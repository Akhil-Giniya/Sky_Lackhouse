"""Single-process async supervisor with fixed-delay scheduling, backoff, and graceful shutdown."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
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


@dataclass
class StreamSupervisorState:
    overrun_count: int = 0
    failure_streak: int = 0
    last_success_ts: int | None = None


async def _run_periodic(
    poller: PollerProtocol,
    interval_sec: int,
    stop_event: asyncio.Event,
    catalog: CatalogManager,
    *,
    initial_delay_sec: float = 0.0,
    max_polls: int | None = None,
) -> StreamSupervisorState:
    """Fixed-delay polling loop with overrun tracking and failure-streak backoff."""
    state = StreamSupervisorState()
    if initial_delay_sec > 0:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=initial_delay_sec)
            return state
        except asyncio.TimeoutError:
            pass

    polls_done = 0
    # Short-window streams (like ah_ended) cap failure backoff tightly; slower streams back off more.
    max_extra_backoff = min(300.0, max(15.0, float(interval_sec) * 2.0))

    while not stop_event.is_set():
        if max_polls is not None and polls_done >= max_polls:
            break

        cycle_start_mono = asyncio.get_running_loop().time()
        started_ts = int(time.time())
        try:
            written = await poller.poll_once()
            state.failure_streak = 0
            state.last_success_ts = int(time.time())
            logger.info("stream=%s rows_written=%d", poller.stream_name, written)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            state.failure_streak += 1
            logger.exception(
                "Unhandled error in poller %s (streak=%d)",
                poller.stream_name,
                state.failure_streak,
            )
            try:
                catalog.record_run(
                    stream_name=poller.stream_name,
                    started_ts=started_ts,
                    finished_ts=int(time.time()),
                    status="ERROR",
                    latency_ms=int((asyncio.get_running_loop().time() - cycle_start_mono) * 1000),
                    error_category="UNHANDLED_EXCEPTION",
                    error_message=f"{type(exc).__name__}: {exc}",
                )
            except Exception:
                logger.exception("Failed to record unhandled error run for %s", poller.stream_name)

        polls_done += 1
        if max_polls is not None and polls_done >= max_polls:
            break

        elapsed = asyncio.get_running_loop().time() - cycle_start_mono
        if elapsed > interval_sec:
            state.overrun_count += 1
            logger.warning(
                "Stream %s cycle overran interval (elapsed=%.2fs > %ds, overruns=%d)",
                poller.stream_name,
                elapsed,
                interval_sec,
                state.overrun_count,
            )

        # Fixed-delay wait after completion, plus bounded backoff on repeated unhandled failures
        delay = float(interval_sec)
        if state.failure_streak > 0:
            extra = min(max_extra_backoff, 2.0 * (2 ** min(state.failure_streak - 1, 6)))
            delay = min(max_extra_backoff, delay + extra)

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=delay)
            break
        except asyncio.TimeoutError:
            continue

    return state


async def _maintenance_loop(
    catalog: CatalogManager,
    stop_event: asyncio.Event,
    interval_sec: int = 21600,
) -> None:
    """Periodically repair dirty Parquet catalog mirror and roll up expired telemetry."""
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_sec)
            break
        except asyncio.TimeoutError:
            try:
                catalog.sync_parquet_mirror_if_dirty()
                pruned = catalog.prune_old_metrics(int(time.time()))
                if pruned:
                    logger.info("Pruned %d expired telemetry rows after rollup", pruned)
            except Exception:
                logger.exception("Maintenance loop error")


async def run_collector(
    settings: Settings,
    *,
    once: bool = False,
    only_streams: set[str] | None = None,
    duration_sec: float | None = None,
    shutdown_grace_sec: float = 15.0,
) -> None:
    """Initialize/migrate DBs, repair dirty catalog mirror, and run pollers until shutdown."""
    init_databases(settings, apply_pending_migrations=True)
    catalog_conn = connect_sqlite(settings.catalog_db_path)
    hot_conn = connect_sqlite(settings.hot_db_path)
    executor = ThreadPoolExecutor(
        max_workers=settings.nbt_worker_threads, thread_name_prefix="nbt"
    )
    http = ResilientHttpClient(settings)
    await http.start()

    try:
        catalog = CatalogManager(catalog_conn, settings)
        try:
            repaired = catalog.sync_parquet_mirror_if_dirty()
            if repaired:
                logger.info("Repaired dirty dim_items Parquet mirror on startup: %s", repaired)
        except Exception:
            logger.exception("Startup catalog Parquet mirror repair failed; will retry later")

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
            catalog.sync_parquet_mirror_if_dirty()
            return

        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass

        tasks = [
            asyncio.create_task(
                _run_periodic(
                    poller,
                    POLL_INTERVALS_SEC[poller.stream_name],
                    stop_event,
                    catalog,
                    initial_delay_sec=idx * 1.5,
                ),
                name=f"poller:{poller.stream_name}",
            )
            for idx, poller in enumerate(pollers)
        ]
        tasks.append(
            asyncio.create_task(
                _maintenance_loop(catalog, stop_event),
                name="maintenance",
            )
        )

        if duration_sec is not None and duration_sec > 0:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=duration_sec)
            except asyncio.TimeoutError:
                logger.info("Configured duration %.1fs reached; initiating shutdown", duration_sec)
                stop_event.set()
        else:
            await stop_event.wait()

        logger.info("Shutdown signal received; waiting up to %.1fs for %d tasks", shutdown_grace_sec, len(tasks))
        done, pending = await asyncio.wait(tasks, timeout=shutdown_grace_sec)
        if pending:
            logger.warning("Cancelling %d overdue tasks after grace period", len(pending))
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        for task in done:
            if not task.cancelled() and task.exception() is not None:
                logger.error("Task %s exited with error: %r", task.get_name(), task.exception())
    finally:
        await http.close()
        executor.shutdown(wait=True)
        hot_conn.close()
        catalog_conn.close()
        logger.info("Collector shutdown complete")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the SkyBlock Lakehouse collector.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Override data directory path.")
    parser.add_argument("--once", action="store_true", help="Run one poll cycle per stream and exit.")
    parser.add_argument("--streams", type=str, default="", help="Comma-separated stream names.")
    parser.add_argument("--duration", type=float, default=None, help="Run duration in seconds.")
    parser.add_argument("--log-level", type=str, default="INFO", help="Logging level.")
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
