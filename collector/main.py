"""Single-process async supervisor with flock guard, explicit migration gate, and PollResult backoff."""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import logging
import random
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
from .migrations import get_migration_status
from .nbt_normalizer import prune_dead_letter_files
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
    PollResult,
)

logger = logging.getLogger("skyblock_lakehouse")


class CollectorLockError(RuntimeError):
    """Raised when another collector instance already holds collector.lock."""


class MigrationRequiredError(RuntimeError):
    """Raised on startup when database schema is uninitialized or has pending migrations."""


class PollerProtocol(Protocol):
    stream_name: str

    async def poll_once(self) -> PollResult: ...


@dataclass
class StreamSupervisorState:
    overrun_count: int = 0
    failure_streak: int = 0
    last_success_ts: int | None = None
    last_poll_status: str | None = None


async def _run_periodic(
    poller: PollerProtocol,
    interval_sec: int,
    stop_event: asyncio.Event,
    catalog: CatalogManager,
    *,
    initial_delay_sec: float = 0.0,
    max_polls: int | None = None,
) -> StreamSupervisorState:
    """Fixed-delay polling loop reacting to typed PollResult statuses."""
    state = StreamSupervisorState()
    if initial_delay_sec > 0:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=initial_delay_sec)
            return state
        except asyncio.TimeoutError:
            pass

    polls_done = 0
    max_backoff_delay = min(300.0, max(float(interval_sec) * 4.0, 30.0))

    while not stop_event.is_set():
        if max_polls is not None and polls_done >= max_polls:
            break

        cycle_start_mono = asyncio.get_running_loop().time()
        started_ts = int(time.time())
        retry_after_hint: float | None = None

        try:
            result = await poller.poll_once()
            state.last_poll_status = result.status
            retry_after_hint = result.retry_after_sec
            if result.is_healthy:
                state.failure_streak = 0
                state.last_success_ts = int(time.time())
            else:
                state.failure_streak += 1
            logger.info(
                "stream=%s status=%s rows_written=%d streak=%d",
                poller.stream_name,
                result.status,
                result.rows_written,
                state.failure_streak,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            state.failure_streak += 1
            state.last_poll_status = "ERROR"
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

        delay = float(interval_sec)
        if state.failure_streak > 0:
            exp_backoff = 2.0 * (2 ** min(state.failure_streak - 1, 6)) * random.uniform(0.85, 1.15)
            delay = min(max_backoff_delay, max(delay, exp_backoff))
            if retry_after_hint is not None:
                delay = max(delay, retry_after_hint)

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=delay)
            break
        except asyncio.TimeoutError:
            continue

    return state


async def _maintenance_loop(
    catalog: CatalogManager,
    settings: Settings,
    stop_event: asyncio.Event,
    *,
    mirror_retry_base_sec: float = 60.0,
    prune_interval_sec: float = 21600.0,
) -> None:
    """Short-backoff mirror repair + periodic telemetry/dead-letter retention pruning."""
    mirror_backoff = mirror_retry_base_sec
    next_prune_mono = asyncio.get_running_loop().time() + prune_interval_sec

    while not stop_event.is_set():
        db_gen, pq_gen = catalog.get_mirror_generations()
        mirror_dirty = db_gen > pq_gen or not (settings.lake_dir / "dim_items" / "part-000.parquet").exists()
        now_mono = asyncio.get_running_loop().time()
        wait_sec = min(mirror_backoff if mirror_dirty else prune_interval_sec, max(1.0, next_prune_mono - now_mono))

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=wait_sec)
            break
        except asyncio.TimeoutError:
            try:
                repaired = catalog.sync_parquet_mirror_if_dirty()
                if repaired:
                    logger.info("Repaired dirty dim_items Parquet mirror: %s", repaired)
                mirror_backoff = mirror_retry_base_sec
            except Exception:
                logger.exception("Mirror repair failed; retrying in %.0fs", mirror_backoff)
                mirror_backoff = min(600.0, mirror_backoff * 2.0)

            if asyncio.get_running_loop().time() >= next_prune_mono:
                try:
                    now_ts = int(time.time())
                    pruned = catalog.prune_old_metrics(now_ts)
                    dl_pruned = prune_dead_letter_files(
                        settings.nbt_dead_letter_path,
                        retention_days=settings.dead_letter_retention_days,
                        now_ts=now_ts,
                    )
                    if pruned or dl_pruned:
                        logger.info("Pruned %d telemetry rows and %d dead-letter items", pruned, dl_pruned)
                except Exception:
                    logger.exception("Telemetry/dead-letter pruning failed")
                next_prune_mono = asyncio.get_running_loop().time() + prune_interval_sec


def _verify_schema_ready(settings: Settings, *, auto_migrate: bool) -> None:
    if auto_migrate:
        init_databases(settings, apply_pending_migrations=True)
        return

    if not settings.catalog_db_path.exists() or not settings.hot_db_path.exists():
        raise MigrationRequiredError(
            "Databases not initialized. Run `python scripts/db_init.py --migrate` first."
        )

    for target, path in (
        ("catalog", settings.catalog_db_path),
        ("hot", settings.hot_db_path),
    ):
        conn = connect_sqlite(path)
        try:
            st = get_migration_status(conn, target)  # type: ignore[arg-type]
            if st.pending:
                raise MigrationRequiredError(
                    f"Database {target} requires migration (current={st.current_version}, "
                    f"pending={st.pending}). Run `python scripts/db_init.py --migrate`."
                )
        finally:
            conn.close()


async def run_collector(
    settings: Settings,
    *,
    once: bool = False,
    only_streams: set[str] | None = None,
    duration_sec: float | None = None,
    shutdown_grace_sec: float = 15.0,
    auto_migrate: bool = False,
) -> None:
    """Acquire process lock, verify schema readiness, and run pollers until shutdown."""
    settings.ensure_directories()
    lock_fh = settings.collector_lock_path.open("a+")
    try:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise CollectorLockError(
                f"Another collector process already holds {settings.collector_lock_path}"
            ) from exc

        _verify_schema_ready(settings, auto_migrate=auto_migrate)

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
                logger.exception("Startup catalog Parquet mirror repair failed; maintenance will retry")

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
                    res = await poller.poll_once()
                    logger.info(
                        "stream=%s status=%s rows_written=%d",
                        poller.stream_name,
                        res.status,
                        res.rows_written,
                    )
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
                    _maintenance_loop(catalog, settings, stop_event),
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

            logger.info(
                "Shutdown signal received; waiting up to %.1fs for %d tasks",
                shutdown_grace_sec,
                len(tasks),
            )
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
    finally:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        lock_fh.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the SkyBlock Lakehouse collector.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Override data directory path.")
    parser.add_argument("--once", action="store_true", help="Run one poll cycle per stream and exit.")
    parser.add_argument("--streams", type=str, default="", help="Comma-separated stream names.")
    parser.add_argument("--duration", type=float, default=None, help="Run duration in seconds.")
    parser.add_argument(
        "--auto-migrate",
        action="store_true",
        help="Apply pending schema migrations automatically on startup (dev convenience).",
    )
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
            auto_migrate=args.auto_migrate,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
