"""Resilient async HTTP client with hard monotonic deadlines, host 429 cooldown, and byte caps."""

from __future__ import annotations

import asyncio
import email.utils
import logging
import random
import time
from datetime import datetime, timezone
from typing import Any

import aiohttp
import orjson

from .config import Settings

logger = logging.getLogger(__name__)


class HttpFetchError(Exception):
    """Structured HTTP failure carrying status, category, retry_after, and latency."""

    def __init__(
        self,
        status: str,
        message: str,
        latency_ms: int,
        *,
        http_status: int | None = None,
        error_category: str = "HTTP_ERROR",
        retry_after_sec: float | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.message = message
        self.latency_ms = latency_ms
        self.http_status = http_status
        self.error_category = error_category
        self.retry_after_sec = retry_after_sec


def parse_retry_after(
    header_val: str | None,
    *,
    now_utc: datetime | None = None,
) -> float | None:
    """Parse HTTP Retry-After header (numeric delay-seconds or HTTP-date) without clamping."""
    if not header_val:
        return None
    text = header_val.strip()
    if not text:
        return None
    try:
        return max(0.0, float(text))
    except ValueError:
        pass

    try:
        parsed_dt = email.utils.parsedate_to_datetime(text)
        if parsed_dt.tzinfo is None:
            parsed_dt = parsed_dt.replace(tzinfo=timezone.utc)
        ref_now = now_utc or datetime.now(timezone.utc)
        return max(0.0, (parsed_dt - ref_now).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


class ResilientHttpClient:
    """Shared aiohttp session with bounded memory, host 429 cooldown, and hard deadlines."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._session: aiohttp.ClientSession | None = None
        self._global_sem = asyncio.Semaphore(settings.http_global_max_concurrency)
        self._host_cooldown_until_mono: float = 0.0

    async def __aenter__(self) -> ResilientHttpClient:
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(
                total=self.settings.http_timeout_sec,
                connect=self.settings.http_connect_timeout_sec,
                sock_read=self.settings.http_read_timeout_sec,
            )
            connector = aiohttp.TCPConnector(limit=16, ttl_dns_cache=300)
            headers = {
                "Accept-Encoding": "gzip, deflate",
                "Accept": "application/json",
                "User-Agent": "SkyBlockLakehouse/0.2.1",
            }
            self._session = aiohttp.ClientSession(
                timeout=timeout,
                connector=connector,
                headers=headers,
            )

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()
            self._session = None

    def set_host_cooldown(self, delay_sec: float) -> None:
        until = time.monotonic() + max(0.0, delay_sec)
        if until > self._host_cooldown_until_mono:
            self._host_cooldown_until_mono = until

    async def _read_bounded_bytes(self, resp: aiohttp.ClientResponse, max_bytes: int) -> bytes:
        content_len = resp.headers.get("Content-Length")
        if content_len:
            try:
                if int(content_len) > max_bytes:
                    raise HttpFetchError(
                        "ERROR",
                        f"Response Content-Length {content_len} exceeds limit {max_bytes}",
                        0,
                        http_status=resp.status,
                        error_category="RESPONSE_TOO_LARGE",
                    )
            except ValueError:
                pass

        chunks: list[bytes] = []
        total = 0
        async for chunk in resp.content.iter_chunked(65536):
            total += len(chunk)
            if total > max_bytes:
                raise HttpFetchError(
                    "ERROR",
                    f"Streamed response exceeded {max_bytes} bytes",
                    0,
                    http_status=resp.status,
                    error_category="RESPONSE_TOO_LARGE",
                )
            chunks.append(chunk)
        return b"".join(chunks)

    async def fetch_json_with_meta(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        use_api_key: bool = False,
        stream_name: str = "unknown",
        max_response_bytes: int | None = None,
        retry_budget_sec: float | None = None,
        max_retries: int | None = None,
    ) -> tuple[dict[str, Any], int, int]:
        """Fetch JSON within a hard monotonic deadline and host-level 429 cooldown.

        Returns (payload, latency_ms, raw_bytes_len).
        """
        if self._session is None or self._session.closed:
            await self.start()
        assert self._session is not None

        req_headers: dict[str, str] = {}
        if use_api_key and self.settings.hypixel_api_key:
            req_headers["API-Key"] = self.settings.hypixel_api_key

        max_bytes = max_response_bytes or self.settings.http_max_response_bytes
        backoff_steps = self.settings.backoff_schedule_sec
        max_attempts = max(1, max_retries + 1) if max_retries is not None else len(backoff_steps) + 1

        start_mono = time.monotonic()
        deadline_mono = (
            start_mono + retry_budget_sec if retry_budget_sec is not None else None
        )

        last_status = "ERROR"
        last_http_status: int | None = None
        last_category = "HTTP_ERROR"
        last_error = "unknown error"
        last_retry_after: float | None = None

        for attempt in range(max_attempts):
            now_mono = time.monotonic()
            if deadline_mono is not None and now_mono >= deadline_mono:
                break

            # Honor active host-level 429 cooldown before sending any sibling request
            cooldown_rem = self._host_cooldown_until_mono - now_mono
            if cooldown_rem > 0:
                if deadline_mono is not None and cooldown_rem > (deadline_mono - now_mono):
                    latency_ms = int((time.monotonic() - start_mono) * 1000)
                    raise HttpFetchError(
                        "HTTP_429",
                        f"Host cooldown ({cooldown_rem:.2f}s) exceeds remaining budget",
                        latency_ms,
                        http_status=429,
                        error_category="RATE_LIMITED_COOLDOWN",
                        retry_after_sec=cooldown_rem,
                    )
                if cooldown_rem > self.settings.http_max_retry_after_sec:
                    latency_ms = int((time.monotonic() - start_mono) * 1000)
                    raise HttpFetchError(
                        "HTTP_429",
                        f"Host cooldown ({cooldown_rem:.2f}s) exceeds max policy ceiling",
                        latency_ms,
                        http_status=429,
                        error_category="RATE_LIMITED_COOLDOWN",
                        retry_after_sec=cooldown_rem,
                    )
                await asyncio.sleep(cooldown_rem)

            remaining = (
                max(0.05, deadline_mono - time.monotonic())
                if deadline_mono is not None
                else self.settings.http_timeout_sec
            )
            per_req_timeout = aiohttp.ClientTimeout(
                total=min(self.settings.http_timeout_sec, remaining),
                connect=min(self.settings.http_connect_timeout_sec, remaining),
                sock_read=min(self.settings.http_read_timeout_sec, remaining),
            )

            retry_after: float | None = None
            try:
                async with asyncio.timeout(remaining):
                    async with self._global_sem:
                        async with self._session.get(
                            url,
                            params=params,
                            headers=req_headers or None,
                            timeout=per_req_timeout,
                        ) as resp:
                            last_http_status = resp.status
                            if resp.status == 200:
                                raw = await self._read_bounded_bytes(resp, max_bytes)
                                payload = orjson.loads(raw)
                                if not isinstance(payload, dict):
                                    latency_ms = int((time.monotonic() - start_mono) * 1000)
                                    raise HttpFetchError(
                                        "ERROR",
                                        f"Expected JSON object, got {type(payload).__name__}",
                                        latency_ms,
                                        http_status=200,
                                        error_category="INVALID_SCHEMA",
                                    )
                                latency_ms = int((time.monotonic() - start_mono) * 1000)
                                return payload, latency_ms, len(raw)

                            body_bytes = await self._read_bounded_bytes(resp, min(max_bytes, 4096))
                            body_snippet = body_bytes.decode("utf-8", errors="replace")[:200]
                            retry_after = parse_retry_after(resp.headers.get("Retry-After"))
                            if resp.status == 429:
                                last_status = "HTTP_429"
                                last_category = "HTTP_429"
                                last_error = f"HTTP 429 rate limited: {body_snippet}"
                                last_retry_after = retry_after
                                cooldown_val = (
                                    retry_after
                                    if retry_after is not None
                                    else backoff_steps[min(attempt, len(backoff_steps) - 1)]
                                )
                                self.set_host_cooldown(cooldown_val)
                            elif resp.status == 503 or 500 <= resp.status < 600:
                                last_status = "ERROR"
                                last_category = "HTTP_5XX"
                                last_error = f"HTTP {resp.status}: {body_snippet}"
                                last_retry_after = retry_after
                            else:
                                latency_ms = int((time.monotonic() - start_mono) * 1000)
                                raise HttpFetchError(
                                    "ERROR",
                                    f"HTTP {resp.status}: {body_snippet}",
                                    latency_ms,
                                    http_status=resp.status,
                                    error_category="HTTP_4XX",
                                )
            except HttpFetchError as exc:
                latency_ms = int((time.monotonic() - start_mono) * 1000)
                raise HttpFetchError(
                    exc.status,
                    exc.message,
                    latency_ms,
                    http_status=exc.http_status,
                    error_category=exc.error_category,
                    retry_after_sec=exc.retry_after_sec,
                ) from exc
            except asyncio.TimeoutError as exc:
                last_status = "ERROR"
                last_category = "TIMEOUT"
                last_error = f"TimeoutError: {exc or 'deadline exceeded'}"
            except aiohttp.ClientError as exc:
                last_status = "ERROR"
                last_category = "NETWORK_ERROR"
                last_error = f"{type(exc).__name__}: {exc}"
            except orjson.JSONDecodeError as exc:
                latency_ms = int((time.monotonic() - start_mono) * 1000)
                raise HttpFetchError(
                    "ERROR",
                    f"JSONDecodeError: {exc}",
                    latency_ms,
                    http_status=last_http_status,
                    error_category="INVALID_JSON",
                ) from exc

            if attempt >= max_attempts - 1:
                break

            base_delay = backoff_steps[min(attempt, len(backoff_steps) - 1)]
            delay = base_delay * random.uniform(0.85, 1.15)
            if retry_after is not None:
                # Never clamp server-requested Retry-After downward to retry early
                if retry_after > self.settings.http_max_retry_after_sec:
                    latency_ms = int((time.monotonic() - start_mono) * 1000)
                    raise HttpFetchError(
                        "HTTP_429" if last_http_status == 429 else last_status,
                        f"Server Retry-After {retry_after:.1f}s exceeds max policy {self.settings.http_max_retry_after_sec:.1f}s",
                        latency_ms,
                        http_status=last_http_status,
                        error_category="RATE_LIMITED_COOLDOWN",
                        retry_after_sec=retry_after,
                    )
                delay = max(delay, retry_after)

            if deadline_mono is not None:
                rem_budget = deadline_mono - time.monotonic()
                if rem_budget <= 0 or delay > rem_budget:
                    break

            logger.warning(
                "Stream %s attempt %d/%d failed (%s); backing off %.2fs",
                stream_name,
                attempt + 1,
                max_attempts,
                last_error,
                delay,
            )
            await asyncio.sleep(delay)

        latency_ms = int((time.monotonic() - start_mono) * 1000)
        raise HttpFetchError(
            last_status,
            last_error,
            latency_ms,
            http_status=last_http_status,
            error_category=last_category,
            retry_after_sec=last_retry_after,
        )

    async def fetch_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        use_api_key: bool = False,
        stream_name: str = "unknown",
        max_response_bytes: int | None = None,
        retry_budget_sec: float | None = None,
        max_retries: int | None = None,
    ) -> tuple[dict[str, Any], int]:
        """Convenience wrapper returning (payload, latency_ms)."""
        payload, latency_ms, _ = await self.fetch_json_with_meta(
            url,
            params=params,
            use_api_key=use_api_key,
            stream_name=stream_name,
            max_response_bytes=max_response_bytes,
            retry_budget_sec=retry_budget_sec,
            max_retries=max_retries,
        )
        return payload, latency_ms
