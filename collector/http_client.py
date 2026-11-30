"""Resilient async HTTP client with bounded streaming, Retry-After HTTP-date, and rate limits."""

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
    """Structured HTTP failure carrying heartbeat status label, category, and latency."""

    def __init__(
        self,
        status: str,
        message: str,
        latency_ms: int,
        *,
        http_status: int | None = None,
        error_category: str = "HTTP_ERROR",
    ) -> None:
        super().__init__(message)
        self.status = status
        self.message = message
        self.latency_ms = latency_ms
        self.http_status = http_status
        self.error_category = error_category


def parse_retry_after(
    header_val: str | None,
    *,
    now_utc: datetime | None = None,
    max_delay_sec: float = 60.0,
) -> float | None:
    """Parse HTTP Retry-After header (numeric delay-seconds or HTTP-date)."""
    if not header_val:
        return None
    text = header_val.strip()
    if not text:
        return None
    try:
        delay = float(text)
        return max(0.0, min(delay, max_delay_sec))
    except ValueError:
        pass

    try:
        parsed_dt = email.utils.parsedate_to_datetime(text)
        if parsed_dt.tzinfo is None:
            parsed_dt = parsed_dt.replace(tzinfo=timezone.utc)
        ref_now = now_utc or datetime.now(timezone.utc)
        delay = (parsed_dt - ref_now).total_seconds()
        return max(0.0, min(delay, max_delay_sec))
    except (TypeError, ValueError, OverflowError):
        return None


class ResilientHttpClient:
    """Shared aiohttp session with bounded memory, shared concurrency cap, and retry budgets."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._session: aiohttp.ClientSession | None = None
        self._global_sem = asyncio.Semaphore(settings.http_global_max_concurrency)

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
                "User-Agent": "SkyBlockLakehouse/0.2",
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
        """Fetch and validate a JSON object within bounded memory and retry budget."""
        if self._session is None or self._session.closed:
            await self.start()
        assert self._session is not None

        req_headers: dict[str, str] = {}
        if use_api_key and self.settings.hypixel_api_key:
            req_headers["API-Key"] = self.settings.hypixel_api_key

        max_bytes = max_response_bytes or self.settings.http_max_response_bytes
        backoff_steps = self.settings.backoff_schedule_sec
        if max_retries is not None:
            max_attempts = max(1, max_retries + 1)
        else:
            max_attempts = len(backoff_steps) + 1

        start_mono = time.monotonic()
        last_status = "ERROR"
        last_http_status: int | None = None
        last_category = "HTTP_ERROR"
        last_error = "unknown error"

        for attempt in range(max_attempts):
            retry_after: float | None = None
            try:
                async with self._global_sem:
                    async with self._session.get(
                        url, params=params, headers=req_headers or None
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
                            return payload, latency_ms

                        body_bytes = await self._read_bounded_bytes(resp, min(max_bytes, 4096))
                        body_snippet = body_bytes.decode("utf-8", errors="replace")[:200]
                        if resp.status == 429:
                            last_status = "HTTP_429"
                            last_category = "HTTP_429"
                            last_error = f"HTTP 429 rate limited: {body_snippet}"
                        elif resp.status == 503 or 500 <= resp.status < 600:
                            last_status = "ERROR"
                            last_category = "HTTP_5XX"
                            last_error = f"HTTP {resp.status}: {body_snippet}"
                        else:
                            latency_ms = int((time.monotonic() - start_mono) * 1000)
                            raise HttpFetchError(
                                "ERROR",
                                f"HTTP {resp.status}: {body_snippet}",
                                latency_ms,
                                http_status=resp.status,
                                error_category="HTTP_4XX",
                            )

                        retry_after = parse_retry_after(
                            resp.headers.get("Retry-After"),
                            max_delay_sec=self.settings.http_max_retry_after_sec,
                        )
            except HttpFetchError as exc:
                latency_ms = int((time.monotonic() - start_mono) * 1000)
                raise HttpFetchError(
                    exc.status,
                    exc.message,
                    latency_ms,
                    http_status=exc.http_status,
                    error_category=exc.error_category,
                ) from exc
            except asyncio.TimeoutError as exc:
                last_status = "ERROR"
                last_category = "TIMEOUT"
                last_error = f"TimeoutError: {exc}"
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
            jittered = base_delay * random.uniform(0.85, 1.15)
            if retry_after is not None:
                # Never retry earlier than an explicit Retry-After delay
                jittered = max(jittered, retry_after)

            if retry_budget_sec is not None:
                elapsed = time.monotonic() - start_mono
                remaining_budget = retry_budget_sec - elapsed
                if remaining_budget <= 0 or jittered > remaining_budget:
                    logger.warning(
                        "Stream %s retry budget %.2fs exhausted (needed %.2fs); aborting retries",
                        stream_name,
                        retry_budget_sec,
                        jittered,
                    )
                    break

            logger.warning(
                "Stream %s attempt %d/%d failed (%s); backing off %.2fs",
                stream_name,
                attempt + 1,
                max_attempts,
                last_error,
                jittered,
            )
            await asyncio.sleep(jittered)

        latency_ms = int((time.monotonic() - start_mono) * 1000)
        raise HttpFetchError(
            last_status,
            last_error,
            latency_ms,
            http_status=last_http_status,
            error_category=last_category,
        )
