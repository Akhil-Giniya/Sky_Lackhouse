"""Resilient async HTTP client with gzip, orjson decoding, and exponential backoff."""

from __future__ import annotations

import asyncio
import logging
import random
import time
from typing import Any

import aiohttp
import orjson

from .config import Settings

logger = logging.getLogger(__name__)


class HttpFetchError(Exception):
    """Structured HTTP failure carrying heartbeat status label and latency."""

    def __init__(self, status: str, message: str, latency_ms: int) -> None:
        super().__init__(message)
        self.status = status
        self.message = message
        self.latency_ms = latency_ms


class ResilientHttpClient:
    """Shared aiohttp session with gzip encoding and backoff on 429/503/network errors."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self) -> ResilientHttpClient:
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=self.settings.http_timeout_sec)
            connector = aiohttp.TCPConnector(limit=16, ttl_dns_cache=300)
            headers = {
                "Accept-Encoding": "gzip, deflate",
                "Accept": "application/json",
                "User-Agent": "SkyBlockLakehouse/0.1",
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

    async def fetch_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        use_api_key: bool = False,
        stream_name: str = "unknown",
    ) -> tuple[dict[str, Any], int]:
        """Fetch and decode JSON with exponential backoff + jitter.

        Returns (parsed_json, total_latency_ms).
        """
        if self._session is None or self._session.closed:
            await self.start()
        assert self._session is not None

        req_headers: dict[str, str] = {}
        if use_api_key and self.settings.hypixel_api_key:
            req_headers["API-Key"] = self.settings.hypixel_api_key

        backoff_steps = self.settings.backoff_schedule_sec
        max_attempts = len(backoff_steps) + 1
        start_mono = time.monotonic()
        last_status = "ERROR"
        last_error = "unknown error"

        for attempt in range(max_attempts):
            try:
                async with self._session.get(
                    url, params=params, headers=req_headers or None
                ) as resp:
                    if resp.status == 200:
                        raw = await resp.read()
                        payload = orjson.loads(raw)
                        latency_ms = int((time.monotonic() - start_mono) * 1000)
                        return payload, latency_ms

                    body_snippet = (await resp.text(errors="replace"))[:200]
                    if resp.status == 429:
                        last_status = "HTTP_429"
                        last_error = f"HTTP 429 rate limited: {body_snippet}"
                    elif resp.status == 503 or 500 <= resp.status < 600:
                        last_status = "ERROR"
                        last_error = f"HTTP {resp.status}: {body_snippet}"
                    else:
                        latency_ms = int((time.monotonic() - start_mono) * 1000)
                        raise HttpFetchError(
                            "ERROR",
                            f"HTTP {resp.status}: {body_snippet}",
                            latency_ms,
                        )

                    retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
            except (aiohttp.ClientError, asyncio.TimeoutError, orjson.JSONDecodeError) as exc:
                last_status = "ERROR"
                last_error = f"{type(exc).__name__}: {exc}"
                retry_after = None

            if attempt >= len(backoff_steps):
                break

            base_delay = backoff_steps[attempt]
            if retry_after is not None:
                base_delay = max(base_delay, min(retry_after, 60.0))
            jittered = base_delay * random.uniform(0.85, 1.15)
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
        raise HttpFetchError(last_status, last_error, latency_ms)


def _parse_retry_after(header_val: str | None) -> float | None:
    if not header_val:
        return None
    try:
        return max(0.0, float(header_val.strip()))
    except ValueError:
        return None

