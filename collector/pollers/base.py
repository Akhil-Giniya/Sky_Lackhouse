"""Typed poll outcome returned by every stream poller to the supervisor."""

from __future__ import annotations

from dataclasses import dataclass

HEALTHY_STATUSES: frozenset[str] = frozenset({"OK", "SKIPPED_CACHED", "SKIPPED_NO_NEW_ROWS"})


@dataclass(frozen=True)
class PollResult:
    """Structured poller outcome distinguishing data ingestion from poll errors."""

    status: str
    rows_written: int = 0
    error_category: str | None = None
    retry_after_sec: float | None = None

    @property
    def is_healthy(self) -> bool:
        return self.status in HEALTHY_STATUSES
