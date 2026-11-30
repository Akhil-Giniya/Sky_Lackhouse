"""Central configuration for the SkyBlock Hot/Cold Local Lakehouse."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

SKYBLOCK_EPOCH_UTC = 1560275700

HYPIXEL_ENDPOINTS: dict[str, str] = {
    "bazaar": "https://api.hypixel.net/v2/skyblock/bazaar",
    "ah_ended": "https://api.hypixel.net/v2/skyblock/auctions_ended",
    "ah_active": "https://api.hypixel.net/v2/skyblock/auctions",
    "election": "https://api.hypixel.net/v2/resources/skyblock/election",
    "firesales": "https://api.hypixel.net/v2/skyblock/firesales",
    "news": "https://api.hypixel.net/v2/skyblock/news",
    "bingo": "https://api.hypixel.net/v2/resources/skyblock/bingo",
    "items": "https://api.hypixel.net/v2/resources/skyblock/items",
}

POLL_INTERVALS_SEC: dict[str, int] = {
    "bazaar": 30,
    "ah_ended": 45,
    "ah_active": 300,
    "election": 300,
    "firesales": 600,
    "news": 900,
    "bingo": 1800,
    "items": 21600,
    "calendar": 300,
}


@dataclass(frozen=True)
class Settings:
    """Runtime paths, HTTP client tuning, and polling parameters."""

    project_root: Path = PROJECT_ROOT
    data_dir: Path = field(
        default_factory=lambda: Path(
            os.environ.get("LAKEHOUSE_DATA_DIR", str(PROJECT_ROOT / "data"))
        )
    )
    hypixel_api_key: str | None = field(
        default_factory=lambda: os.environ.get("HYPIXEL_API_KEY") or None
    )
    duckdb_extension_dir: Path | None = field(
        default_factory=lambda: _default_duckdb_ext_dir()
    )
    http_timeout_sec: float = 15.0
    backoff_schedule_sec: tuple[float, ...] = (2.0, 4.0, 8.0, 30.0)
    ah_active_max_concurrency: int = 6
    ah_active_max_fail_ratio: float = 0.05
    ah_ended_dedup_ttl_sec: int = 300
    nbt_worker_threads: int = 4

    @property
    def catalog_dir(self) -> Path:
        return self.data_dir / "catalog"

    @property
    def hot_dir(self) -> Path:
        return self.data_dir / "hot"

    @property
    def dead_letter_dir(self) -> Path:
        return self.data_dir / "dead_letter"

    @property
    def lake_dir(self) -> Path:
        return self.data_dir / "lake"

    @property
    def catalog_db_path(self) -> Path:
        return self.catalog_dir / "catalog.db"

    @property
    def hot_db_path(self) -> Path:
        return self.hot_dir / "hot_buffer.db"

    @property
    def nbt_dead_letter_path(self) -> Path:
        return self.dead_letter_dir / "nbt_errors.jsonl"

    def ensure_directories(self) -> None:
        """Create all required storage directories on disk."""
        for directory in (
            self.catalog_dir,
            self.hot_dir,
            self.dead_letter_dir,
            self.lake_dir,
            self.lake_dir / "bz_ticks",
            self.lake_dir / "ah_sales",
            self.lake_dir / "ah_supply_snapshots",
            self.lake_dir / "event_mayor_states",
            self.lake_dir / "event_external",
            self.lake_dir / "dim_items",
        ):
            directory.mkdir(parents=True, exist_ok=True)


def _default_duckdb_ext_dir() -> Path | None:
    env_dir = os.environ.get("DUCKDB_EXTENSION_DIR")
    if env_dir:
        return Path(env_dir)
    local_ext = PROJECT_ROOT / ".duckdb_extensions"
    if local_ext.exists():
        return local_ext
    return None

