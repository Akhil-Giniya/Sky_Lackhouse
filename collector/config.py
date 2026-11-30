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


def _resolve_data_dir() -> Path:
    require_env = os.environ.get("SKYBLOCK_REQUIRE_ENV", "").strip().lower() in ("1", "true", "yes")
    env_val = os.environ.get("LAKEHOUSE_DATA_DIR", "").strip()
    if require_env and not env_val:
        raise RuntimeError(
            "SKYBLOCK_REQUIRE_ENV is set, but LAKEHOUSE_DATA_DIR is missing or empty"
        )
    return Path(env_val) if env_val else (PROJECT_ROOT / "data")


def _default_duckdb_ext_dir() -> Path | None:
    require_env = os.environ.get("SKYBLOCK_REQUIRE_ENV", "").strip().lower() in ("1", "true", "yes")
    env_dir = os.environ.get("DUCKDB_EXTENSION_DIR", "").strip()
    if require_env and not env_dir:
        raise RuntimeError(
            "SKYBLOCK_REQUIRE_ENV is set, but DUCKDB_EXTENSION_DIR is missing or empty"
        )
    if env_dir:
        return Path(env_dir)
    local_ext = PROJECT_ROOT / ".duckdb_extensions"
    if local_ext.exists():
        return local_ext
    return None


@dataclass(frozen=True)
class Settings:
    """Runtime paths, bounded HTTP/NBT/snapshot limits, retention, and polling parameters."""

    project_root: Path = PROJECT_ROOT
    data_dir: Path = field(default_factory=_resolve_data_dir)
    hypixel_api_key: str | None = field(
        default_factory=lambda: os.environ.get("HYPIXEL_API_KEY") or None
    )
    duckdb_extension_dir: Path | None = field(default_factory=_default_duckdb_ext_dir)

    # HTTP & rate limiting
    http_timeout_sec: float = 15.0
    http_connect_timeout_sec: float = 5.0
    http_read_timeout_sec: float = 12.0
    http_max_response_bytes: int = 32 * 1024 * 1024
    http_max_retry_after_sec: float = 60.0
    http_global_max_concurrency: int = 8
    backoff_schedule_sec: tuple[float, ...] = (2.0, 4.0, 8.0, 30.0)

    # Ended & Active AH policy + whole-snapshot bounds
    ah_ended_retry_budget_sec: float = 20.0
    ah_ended_retention_window_sec: int = 60
    ah_active_max_concurrency: int = 6
    ah_active_max_pages: int = 250
    ah_active_max_total_bytes: int = 128 * 1024 * 1024
    ah_active_max_auctions: int = 200_000
    ah_active_max_decoded_bytes: int = 256 * 1024 * 1024
    ah_active_page_retries: int = 2
    ah_active_sweep_deadline_sec: float = 120.0
    ah_active_strict_nbt: bool = True
    ah_active_strict_invariants: bool = True

    # NBT & dead-letter bounds
    nbt_worker_threads: int = 4
    nbt_max_compressed_bytes: int = 512 * 1024
    nbt_max_uncompressed_bytes: int = 4 * 1024 * 1024
    dead_letter_max_file_bytes: int = 10 * 1024 * 1024
    dead_letter_max_rotated_files: int = 5
    dead_letter_retention_days: int = 30
    dead_letter_inline_payload_max_bytes: int = 4096

    # Compaction & observability
    compaction_chunk_size: int = 10000
    compaction_lag_alert_hours: int = 6
    heartbeat_retention_days: int = 14
    compaction_batch_retention_days: int = 30
    stale_stream_grace_multiplier: float = 2.5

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

    @property
    def compaction_lock_path(self) -> Path:
        return self.data_dir / "compaction.lock"

    @property
    def collector_lock_path(self) -> Path:
        return self.data_dir / "collector.lock"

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
