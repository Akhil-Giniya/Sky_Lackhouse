"""Explicit SQLite schema migration runner for catalog.db and hot_buffer.db."""

from __future__ import annotations

import importlib
import sqlite3
import time
from dataclasses import dataclass
from typing import Literal, Protocol

MIGRATION_MODULES: dict[str, tuple[str, ...]] = {
    "catalog": (
        "collector.migrations.catalog.0001_initial",
        "collector.migrations.catalog.0002_catalog_generation",
        "collector.migrations.catalog.0003_heartbeat_metrics",
    ),
    "hot": (
        "collector.migrations.hot.0001_initial",
        "collector.migrations.hot.0002_variant_identity",
        "collector.migrations.hot.0003_compaction_batches",
        "collector.migrations.hot.0004_run_metrics",
    ),
}

SCHEMA_MIGRATIONS_SQL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    INTEGER PRIMARY KEY,
    name       TEXT NOT NULL,
    applied_at INTEGER NOT NULL
);
"""


class MigrationModule(Protocol):
    VERSION: int
    NAME: str

    def upgrade(self, conn: sqlite3.Connection) -> None: ...


@dataclass(frozen=True)
class MigrationStatus:
    target: str
    current_version: int
    latest_version: int
    applied: tuple[tuple[int, str, int], ...]
    pending: tuple[tuple[int, str], ...]


def table_columns(conn: sqlite3.Connection, table_name: str) -> set[str]:
    """Return existing column names for a SQLite table."""
    rows = conn.execute(f"PRAGMA table_info({table_name});").fetchall()
    return {str(row[1]) for row in rows}


def load_migrations(target: Literal["catalog", "hot"]) -> list[MigrationModule]:
    modules: list[MigrationModule] = []
    for mod_name in MIGRATION_MODULES[target]:
        mod = importlib.import_module(mod_name)
        modules.append(mod)  # type: ignore[arg-type]
    modules.sort(key=lambda m: m.VERSION)
    return modules


def get_migration_status(
    conn: sqlite3.Connection, target: Literal["catalog", "hot"]
) -> MigrationStatus:
    """Inspect applied and pending migrations without modifying schema if registry absent."""
    migrations = load_migrations(target)
    has_registry = (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations'"
        ).fetchone()
        is not None
    )
    applied_rows: list[tuple[int, str, int]] = []
    if has_registry:
        applied_rows = [
            (int(r[0]), str(r[1]), int(r[2]))
            for r in conn.execute(
                "SELECT version, name, applied_at FROM schema_migrations ORDER BY version"
            ).fetchall()
        ]
    applied_versions = {v for v, _, _ in applied_rows}
    pending = tuple(
        (m.VERSION, m.NAME) for m in migrations if m.VERSION not in applied_versions
    )
    current = max(applied_versions) if applied_versions else 0
    latest = migrations[-1].VERSION if migrations else 0
    return MigrationStatus(
        target=target,
        current_version=current,
        latest_version=latest,
        applied=tuple(applied_rows),
        pending=pending,
    )


def apply_migrations(
    conn: sqlite3.Connection, target: Literal["catalog", "hot"]
) -> list[tuple[int, str]]:
    """Apply all pending migrations for target DB inside individual transactions."""
    conn.execute("BEGIN IMMEDIATE;")
    try:
        conn.execute(SCHEMA_MIGRATIONS_SQL)
        conn.execute("COMMIT;")
    except Exception:
        conn.execute("ROLLBACK;")
        raise

    applied_now: list[tuple[int, str]] = []
    applied_versions = {
        int(r[0])
        for r in conn.execute("SELECT version FROM schema_migrations").fetchall()
    }
    for mod in load_migrations(target):
        if mod.VERSION in applied_versions:
            continue
        conn.execute("BEGIN IMMEDIATE;")
        try:
            mod.upgrade(conn)
            conn.execute(
                "INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)",
                (mod.VERSION, mod.NAME, int(time.time())),
            )
            conn.execute("COMMIT;")
            applied_now.append((mod.VERSION, mod.NAME))
        except Exception:
            conn.execute("ROLLBACK;")
            raise
    return applied_now

