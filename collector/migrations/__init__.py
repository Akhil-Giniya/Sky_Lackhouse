"""Explicit SQLite schema migration runner with checksums and fail-closed version checks."""

from __future__ import annotations

import hashlib
import importlib
import inspect
import sqlite3
import time
from dataclasses import dataclass
from typing import Literal, Protocol

MIGRATION_MODULES: dict[str, tuple[str, ...]] = {
    "catalog": (
        "collector.migrations.catalog.0001_initial",
        "collector.migrations.catalog.0002_catalog_generation",
        "collector.migrations.catalog.0003_heartbeat_metrics",
        "collector.migrations.catalog.0004_v021_catalog",
    ),
    "hot": (
        "collector.migrations.hot.0001_initial",
        "collector.migrations.hot.0002_variant_identity",
        "collector.migrations.hot.0003_compaction_batches",
        "collector.migrations.hot.0004_run_metrics",
        "collector.migrations.hot.0005_v021_hardening",
    ),
}

SCHEMA_MIGRATIONS_SQL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    INTEGER PRIMARY KEY,
    name       TEXT NOT NULL,
    applied_at INTEGER NOT NULL,
    checksum   TEXT
);
"""


class MigrationIntegrityError(RuntimeError):
    """Raised when DB schema is newer than code, missing versions, or checksums mismatch."""


class MigrationModule(Protocol):
    VERSION: int
    NAME: str

    def upgrade(self, conn: sqlite3.Connection) -> None: ...


@dataclass(frozen=True)
class MigrationStatus:
    target: str
    current_version: int
    latest_version: int
    applied: tuple[tuple[int, str, int, str | None], ...]
    pending: tuple[tuple[int, str], ...]


def table_columns(conn: sqlite3.Connection, table_name: str) -> set[str]:
    """Return existing column names for a SQLite table."""
    rows = conn.execute(f"PRAGMA table_info({table_name});").fetchall()
    return {str(row[1]) for row in rows}


def _module_checksum(mod: MigrationModule) -> str:
    src = inspect.getsource(mod)
    return hashlib.sha256(src.encode("utf-8")).hexdigest()


def load_migrations(target: Literal["catalog", "hot"]) -> list[MigrationModule]:
    modules: list[MigrationModule] = []
    for mod_name in MIGRATION_MODULES[target]:
        mod = importlib.import_module(mod_name)
        modules.append(mod)  # type: ignore[arg-type]
    modules.sort(key=lambda m: m.VERSION)

    expected = list(range(1, len(modules) + 1))
    actual = [m.VERSION for m in modules]
    if actual != expected:
        raise MigrationIntegrityError(
            f"Non-contiguous migration versions for {target}: expected {expected}, got {actual}"
        )
    return modules


def _validate_applied_history(
    applied_rows: list[tuple[int, str, int, str | None]],
    migrations: list[MigrationModule],
    target: str,
) -> None:
    by_ver = {m.VERSION: m for m in migrations}
    latest = migrations[-1].VERSION if migrations else 0

    for ver, name, _ts, checksum in applied_rows:
        if ver > latest or ver not in by_ver:
            raise MigrationIntegrityError(
                f"{target} DB has unknown/future migration version {ver} ({name}); "
                f"code latest is {latest}. Refusing to proceed."
            )
        mod = by_ver[ver]
        if mod.NAME != name:
            raise MigrationIntegrityError(
                f"{target} migration v{ver} name mismatch: DB has {name!r}, code has {mod.NAME!r}"
            )
        expected_sum = _module_checksum(mod)
        if checksum is not None and checksum != expected_sum:
            raise MigrationIntegrityError(
                f"{target} migration v{ver} ({name}) checksum mismatch: "
                f"DB={checksum}, code={expected_sum}"
            )

    # Check sequence continuity (no gaps in applied versions)
    applied_vers = [v for v, _, _, _ in applied_rows]
    if applied_vers != list(range(1, len(applied_vers) + 1)):
        raise MigrationIntegrityError(
            f"{target} DB has missing migration versions: {applied_vers}"
        )


def get_migration_status(
    conn: sqlite3.Connection, target: Literal["catalog", "hot"]
) -> MigrationStatus:
    """Inspect and validate applied vs pending migrations read-only."""
    migrations = load_migrations(target)
    has_registry = (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations'"
        ).fetchone()
        is not None
    )
    applied_rows: list[tuple[int, str, int, str | None]] = []
    if has_registry:
        cols = table_columns(conn, "schema_migrations")
        has_checksum = "checksum" in cols
        sql = (
            "SELECT version, name, applied_at, checksum FROM schema_migrations ORDER BY version"
            if has_checksum
            else "SELECT version, name, applied_at, NULL AS checksum FROM schema_migrations ORDER BY version"
        )
        applied_rows = [
            (int(r[0]), str(r[1]), int(r[2]), str(r[3]) if r[3] is not None else None)
            for r in conn.execute(sql).fetchall()
        ]
        _validate_applied_history(applied_rows, migrations, target)

    applied_versions = {v for v, _, _, _ in applied_rows}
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
    migrations = load_migrations(target)

    conn.execute("BEGIN IMMEDIATE;")
    try:
        conn.execute(SCHEMA_MIGRATIONS_SQL)
        cols = table_columns(conn, "schema_migrations")
        if "checksum" not in cols:
            conn.execute("ALTER TABLE schema_migrations ADD COLUMN checksum TEXT")
        conn.execute("COMMIT;")
    except Exception:
        conn.execute("ROLLBACK;")
        raise

    applied_rows = [
        (int(r[0]), str(r[1]), int(r[2]), str(r[3]) if r[3] is not None else None)
        for r in conn.execute(
            "SELECT version, name, applied_at, checksum FROM schema_migrations ORDER BY version"
        ).fetchall()
    ]
    _validate_applied_history(applied_rows, migrations, target)

    # Backfill checksum on pre-v0.2.1 applied rows where checksum was NULL
    by_ver = {m.VERSION: m for m in migrations}
    missing_checksums = [
        (_module_checksum(by_ver[v]), v)
        for v, _, _, cs in applied_rows
        if cs is None and v in by_ver
    ]
    if missing_checksums:
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.executemany(
                "UPDATE schema_migrations SET checksum = ? WHERE version = ?",
                missing_checksums,
            )
            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise

    applied_now: list[tuple[int, str]] = []
    applied_versions = {v for v, _, _, _ in applied_rows}
    for mod in migrations:
        if mod.VERSION in applied_versions:
            continue
        checksum = _module_checksum(mod)
        conn.execute("BEGIN IMMEDIATE;")
        try:
            mod.upgrade(conn)
            conn.execute(
                """
                INSERT INTO schema_migrations (version, name, applied_at, checksum)
                VALUES (?, ?, ?, ?)
                """,
                (mod.VERSION, mod.NAME, int(time.time()), checksum),
            )
            conn.execute("COMMIT;")
            applied_now.append((mod.VERSION, mod.NAME))
        except Exception:
            conn.execute("ROLLBACK;")
            raise
    return applied_now
