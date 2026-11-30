"""SQLite database initialization, WAL pragmas, migrations, and transaction helpers."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from .config import Settings
from .migrations import apply_migrations, get_migration_status

WAL_PRAGMAS: tuple[str, ...] = (
    "PRAGMA journal_mode=WAL;",
    "PRAGMA synchronous=NORMAL;",
    "PRAGMA busy_timeout=5000;",
    "PRAGMA cache_size=-32000;",
)


def connect_sqlite(db_path: Path) -> sqlite3.Connection:
    """Open a SQLite connection configured with WAL and lakehouse pragmas."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        str(db_path),
        timeout=30.0,
        isolation_level=None,  # Explicit BEGIN IMMEDIATE / COMMIT control
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    apply_wal_pragmas(conn)
    return conn


def apply_wal_pragmas(conn: sqlite3.Connection) -> dict[str, object]:
    """Apply required WAL, synchronization, timeout, and cache pragmas."""
    for pragma in WAL_PRAGMAS:
        conn.execute(pragma)
    return read_pragmas(conn)


def read_pragmas(conn: sqlite3.Connection) -> dict[str, object]:
    """Read back active SQLite pragmas for verification."""
    return {
        "journal_mode": conn.execute("PRAGMA journal_mode;").fetchone()[0],
        "synchronous": conn.execute("PRAGMA synchronous;").fetchone()[0],
        "busy_timeout": conn.execute("PRAGMA busy_timeout;").fetchone()[0],
        "cache_size": conn.execute("PRAGMA cache_size;").fetchone()[0],
    }


@contextmanager
def write_tx(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Execute a write batch inside a single BEGIN IMMEDIATE ... COMMIT transaction."""
    conn.execute("BEGIN IMMEDIATE;")
    try:
        yield conn
        conn.execute("COMMIT;")
    except Exception:
        conn.execute("ROLLBACK;")
        raise


def init_databases(
    settings: Settings, *, apply_pending_migrations: bool = True
) -> dict[str, dict[str, object]]:
    """Create storage directories, initialize/migrate both SQLite DBs, and verify pragmas."""
    settings.ensure_directories()

    catalog_conn = connect_sqlite(settings.catalog_db_path)
    try:
        cat_applied = (
            apply_migrations(catalog_conn, "catalog") if apply_pending_migrations else []
        )
        cat_status = get_migration_status(catalog_conn, "catalog")
        catalog_pragmas = read_pragmas(catalog_conn)
        catalog_pragmas["schema_version"] = cat_status.current_version
        catalog_pragmas["applied_now"] = [f"{v}:{n}" for v, n in cat_applied]
    finally:
        catalog_conn.close()

    hot_conn = connect_sqlite(settings.hot_db_path)
    try:
        hot_applied = apply_migrations(hot_conn, "hot") if apply_pending_migrations else []
        hot_status = get_migration_status(hot_conn, "hot")
        hot_pragmas = read_pragmas(hot_conn)
        hot_pragmas["schema_version"] = hot_status.current_version
        hot_pragmas["applied_now"] = [f"{v}:{n}" for v, n in hot_applied]
    finally:
        hot_conn.close()

    return {
        "catalog": catalog_pragmas,
        "hot": hot_pragmas,
    }
