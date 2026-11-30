#!/usr/bin/env python3
"""Initialize the SkyBlock Lakehouse directories, catalog.db, and hot_buffer.db."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from collector.config import Settings
from collector.db import init_databases


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Initialize SkyBlock Lakehouse directories and SQLite WAL databases."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Optional override for data directory (defaults to ./data or LAKEHOUSE_DATA_DIR).",
    )
    args = parser.parse_args()

    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    pragmas = init_databases(settings)
    print(
        json.dumps(
            {
                "status": "initialized",
                "catalog_db": str(settings.catalog_db_path),
                "hot_db": str(settings.hot_db_path),
                "lake_dir": str(settings.lake_dir),
                "pragmas": pragmas,
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

