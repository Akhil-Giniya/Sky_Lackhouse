#!/usr/bin/env python3
"""CLI wrapper for crash-safe nightly DuckDB Parquet compaction."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from collector.compaction import compact_completed_days
from collector.config import Settings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Compact completed UTC days from hot_buffer.db to Zstd Parquet."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Optional override for data directory.",
    )
    parser.add_argument(
        "--before-date",
        type=str,
        default=None,
        help="Compact rows strictly before YYYY-MM-DD 00:00:00 UTC (defaults to today UTC).",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        stream=sys.stdout,
    )

    cutoff_ts: int | None = None
    if args.before_date:
        cutoff_ts = int(
            datetime.strptime(args.before_date, "%Y-%m-%d")
            .replace(tzinfo=timezone.utc)
            .timestamp()
        )

    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    result = compact_completed_days(settings, cutoff_utc_ts=cutoff_ts)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
