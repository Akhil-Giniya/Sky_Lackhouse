#!/usr/bin/env python3
"""Print a human-readable summary of collected SkyBlock Lakehouse data."""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

import orjson

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from collector.config import Settings
from collector.db import connect_sqlite


def _fmt_ts(ts: int | None) -> str:
    if not ts:
        return "-"
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _fmt_coins(val: float | int | None) -> str:
    if val is None:
        return "-"
    if val >= 1_000_000_000:
        return f"{val / 1_000_000_000:,.2f}B"
    if val >= 1_000_000:
        return f"{val / 1_000_000:,.2f}M"
    if val >= 1_000:
        return f"{val / 1_000:,.1f}K"
    return f"{val:,.1f}" if isinstance(val, float) else f"{val:,}"


def print_report(settings: Settings, limit: int = 15) -> None:
    cat = connect_sqlite(settings.catalog_db_path)
    hot = connect_sqlite(settings.hot_db_path)
    try:
        print("=" * 80)
        print("SKYBLOCK LAKEHOUSE - COLLECTED DATA SUMMARY")
        print("=" * 80)

        # 1. Heartbeats
        print("\n[1] Collector Heartbeats by Stream & Status")
        hb_rows = cat.execute(
            """
            SELECT stream_name, status, COUNT(*) AS cnt,
                   ROUND(AVG(latency_ms), 0) AS avg_ms,
                   SUM(rows_written) AS total_rows,
                   MAX(ts) AS last_ts
            FROM collector_heartbeats
            GROUP BY stream_name, status
            ORDER BY stream_name, status
            """
        ).fetchall()
        for r in hb_rows:
            print(
                f"  - {r['stream_name']:<12} status={r['status']:<14} "
                f"polls={r['cnt']:<4} avg_ms={int(r['avg_ms'] or 0):<5} "
                f"rows={r['total_rows']:<7} last={_fmt_ts(r['last_ts'])}"
            )

        err_rows = cat.execute(
            """
            SELECT ts, stream_name, status, error_msg
            FROM collector_heartbeats
            WHERE status NOT IN ('OK', 'SKIPPED_CACHED')
            ORDER BY ts DESC LIMIT 5
            """
        ).fetchall()
        if err_rows:
            print("\n  Recent Errors:")
            for r in err_rows:
                print(f"    [{_fmt_ts(r['ts'])}] {r['stream_name']} ({r['status']}): {r['error_msg']}")

        # 2. Catalog & Hot Table Totals
        print("\n[2] Table Row Counts & Catalog Breakdown")
        src_rows = cat.execute(
            "SELECT source, COUNT(*) AS cnt FROM dim_items GROUP BY source ORDER BY source"
        ).fetchall()
        src_summary = ", ".join(f"{r['source']}={r['cnt']}" for r in src_rows) or "empty"
        print(f"  dim_items: {src_summary}")
        for tbl in ("bz_ticks", "ah_sales", "ah_supply_snapshots", "event_mayor_states", "event_external"):
            cnt = hot.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
            print(f"  {tbl:<22}: {cnt:,} rows")
        dead_lines = 0
        if settings.nbt_dead_letter_path.exists():
            with settings.nbt_dead_letter_path.open("rb") as fh:
                dead_lines = sum(1 for _ in fh)
        print(f"  nbt_dead_letter       : {dead_lines:,} lines")

        # 3. Latest Bazaar Snapshot (attach catalog.db for item_id join)
        cat_escaped = settings.catalog_db_path.as_posix().replace("'", "''")
        hot.execute(f"ATTACH DATABASE '{cat_escaped}' AS cat")

        latest_bz_ts = hot.execute("SELECT MAX(ts) FROM bz_ticks").fetchone()[0]
        if latest_bz_ts:
            print(f"\n[3] Top {limit} Bazaar Products by Weekly Buy Volume (at {_fmt_ts(latest_bz_ts)})")
            bz_rows = hot.execute(
                """
                SELECT d.item_id, b.buy_price, b.sell_price,
                       b.buy_moving_week, b.top5_buy_vol, b.top5_buy_vwap
                FROM bz_ticks b
                JOIN cat.dim_items d ON b.item_key = d.item_key
                WHERE b.ts = ?
                ORDER BY b.buy_moving_week DESC
                LIMIT ?
                """,
                (latest_bz_ts, limit),
            ).fetchall()
            for r in bz_rows:
                print(
                    f"  - {r['item_id']:<32} buy={_fmt_coins(r['buy_price']):>9} "
                    f"sell={_fmt_coins(r['sell_price']):>9} "
                    f"top5_vwap={_fmt_coins(r['top5_buy_vwap']):>9} "
                    f"wk_vol={r['buy_moving_week']:,}"
                )

        # 4. Top Ended AH Sales
        ah_cnt = hot.execute("SELECT COUNT(*) FROM ah_sales").fetchone()[0]
        if ah_cnt:
            print(f"\n[4] Top {limit} Highest-Price Completed AH Sales")
            sales_rows = hot.execute(
                """
                SELECT d.item_id, s.price, s.is_bin, s.stars, s.recomb,
                       s.reforge, s.pet_level, s.ended_ts, s.enchants_json
                FROM ah_sales s
                JOIN cat.dim_items d ON s.item_key = d.item_key
                ORDER BY s.price DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            for r in sales_rows:
                kind = "BIN" if r["is_bin"] else "BID"
                mods = []
                if r["stars"]:
                    mods.append(f"{r['stars']}*")
                if r["recomb"]:
                    mods.append("recomb")
                if r["reforge"]:
                    mods.append(r["reforge"])
                if r["pet_level"] is not None:
                    mods.append(f"Lv{r['pet_level']}")
                mod_str = f" [{', '.join(mods)}]" if mods else ""
                print(
                    f"  - {r['item_id']:<34} {kind} {_fmt_coins(r['price']):>9}{mod_str} "
                    f"({_fmt_ts(r['ended_ts'])})"
                )

        # 5. Latest Active AH Supply Snapshots
        latest_ah_ts = hot.execute("SELECT MAX(ts) FROM ah_supply_snapshots").fetchone()[0]
        if latest_ah_ts:
            print(f"\n[5] Top {limit} Active AH Items by BIN Listing Count (at {_fmt_ts(latest_ah_ts)})")
            snap_rows = hot.execute(
                """
                SELECT d.item_id, a.bin_count, a.bid_count,
                       a.lbin_1, a.lbin_2, a.median_bin, a.clean_lbin_1
                FROM ah_supply_snapshots a
                JOIN cat.dim_items d ON a.item_key = d.item_key
                WHERE a.ts = ?
                ORDER BY a.bin_count DESC
                LIMIT ?
                """,
                (latest_ah_ts, limit),
            ).fetchall()
            for r in snap_rows:
                print(
                    f"  - {r['item_id']:<34} bins={r['bin_count']:<4} bids={r['bid_count']:<3} "
                    f"lbin1={_fmt_coins(r['lbin_1']):>9} lbin2={_fmt_coins(r['lbin_2']):>9} "
                    f"med={_fmt_coins(r['median_bin']):>9} clean={_fmt_coins(r['clean_lbin_1']):>9}"
                )

        # 6. Mayor & Election
        mayor_rows = hot.execute(
            "SELECT * FROM event_mayor_states ORDER BY ts DESC LIMIT 3"
        ).fetchall()
        if mayor_rows:
            print("\n[6] Latest Mayor & Election State")
            for r in mayor_rows:
                perks = ", ".join(orjson.loads(r["mayor_perks_json"]))
                print(
                    f"  - SB Year {r['sb_year']}: Mayor={r['mayor_name']} ({perks}) | "
                    f"Minister={r['minister_name'] or '-'} ({r['minister_perk'] or '-'}) | "
                    f"Election Open={bool(r['election_open'])}"
                )

        # 7. External Events (News, Fire Sales, Bingo, Calendar)
        print("\n[7] External Events Summary")
        ev_counts = hot.execute(
            "SELECT event_type, COUNT(*) AS cnt FROM event_external GROUP BY event_type ORDER BY event_type"
        ).fetchall()
        for r in ev_counts:
            print(f"  - {r['event_type']}: {r['cnt']} events")
        sample_evs = hot.execute(
            """
            SELECT event_type, title, event_start_ts, event_end_ts
            FROM event_external
            WHERE event_type != 'CALENDAR'
            ORDER BY detected_ts DESC
            LIMIT 10
            """
        ).fetchall()
        for r in sample_evs:
            print(f"    [{r['event_type']}] {r['title']} (start={_fmt_ts(r['event_start_ts'])})")
    finally:
        hot.close()
        cat.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Show readable SkyBlock Lakehouse data.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--limit", type=int, default=15)
    args = parser.parse_args()

    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    print_report(settings, limit=args.limit)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

