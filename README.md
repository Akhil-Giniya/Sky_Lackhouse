# SkyBlock Hot/Cold Local Lakehouse

Single-process Python/SQLite/DuckDB market data lakehouse for Hypixel SkyBlock.

## Architecture

- **Ingestion Runtime**: Python 3.11+ (`asyncio`, `aiohttp`, `orjson`)
- **NBT Parser**: `nbtlib` + `gzip` + `base64` + `xxhash` (with dead-letter quarantine)
- **Hot Buffer**: SQLite 3 (`WAL` mode, `synchronous=NORMAL`, 32 MB cache) in `data/hot/hot_buffer.db`
- **Reference Catalog**: SQLite 3 (`data/catalog/catalog.db`) for `dim_items`, `dim_items_history`, `stream_state`, and `collector_heartbeats`
- **Cold Archive**: Apache Parquet (`Zstd` level 6, Hive-partitioned `dt=YYYY-MM-DD`) compacted nightly via DuckDB in `data/lake/`

## Quickstart

```bash
# 1. Initialize SQLite databases and verify WAL pragmas (zero API calls)
.venv/bin/python scripts/db_init.py

# 2. Run a single poll cycle (or full continuous collector)
.venv/bin/python -m collector.main --once
.venv/bin/python -m collector.main

# 3. Run nightly Parquet compaction manually (compacts days before today UTC)
.venv/bin/python scripts/compact_to_parquet.py

# 4. Verify hot/cold integrity and Parquet compression
.venv/bin/python scripts/verify_lakehouse.py
```

## Optional Configuration

Copy `.env.example` to `.env` and optionally set `HYPIXEL_API_KEY` (used for `/v2/skyblock/news` if Hypixel enforces auth later).

## Systemd User Services

```bash
bash scripts/install_systemd.sh
```

Ensure lingering is enabled if you want collection while logged out:

```bash
loginctl enable-linger "$USER"
```

## Querying Cold Parquet with DuckDB

```sql
SELECT i.item_id, t.ts, t.buy_price, t.sell_price, t.top5_buy_vwap
FROM read_parquet('data/lake/bz_ticks/**/*.parquet', hive_partitioning=true) t
JOIN read_parquet('data/lake/dim_items/part-000.parquet') i USING (item_key)
WHERE dt >= '2026-11-01'
ORDER BY t.ts DESC
LIMIT 20;
```

