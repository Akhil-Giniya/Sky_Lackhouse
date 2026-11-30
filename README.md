# SkyBlock Hot/Cold Local Lakehouse (`v0.2.0-rc1`)

Single-process Python/SQLite/DuckDB market-data lakehouse for Hypixel SkyBlock.

## Architecture

- **Ingestion Runtime**: Python 3.11+ (`asyncio`, `aiohttp`, `orjson`) with shared concurrency limit, bounded streaming responses, HTTP-date `Retry-After`, and per-stream retry budgets.
- **NBT Parser (v2 Variant Identity)**: Bounded `base64` + streaming `gzip` + `nbtlib` decoder emitting versioned canonical variant payloads (`VARIANT_SCHEMA_VERSION = 2`) and SHA-256 `variant_fingerprint` (including `gems_json`, `hot_potato_count`, `art_of_war_count`, `pet_level`, `pet_candy_used`, `pet_held_item`, enchants, attributes, stars, recomb, reforge, skin), with rotating dead-letter quarantine.
- **Hot Buffer**: SQLite 3 (`WAL` mode, `synchronous=NORMAL`, 32 MB cache) in `data/hot/hot_buffer.db` with explicit `schema_migrations`, `ah_snapshot_runs`, `compaction_batches`, and staging tables.
- **Reference Catalog**: SQLite 3 (`data/catalog/catalog.db`) for `dim_items`, `dim_items_history`, `catalog_state` (Parquet mirror generation tracking), `stream_state`, `collector_runs`, `collector_heartbeats`, and `collector_heartbeat_rollups`.
- **Cold Archive**: Apache Parquet (`Zstd` level 6, Hive-partitioned `dt=YYYY-MM-DD`) compacted via crash-safe immutable staged batches (`PREPARING -> STAGED -> EXPORTED -> VERIFIED -> COMMITTED -> CLEANED`) with SHA-256 verification and compare-and-delete.

## Quickstart

```bash
# 1. Inspect or initialize/migrate SQLite databases (zero API calls)
.venv/bin/python scripts/db_init.py --status
.venv/bin/python scripts/db_init.py --migrate

# 2. Create verified online SQLite backups
.venv/bin/python scripts/backup_databases.py

# 3. Run a single poll cycle or bounded/continuous collector
.venv/bin/python -m collector.main --once
.venv/bin/python -m collector.main --duration 300
.venv/bin/python -m collector.main

# 4. Run crash-safe nightly Parquet compaction manually
.venv/bin/python scripts/compact_to_parquet.py

# 5. Run cross-layer health, integrity, mirror, and duplicate audits
.venv/bin/python scripts/verify_lakehouse.py
.venv/bin/python scripts/verify_lakehouse.py --check-staleness

# 6. Print human-readable market summary
.venv/bin/python scripts/show_readable_data.py --limit 20
```

## Optional Configuration

Copy `.env.example` to `.env` and optionally set `HYPIXEL_API_KEY` (used for `/v2/skyblock/news` if Hypixel enforces auth later) or `LAKEHOUSE_DATA_DIR`.

## Systemd Deployment

For local user services:

```bash
bash scripts/install_systemd.sh --user
loginctl enable-linger "$USER"
```

For production Linux VM system services (`/opt/skyblock/app` + `/mnt/lakehouse`):

```bash
bash scripts/install_systemd.sh --system
```

## Querying Cold Parquet with DuckDB

```sql
SELECT i.item_id, s.variant_fingerprint, s.price, s.stars, s.recomb, s.gems_json
FROM read_parquet('data/lake/ah_sales/**/*.parquet', hive_partitioning=true) s
JOIN read_parquet('data/lake/dim_items/part-000.parquet') i USING (item_key)
WHERE s.variant_schema_version = 2
ORDER BY s.ended_ts DESC
LIMIT 20;
```
