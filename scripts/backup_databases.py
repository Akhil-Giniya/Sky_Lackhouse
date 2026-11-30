#!/usr/bin/env python3
"""Consistent locked online backup & verified restore for SkyBlock Lakehouse."""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from collector.compaction import CompactionLockError
from collector.config import Settings


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def backup_sqlite(source: Path, destination: Path) -> dict[str, object]:
    """Perform an online SQLite backup and verify PRAGMA integrity_check == ok."""
    if not source.exists():
        raise FileNotFoundError(f"Source database does not exist: {source}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp_dest = destination.with_suffix(destination.suffix + ".tmp")
    if tmp_dest.exists():
        tmp_dest.unlink()

    src_conn = sqlite3.connect(str(source), timeout=30.0)
    dst_conn = sqlite3.connect(str(tmp_dest))
    try:
        src_conn.backup(dst_conn)
        integrity = dst_conn.execute("PRAGMA integrity_check;").fetchone()[0]
        if integrity != "ok":
            raise RuntimeError(f"Backup integrity check failed for {destination}: {integrity}")
    finally:
        dst_conn.close()
        src_conn.close()

    tmp_dest.replace(destination)
    return {
        "source": str(source),
        "destination": str(destination),
        "bytes": destination.stat().st_size,
        "sha256": _file_sha256(destination),
        "integrity_check": "ok",
    }


def backup_all(settings: Settings, backup_root: Path) -> dict[str, object]:
    """Acquire compaction lock, stage consistent snapshot + checksums, and atomically promote."""
    settings.ensure_directories()
    lock_fh = settings.compaction_lock_path.open("a+")
    try:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise CompactionLockError(
                f"Cannot take consistent backup while compaction holds {settings.compaction_lock_path}"
            ) from exc

        backup_root.parent.mkdir(parents=True, exist_ok=True)
        staging_root = backup_root.with_name(f".{backup_root.name}.staging.{os.getpid()}")
        if staging_root.exists():
            shutil.rmtree(staging_root)
        staging_root.mkdir(parents=True, exist_ok=True)

        files_manifest: dict[str, dict[str, object]] = {}
        db_results: dict[str, object] = {}

        try:
            if settings.catalog_db_path.exists():
                cat_dst = staging_root / "catalog" / "catalog.db"
                res = backup_sqlite(settings.catalog_db_path, cat_dst)
                db_results["catalog"] = res
                files_manifest["catalog/catalog.db"] = {
                    "bytes": res["bytes"],
                    "sha256": res["sha256"],
                }

            if settings.hot_db_path.exists():
                hot_dst = staging_root / "hot" / "hot_buffer.db"
                res = backup_sqlite(settings.hot_db_path, hot_dst)
                db_results["hot"] = res
                files_manifest["hot/hot_buffer.db"] = {
                    "bytes": res["bytes"],
                    "sha256": res["sha256"],
                }

            if settings.lake_dir.exists():
                lake_dst = staging_root / "lake"
                shutil.copytree(settings.lake_dir, lake_dst)
                for f in sorted(lake_dst.rglob("*")):
                    if f.is_file():
                        rel = f.relative_to(staging_root).as_posix()
                        files_manifest[rel] = {
                            "bytes": f.stat().st_size,
                            "sha256": _file_sha256(f),
                        }

            if settings.dead_letter_dir.exists():
                dl_dst = staging_root / "dead_letter"
                shutil.copytree(settings.dead_letter_dir, dl_dst)
                for f in sorted(dl_dst.rglob("*")):
                    if f.is_file():
                        rel = f.relative_to(staging_root).as_posix()
                        files_manifest[rel] = {
                            "bytes": f.stat().st_size,
                            "sha256": _file_sha256(f),
                        }

            manifest = {
                "backup_dir": str(backup_root),
                "created_utc": datetime.now(timezone.utc).isoformat(),
                "databases": db_results,
                "files": files_manifest,
            }
            (staging_root / "manifest.json").write_text(
                json.dumps(manifest, indent=2), encoding="utf-8"
            )

            # Atomic promotion without deleting prior backup until staging succeeds
            old_backup = None
            if backup_root.exists():
                old_backup = backup_root.with_name(f".{backup_root.name}.old.{os.getpid()}")
                if old_backup.exists():
                    shutil.rmtree(old_backup)
                backup_root.replace(old_backup)
            try:
                staging_root.replace(backup_root)
            except Exception:
                if old_backup is not None and old_backup.exists() and not backup_root.exists():
                    old_backup.replace(backup_root)
                raise
            if old_backup is not None and old_backup.exists():
                shutil.rmtree(old_backup)

            return manifest
        except Exception:
            if staging_root.exists():
                shutil.rmtree(staging_root, ignore_errors=True)
            raise
    finally:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        lock_fh.close()


def restore_backup(backup_root: Path, target_data_dir: Path) -> dict[str, object]:
    """Verify backup manifest checksums and SQLite integrity, then restore into target_data_dir."""
    manifest_path = backup_root / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Backup manifest.json not found in {backup_root}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    files_meta: dict[str, dict[str, object]] = manifest.get("files") or {}

    for rel, info in files_meta.items():
        src_file = backup_root / rel
        if not src_file.exists():
            raise FileNotFoundError(f"Backup file missing: {src_file}")
        actual_sha = _file_sha256(src_file)
        if actual_sha != info.get("sha256"):
            raise RuntimeError(
                f"Backup checksum mismatch for {rel}: expected={info.get('sha256')}, actual={actual_sha}"
            )

    for db_rel in ("catalog/catalog.db", "hot/hot_buffer.db"):
        db_file = backup_root / db_rel
        if db_file.exists():
            con = sqlite3.connect(f"file:{db_file.as_posix()}?mode=ro", uri=True)
            try:
                chk = con.execute("PRAGMA integrity_check;").fetchone()[0]
                if chk != "ok":
                    raise RuntimeError(f"Backup DB integrity check failed for {db_rel}: {chk}")
            finally:
                con.close()

    staging_restore = target_data_dir.with_name(f".{target_data_dir.name}.restore.{os.getpid()}")
    if staging_restore.exists():
        shutil.rmtree(staging_restore)
    staging_restore.mkdir(parents=True, exist_ok=True)
    try:
        for sub in ("catalog", "hot", "lake", "dead_letter"):
            src_sub = backup_root / sub
            if src_sub.exists():
                shutil.copytree(src_sub, staging_restore / sub)
        Settings(data_dir=staging_restore).ensure_directories()

        old_target = None
        if target_data_dir.exists():
            old_target = target_data_dir.with_name(f".{target_data_dir.name}.pre_restore.{os.getpid()}")
            if old_target.exists():
                shutil.rmtree(old_target)
            target_data_dir.replace(old_target)
        try:
            staging_restore.replace(target_data_dir)
        except Exception:
            if old_target is not None and old_target.exists() and not target_data_dir.exists():
                old_target.replace(target_data_dir)
            raise
        if old_target is not None and old_target.exists():
            shutil.rmtree(old_target)

        return {
            "restored_from": str(backup_root),
            "target_data_dir": str(target_data_dir),
            "verified_files": len(files_meta),
        }
    except Exception:
        if staging_restore.exists():
            shutil.rmtree(staging_restore, ignore_errors=True)
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description="Create or restore verified lakehouse backups.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--dest-dir", type=Path, default=None)
    parser.add_argument("--restore", type=Path, default=None, help="Backup directory to restore from.")
    parser.add_argument("--target-data-dir", type=Path, default=None, help="Target data dir for restore.")
    args = parser.parse_args()

    if args.restore:
        target = args.target_data_dir or args.data_dir or Settings().data_dir
        res = restore_backup(args.restore, target)
        print(json.dumps(res, indent=2))
        return 0

    settings = Settings(data_dir=args.data_dir) if args.data_dir else Settings()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest = args.dest_dir or (settings.project_root / "backups" / f"backup-{stamp}")
    report = backup_all(settings, dest)
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
