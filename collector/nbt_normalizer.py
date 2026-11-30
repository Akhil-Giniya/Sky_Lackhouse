"""Canonical Auction House NBT normalizer (v3 variant identity) with strict bounds."""

from __future__ import annotations

import base64
import binascii
import hashlib
import io
import json
import struct
import threading
import time
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import nbtlib
import orjson
import xxhash

VARIANT_SCHEMA_VERSION = 3
PARSER_VERSION = "0.2.1"

DEFAULT_MAX_COMPRESSED_BYTES = 512 * 1024
DEFAULT_MAX_UNCOMPRESSED_BYTES = 4 * 1024 * 1024

_PET_XP_LEVELS: tuple[int, ...] = (
    100, 110, 120, 130, 145, 160, 175, 190, 210, 230,
    250, 275, 300, 330, 360, 400, 440, 490, 540, 600,
    660, 730, 800, 880, 960, 1050, 1150, 1260, 1380, 1510,
    1650, 1800, 1960, 2130, 2310, 2500, 2700, 2920, 3160, 3420,
    3700, 4000, 4350, 4750, 5200, 5700, 6300, 7000, 7800, 8700,
    9700, 10800, 12000, 13300, 14700, 16200, 17800, 19500, 21300, 23200,
    25200, 27400, 29800, 32400, 35200, 38200, 41400, 44800, 48400, 52200,
    56200, 60400, 64800, 69400, 74200, 79200, 84700, 90700, 97200, 104200,
    111700, 119700, 128200, 137200, 146700, 156700, 167700, 179700, 192700, 206700,
    221700, 237700, 254700, 272700, 291700, 311700, 333700, 357700, 383700, 411700,
    441700, 476700, 516700, 561700, 611700, 666700, 726700, 791700, 861700, 936700,
    1016700, 1101700, 1191700, 1286700, 1386700, 1496700, 1616700, 1746700, 1886700,
)

_RARITY_OFFSET: dict[str, int] = {
    "COMMON": 0,
    "UNCOMMON": 6,
    "RARE": 11,
    "EPIC": 16,
    "LEGENDARY": 20,
    "MYTHIC": 20,
}

_DEAD_LETTER_LOCK = threading.Lock()


class NbtParseError(Exception):
    """Typed NBT decoding/validation error with structured error category."""

    def __init__(self, category: str, message: str) -> None:
        super().__init__(message)
        self.category = category


@dataclass(frozen=True)
class NormalizedItem:
    """Flat structured representation extracted from Hypixel item_bytes NBT."""

    item_id: str
    variant_schema_version: int
    variant_fingerprint: str
    variant_payload_json: str
    variant_hash: int
    item_count: int
    recomb: int
    stars: int
    pet_level: int | None
    pet_candy_used: int | None
    pet_held_item: str | None
    reforge: str | None
    hot_potato_count: int
    art_of_war_count: int
    skin: str | None
    enchants_json: str | None
    attributes_json: str | None
    gems_json: str | None
    runes_json: str | None
    uncompressed_bytes: int = 0

    @property
    def is_clean_variant(self) -> bool:
        """Item-family-aware cleanliness predicate for clean_lbin_1 baselines.

        - Pets (`PET:*`): clean only at level 1 with 0 candy, no held item, no skin, no recomb.
        - Books (`BOOK:*` / `ENCHANTED_BOOK`): base book enchant only (no recomb/skin/other mods).
        - Runes (`RUNE:*` / `RUNE`): base rune only (no recomb/stars/skin/other mods).
        - Standard gear/items: zero upgrades, enchants, gems, runes, reforges, attributes, skins.
        """
        if self.item_id.startswith("PET:"):
            return (
                self.pet_level == 1
                and (self.pet_candy_used is None or self.pet_candy_used == 0)
                and self.pet_held_item is None
                and self.skin is None
                and self.recomb == 0
            )
        if self.item_id.startswith("BOOK:") or self.item_id == "ENCHANTED_BOOK":
            return (
                self.recomb == 0
                and self.stars == 0
                and self.hot_potato_count == 0
                and self.art_of_war_count == 0
                and self.reforge is None
                and self.skin is None
                and self.attributes_json is None
                and self.gems_json is None
                and self.runes_json is None
            )
        if self.item_id.startswith("RUNE:") or self.item_id == "RUNE":
            return (
                self.recomb == 0
                and self.stars == 0
                and self.hot_potato_count == 0
                and self.art_of_war_count == 0
                and self.reforge is None
                and self.skin is None
                and self.enchants_json is None
                and self.attributes_json is None
                and self.gems_json is None
            )
        return (
            self.recomb == 0
            and self.stars == 0
            and self.hot_potato_count == 0
            and self.art_of_war_count == 0
            and self.reforge is None
            and self.skin is None
            and self.enchants_json is None
            and self.attributes_json is None
            and self.gems_json is None
            and self.runes_json is None
        )


def compute_pet_level(exp: float, tier: str, pet_type: str = "") -> int:
    """Compute SkyBlock pet level (1..100, or 1..200 for GOLDEN_DRAGON) from raw exp."""
    offset = _RARITY_OFFSET.get(tier.upper(), 20)
    level = 1
    remaining = max(0.0, float(exp))
    for req in _PET_XP_LEVELS[offset : offset + 99]:
        if remaining < req:
            break
        remaining -= req
        level += 1

    if pet_type.upper() == "GOLDEN_DRAGON" and level == 100:
        step_xp = 1886700.0
        extra_levels = min(100, int(remaining // step_xp))
        level += extra_levels

    return level


def _nbt_to_python(value: Any) -> Any:
    """Convert nbtlib tag objects recursively to plain Python primitives."""
    if isinstance(value, nbtlib.Compound):
        return {str(k): _nbt_to_python(v) for k, v in value.items()}
    if isinstance(value, (nbtlib.List, list, tuple)):
        return [_nbt_to_python(v) for v in value]
    if isinstance(value, bool):
        return value
    if isinstance(value, (nbtlib.Byte, nbtlib.Short, nbtlib.Int, nbtlib.Long, int)):
        return int(value)
    if isinstance(value, (nbtlib.Float, nbtlib.Double, float)):
        return float(value)
    if isinstance(value, (nbtlib.String, str)):
        return str(value)
    if hasattr(value, "tolist"):
        return value.tolist()
    return str(value)


def _canonical_sorted_dict(
    data: Any, *, name: str = "map", max_entries: int = 64
) -> dict[str, Any] | None:
    if not data:
        return None
    plain = _nbt_to_python(data)
    if not isinstance(plain, dict) or not plain:
        return None
    if len(plain) > max_entries:
        raise NbtParseError(
            "INVALID_RANGE",
            f"NBT compound '{name}' has {len(plain)} entries (max {max_entries})",
        )
    return plain


def _dump_sorted_json(data: Any) -> str | None:
    if not data:
        return None
    return orjson.dumps(data, option=orjson.OPT_SORT_KEYS).decode("utf-8")


def _check_int_range(val: int, lo: int, hi: int, name: str) -> int:
    if val < lo or val > hi:
        raise NbtParseError("INVALID_RANGE", f"{name}={val} outside [{lo}, {hi}]")
    return val


def canonical_variant_payload(
    *,
    item_id: str,
    recomb: int,
    stars: int,
    reforge: str | None,
    skin: str | None,
    enchants: dict[str, Any] | None,
    attributes: dict[str, Any] | None,
    gems: dict[str, Any] | None,
    runes: dict[str, Any] | None,
    hot_potato_count: int,
    art_of_war_count: int,
    pet_level: int | None,
    pet_candy_used: int | None,
    pet_held_item: str | None,
) -> dict[str, Any]:
    """Build deterministic canonical v3 variant payload excluding auction-instance fields."""
    return {
        "schema": VARIANT_SCHEMA_VERSION,
        "item_id": item_id,
        "recomb": int(recomb),
        "stars": int(stars),
        "reforge": reforge,
        "skin": skin,
        "enchants": enchants,
        "attributes": attributes,
        "gems": gems,
        "runes": runes,
        "hot_potato_count": int(hot_potato_count),
        "art_of_war_count": int(art_of_war_count),
        "pet_level": pet_level,
        "pet_candy_used": pet_candy_used,
        "pet_held_item": pet_held_item,
    }


def _signed_xxh64_bytes(payload_bytes: bytes) -> int:
    digest = xxhash.xxh64(payload_bytes).digest()
    return int(struct.unpack("<q", digest)[0])


def _extract_b64_string(item_bytes: str | dict[str, Any], max_b64_chars: int) -> str:
    if isinstance(item_bytes, dict):
        data = item_bytes.get("data")
        if not isinstance(data, str):
            raise NbtParseError("INVALID_TYPE", "item_bytes dict missing string 'data' field")
        raw_str = data
    elif isinstance(item_bytes, str):
        raw_str = item_bytes
    else:
        raise NbtParseError("INVALID_TYPE", f"Unsupported item_bytes type: {type(item_bytes).__name__}")

    # Preflight character length check BEFORE normalizing/decoding
    if len(raw_str) > max_b64_chars:
        raise NbtParseError(
            "BASE64_TOO_LARGE",
            f"Base64 input length {len(raw_str)} exceeds preflight ceiling {max_b64_chars}",
        )

    b64_str = raw_str
    if "\\u" in b64_str:
        try:
            b64_str = json.loads(f'"{b64_str}"')
        except json.JSONDecodeError as exc:
            raise NbtParseError("INVALID_BASE64", f"Malformed unicode escape in item_bytes: {exc}") from exc

    compact = "".join(b64_str.split())
    if len(compact) > max_b64_chars:
        raise NbtParseError(
            "BASE64_TOO_LARGE",
            f"Normalized Base64 length {len(compact)} exceeds ceiling {max_b64_chars}",
        )
    return compact


def _bounded_gzip_decompress(compressed: bytes, max_uncompressed_bytes: int) -> bytes:
    decomp = zlib.decompressobj(16 + zlib.MAX_WBITS)
    chunks: list[bytes] = []
    total = 0
    view = memoryview(compressed)
    offset = 0
    step = 65536

    try:
        while offset < len(view):
            chunk = decomp.decompress(
                view[offset : offset + step], max_uncompressed_bytes - total + 1
            )
            total += len(chunk)
            if total > max_uncompressed_bytes:
                raise NbtParseError(
                    "DECOMPRESSION_BOMB",
                    f"Uncompressed NBT exceeded ceiling of {max_uncompressed_bytes} bytes",
                )
            if chunk:
                chunks.append(chunk)
            offset += step
            if decomp.unconsumed_tail:
                raise NbtParseError(
                    "DECOMPRESSION_BOMB",
                    f"Uncompressed NBT exceeded ceiling of {max_uncompressed_bytes} bytes",
                )

        tail = decomp.flush()
        total += len(tail)
        if total > max_uncompressed_bytes:
            raise NbtParseError(
                "DECOMPRESSION_BOMB",
                f"Uncompressed NBT exceeded ceiling of {max_uncompressed_bytes} bytes",
            )
        if tail:
            chunks.append(tail)
    except zlib.error as exc:
        raise NbtParseError("CORRUPT_GZIP", f"Gzip decompression failed: {exc}") from exc

    if not decomp.eof:
        raise NbtParseError("CORRUPT_GZIP", "Truncated gzip stream")

    return b"".join(chunks)


def parse_item_bytes(
    item_bytes: str | dict[str, Any],
    *,
    max_compressed_bytes: int = DEFAULT_MAX_COMPRESSED_BYTES,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_BYTES,
) -> NormalizedItem:
    """Decode Base64 -> bounded Gzip -> NBT and compute canonical v3 variant identity."""
    max_b64_chars = ((max_compressed_bytes + 2) // 3) * 4 + 4096
    b64_str = _extract_b64_string(item_bytes, max_b64_chars=max_b64_chars)
    if not b64_str:
        raise NbtParseError("INVALID_BASE64", "Empty item_bytes string")

    try:
        compressed = base64.b64decode(b64_str, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise NbtParseError("INVALID_BASE64", f"Invalid Base64 item_bytes: {exc}") from exc

    if len(compressed) > max_compressed_bytes:
        raise NbtParseError(
            "COMPRESSED_TOO_LARGE",
            f"Compressed NBT size {len(compressed)} exceeds {max_compressed_bytes} bytes",
        )

    raw_nbt = _bounded_gzip_decompress(compressed, max_uncompressed_bytes)

    try:
        nbt_file = nbtlib.File.parse(io.BytesIO(raw_nbt))
    except Exception as exc:
        raise NbtParseError("CORRUPT_NBT", f"nbtlib parse error: {exc}") from exc

    items_list = nbt_file.get("i")
    if not items_list or len(items_list) == 0:
        raise NbtParseError("INVALID_NBT_STRUCTURE", "NBT root missing non-empty 'i' list")

    root_item = items_list[0]
    item_count = _check_int_range(int(root_item.get("Count", 1) or 1), 1, 6400, "item_count")
    tag = root_item.get("tag")
    if tag is None:
        raise NbtParseError("INVALID_NBT_STRUCTURE", "NBT item missing 'tag' compound")

    extra = tag.get("ExtraAttributes")
    if extra is None:
        raise NbtParseError("INVALID_NBT_STRUCTURE", "NBT item missing 'ExtraAttributes' compound")

    base_id = str(extra.get("id", "")).strip()
    if not base_id:
        raise NbtParseError("INVALID_NBT_STRUCTURE", "ExtraAttributes missing 'id'")

    enchants_plain = _canonical_sorted_dict(extra.get("enchantments"), name="enchantments", max_entries=64)
    attributes_plain = _canonical_sorted_dict(extra.get("attributes"), name="attributes", max_entries=32)
    gems_plain = _canonical_sorted_dict(extra.get("gems"), name="gems", max_entries=64)
    runes_plain = _canonical_sorted_dict(extra.get("runes"), name="runes", max_entries=16)

    enchants_json = _dump_sorted_json(enchants_plain)
    attributes_json = _dump_sorted_json(attributes_plain)
    gems_json = _dump_sorted_json(gems_plain)
    runes_json = _dump_sorted_json(runes_plain)

    recomb = 1 if int(extra.get("rarity_upgrades", 0) or 0) > 0 else 0
    stars = _check_int_range(
        int(extra.get("upgrade_level", extra.get("dungeon_item_level", 0)) or 0),
        0,
        20,
        "stars",
    )
    reforge = str(extra["modifier"]).strip() if extra.get("modifier") else None
    hot_potato_count = _check_int_range(
        int(extra.get("hot_potato_count", 0) or 0), 0, 255, "hot_potato_count"
    )
    art_of_war_count = _check_int_range(
        int(extra.get("art_of_war_count", 0) or 0), 0, 10, "art_of_war_count"
    )
    skin = str(extra["skin"]).strip() if extra.get("skin") else None

    pet_level: int | None = None
    pet_candy_used: int | None = None
    pet_held_item: str | None = None
    canonical_id = base_id

    if base_id == "PET":
        pet_info_raw = extra.get("petInfo")
        if not pet_info_raw:
            raise NbtParseError("MISSING_PET_INFO", "PET item missing 'petInfo' JSON")
        try:
            pet_info = orjson.loads(str(pet_info_raw))
        except orjson.JSONDecodeError as exc:
            raise NbtParseError("MISSING_PET_INFO", f"Invalid petInfo JSON: {exc}") from exc
        pet_type = str(pet_info.get("type", "UNKNOWN")).upper()
        pet_tier = str(pet_info.get("tier", "COMMON")).upper()
        canonical_id = f"PET:{pet_type}:{pet_tier}"
        if "level" in pet_info and pet_info["level"] is not None:
            pet_level = int(pet_info["level"])
        else:
            pet_level = compute_pet_level(
                float(pet_info.get("exp", 0.0) or 0.0), pet_tier, pet_type
            )
        pet_level = _check_int_range(pet_level, 1, 300, "pet_level")
        pet_candy_used = _check_int_range(
            int(pet_info.get("candyUsed", 0) or 0), 0, 100, "pet_candy_used"
        )
        if pet_info.get("heldItem"):
            pet_held_item = str(pet_info["heldItem"]).strip() or None
        if skin is None and pet_info.get("skin"):
            skin = str(pet_info["skin"]).strip() or None
    elif base_id == "ENCHANTED_BOOK":
        if enchants_plain and len(enchants_plain) == 1:
            ench_name, ench_lvl = next(iter(enchants_plain.items()))
            canonical_id = f"BOOK:{str(ench_name).upper()}:{int(ench_lvl)}"
        elif enchants_plain and len(enchants_plain) > 1:
            canonical_id = "BOOK:MIXED"
    elif base_id == "RUNE":
        if runes_plain and len(runes_plain) == 1:
            rune_name, rune_lvl = next(iter(runes_plain.items()))
            canonical_id = f"RUNE:{str(rune_name).upper()}:{int(rune_lvl)}"
        elif runes_plain and len(runes_plain) > 1:
            canonical_id = "RUNE:MIXED"
    elif base_id == "POTION":
        potion_name = extra.get("potion")
        potion_lvl = extra.get("potion_level")
        if potion_name is not None:
            lvl_part = f":{int(potion_lvl)}" if potion_lvl is not None else ""
            canonical_id = f"POTION:{str(potion_name).upper()}{lvl_part}"

    variant_payload = canonical_variant_payload(
        item_id=canonical_id,
        recomb=recomb,
        stars=stars,
        reforge=reforge,
        skin=skin,
        enchants=enchants_plain,
        attributes=attributes_plain,
        gems=gems_plain,
        runes=runes_plain,
        hot_potato_count=hot_potato_count,
        art_of_war_count=art_of_war_count,
        pet_level=pet_level,
        pet_candy_used=pet_candy_used,
        pet_held_item=pet_held_item,
    )
    payload_bytes = orjson.dumps(variant_payload, option=orjson.OPT_SORT_KEYS)
    variant_fingerprint = hashlib.sha256(payload_bytes).hexdigest()
    variant_hash = _signed_xxh64_bytes(payload_bytes)

    return NormalizedItem(
        item_id=canonical_id,
        variant_schema_version=VARIANT_SCHEMA_VERSION,
        variant_fingerprint=variant_fingerprint,
        variant_payload_json=payload_bytes.decode("utf-8"),
        variant_hash=variant_hash,
        item_count=item_count,
        recomb=recomb,
        stars=stars,
        pet_level=pet_level,
        pet_candy_used=pet_candy_used,
        pet_held_item=pet_held_item,
        reforge=reforge,
        hot_potato_count=hot_potato_count,
        art_of_war_count=art_of_war_count,
        skin=skin,
        enchants_json=enchants_json,
        attributes_json=attributes_json,
        gems_json=gems_json,
        runes_json=runes_json,
        uncompressed_bytes=len(raw_nbt),
    )


def prune_dead_letter_files(
    dead_letter_path: Path,
    *,
    retention_days: int = 30,
    now_ts: int | None = None,
) -> int:
    """Prune expired rotated files and expired records inside the active dead-letter JSONL."""
    now = now_ts if now_ts is not None else int(time.time())
    cutoff = now - retention_days * 86400
    removed = 0

    with _DEAD_LETTER_LOCK:
        for rotated in dead_letter_path.parent.glob(f"{dead_letter_path.name}.*"):
            try:
                if rotated.stat().st_mtime < cutoff:
                    rotated.unlink()
                    removed += 1
            except OSError:
                pass

        if dead_letter_path.exists() and dead_letter_path.stat().st_size > 0:
            kept: list[bytes] = []
            dropped = 0
            with dead_letter_path.open("rb") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    try:
                        rec = orjson.loads(line)
                        if int(rec.get("ts", now)) >= cutoff:
                            kept.append(line if line.endswith(b"\n") else line + b"\n")
                        else:
                            dropped += 1
                    except Exception:
                        kept.append(line if line.endswith(b"\n") else line + b"\n")
            if dropped > 0:
                tmp = dead_letter_path.with_suffix(".jsonl.tmp")
                tmp.write_bytes(b"".join(kept))
                tmp.replace(dead_letter_path)
                removed += dropped
    return removed


def _rotate_dead_letter_if_needed(
    dead_letter_path: Path,
    *,
    max_file_bytes: int,
    max_rotated_files: int,
    retention_days: int,
    now_ts: int,
) -> None:
    if dead_letter_path.exists() and dead_letter_path.stat().st_size >= max_file_bytes:
        for idx in range(max_rotated_files, 0, -1):
            src = (
                dead_letter_path
                if idx == 1
                else dead_letter_path.with_name(f"{dead_letter_path.name}.{idx - 1}")
            )
            dst = dead_letter_path.with_name(f"{dead_letter_path.name}.{idx}")
            if idx == max_rotated_files and dst.exists():
                dst.unlink()
            if src.exists():
                src.replace(dst)

    cutoff = now_ts - retention_days * 86400
    for rotated in dead_letter_path.parent.glob(f"{dead_letter_path.name}.*"):
        try:
            if rotated.stat().st_mtime < cutoff:
                rotated.unlink()
        except OSError:
            pass


def quarantine_nbt_error(
    dead_letter_path: Path,
    auction_id: str,
    item_bytes: Any,
    error: Exception,
    *,
    max_file_bytes: int = 10 * 1024 * 1024,
    max_rotated_files: int = 5,
    retention_days: int = 30,
    inline_payload_max_bytes: int = 4096,
) -> None:
    """Append bounded diagnostic dead-letter JSONL record with rotation and retention."""
    dead_letter_path.parent.mkdir(parents=True, exist_ok=True)
    now_ts = int(time.time())
    category = error.category if isinstance(error, NbtParseError) else type(error).__name__

    if item_bytes is None:
        raw_bytes = b""
    elif isinstance(item_bytes, str):
        raw_bytes = item_bytes.encode("utf-8", errors="replace")
    else:
        raw_bytes = orjson.dumps(item_bytes)

    preview = raw_bytes[:inline_payload_max_bytes].decode("utf-8", errors="replace")
    record = {
        "ts": now_ts,
        "auction_id": auction_id,
        "parser_version": PARSER_VERSION,
        "error_category": category,
        "error": f"{type(error).__name__}: {error}",
        "payload_bytes": len(raw_bytes),
        "payload_sha256": hashlib.sha256(raw_bytes).hexdigest(),
        "payload_truncated": len(raw_bytes) > inline_payload_max_bytes,
        "item_bytes_preview": preview,
    }
    line = orjson.dumps(record) + b"\n"
    with _DEAD_LETTER_LOCK:
        _rotate_dead_letter_if_needed(
            dead_letter_path,
            max_file_bytes=max_file_bytes,
            max_rotated_files=max_rotated_files,
            retention_days=retention_days,
            now_ts=now_ts,
        )
        with dead_letter_path.open("ab") as fh:
            fh.write(line)
