"""Canonical Auction House NBT normalizer with dead-letter quarantine."""

from __future__ import annotations

import base64
import gzip
import io
import json
import struct
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import nbtlib
import orjson
import xxhash

# Cumulative SkyBlock pet XP increments (105 entries; offset by rarity).
# Offsets: COMMON=0, UNCOMMON=6, RARE=11, EPIC=16, LEGENDARY=20, MYTHIC=20.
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


@dataclass(frozen=True)
class NormalizedItem:
    """Flat structured representation extracted from Hypixel item_bytes NBT."""

    item_id: str
    variant_hash: int
    item_count: int
    recomb: int
    stars: int
    pet_level: int | None
    pet_candy_used: int | None
    reforge: str | None
    hot_potato_count: int
    art_of_war_count: int
    skin: str | None
    enchants_json: str | None
    attributes_json: str | None
    gems_json: str | None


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


def _canonical_sorted_json(data: Any) -> str | None:
    if not data:
        return None
    plain = _nbt_to_python(data)
    if not plain:
        return None
    return orjson.dumps(plain, option=orjson.OPT_SORT_KEYS).decode("utf-8")


def _signed_xxh64(parts: tuple[Any, ...]) -> int:
    payload = orjson.dumps(parts)
    digest = xxhash.xxh64(payload).digest()
    return int(struct.unpack("<q", digest)[0])


def _extract_b64_string(item_bytes: str | dict[str, Any]) -> str:
    if isinstance(item_bytes, dict):
        data = item_bytes.get("data")
        if not isinstance(data, str):
            raise ValueError("item_bytes dict missing string 'data' field")
        b64_str = data
    elif isinstance(item_bytes, str):
        b64_str = item_bytes
    else:
        raise TypeError(f"Unsupported item_bytes type: {type(item_bytes).__name__}")

    # Defensive handling if a raw string with literal \u00xx unicode escapes was passed.
    if "\\u" in b64_str:
        b64_str = json.loads(f'"{b64_str}"')
    return b64_str.strip()


def parse_item_bytes(item_bytes: str | dict[str, Any]) -> NormalizedItem:
    """Decode Base64 -> Gzip -> NBT and normalize ExtraAttributes into flat fields."""
    b64_str = _extract_b64_string(item_bytes)
    compressed = base64.b64decode(b64_str)
    raw_nbt = gzip.decompress(compressed)
    nbt_file = nbtlib.File.parse(io.BytesIO(raw_nbt))

    items_list = nbt_file.get("i")
    if not items_list or len(items_list) == 0:
        raise ValueError("NBT root missing non-empty 'i' list")

    root_item = items_list[0]
    item_count = int(root_item.get("Count", 1) or 1)
    tag = root_item.get("tag")
    if tag is None:
        raise ValueError("NBT item missing 'tag' compound")

    extra = tag.get("ExtraAttributes")
    if extra is None:
        raise ValueError("NBT item missing 'ExtraAttributes' compound")

    base_id = str(extra.get("id", "")).strip()
    if not base_id:
        raise ValueError("ExtraAttributes missing 'id'")

    enchants_raw = extra.get("enchantments")
    enchants_plain = _nbt_to_python(enchants_raw) if enchants_raw else {}
    enchants_json = (
        orjson.dumps(enchants_plain, option=orjson.OPT_SORT_KEYS).decode("utf-8")
        if enchants_plain
        else None
    )

    attributes_json = _canonical_sorted_json(extra.get("attributes"))
    gems_json = _canonical_sorted_json(extra.get("gems"))

    recomb = 1 if int(extra.get("rarity_upgrades", 0) or 0) > 0 else 0
    stars = int(extra.get("upgrade_level", extra.get("dungeon_item_level", 0)) or 0)
    reforge = str(extra["modifier"]) if extra.get("modifier") else None
    hot_potato_count = int(extra.get("hot_potato_count", 0) or 0)
    art_of_war_count = int(extra.get("art_of_war_count", 0) or 0)
    skin = str(extra["skin"]) if extra.get("skin") else None

    pet_level: int | None = None
    pet_candy_used: int | None = None
    canonical_id = base_id

    if base_id == "PET":
        pet_info_raw = extra.get("petInfo")
        if not pet_info_raw:
            raise ValueError("PET item missing 'petInfo' JSON")
        pet_info = orjson.loads(str(pet_info_raw))
        pet_type = str(pet_info.get("type", "UNKNOWN")).upper()
        pet_tier = str(pet_info.get("tier", "COMMON")).upper()
        canonical_id = f"PET:{pet_type}:{pet_tier}"
        if "level" in pet_info and pet_info["level"] is not None:
            pet_level = int(pet_info["level"])
        else:
            pet_level = compute_pet_level(
                float(pet_info.get("exp", 0.0) or 0.0), pet_tier, pet_type
            )
        pet_candy_used = int(pet_info.get("candyUsed", 0) or 0)
        if skin is None and pet_info.get("skin"):
            skin = str(pet_info["skin"])
    elif base_id == "ENCHANTED_BOOK":
        if isinstance(enchants_plain, dict) and len(enchants_plain) == 1:
            ench_name, ench_lvl = next(iter(enchants_plain.items()))
            canonical_id = f"BOOK:{str(ench_name).upper()}:{int(ench_lvl)}"
        elif isinstance(enchants_plain, dict) and len(enchants_plain) > 1:
            canonical_id = "BOOK:MIXED"
    elif base_id == "RUNE":
        runes_raw = extra.get("runes")
        runes_plain = _nbt_to_python(runes_raw) if runes_raw else {}
        if isinstance(runes_plain, dict) and len(runes_plain) == 1:
            rune_name, rune_lvl = next(iter(runes_plain.items()))
            canonical_id = f"RUNE:{str(rune_name).upper()}:{int(rune_lvl)}"
        elif isinstance(runes_plain, dict) and len(runes_plain) > 1:
            canonical_id = "RUNE:MIXED"
    elif base_id == "POTION":
        potion_name = extra.get("potion")
        potion_lvl = extra.get("potion_level")
        if potion_name is not None:
            lvl_part = f":{int(potion_lvl)}" if potion_lvl is not None else ""
            canonical_id = f"POTION:{str(potion_name).upper()}{lvl_part}"

    variant_hash = _signed_xxh64(
        (
            canonical_id,
            recomb,
            stars,
            reforge,
            skin,
            enchants_json,
            attributes_json,
        )
    )

    return NormalizedItem(
        item_id=canonical_id,
        variant_hash=variant_hash,
        item_count=item_count,
        recomb=recomb,
        stars=stars,
        pet_level=pet_level,
        pet_candy_used=pet_candy_used,
        reforge=reforge,
        hot_potato_count=hot_potato_count,
        art_of_war_count=art_of_war_count,
        skin=skin,
        enchants_json=enchants_json,
        attributes_json=attributes_json,
        gems_json=gems_json,
    )


def quarantine_nbt_error(
    dead_letter_path: Path,
    auction_id: str,
    item_bytes: Any,
    error: Exception,
) -> None:
    """Append malformed NBT payload metadata to dead_letter JSONL without crashing."""
    dead_letter_path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "ts": int(time.time()),
        "auction_id": auction_id,
        "error": f"{type(error).__name__}: {error}",
        "item_bytes": item_bytes,
    }
    line = orjson.dumps(record) + b"\n"
    with _DEAD_LETTER_LOCK:
        with dead_letter_path.open("ab") as fh:
            fh.write(line)

