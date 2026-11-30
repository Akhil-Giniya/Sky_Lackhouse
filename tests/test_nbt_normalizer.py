"""Tests for Auction House v2 NBT normalizer, differential fingerprints, and hardening."""

from __future__ import annotations

import base64
import gzip
import io

import nbtlib
import orjson
import pytest

from collector.nbt_normalizer import (
    VARIANT_SCHEMA_VERSION,
    NbtParseError,
    compute_pet_level,
    parse_item_bytes,
    quarantine_nbt_error,
)
from tests.conftest import make_item_bytes


def test_parse_hyperion_v2_fields_and_clean_check() -> None:
    raw_b64 = make_item_bytes(
        item_id="HYPERION",
        recomb=1,
        upgrade_level=5,
        modifier="heroic",
        hot_potato_count=15,
        art_of_war_count=1,
        skin="HYPERION_SKIN",
        enchantments={"ultimate_wither_shield": 1, "smite": 7},
        gems={"SAPPHIRE_0": "PERFECT"},
    )
    norm = parse_item_bytes(raw_b64)
    assert norm.item_id == "HYPERION"
    assert norm.variant_schema_version == VARIANT_SCHEMA_VERSION
    assert len(norm.variant_fingerprint) == 64
    assert norm.recomb == 1
    assert norm.stars == 5
    assert norm.reforge == "heroic"
    assert norm.hot_potato_count == 15
    assert norm.art_of_war_count == 1
    assert norm.skin == "HYPERION_SKIN"
    assert norm.pet_level is None
    assert norm.pet_held_item is None
    assert not norm.is_clean_variant
    assert orjson.loads(norm.enchants_json) == {"smite": 7, "ultimate_wither_shield": 1}
    assert orjson.loads(norm.gems_json) == {"SAPPHIRE_0": "PERFECT"}
    assert -(2**63) <= norm.variant_hash < 2**63

    clean = parse_item_bytes(make_item_bytes(item_id="HYPERION"))
    assert clean.is_clean_variant


def test_variant_fingerprint_differential_matrix() -> None:
    base = parse_item_bytes(
        make_item_bytes(
            item_id="HYPERION",
            recomb=1,
            upgrade_level=5,
            modifier="heroic",
            hot_potato_count=10,
            art_of_war_count=0,
            enchantments={"smite": 7, "looting": 4},
            gems={"SAPPHIRE_0": "FINE"},
        )
    )

    # Identical NBT -> identical fingerprint
    same = parse_item_bytes(
        make_item_bytes(
            item_id="HYPERION",
            recomb=1,
            upgrade_level=5,
            modifier="heroic",
            hot_potato_count=10,
            art_of_war_count=0,
            enchantments={"looting": 4, "smite": 7},  # Different key insertion order
            gems={"SAPPHIRE_0": "FINE"},
        )
    )
    assert same.variant_fingerprint == base.variant_fingerprint
    assert same.variant_hash == base.variant_hash

    # Differential single-field changes
    diffs = [
        make_item_bytes(
            item_id="HYPERION", recomb=1, upgrade_level=5, modifier="heroic",
            hot_potato_count=10, art_of_war_count=0,
            enchantments={"smite": 6, "looting": 4}, gems={"SAPPHIRE_0": "FINE"},
        ),
        make_item_bytes(
            item_id="HYPERION", recomb=1, upgrade_level=5, modifier="heroic",
            hot_potato_count=10, art_of_war_count=0,
            enchantments={"smite": 7, "looting": 4}, gems={"SAPPHIRE_0": "PERFECT"},
        ),
        make_item_bytes(
            item_id="HYPERION", recomb=1, upgrade_level=5, modifier="heroic",
            hot_potato_count=15, art_of_war_count=0,
            enchantments={"smite": 7, "looting": 4}, gems={"SAPPHIRE_0": "FINE"},
        ),
        make_item_bytes(
            item_id="HYPERION", recomb=1, upgrade_level=5, modifier="heroic",
            hot_potato_count=10, art_of_war_count=1,
            enchantments={"smite": 7, "looting": 4}, gems={"SAPPHIRE_0": "FINE"},
        ),
    ]
    for raw in diffs:
        assert parse_item_bytes(raw).variant_fingerprint != base.variant_fingerprint


def test_pet_variant_fields_book_rune_potion_attributes() -> None:
    p1 = parse_item_bytes(
        make_item_bytes(
            item_id="PET",
            pet_info=orjson.dumps(
                {
                    "type": "GOLDEN_DRAGON",
                    "tier": "LEGENDARY",
                    "exp": 210255385.5,
                    "candyUsed": 2,
                    "heldItem": "PET_ITEM_MINOS_RELIC",
                    "skin": "GOLDEN_DRAGON_ANUBIS",
                }
            ).decode("utf-8"),
        )
    )
    assert p1.item_id == "PET:GOLDEN_DRAGON:LEGENDARY"
    assert p1.pet_level >= 198
    assert p1.pet_candy_used == 2
    assert p1.pet_held_item == "PET_ITEM_MINOS_RELIC"
    assert p1.skin == "GOLDEN_DRAGON_ANUBIS"

    # Changing pet candy or held item changes fingerprint
    p2 = parse_item_bytes(
        make_item_bytes(
            item_id="PET",
            pet_info=orjson.dumps(
                {
                    "type": "GOLDEN_DRAGON",
                    "tier": "LEGENDARY",
                    "exp": 210255385.5,
                    "candyUsed": 0,
                    "heldItem": "PET_ITEM_DWARF_TURTLE_SHELMET",
                    "skin": "GOLDEN_DRAGON_ANUBIS",
                }
            ).decode("utf-8"),
        )
    )
    assert p2.variant_fingerprint != p1.variant_fingerprint
    assert compute_pet_level(0, "COMMON") == 1
    assert compute_pet_level(30_000_000, "LEGENDARY", "ENDER_DRAGON") == 100

    assert (
        parse_item_bytes(
            make_item_bytes(item_id="ENCHANTED_BOOK", enchantments={"ultimate_wise": 5})
        ).item_id
        == "BOOK:ULTIMATE_WISE:5"
    )
    assert (
        parse_item_bytes(
            make_item_bytes(item_id="ENCHANTED_BOOK", enchantments={"sharpness": 6, "looting": 4})
        ).item_id
        == "BOOK:MIXED"
    )
    assert (
        parse_item_bytes(make_item_bytes(item_id="RUNE", runes={"MUSIC": 3})).item_id
        == "RUNE:MUSIC:3"
    )
    assert (
        parse_item_bytes(
            make_item_bytes(item_id="POTION", potion="god_potion", potion_level=1)
        ).item_id
        == "POTION:GOD_POTION:1"
    )


def test_nbt_hardening_bounds_and_dead_letter_rotation(tmp_settings) -> None:
    # Invalid Base64
    with pytest.raises(NbtParseError) as exc1:
        parse_item_bytes("not_valid_base64!!!")
    assert exc1.value.category == "INVALID_BASE64"

    # Truncated gzip
    valid_gz = base64.b64decode(make_item_bytes(item_id="HYPERION"))
    trunc_b64 = base64.b64encode(valid_gz[:-5]).decode("ascii")
    with pytest.raises(NbtParseError) as exc2:
        parse_item_bytes(trunc_b64)
    assert exc2.value.category == "CORRUPT_GZIP"

    # Compressed payload too large
    with pytest.raises(NbtParseError) as exc3:
        parse_item_bytes(make_item_bytes(item_id="HYPERION"), max_compressed_bytes=10)
    assert exc3.value.category == "COMPRESSED_TOO_LARGE"

    # Decompression bomb protection
    bomb_raw = b"\x00" * 200_000
    bomb_b64 = base64.b64encode(gzip.compress(bomb_raw)).decode("ascii")
    with pytest.raises(NbtParseError) as exc4:
        parse_item_bytes(bomb_b64, max_uncompressed_bytes=50_000)
    assert exc4.value.category == "DECOMPRESSION_BOMB"

    # Corrupt NBT inside valid gzip
    bad_nbt_b64 = base64.b64encode(gzip.compress(b"\xff\xffbadnbt")).decode("ascii")
    with pytest.raises(NbtParseError) as exc5:
        parse_item_bytes(bad_nbt_b64)
    assert exc5.value.category == "CORRUPT_NBT"

    # Dead-letter quarantine truncates inline payload and rotates files
    big_payload = "A" * 10000
    for idx in range(5):
        quarantine_nbt_error(
            tmp_settings.nbt_dead_letter_path,
            f"auc_bad_{idx}",
            big_payload,
            NbtParseError("INVALID_BASE64", "bad"),
            max_file_bytes=400,
            max_rotated_files=2,
            inline_payload_max_bytes=128,
        )
    assert tmp_settings.nbt_dead_letter_path.exists()
    rotated = list(tmp_settings.dead_letter_dir.glob("nbt_errors.jsonl.*"))
    assert len(rotated) <= 2
    first_rec = orjson.loads(
        tmp_settings.nbt_dead_letter_path.read_text(encoding="utf-8").splitlines()[0]
    )
    assert first_rec["payload_truncated"] is True
    assert len(first_rec["item_bytes_preview"]) == 128
    assert first_rec["payload_bytes"] == 10000
