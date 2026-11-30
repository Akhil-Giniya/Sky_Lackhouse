"""Tests for Auction House NBT normalizer and dead-letter quarantine."""

from __future__ import annotations

import orjson

from collector.nbt_normalizer import (
    compute_pet_level,
    parse_item_bytes,
    quarantine_nbt_error,
)
from tests.conftest import make_item_bytes


def test_parse_hyperion_and_variant_hash() -> None:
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
    assert norm.recomb == 1
    assert norm.stars == 5
    assert norm.reforge == "heroic"
    assert norm.hot_potato_count == 15
    assert norm.art_of_war_count == 1
    assert norm.skin == "HYPERION_SKIN"
    assert norm.pet_level is None
    assert orjson.loads(norm.enchants_json) == {"smite": 7, "ultimate_wither_shield": 1}
    assert orjson.loads(norm.gems_json) == {"SAPPHIRE_0": "PERFECT"}
    assert -(2**63) <= norm.variant_hash < 2**63

    # Changing star count changes variant_hash
    raw_4star = make_item_bytes(
        item_id="HYPERION",
        recomb=1,
        dungeon_item_level=4,
        modifier="heroic",
        enchantments={"smite": 7, "ultimate_wither_shield": 1},
    )
    norm_4star = parse_item_bytes(raw_4star)
    assert norm_4star.stars == 4
    assert norm_4star.variant_hash != norm.variant_hash


def test_parse_pet_book_rune_potion_and_attributes() -> None:
    pet_json = orjson.dumps(
        {
            "type": "GOLDEN_DRAGON",
            "tier": "LEGENDARY",
            "exp": 210255385.5,
            "candyUsed": 2,
            "skin": "GOLDEN_DRAGON_ANUBIS",
        }
    ).decode("utf-8")
    pet = parse_item_bytes(make_item_bytes(item_id="PET", pet_info=pet_json))
    assert pet.item_id == "PET:GOLDEN_DRAGON:LEGENDARY"
    assert pet.pet_level >= 198
    assert pet.pet_candy_used == 2
    assert pet.skin == "GOLDEN_DRAGON_ANUBIS"

    assert compute_pet_level(0, "COMMON") == 1
    assert compute_pet_level(30_000_000, "LEGENDARY", "ENDER_DRAGON") == 100

    single_book = parse_item_bytes(
        make_item_bytes(item_id="ENCHANTED_BOOK", enchantments={"ultimate_wise": 5})
    )
    assert single_book.item_id == "BOOK:ULTIMATE_WISE:5"

    mixed_book = parse_item_bytes(
        make_item_bytes(
            item_id="ENCHANTED_BOOK", enchantments={"sharpness": 6, "looting": 4}
        )
    )
    assert mixed_book.item_id == "BOOK:MIXED"

    rune = parse_item_bytes(make_item_bytes(item_id="RUNE", runes={"MUSIC": 3}))
    assert rune.item_id == "RUNE:MUSIC:3"

    potion = parse_item_bytes(
        make_item_bytes(item_id="POTION", potion="god_potion", potion_level=1)
    )
    assert potion.item_id == "POTION:GOD_POTION:1"

    crimson = parse_item_bytes(
        make_item_bytes(
            item_id="CRIMSON_CHESTPLATE",
            attributes={"veteran": 10, "vitality": 10},
        )
    )
    assert orjson.loads(crimson.attributes_json) == {"veteran": 10, "vitality": 10}


def test_unicode_escape_and_dead_letter_quarantine(tmp_settings) -> None:
    b64 = make_item_bytes(item_id="NECRON_CHESTPLATE", count=2)
    # Simulate escaped first char + dict container
    escaped = "\\u00" + f"{ord(b64[0]):02x}" + b64[1:]
    parsed = parse_item_bytes({"data": escaped})
    assert parsed.item_id == "NECRON_CHESTPLATE"
    assert parsed.item_count == 2

    bad_payload = "not_valid_base64!!!"
    try:
        parse_item_bytes(bad_payload)
        raise AssertionError("Expected parse failure")
    except Exception as exc:
        quarantine_nbt_error(
            tmp_settings.nbt_dead_letter_path, "auc_bad_1", bad_payload, exc
        )

    lines = tmp_settings.nbt_dead_letter_path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    entry = orjson.loads(lines[0])
    assert entry["auction_id"] == "auc_bad_1"
    assert entry["item_bytes"] == bad_payload

