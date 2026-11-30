"""Tests for Auction House v3 NBT normalizer, mixed-rune identity, pet cleanliness, and bounds."""

from __future__ import annotations

import base64
import gzip

import orjson
import pytest

from collector.nbt_normalizer import (
    VARIANT_SCHEMA_VERSION,
    NbtParseError,
    compute_pet_level,
    parse_item_bytes,
    prune_dead_letter_files,
    quarantine_nbt_error,
)
from tests.conftest import make_item_bytes


def test_parse_hyperion_v3_fields_and_clean_check() -> None:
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
    assert norm.variant_schema_version == VARIANT_SCHEMA_VERSION == 3
    assert len(norm.variant_fingerprint) == 64
    assert norm.recomb == 1
    assert norm.stars == 5
    assert norm.reforge == "heroic"
    assert norm.hot_potato_count == 15
    assert norm.art_of_war_count == 1
    assert norm.skin == "HYPERION_SKIN"
    assert not norm.is_clean_variant
    assert orjson.loads(norm.enchants_json) == {"smite": 7, "ultimate_wither_shield": 1}
    assert orjson.loads(norm.gems_json) == {"SAPPHIRE_0": "PERFECT"}
    assert -(2**63) <= norm.variant_hash < 2**63

    clean = parse_item_bytes(make_item_bytes(item_id="HYPERION"))
    assert clean.is_clean_variant


def test_mixed_runes_have_distinct_v3_fingerprints_and_persisted_json() -> None:
    rune_a = parse_item_bytes(
        make_item_bytes(item_id="RUNE", runes={"MUSIC": 3, "SPIRIT": 1})
    )
    rune_b = parse_item_bytes(
        make_item_bytes(item_id="RUNE", runes={"MUSIC": 3, "ICE": 2})
    )
    assert rune_a.item_id == "RUNE:MIXED"
    assert rune_b.item_id == "RUNE:MIXED"
    assert rune_a.runes_json is not None and rune_b.runes_json is not None
    assert rune_a.variant_fingerprint != rune_b.variant_fingerprint
    assert rune_a.is_clean_variant


def test_pet_cleanliness_distinguishes_levels() -> None:
    lv1_pet = parse_item_bytes(
        make_item_bytes(
            item_id="PET",
            pet_info=orjson.dumps(
                {"type": "GOLDEN_DRAGON", "tier": "LEGENDARY", "exp": 0.0, "candyUsed": 0}
            ).decode("utf-8"),
        )
    )
    lv100_pet = parse_item_bytes(
        make_item_bytes(
            item_id="PET",
            pet_info=orjson.dumps(
                {"type": "GOLDEN_DRAGON", "tier": "LEGENDARY", "exp": 30_000_000.0, "candyUsed": 0}
            ).decode("utf-8"),
        )
    )
    lv1_candied = parse_item_bytes(
        make_item_bytes(
            item_id="PET",
            pet_info=orjson.dumps(
                {"type": "GOLDEN_DRAGON", "tier": "LEGENDARY", "exp": 0.0, "candyUsed": 3}
            ).decode("utf-8"),
        )
    )
    assert lv1_pet.pet_level == 1
    assert lv1_pet.is_clean_variant is True
    assert lv100_pet.pet_level == 102
    assert lv100_pet.is_clean_variant is False
    assert lv1_candied.is_clean_variant is False


def test_variant_fingerprint_differential_matrix() -> None:
    base = parse_item_bytes(
        make_item_bytes(
            item_id="HYPERION", recomb=1, upgrade_level=5, modifier="heroic",
            hot_potato_count=10, art_of_war_count=0,
            enchantments={"smite": 7, "looting": 4}, gems={"SAPPHIRE_0": "FINE"},
        )
    )
    same = parse_item_bytes(
        make_item_bytes(
            item_id="HYPERION", recomb=1, upgrade_level=5, modifier="heroic",
            hot_potato_count=10, art_of_war_count=0,
            enchantments={"looting": 4, "smite": 7}, gems={"SAPPHIRE_0": "FINE"},
        )
    )
    assert same.variant_fingerprint == base.variant_fingerprint

    for raw in (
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
    ):
        assert parse_item_bytes(raw).variant_fingerprint != base.variant_fingerprint
    assert compute_pet_level(0, "COMMON") == 1


def test_nbt_preflight_bounds_ranges_and_dead_letter_retention(tmp_settings) -> None:
    # Preflight Base64 length rejection before decoding
    with pytest.raises(NbtParseError) as exc_b64:
        parse_item_bytes("A" * 5000, max_compressed_bytes=128)
    assert exc_b64.value.category == "BASE64_TOO_LARGE"

    # Numeric range validation
    with pytest.raises(NbtParseError) as exc_rng:
        parse_item_bytes(make_item_bytes(item_id="HYPERION", upgrade_level=99))
    assert exc_rng.value.category == "INVALID_RANGE"

    # Decompression bomb protection
    bomb_b64 = base64.b64encode(gzip.compress(b"\x00" * 200_000)).decode("ascii")
    with pytest.raises(NbtParseError) as exc_bomb:
        parse_item_bytes(bomb_b64, max_uncompressed_bytes=50_000)
    assert exc_bomb.value.category == "DECOMPRESSION_BOMB"

    # Active dead-letter file retention pruning
    quarantine_nbt_error(
        tmp_settings.nbt_dead_letter_path,
        "auc_old",
        "bad",
        NbtParseError("INVALID_BASE64", "bad"),
    )
    dropped = prune_dead_letter_files(
        tmp_settings.nbt_dead_letter_path,
        retention_days=30,
        now_ts=9_999_999_999,
    )
    assert dropped == 1
    assert tmp_settings.nbt_dead_letter_path.read_text(encoding="utf-8") == ""
