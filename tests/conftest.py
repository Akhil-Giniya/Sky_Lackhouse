"""Shared test fixtures and synthetic Minecraft NBT helpers."""

from __future__ import annotations

import base64
import gzip
import io
from pathlib import Path
from typing import Any

import nbtlib
import pytest

from collector.config import Settings


def make_item_bytes(
    *,
    item_id: str,
    count: int = 1,
    recomb: int = 0,
    upgrade_level: int | None = None,
    dungeon_item_level: int | None = None,
    modifier: str | None = None,
    hot_potato_count: int = 0,
    art_of_war_count: int = 0,
    skin: str | None = None,
    enchantments: dict[str, int] | None = None,
    attributes: dict[str, int] | None = None,
    gems: dict[str, str] | None = None,
    pet_info: str | None = None,
    runes: dict[str, int] | None = None,
    potion: str | None = None,
    potion_level: int | None = None,
) -> str:
    """Build a valid Hypixel-style Base64(Gzip(NBT)) item_bytes string."""
    extra_fields: dict[str, Any] = {"id": nbtlib.String(item_id)}
    if recomb:
        extra_fields["rarity_upgrades"] = nbtlib.Int(recomb)
    if upgrade_level is not None:
        extra_fields["upgrade_level"] = nbtlib.Int(upgrade_level)
    if dungeon_item_level is not None:
        extra_fields["dungeon_item_level"] = nbtlib.Int(dungeon_item_level)
    if modifier is not None:
        extra_fields["modifier"] = nbtlib.String(modifier)
    if hot_potato_count:
        extra_fields["hot_potato_count"] = nbtlib.Int(hot_potato_count)
    if art_of_war_count:
        extra_fields["art_of_war_count"] = nbtlib.Int(art_of_war_count)
    if skin is not None:
        extra_fields["skin"] = nbtlib.String(skin)
    if enchantments:
        extra_fields["enchantments"] = nbtlib.Compound(
            {k: nbtlib.Int(v) for k, v in enchantments.items()}
        )
    if attributes:
        extra_fields["attributes"] = nbtlib.Compound(
            {k: nbtlib.Int(v) for k, v in attributes.items()}
        )
    if gems:
        extra_fields["gems"] = nbtlib.Compound(
            {k: nbtlib.String(v) for k, v in gems.items()}
        )
    if pet_info is not None:
        extra_fields["petInfo"] = nbtlib.String(pet_info)
    if runes:
        extra_fields["runes"] = nbtlib.Compound(
            {k: nbtlib.Int(v) for k, v in runes.items()}
        )
    if potion is not None:
        extra_fields["potion"] = nbtlib.String(potion)
    if potion_level is not None:
        extra_fields["potion_level"] = nbtlib.Int(potion_level)

    root = nbtlib.File(
        {
            "i": nbtlib.List[nbtlib.Compound](
                [
                    nbtlib.Compound(
                        {
                            "Count": nbtlib.Byte(count),
                            "tag": nbtlib.Compound(
                                {"ExtraAttributes": nbtlib.Compound(extra_fields)}
                            ),
                        }
                    )
                ]
            )
        }
    )
    buf = io.BytesIO()
    root.write(buf)
    gz = gzip.compress(buf.getvalue())
    return base64.b64encode(gz).decode("ascii")


@pytest.fixture
def tmp_settings(tmp_path: Path) -> Settings:
    ext_dir = Path(__file__).resolve().parent.parent / ".duckdb_extensions"
    return Settings(
        data_dir=tmp_path / "data",
        hypixel_api_key="test-api-key-123",
        duckdb_extension_dir=ext_dir if ext_dir.exists() else None,
        backoff_schedule_sec=(0.01, 0.02),
    )

