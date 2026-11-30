"""Deterministic SkyBlock Calendar generator anchored to SkyBlock Epoch 1560275700 UTC."""

from __future__ import annotations

from dataclasses import dataclass

from .config import SKYBLOCK_EPOCH_UTC

SB_HOUR_SEC = 50
SB_DAY_SEC = 1200  # 20 real minutes
SB_MONTH_DAYS = 31
SB_MONTH_SEC = SB_DAY_SEC * SB_MONTH_DAYS  # 37,200 seconds
SB_MONTHS_PER_YEAR = 12
SB_YEAR_SEC = SB_MONTH_SEC * SB_MONTHS_PER_YEAR  # 446,400 seconds (124 real hours)

SB_MONTH_NAMES: tuple[str, ...] = (
    "Early Spring",
    "Spring",
    "Late Spring",
    "Early Summer",
    "Summer",
    "Late Summer",
    "Early Autumn",
    "Autumn",
    "Late Autumn",
    "Early Winter",
    "Winter",
    "Late Winter",
)


@dataclass(frozen=True)
class SkyBlockDate:
    """Instant in the SkyBlock calendar."""

    year: int
    month_index: int  # 0..11
    month_name: str
    day: int  # 1..31
    hour: int  # 0..23


@dataclass(frozen=True)
class CalendarEvent:
    """Deterministic recurring SkyBlock event window."""

    event_id: str
    event_start_ts: int
    event_end_ts: int
    title: str
    metadata: dict[str, object]


def skyblock_date_at(unix_ts: int) -> SkyBlockDate:
    """Convert UTC unix timestamp to SkyBlock Year/Month/Day/Hour."""
    elapsed = max(0, unix_ts - SKYBLOCK_EPOCH_UTC)
    year = elapsed // SB_YEAR_SEC + 1
    rem_year = elapsed % SB_YEAR_SEC
    month_idx = rem_year // SB_MONTH_SEC
    rem_month = rem_year % SB_MONTH_SEC
    day = rem_month // SB_DAY_SEC + 1
    rem_day = rem_month % SB_DAY_SEC
    hour = rem_day // SB_HOUR_SEC
    return SkyBlockDate(
        year=int(year),
        month_index=int(month_idx),
        month_name=SB_MONTH_NAMES[int(month_idx)],
        day=int(day),
        hour=int(hour),
    )


def sb_timestamp(year: int, month_index: int, day: int, hour: int = 0) -> int:
    """Convert a SkyBlock date (1-indexed year and day, 0-indexed month) to UTC epoch seconds."""
    return (
        SKYBLOCK_EPOCH_UTC
        + (year - 1) * SB_YEAR_SEC
        + month_index * SB_MONTH_SEC
        + (day - 1) * SB_DAY_SEC
        + hour * SB_HOUR_SEC
    )


def generate_calendar_events(
    now_ts: int,
    *,
    lookback_sec: int = 3600,
    lookahead_sec: int = 86400,
) -> list[CalendarEvent]:
    """Generate active and upcoming recurring SkyBlock events within [now-lookback, now+lookahead]."""
    win_start = max(SKYBLOCK_EPOCH_UTC, now_ts - lookback_sec)
    win_end = now_ts + lookahead_sec
    events: list[CalendarEvent] = []

    # 1. Dark Auction: every 3 SB days (3600s) starting at SKYBLOCK_EPOCH_UTC, ~5 min duration.
    da_period = 3 * SB_DAY_SEC
    da_idx_start = max(0, (win_start - SKYBLOCK_EPOCH_UTC) // da_period)
    da_idx_end = (win_end - SKYBLOCK_EPOCH_UTC) // da_period
    for idx in range(da_idx_start, da_idx_end + 1):
        start_ts = SKYBLOCK_EPOCH_UTC + idx * da_period
        end_ts = start_ts + 300
        if end_ts >= win_start and start_ts <= win_end:
            sb = skyblock_date_at(start_ts)
            events.append(
                CalendarEvent(
                    event_id=f"CALENDAR:DARK_AUCTION:{start_ts}",
                    event_start_ts=start_ts,
                    event_end_ts=end_ts,
                    title="Dark Auction",
                    metadata={
                        "category": "DARK_AUCTION",
                        "sb_year": sb.year,
                        "sb_month": sb.month_name,
                        "sb_day": sb.day,
                    },
                )
            )

    # 2. Jacob's Farming Contest: every 3 SB days (3600s), offset +1 SB day (+1200s), lasts 1 SB day.
    jacob_offset = SKYBLOCK_EPOCH_UTC + SB_DAY_SEC
    if win_end >= jacob_offset:
        j_idx_start = max(0, (win_start - jacob_offset) // da_period)
        j_idx_end = (win_end - jacob_offset) // da_period
        for idx in range(j_idx_start, j_idx_end + 1):
            start_ts = jacob_offset + idx * da_period
            end_ts = start_ts + SB_DAY_SEC
            if end_ts >= win_start and start_ts <= win_end:
                sb = skyblock_date_at(start_ts)
                events.append(
                    CalendarEvent(
                        event_id=f"CALENDAR:JACOB_CONTEST:{start_ts}",
                        event_start_ts=start_ts,
                        event_end_ts=end_ts,
                        title="Jacob's Farming Contest",
                        metadata={
                            "category": "JACOB_CONTEST",
                            "sb_year": sb.year,
                            "sb_month": sb.month_name,
                            "sb_day": sb.day,
                        },
                    )
                )

    # 3. Annual / semi-annual SkyBlock events across spanned SkyBlock years
    first_year = skyblock_date_at(win_start).year
    last_year = skyblock_date_at(win_end).year
    for sb_year in range(first_year, last_year + 1):
        annual_specs = [
            ("TRAVELING_ZOO_SUMMER", "Traveling Zoo", 3, 1, 3),
            ("SPOOKY_FESTIVAL", "Spooky Festival", 8, 29, 3),
            ("TRAVELING_ZOO_WINTER", "Traveling Zoo", 9, 1, 3),
            ("SEASON_OF_JERRY", "Season of Jerry", 11, 24, 3),
            ("NEW_YEAR_CELEBRATION", "New Year Celebration", 11, 29, 3),
            ("JERRYS_WORKSHOP", "Jerry's Workshop", 11, 1, 31),
        ]
        for slug, title, month_idx, start_day, duration_days in annual_specs:
            start_ts = sb_timestamp(sb_year, month_idx, start_day)
            end_ts = start_ts + duration_days * SB_DAY_SEC
            if end_ts >= win_start and start_ts <= win_end:
                events.append(
                    CalendarEvent(
                        event_id=f"CALENDAR:{slug}:Y{sb_year}:{start_ts}",
                        event_start_ts=start_ts,
                        event_end_ts=end_ts,
                        title=title,
                        metadata={
                            "category": slug,
                            "sb_year": sb_year,
                            "sb_month": SB_MONTH_NAMES[month_idx],
                            "start_day": start_day,
                            "duration_days": duration_days,
                        },
                    )
                )

    events.sort(key=lambda ev: (ev.event_start_ts, ev.event_id))
    return events

