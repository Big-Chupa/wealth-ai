"""Limits and WAT session boundaries for scheduled TRAINING trading."""
from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import timedelta

from ntp_clock import get_wat_now

SESSION_TARGET = 10
SESSION_MAX_ORDERS = 20
SESSION_MAX_STAKE = 100.00
MAX_ORDER_STAKE = 10.00


def training_scheduling_enabled() -> bool:
    return (
        os.getenv("AUTO_TRAINING_TRADING", "0") == "1"
        and os.getenv("PAPER", "1").strip() == "0"
        and os.getenv("DEMO_TEST_ENABLED", "0") == "0"
        and os.getenv("DISABLE_BACKGROUND_WORKERS", "1").strip() != "0"
    )


@dataclass(frozen=True)
class TrainingSession:
    key: str
    name: str
    start_ts: int
    end_ts: int


def training_session_at(timestamp: float) -> TrainingSession | None:
    wat = get_wat_now(timestamp)
    midnight = wat.replace(hour=0, minute=0, second=0, microsecond=0)
    hour = wat.hour
    if 9 <= hour < 12:
        name, hour_start, hour_end = "Morning", 9, 12
    elif 14 <= hour < 18:
        name, hour_start, hour_end = "Afternoon", 14, 18
    elif hour >= 21 or hour < 2:
        name, hour_start, hour_end = "Night", 21, 26
        if hour < 2:
            midnight -= timedelta(days=1)
    else:
        return None
    start = midnight + timedelta(hours=hour_start)
    end = midnight + timedelta(hours=hour_end)
    return TrainingSession(
        f"{start.date().isoformat()}:{name.lower()}",
        name,
        int(start.timestamp()),
        int(end.timestamp()),
    )



def execution_session_at(timestamp: float) -> TrainingSession | None:
    from execution_policy import execution_windows

    active = execution_windows(timestamp)["active"]
    if active is None:
        return None
    day = get_wat_now(timestamp).date().isoformat()
    return TrainingSession(
        f"{day}:{active['name'].lower()}:{active['start_ts']}", active["name"],
        active["start_ts"], active["end_ts"],
    )


def next_execution_slot_info(timestamp: float) -> dict:
    from execution_policy import execution_windows
    from ntp_clock import next_slot_info

    while True:
        slot = next_slot_info(timestamp)
        entry_ts = slot["entry_ts"]
        if entry_ts is None or execution_session_at(entry_ts):
            return slot
        timestamp = max(entry_ts, execution_windows(entry_ts)["next"]["start_ts"] - 60)
