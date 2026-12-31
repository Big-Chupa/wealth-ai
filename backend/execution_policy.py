"""Shared Lagos execution policy and durable operator controls."""

from __future__ import annotations

import time
from datetime import timedelta
from decimal import Decimal

import db_manager
from ntp_clock import get_wat_now

WINDOWS = (("Morning", 9, 10), ("Afternoon", 15, 16))
TARGET_DEFAULT = 50


def execution_windows(now: float | None = None) -> dict:
    local = get_wat_now(now)
    midnight = local.replace(hour=0, minute=0, second=0, microsecond=0)
    windows = [
        {"name": name, "start_ts": int((midnight + timedelta(days=day, hours=start)).timestamp()),
         "end_ts": int((midnight + timedelta(days=day, hours=end)).timestamp())}
        for day in (0, 1) for name, start, end in WINDOWS
    ]
    timestamp = local.timestamp()
    return {
        "active": next((w for w in windows if w["start_ts"] <= timestamp < w["end_ts"]), None),
        "next": next(w for w in windows if w["start_ts"] > timestamp),
    }


def same_execution_window(entry_ts: float, now: float) -> bool:
    active = execution_windows(now)["active"]
    return active is not None and active["start_ts"] <= entry_ts < active["end_ts"]


def _snapshot(db, now: float) -> dict:
    local = get_wat_now(now)
    midnight = local.replace(hour=0, minute=0, second=0, microsecond=0)
    day = midnight.date().isoformat()
    settings = dict(db.execute("SELECT k, v FROM kv WHERE k IN ('daily_profit_target', 'operator_paused', 'operator_stake')"))
    raw = db.execute(
        """SELECT orders.result, orders.profit FROM demo_test_orders AS orders
           LEFT JOIN order_settlement_clock AS clock ON clock.position_id = orders.position_id
           WHERE orders.status = 'SETTLED' AND orders.position_id IS NOT NULL
             AND length(trim(orders.position_id)) > 0
             AND COALESCE(clock.broker_settled_ts, orders.updated_ts) >= ?
             AND COALESCE(clock.broker_settled_ts, orders.updated_ts) < ?""",
        (int(midnight.timestamp()), int((midnight + timedelta(days=1)).timestamp())),
    ).fetchall()
    executed = db.execute(
        """SELECT COUNT(*) FROM demo_test_orders WHERE position_id IS NOT NULL AND length(trim(position_id)) > 0
           AND status IN ('OPEN', 'UNKNOWN', 'SETTLED') AND day = ?""", (day,),
    ).fetchone()[0]
    target = Decimal(settings.get("daily_profit_target", str(TARGET_DEFAULT)))
    if not target.is_finite() or target <= 0:
        raise ValueError("Invalid persisted daily profit target.")
    amounts = [Decimal(str(row["profit"])) for row in raw if row["profit"] is not None]
    if not all(value.is_finite() for value in amounts):
        raise ValueError("Invalid settled profit in storage.")
    pnl = sum(amounts, Decimal(0))
    settled = len(raw)
    return {
        "day": day, "target": float(target), "realised_profit": float(pnl),
        "profit_complete": len(amounts) == settled,
        "remaining": float(max(Decimal(0), target - pnl)),
        "target_reached": (bool(db.execute("SELECT 1 FROM daily_profit_stops WHERE day=?", (day,)).fetchone())
                           or len(amounts) == settled and pnl >= target),
        "paused": settings.get("operator_paused", "0") != "0",
        "stake": float(settings["operator_stake"]) if "operator_stake" in settings else None,
        "executed": executed, "settled": settled,
        "wins": sum(row["result"] == "WIN" for row in raw),
        "losses": sum(row["result"] == "LOSS" for row in raw),
        **execution_windows(now),
    }


def snapshot(now: float | None = None) -> dict:
    with db_manager._connection(read_only=True) as db:
        return _snapshot(db, time.time() if now is None else now)


def latch_target(db, now: float) -> dict:
    status = _snapshot(db, now)
    if status["target_reached"]:
        db.execute(
            "INSERT OR IGNORE INTO daily_profit_stops(day, reached_ts, profit, target) VALUES (?, ?, ?, ?)",
            (status["day"], int(now), status["realised_profit"], status["target"]),
        )
    return status


def submission_blocker(now: float | None = None) -> str | None:
    timestamp = time.time() if now is None else now
    if execution_windows(timestamp)["active"] is None:
        return "Outside the approved execution windows."
    with db_manager._connection() as db:
        db.execute("BEGIN IMMEDIATE")
        status = latch_target(db, timestamp)
    if status["paused"]:
        return "Trading is paused by the operator."
    if status["target_reached"]:
        return "Daily profit target reached."
    if not status["profit_complete"]:
        return "Settled daily profit is incomplete."
    return None


def change_setting(key: str, value: float | bool, actor: str, *, maximum_stake: float = 10) -> None:
    if key == "operator_paused":
        if type(value) is not bool:
            raise ValueError("Invalid pause state.")
        normalized = str(int(value))
    elif key in {"operator_stake", "daily_profit_target"}:
        number = Decimal(str(value))
        maximum = Decimal(str(maximum_stake)) if key == "operator_stake" else Decimal("1000000")
        if (not number.is_finite() or number < Decimal("0.01") or number > maximum
                or number != number.quantize(Decimal("0.01"))):
            raise ValueError(f"Enter a value from $0.01 to ${maximum:.2f}, with up to two decimals.")
        normalized = format(number, "f")
    else:
        raise ValueError("Unknown setting.")
    now = time.time()
    with db_manager._connection() as db:
        db.execute("BEGIN IMMEDIATE")
        if key == "daily_profit_target":
            latch_target(db, now)
        if key == "operator_paused" and value is False:
            state = latch_target(db, now)
            if db_manager._read_emergency_stop(db) or state["active"] is None or state["target_reached"] or not state["profit_complete"]:
                raise ValueError("The current execution policy blocks resume.")
        old = db.execute("SELECT v FROM kv WHERE k=?", (key,)).fetchone()
        if old is not None and old[0] == normalized:
            return
        db.execute("INSERT OR REPLACE INTO kv(k, v) VALUES (?, ?)", (key, normalized))
        db.execute(
            "INSERT INTO operator_control_audit(changed_ts, actor, setting, value) VALUES (?, ?, ?, ?)",
            (int(now), actor, key, normalized),
        )
        if key == "daily_profit_target":
            latch_target(db, now)
