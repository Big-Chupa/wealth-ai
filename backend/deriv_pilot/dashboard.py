"""Publish a credential-free view of the Deriv journal outside the entry loop."""

from contextlib import contextmanager
from datetime import timedelta
import json
from threading import Event, Thread
import time

import httpx

from ntp_clock import get_wat_now
from training_policy import MAX_ORDER_STAKE, SESSION_MAX_ORDERS, SESSION_MAX_STAKE
from .journal import DAILY_TARGET_CENTS


def closed_session(db, now, hours):
    local = get_wat_now(now)
    starts = [local.replace(hour=hour, minute=0, second=0, microsecond=0) - timedelta(days=day)
              for day in (0, 1) for hour in hours]
    # Give the last 120-second entry time to settle before publishing its session.
    start = max(item for item in starts if item + timedelta(hours=1, minutes=2) <= local)
    start_ts = int(start.timestamp())
    end_ts = start_ts + 3600
    outcomes = dict(db.execute("""SELECT status,COUNT(*) FROM slots WHERE mode='run'
                                  AND entry>=? AND entry<? GROUP BY status""", (start_ts, end_ts)))
    orders = db.execute("""SELECT o.status,o.stake,o.profit,o.contract,EXISTS
                (SELECT 1 FROM slots s WHERE s.mode='smoke' AND s.entry=o.entry) AS is_test
                FROM orders o WHERE o.entry>=? AND o.entry<?""", (start_ts, end_ts)).fetchall()
    strategy = [order for order in orders if not order["is_test"]]
    settled = [order for order in strategy if order["status"] == "SETTLED" and order["contract"] and order["profit"] is not None]
    return {"start_ts": start_ts, "end_ts": end_ts, "recorded_slots": sum(outcomes.values()),
            "no_signal": outcomes.get("NO_SIGNAL", 0), "blocked": outcomes.get("BLOCKED", 0),
            "failed": outcomes.get("FAILED", 0), "interrupted": outcomes.get("INTERRUPTED", 0) + outcomes.get("PROCESSING", 0),
            "confirmed_orders": sum(bool(o["contract"]) for o in strategy),
            "unresolved": sum(o["status"] in {"PENDING", "UNKNOWN", "OPEN"} for o in strategy),
            "confirmed_stake_cents": sum(o["stake"] for o in strategy if o["contract"]),
            "settled_profit_cents": sum(o["profit"] for o in settled),
            "wins": sum(o["profit"] > 0 for o in settled), "losses": sum(o["profit"] < 0 for o in settled),
            "break_even": sum(o["profit"] == 0 for o in settled),
            "tests_excluded": sum(o["is_test"] for o in orders)}


def snapshot(journal, heartbeat, phase, next_entry, *, settings=None):
    with journal.read() as db:
        db.execute("BEGIN")
        slots = db.execute("""SELECT entry AS entry_ts, status, symbol, direction,
                             CASE mode WHEN 'smoke' THEN 'test' ELSE 'strategy' END AS source
                             FROM slots WHERE mode IN ('run','smoke') ORDER BY entry DESC, rowid DESC LIMIT 25""").fetchall()
        trades = db.execute("""SELECT o.entry AS entry_ts, o.symbol, o.direction, o.expiry AS expiry_seconds,
                               o.stake AS stake_cents, o.profit AS profit_cents,
                               CASE WHEN EXISTS (SELECT 1 FROM slots s WHERE s.entry=o.entry AND s.mode='smoke'
                                                 AND s.status='SUBMITTED') THEN 'test' ELSE 'strategy' END AS source
                               FROM orders o WHERE o.status='SETTLED' AND o.contract > 0 AND o.profit IS NOT NULL
                               ORDER BY o.entry DESC LIMIT 25""").fetchall()
        outstanding = db.execute("SELECT COUNT(*) FROM orders WHERE status IN ('OPEN','PENDING','UNKNOWN')").fetchone()[0]
        result = {"account_mode": "DEMO", "currency": "USD", "heartbeat_ts": heartbeat, "phase": phase,
                  "emergency_stopped": journal.stopped(db), "next_entry_ts": next_entry,
                  "last_slot": dict(slots[0]) if slots else None, "unresolved_orders": outstanding,
                  "settled_trades": [dict(row) for row in trades], "recent_slots": [dict(row) for row in slots]}
        if settings is not None:
            expiry, stake, hours = settings
            result["risk"] = {"stake_cents": stake, "expiry_seconds": expiry, "window_start_hours": list(hours),
                              "max_order_stake_cents": round(100 * MAX_ORDER_STAKE),
                              "max_session_stake_cents": round(100 * SESSION_MAX_STAKE),
                              "max_session_orders": SESSION_MAX_ORDERS, "daily_target_cents": DAILY_TARGET_CENTS}
            result["last_closed_session"] = closed_session(db, heartbeat, hours)
        return result


@contextmanager
def publish_dashboard(config_path, journal, next_slot, *, settings=None):
    if config_path is None or not config_path.is_file():
        yield None
        return
    try:
        config = json.loads(config_path.read_text(encoding="utf-8"))
        url = httpx.URL(config["url"])
        token = config["token"]
        if (url.scheme != "https" or not url.host or url.userinfo or url.query or url.fragment
                or url.path != "/api/deriv/snapshot" or not isinstance(token, str) or len(token) < 32):
            raise ValueError("Invalid Deriv dashboard settings.")
    except (OSError, KeyError, TypeError, ValueError, httpx.InvalidURL):
        print("Deriv dashboard publisher configuration could not be loaded.", flush=True)
        yield None
        return

    worker_state = (int(time.time()), "waiting")
    finished = Event()

    def heartbeat(phase):
        nonlocal worker_state
        worker_state = (int(time.time()), phase)

    def publish():
        failed = False
        with httpx.Client(timeout=5, follow_redirects=False) as client:
            while not finished.is_set():
                observed, phase = worker_state
                try:
                    data = snapshot(journal, observed, phase, next_slot(time.time())["entry_ts"], settings=settings)
                    response = client.post(url, headers={"Authorization": f"Bearer {token}"}, json=data)
                    response.raise_for_status()
                except Exception:
                    if not failed:
                        print("Deriv dashboard snapshot delivery failed. The publisher will retry.", flush=True)
                    failed = True
                else:
                    if failed:
                        print("Deriv dashboard snapshot delivery recovered.", flush=True)
                    failed = False
                finished.wait(20)

    thread = Thread(target=publish, name="deriv-dashboard-publisher", daemon=True)
    thread.start()
    try:
        yield heartbeat
    finally:
        finished.set()
