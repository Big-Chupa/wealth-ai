"""Publish a credential-free view of the Deriv journal outside the entry loop."""

from contextlib import contextmanager
import json
from threading import Event, Thread
import time

import httpx


def snapshot(journal, heartbeat, phase, next_entry):
    with journal.read() as db:
        db.execute("BEGIN")
        slot = db.execute("""SELECT entry AS entry_ts, status,
                             CASE mode WHEN 'smoke' THEN 'test' ELSE 'strategy' END AS source
                             FROM slots WHERE mode IN ('run','smoke') ORDER BY entry DESC, rowid DESC LIMIT 1""").fetchone()
        trades = db.execute("""SELECT o.entry AS entry_ts, o.symbol, o.direction, o.expiry AS expiry_seconds,
                               o.stake AS stake_cents, o.profit AS profit_cents,
                               CASE WHEN EXISTS (SELECT 1 FROM slots s WHERE s.entry=o.entry AND s.mode='smoke'
                                                 AND s.status='SUBMITTED') THEN 'test' ELSE 'strategy' END AS source
                               FROM orders o WHERE o.status='SETTLED' AND o.contract > 0 AND o.profit IS NOT NULL
                               ORDER BY o.entry DESC LIMIT 25""").fetchall()
        outstanding = db.execute("SELECT COUNT(*) FROM orders WHERE status IN ('OPEN','PENDING','UNKNOWN')").fetchone()[0]
        return {"account_mode": "DEMO", "currency": "USD", "heartbeat_ts": heartbeat, "phase": phase,
                "emergency_stopped": journal.stopped(db), "next_entry_ts": next_entry,
                "last_slot": dict(slot) if slot else None, "unresolved_orders": outstanding,
                "settled_trades": [dict(row) for row in trades]}


@contextmanager
def publish_dashboard(config_path, journal, next_slot):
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
                    data = snapshot(journal, observed, phase, next_slot(time.time())["entry_ts"])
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
