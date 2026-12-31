"""Independent, market-data-only scheduler and client reports."""

from __future__ import annotations

import json
import logging
import os
import signal
import threading
import time
from contextlib import contextmanager

import db_manager
from engine import SignalMarketUnavailable, scan
from iqbot.mcp import MCPError, create_mcp_client
from ntp_clock import get_wat_now, next_slot_info
from telegram_bridge import TelegramBridge, TelegramDeliveryError
from training_policy import TrainingSession, training_session_at

logger = logging.getLogger(__name__)
STATE_KEY = "signal_only_scanner"
SIGNAL_KIND = "signal_only_signal"
SESSION_KIND = "signal_only_session"
NOTICE_HEADER = "SIGNAL ONLY \u2014 NO ORDER PLACED."
HEARTBEAT_STALE_SECONDS = 240


class MarketDataClient:
    """Expose only the two MCP tools required by the strategy."""

    def __init__(self, client, *, client_factory=None):
        self._client = client
        self._client_factory = client_factory
        self._clients = threading.local()
        self._clients.client = client

    def call(self, name, args=None):
        if name not in {"list_assets", "get_candles"}:
            raise ValueError("Signal scanner requested a non-market-data tool.")
        if self._client_factory is None:
            return self._client.call(name, args)
        if not hasattr(self._clients, "client"):
            self._clients.client = self._client_factory()
        return self._clients.client.call(name, args)


def require_safe_configuration() -> None:
    required = {"SIGNAL_ONLY_ENABLED": "1", "PAPER": "1", "DEMO_TEST_ENABLED": "0",
                "DISABLE_BACKGROUND_WORKERS": "1"}
    if any(os.getenv(name) != value for name, value in required.items()):
        raise RuntimeError("Signal-only scanning is disabled or required safety flags are missing.")
    if os.getenv("AUTO_TRAINING_TRADING", "0") != "0" or not db_manager.read_emergency_stop():
        raise RuntimeError("Signal-only operation requires the execution worker disabled and the emergency stop active.")


@contextmanager
def scanner_lock():
    """Hold a separate, database-scoped OS lock until the process exits."""
    path = db_manager.DB_PATH.with_name(db_manager.DB_PATH.name + ".signal-only.lock")
    with path.open("a+b") as handle:
        handle.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise RuntimeError("A signal-only scanner already holds the database lock.") from None
        yield


def set_scanner_state(state: str) -> None:
    with db_manager._connection() as db:
        db.execute("INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)",
                   (STATE_KEY, json.dumps({"state": state, "ts": int(time.time())})))


def scanner_status(now: int) -> dict:
    with db_manager._connection(read_only=True) as db:
        row = db.execute("SELECT v FROM kv WHERE k = ?", (STATE_KEY,)).fetchone()
        heartbeat = json.loads(row["v"]) if row else {}
        scheduled = db.execute("""SELECT status, reason, slot_ts, started_ts, completed_ts
                                 FROM signal_only_slots ORDER BY slot_ts DESC LIMIT 1""").fetchone()
        success = db.execute("SELECT MAX(completed_ts) FROM signal_only_slots WHERE status = 'COMPLETED'").fetchone()[0]
        failure = db.execute("""SELECT status, reason, completed_ts FROM signal_only_slots
                                WHERE status IN ('FAILED', 'BLOCKED') ORDER BY slot_ts DESC LIMIT 1""").fetchone()
        failed = db.execute("SELECT MAX(completed_ts) FROM signal_only_slots WHERE status = 'FAILED'").fetchone()[0]
        telegram = db.execute("""SELECT status, updated_ts FROM telegram_deliveries
                              WHERE kind IN (?, ?) ORDER BY updated_ts DESC LIMIT 1""",
                              (SIGNAL_KIND, SESSION_KIND)).fetchone()
    state = heartbeat.get("state", "disabled")
    heartbeat_ts = heartbeat.get("ts")
    if state == "running" and (heartbeat_ts is None or now - heartbeat_ts > HEARTBEAT_STALE_SECONDS):
        state = "stale"
    fresh = success is not None and 0 <= now - success <= 600 and (
        failure is None or failure["completed_ts"] <= success
    )
    return {
        "status": state, "heartbeat_ts": heartbeat_ts, "market_data": "verified" if fresh else "unverified",
        "last_successful_scan_ts": success, "last_failed_scan_ts": failed,
        "last_issue": dict(failure) if failure else None,
        "latest_slot": dict(scheduled) if scheduled else None,
        "telegram_delivery": dict(telegram) if telegram else None,
    }


def enroll_session(session: TrainingSession) -> None:
    with db_manager._connection() as db:
        db.execute("INSERT OR IGNORE INTO signal_only_sessions VALUES (?, ?, ?, ?)",
                   (session.key, session.name, session.start_ts, session.end_ts))


def finish_slot(slot_ts: int, status: str, reason: str) -> None:
    with db_manager._connection() as db:
        db.execute("""UPDATE signal_only_slots SET status = ?, reason = ?, completed_ts = ?
                      WHERE slot_ts = ? AND status = 'PROCESSING'""",
                   (status, reason, int(time.time()), slot_ts))


def scan_slot(slot: dict, client: MarketDataClient | None) -> None:
    slot_ts = slot["slot_ts"]
    session = training_session_at(slot_ts)
    if session is None:
        raise ValueError("Slot falls outside a configured WAT session.")
    enroll_session(session)
    with db_manager._connection() as db:
        claim = db.execute("""INSERT OR IGNORE INTO signal_only_slots
                           (slot_ts, session_key, started_ts, status, reason)
                           VALUES (?, ?, ?, 'PROCESSING', 'Evaluation pending.')""",
                           (slot_ts, session.key, int(time.time())))
        if claim.rowcount != 1:
            return
    if time.time() >= slot["entry_ts"]:
        finish_slot(slot_ts, "SKIPPED", "Worker did not reach the slot before planned entry.")
        return
    try:
        require_safe_configuration()
    except (RuntimeError, db_manager.EmergencyStopUnavailable):
        finish_slot(slot_ts, "BLOCKED", "Required execution safeguards could not be verified.")
        return
    if client is None:
        finish_slot(slot_ts, "BLOCKED", "Broker market-data credentials or endpoint are unconfigured.")
        return
    try:
        recorded = scan(slot_ts, mcp_client=client, raise_on_broker_failure=True, signal_only=True)
    except SignalMarketUnavailable as exc:
        finish_slot(slot_ts, "BLOCKED", str(exc))
    except Exception as exc:
        logger.warning("Signal-only scan failed (%s).", type(exc).__name__)
        finish_slot(slot_ts, "FAILED", "An error interrupted strategy evaluation.")
    else:
        if recorded is None:
            finish_slot(slot_ts, "COMPLETED", "No qualifying signals.")


def wat(ts: int) -> str:
    return get_wat_now(ts).strftime("%Y-%m-%d %H:%M:%S WAT")


def _alert_time(ts: int) -> str:
    time_wat = get_wat_now(ts)
    return f"{time_wat.hour % 12 or 12}:{time_wat.minute:02d} {'AM' if time_wat.hour < 12 else 'PM'} WAT"


def _alert_asset(event: dict) -> str:
    name = event["asset_name"]
    pair, separator, quote = event["pair"].partition("/")
    regions = {"AUD": "AU", "CAD": "CA", "CHF": "CH", "EUR": "EU", "GBP": "GB",
               "JPY": "JP", "NZD": "NZ", "USD": "US"}
    if not separator or pair not in regions or quote not in regions:
        return name

    def flag(code: str) -> str:
        return "".join(chr(0x1F1E6 + ord(letter) - ord("A")) for letter in regions[code])

    suffix = " (OTC)" if "OTC" in name.upper() else ""
    return f"{flag(pair)} {pair}/{quote} {flag(quote)}{suffix}"


def signal_message(event: dict) -> str:
    expiry = event["expiry_min"]
    direction = event["direction"]
    direction_icon = "🟩" if direction == "BUY" else "🟥"
    lines = [
        "🚨 NEW TRADE ENTRY!!",
        NOTICE_HEADER,
        "",
        f"📊 {_alert_asset(event)}",
        f"⏰ Expiration: {expiry} {'minute' if expiry == 1 else 'minutes'}",
        f"➡️ Entry Time: {_alert_time(event['entry_ts'])}",
        f"{'📈' if direction == 'BUY' else '📉'} Direction: {direction} {direction_icon}",
    ]
    levels = event.get("martingale_ts", [])
    if levels:
        lines.extend(["", "↪️ Martingale Levels (reference only):"])
        lines.extend(f"Level {index} → {_alert_time(ts)}" for index, ts in enumerate(levels, 1))

    labels = {
        "last_1m_candle": "Closed 1-min candle",
        "m5_trend": "M5 trend",
        "m15_trend": "M15 trend",
        "one_minute_expiry": "1-min expiry",
    }
    # The original checker awards its fourth point only for one-minute expiry.
    checks = {**event.get("checks", {}), "one_minute_expiry": expiry == 1}
    verified = [(label, checks[key]) for key, label in labels.items() if isinstance(checks.get(key), bool)]
    if verified:
        passed = sum(result for _, result in verified)
        lines.extend(["", f"🔎 Check: {passed}/{len(verified)} ({passed / len(verified):.0%})"])
        lines.append("  ".join(f"{'✔' if result else '✘'} {label}" for label, result in verified))

    ema_result = event.get("ema_confirmation")
    if ema_result and ema_result["passed"]:
        lines.append(f"EMA 9/21: confirmed ({ema_result['ema9']:.6f} / {ema_result['ema21']:.6f}, closed M1)")
    lines.extend(["", "Powered by your IQ bot 🤖 (own signal, demo)"])
    return "\n".join(lines)


def session_message(session: dict, slots: list) -> str:
    completed = sum(row["status"] == "COMPLETED" for row in slots)
    qualified = sum(row["signal_id"] is not None for row in slots)
    skipped = sum(row["status"] == "SKIPPED" for row in slots)
    blocked = sum(row["status"] == "BLOCKED" for row in slots)
    failed = sum(row["status"] == "FAILED" for row in slots)
    outcome = ("No scans completed." if not completed else
               "No qualifying signals." if not qualified else f"Qualifying signals: {qualified}.")
    details = sorted({row["reason"] for row in slots if row["status"] != "COMPLETED"})
    return (
        f"{NOTICE_HEADER}\n"
        f"WEALTH AI | {session['name'].upper()} SIGNAL SESSION\n"
        f"{wat(session['start_ts'])} to {wat(session['end_ts'])}\n"
        f"{outcome}\nCompleted scans: {completed} | Skipped: {skipped} | "
        f"Scan blocked: {blocked} | Scan failed: {failed}\n"
        + "".join(f"- {reason}\n" for reason in details) +
        "No broker orders were submitted by this scanner."
    )


def deliver(bridge: TelegramBridge, key: str, kind: str, message: str, *, expires: int | None = None) -> None:
    if expires is not None and time.time() >= expires:
        return
    if not db_manager.claim_telegram_delivery(key, kind):
        return
    try:
        bridge.verify_client_destination()
    except TelegramDeliveryError as exc:
        db_manager.finish_telegram_delivery(key, "FAILED", None, str(exc), retry_after=exc.retry_after)
        return
    if expires is not None and time.time() >= expires:
        db_manager.finish_telegram_delivery(key, "FAILED", None, "The entry window closed before delivery.")
        return
    try:
        result = bridge.send_verified_client_message(message)
    except TelegramDeliveryError as exc:
        db_manager.finish_telegram_delivery(key, "FAILED" if exc.retry_safe else "UNKNOWN",
                                            None, str(exc), retry_after=exc.retry_after)
    else:
        db_manager.finish_telegram_delivery(key, "DELIVERED", result["message_id"], None)


def send_pending(bridge: TelegramBridge, now: int, *, session_reports: bool = True) -> None:
    if not all(bridge.client_configuration().values()):
        return
    with db_manager._connection(read_only=True) as db:
        signals = db.execute("""SELECT s.payload_json FROM signal_only_slots AS slot
                              JOIN signals AS s ON s.signal_id = slot.signal_id
                              WHERE slot.status = 'COMPLETED' AND slot.slot_ts + 60 > ?
                              ORDER BY slot.slot_ts""", (now,)).fetchall()
        sessions = db.execute("""SELECT session.* FROM signal_only_sessions AS session
                               LEFT JOIN telegram_deliveries AS delivery
                               ON delivery.report_key = 'signal-only-session:' || session.session_key
                               WHERE session.end_ts <= ?
                               AND (delivery.status IS NULL OR delivery.status = 'FAILED')
                               ORDER BY session.end_ts""", (now,)).fetchall() if session_reports else []
        reports = [(session, db.execute("""SELECT status, reason, signal_id FROM signal_only_slots
                                        WHERE session_key = ?""", (session["session_key"],)).fetchall())
                   for session in sessions]
    for row in signals:
        event = json.loads(row["payload_json"])
        if event.get("signal_only") is True and event.get("paper") is True:
            deliver(bridge, f"signal-only:{event['id']}", SIGNAL_KIND, signal_message(event),
                    expires=event["entry_ts"])
    for session, slots in reports:
        if not any(row["status"] == "PROCESSING" for row in slots):
            deliver(bridge, f"signal-only-session:{session['session_key']}", SESSION_KIND,
                    session_message(session, slots))


def recover() -> None:
    with db_manager._connection() as db:
        db.execute("""UPDATE signal_only_slots SET status = 'FAILED', completed_ts = ?,
                       reason = 'Scanner process exited during evaluation.' WHERE status = 'PROCESSING'""",
                   (int(time.time()),))
        db.execute("""UPDATE telegram_deliveries SET status = 'UNKNOWN', updated_ts = ?,
                       error = 'Scanner process exited before delivery was confirmed.'
                       WHERE kind IN (?, ?) AND status = 'SENDING'""",
                   (int(time.time()), SIGNAL_KIND, SESSION_KIND))


def run(stop: threading.Event, bridge: TelegramBridge) -> None:
    recover()
    now = int(time.time())
    session = training_session_at(now)
    with db_manager._connection(read_only=True) as db:
        previous = db.execute("SELECT MAX(slot_ts) FROM signal_only_slots").fetchone()[0]
    cursor = max(previous + 60, now - 86400) if previous is not None else session.start_ts if session else now
    client = None
    try:
        while not stop.is_set():
            try:
                require_safe_configuration()
            except (RuntimeError, db_manager.EmergencyStopUnavailable):
                set_scanner_state("blocked")
                stop.wait(15)
                continue
            if client is None:
                try:
                    client = MarketDataClient(create_mcp_client(), client_factory=create_mcp_client)
                except MCPError:
                    pass
            set_scanner_state("running")
            now = int(time.time())
            session = training_session_at(now)
            if session:
                enroll_session(session)
            for _ in range(64):
                slot = next_slot_info(cursor)
                if slot["scan_start_ts"] is None or slot["scan_start_ts"] > time.time() or stop.is_set():
                    break
                scan_slot(slot, client)
                cursor = slot["entry_ts"]
                set_scanner_state("running")
            next_slot = next_slot_info(cursor)["slot_ts"]
            if not stop.is_set():
                send_pending(
                    bridge, min(int(time.time()), next_slot) if next_slot is not None else int(time.time()),
                    session_reports=os.getenv("SIGNAL_ONLY_SESSION_REPORTS", "1") == "1",
                )
            stop.wait(3)
    finally:
        set_scanner_state("stopped")


def main() -> None:
    require_safe_configuration()
    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    with scanner_lock():
        run(stop, TelegramBridge())


if __name__ == "__main__":
    main()
