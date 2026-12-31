"""Send client TRAINING notifications from durable records, outside execution."""

from __future__ import annotations

import json
import logging
import threading
import time
from contextlib import closing
from dataclasses import dataclass

import db_manager
from follower_runner import CONTROL_STATE, signal_has_required_checks
from ntp_clock import get_wat_now
from telegram_bridge import TelegramBridge, TelegramDeliveryError


logger = logging.getLogger(__name__)
DELIVERY_KIND = "training_notification"
HISTORY_SECONDS = 86400


@dataclass(frozen=True)
class Notice:
    key: str
    text: str
    expires_at: int | None = None


def _tracking_start(now: int) -> int:
    key = "training_notification_tracking_started_ts"
    with closing(db_manager.get_connection()) as connection, connection:
        connection.execute("INSERT OR IGNORE INTO kv VALUES (?, ?)", (key, str(now)))
        return int(connection.execute("SELECT v FROM kv WHERE k = ?", (key,)).fetchone()[0])


def _slot_time(timestamp: int) -> str:
    return get_wat_now(timestamp).strftime("%Y-%m-%d %H:%M WAT")


def _signal_window_available(expires_at: int) -> bool:
    try:
        return expires_at > time.time() and not CONTROL_STATE.is_halted() and not db_manager.read_emergency_stop()
    except db_manager.EmergencyStopUnavailable:
        return False


def _signal_label(signal: dict) -> str | None:
    if signal.get("paper") is not False or signal.get("direction") not in {"BUY", "SELL"}:
        return None
    pair = signal.get("pair")
    if not isinstance(pair, str) or not pair:
        return None
    return f"{pair} {signal['direction']}"


def _pending_notices(now: int, tracking_start: int) -> list[Notice]:
    since = max(tracking_start, now - HISTORY_SECONDS)
    notices: list[Notice] = []
    with closing(db_manager.get_connection(read_only=True)) as connection:
        signals = connection.execute(
            """SELECT s.signal_id, s.payload_json, slot.entry_ts
               FROM training_slot_outcomes AS slot JOIN signals AS s ON s.slot_ts = slot.slot_ts
               WHERE slot.started_ts >= ? AND slot.entry_ts > ? AND slot.status = 'PROCESSING'
               ORDER BY slot.entry_ts""",
            (since, now),
        ).fetchall()
        orders = connection.execute(
            """SELECT o.signal_id, o.level, o.status, o.position_id, o.result, o.profit, s.payload_json
               FROM training_session_runs AS run JOIN demo_test_orders AS o ON o.signal_id = run.signal_id
               JOIN signals AS s ON s.signal_id = o.signal_id
               WHERE o.updated_ts >= ? AND o.status IN ('OPEN', 'SETTLED', 'UNKNOWN')
               ORDER BY o.updated_ts""",
            (since,),
        ).fetchall()
        alerts = connection.execute(
            """SELECT session_key, slot_ts, reason_code FROM training_slot_outcomes
               WHERE completed_ts >= ? AND status = 'FAILED' AND reason_code <> 'execution_unresolved'
               ORDER BY completed_ts""",
            (since,),
        ).fetchall()
        deliveries = {
            row["report_key"]: row for row in connection.execute(
                """SELECT report_key, status, attempts, updated_ts FROM telegram_deliveries
                   WHERE kind = ? AND updated_ts >= ?""",
                (DELIVERY_KIND, since),
            )
        }
    for row in signals:
        signal = json.loads(row["payload_json"])
        label = _signal_label(signal)
        expiry = signal.get("expiry_min")
        if label and expiry in (1, 2) and signal_has_required_checks(signal):
            notices.append(Notice(
                f"training-signal:{row['signal_id']}",
                f"WEALTH AI | TRAINING SIGNAL\n{label} · {expiry} min expiry\nPlanned entry {_slot_time(row['entry_ts'])}",
                row["entry_ts"],
            ))
    for row in orders:
        label = _signal_label(json.loads(row["payload_json"]))
        if not label:
            continue
        state = row["status"]
        if state == "UNKNOWN":
            text = f"{label} · Broker outcome unconfirmed. Reconcile this order before any retry."
        elif not row["position_id"]:
            continue
        elif state == "OPEN":
            text = f"{label} · Broker confirmed submission. Settlement pending."
        elif row["result"] in {"WIN", "LOSS", "EQUAL"}:
            profit = f" · P/L {row['profit']:+.2f}" if row["profit"] is not None else ""
            text = f"{label} · Broker-confirmed settlement: {row['result']}{profit}"
        else:
            continue
        notices.append(Notice(f"training-order:{row['signal_id']}:{row['level']}:{state}",
                              f"WEALTH AI | TRAINING ORDER\n{text}"))
    for row in alerts:
        reason = row["reason_code"].replace("_", " ")
        notices.append(Notice(
            f"training-alert:{row['session_key']}:{row['reason_code']}",
            f"WEALTH AI | TRAINING ALERT\nScheduled slot {_slot_time(row['slot_ts'])} · {reason}. "
            "See slot history for details.",
        ))

    pending = {}
    for notice in notices:
        last = deliveries.get(notice.key)
        if last is None or (
            last["status"] == "FAILED"
            and last["attempts"] < db_manager.TRAINING_REPORT_MAX_ATTEMPTS
            and last["updated_ts"] <= now - db_manager.TRAINING_REPORT_RETRY_SECONDS
        ):
            pending.setdefault(notice.key, notice)
    return list(pending.values())


def send_pending_notices(bridge: TelegramBridge, stop: threading.Event, now: int, tracking_start: int) -> None:
    for notice in _pending_notices(now, tracking_start):
        if stop.is_set():
            break
        if notice.expires_at is not None and not _signal_window_available(notice.expires_at):
            continue
        if not db_manager.claim_telegram_delivery(notice.key, DELIVERY_KIND):
            continue
        try:
            bridge.verify_client_destination()
        except TelegramDeliveryError as exc:
            db_manager.finish_telegram_delivery(notice.key, "FAILED", None, str(exc), retry_after=exc.retry_after)
            return
        if stop.is_set() or (notice.expires_at is not None and not _signal_window_available(notice.expires_at)):
            db_manager.finish_telegram_delivery(notice.key, "FAILED", None, "Notification was halted or expired before sending.")
            continue
        try:
            result = bridge.send_verified_client_message(notice.text)
        except TelegramDeliveryError as exc:
            state = "FAILED" if exc.retry_safe else "UNKNOWN"
            db_manager.finish_telegram_delivery(notice.key, state, None, str(exc), retry_after=exc.retry_after)
            return
        else:
            db_manager.finish_telegram_delivery(notice.key, "DELIVERED", result["message_id"], None)
            return


def run_training_notifications(stop: threading.Event, bridge: TelegramBridge) -> None:
    tracking_start = None
    while not stop.is_set():
        try:
            now = int(time.time())
            if tracking_start is None:
                tracking_start = _tracking_start(now)
            send_pending_notices(bridge, stop, now, tracking_start)
        except Exception as exc:
            logger.error("TRAINING notification tick failed (%s).", type(exc).__name__)
        stop.wait(3)
