"""One TRAINING order per qualifying strategy slot, with session reports."""
from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Callable

import db_manager
from follower_runner import (
    CONTROL_STATE,
    MAX_ENTRY_LATENESS_SECONDS,
    MAX_ENTRY_LEAD_SECONDS,
    execute_signal_follower,
    signal_entry_window_open,
    signal_has_required_checks,
)
from ntp_clock import get_last_ntp_check, get_wat_now
from execution_policy import submission_blocker
from training_policy import execution_session_at, next_execution_slot_info as next_slot_info
from telegram_bridge import TelegramBridge, TelegramDeliveryError
from training_worker_status import TRAINING_WORKER_HEARTBEAT, TrainingWorkerHeartbeat
from training_policy import (
    SESSION_MAX_ORDERS,
    SESSION_MAX_STAKE,
    SESSION_TARGET,
    TrainingSession,
    training_scheduling_enabled,
    training_session_at,
)

logger = logging.getLogger(__name__)


def _report_order_line(order: dict) -> str:
    try:
        placed = datetime.fromisoformat(order["placed"])
        when = get_wat_now(placed.timestamp()).strftime("%I:%M %p").lstrip("0") if placed.tzinfo else "Time unavailable"
    except (TypeError, ValueError, OverflowError, OSError):
        when = "Time unavailable"
    if order["status"] == "SETTLED":
        marker, outcome = {"WIN": ("✅", ""), "LOSS": ("❌", " · Loss"),
                           "EQUAL": ("➖", " · Tie")}.get(order["result"], ("⚠️", " · Result unavailable"))
    else:
        marker, outcome = "⏳", " · Pending settlement"
    level = "Entry" if order["level"] == 0 else f"Level {order['level']}"
    pair = order["pair"] or "Unknown pair"
    direction = order["direction"] if order["direction"] in {"BUY", "SELL"} else "Unknown direction"
    return f"{marker} {when} {pair} {direction} — {level}{outcome}"


def _send_session_reports(bridge: TelegramBridge, now: int, *, closed_through: int | None = None,
                          heartbeat: TrainingWorkerHeartbeat = TRAINING_WORKER_HEARTBEAT) -> None:
    for session in db_manager.unreported_training_sessions(now, closed_through=closed_through):
        usage = db_manager.get_training_session_usage(session.key)
        orders = db_manager.get_training_session_report_orders(session.key)
        slots = db_manager.get_training_session_slot_report(session.key)
        key = f"training-session:{session.key}"
        start = get_wat_now(session.start_ts).strftime("%Y-%m-%d %H:%M")
        end = get_wat_now(session.end_ts).strftime("%Y-%m-%d %H:%M")
        confirmed = usage["confirmed_orders"]
        shortfall = max(0, SESSION_TARGET - confirmed)
        settled_pnl = usage["settled_profit_loss"]
        pnl_text = f"${settled_pnl:+.2f}" if settled_pnl is not None else "Unavailable"
        order_lines = "\n".join(map(_report_order_line, orders)) or "No broker-confirmed orders."
        decided = usage["wins"] + usage["losses"]
        win_rate = f"{usage['wins'] / decided:.1%}" if decided else "N/A"
        settled = sum(order["status"] == "SETTLED" for order in orders)
        available = max(0.0, SESSION_MAX_STAKE - usage["reserved_stake"])
        worker = heartbeat.snapshot(enabled=training_scheduling_enabled())
        status = "Closed · unresolved orders" if usage["unresolved"] else "Closed"
        reasons = "\n".join(f"• {count} × {reason[:120]}" for count, reason in slots["reasons"][:8])
        if len(slots["reasons"]) > 8:
            reasons += "\n• Additional reasons are in the slot history."
        signal_metrics = (
            f"Detected: {slots['detected']} | Qualified: {slots['qualified']} | "
            f"Rejected: {slots['detected'] - slots['qualified']} (from {slots['scans_with_metrics']} measured scans)"
            if slots["scans_with_metrics"] or (slots["metrics_available"] and not confirmed)
            else "Detailed signal metrics unavailable for this session"
        )
        rejected = ", ".join(f"{count} × {reason}" for reason, count in slots["rejections"])
        text = (
            f"WEALTH AI | {session.name.upper()} TRAINING SESSION\n"
            f"{start} to {end} WAT\n"
            "IQ Option TRAINING · Trade times in WAT\n\n"
            f"{order_lines}\n\n"
            f"Wins {usage['wins']} ✅ | Losses {usage['losses']} ❌ | Win rate {win_rate} (settled wins/losses)\n"
            f"{signal_metrics}\n"
            f"Recorded slot selections: {slots['recorded_signals']}\n"
            + (f"Rejections: {rejected}\n" if rejected else "") +
            f"Broker-confirmed submissions: {confirmed} | Broker-confirmed settled: {settled}\n"
            f"Trade target: {SESSION_TARGET} | Target shortfall: {shortfall}\n"
            f"Reserved order slots: {usage['reservations']} / {SESSION_MAX_ORDERS}\n"
            f"Stake charged to budget: ${usage['reserved_stake']:.2f} | Remaining: ${available:.2f}\n"
            f"Ties: {usage['ties']}\n"
            f"Unresolved: {usage['unresolved']} | Blocked reservations: {usage['blocked']}\n"
            f"Broker-confirmed settled P/L: {pnl_text}\n"
            f"Session: {status} | Worker: {worker['status']} ({'healthy' if worker['healthy'] else 'health unconfirmed'})\n"
            f"Slots skipped: {slots['skipped']} | Failed: {slots['failed']} | Blocked: {slots['blocked']}\n"
            f"{reasons or 'No skipped, failed or blocked slots recorded.'}"
        )
        if not db_manager.claim_telegram_delivery(key, "training_session"):
            continue
        try:
            bridge.verify_client_destination()
        except TelegramDeliveryError as exc:
            db_manager.finish_telegram_delivery(key, "FAILED", None, str(exc), retry_after=exc.retry_after)
            continue
        try:
            delivery = bridge.send_verified_client_message(text)
        except TelegramDeliveryError as exc:
            status = "FAILED" if exc.retry_safe else "UNKNOWN"
            db_manager.finish_telegram_delivery(key, status, None, str(exc), retry_after=exc.retry_after)
        else:
            db_manager.finish_telegram_delivery(key, "DELIVERED", delivery["message_id"], None)


@dataclass(frozen=True)
class SlotOutcome:
    status: str
    code: str
    reason: str
    signal_id: str | None = None


class ScheduledScanSkipped(Exception):
    def __init__(self, code: str, reason: str) -> None:
        self.outcome = SlotOutcome("SKIPPED", code, reason)


def _halt_outcome() -> SlotOutcome | None:
    try:
        stopped = db_manager.read_emergency_stop()
    except db_manager.EmergencyStopUnavailable:
        return SlotOutcome("FAILED", "stop_state_unavailable", "Persistent emergency-stop state could not be verified.")
    if stopped or CONTROL_STATE.is_halted():
        return SlotOutcome("BLOCKED", "trading_halted", "Trading is paused or an emergency stop is active.")
    return None


_BLOCKED_ENTRY_REASONS = {
    "Live GOOD checker verdict failed at entry.",
    "Entry is too close to the opposing 2-hour high/low zone.",
    "Live entry checks exceeded the 3-second late-entry guard.",
    "Signal missed the 3-second late-entry guard.",
    "The full remaining ladder exceeds the 10% daily loss cap.",
    "Pair is closed or lacks the requested expiry before order submission.",
    "Persistent emergency stop is active.",
    "Outside the approved execution windows.",
    "Trading is paused by the operator.",
    "Daily profit target reached.",
    "Settled daily profit is incomplete.",
    "Closed-candle EMA 9/21 no longer confirms the direction.",
    "Persistent emergency-stop state could not be verified.",
    "A final execution guard closed before submission.",
}


def _process_slot(
    stop_event: threading.Event,
    session: TrainingSession,
    slot_ts: int,
    scan_slot: Callable[[int], dict | None],
    verify_market: Callable[[], dict],
    verify_clock: Callable[[], bool],
) -> SlotOutcome:
    if db_manager.get_scan_outcome(slot_ts) is not None:
        return SlotOutcome("SKIPPED", "existing_scan", "A strategy scan was already recorded for this slot.")
    halt = _halt_outcome()
    if halt:
        return halt
    if stop_event.is_set() or not training_scheduling_enabled():
        return SlotOutcome("SKIPPED", "scheduler_stopping", "Automatic TRAINING was disabled or stopping.")
    if not verify_clock():
        return SlotOutcome("FAILED", "clock_verification_failed", "NTP verification failed before scanning.")
    if stop_event.is_set() or not training_scheduling_enabled():
        return SlotOutcome("SKIPPED", "scheduler_stopping", "Automatic TRAINING was disabled or stopping.")

    checked = verify_market()
    if not checked["market_data"]["ok"]:
        return SlotOutcome("FAILED", "market_verification_failed", "Market-data verification failed before scanning.")
    if not checked["training_balance_verified"]:
        return SlotOutcome("FAILED", "training_verification_failed", "The configured TRAINING account could not be verified.")
    if stop_event.is_set() or not training_scheduling_enabled():
        return SlotOutcome("SKIPPED", "scheduler_stopping", "Automatic TRAINING was disabled or stopping.")
    if int(time.time()) >= slot_ts + 60:
        return SlotOutcome("SKIPPED", "verification_completed_late", "Pre-scan verification finished after the planned entry.")

    try:
        signal = scan_slot(slot_ts)
    except ScheduledScanSkipped as exc:
        return exc.outcome
    if signal is None:
        return SlotOutcome("COMPLETED", "no_qualifying_signal", "The strategy completed its scan without a qualifying signal.")
    signal_id = signal.get("id")
    if (
        signal.get("paper") is not False or signal.get("slot_ts") != slot_ts
        or signal.get("entry_ts") != slot_ts + 60 or not signal_has_required_checks(signal)
    ):
        return SlotOutcome("BLOCKED", "ineligible_signal", "The recorded signal did not meet the scheduled TRAINING checks.", signal_id)

    entry_ts = signal["entry_ts"]
    if stop_event.wait(max(0.0, entry_ts - MAX_ENTRY_LEAD_SECONDS - time.time())) or not training_scheduling_enabled():
        return SlotOutcome("SKIPPED", "scheduler_stopping", "Automatic TRAINING stopped while waiting for entry.", signal_id)
    halt = _halt_outcome()
    if halt:
        return SlotOutcome(halt.status, halt.code, halt.reason, signal_id)
    now = time.time()
    if not signal_entry_window_open(entry_ts, now) or now > entry_ts + MAX_ENTRY_LATENESS_SECONDS:
        return SlotOutcome("BLOCKED", "entry_window_closed", "The signal was outside its permitted entry window.", signal_id)

    blocker = submission_blocker(now)
    if blocker:
        return SlotOutcome("BLOCKED", "execution_policy", blocker, signal_id)
    stake = CONTROL_STATE.get_stake_ladder()[0]
    try:
        db_manager.claim_training_session_run(signal["id"], session, stake)
    except db_manager.DemoLimitError as exc:
        # DemoLimitError contains application-defined reservation rejections.
        return SlotOutcome("BLOCKED", "run_claim_rejected", str(exc), signal_id)
    try:
        execute_signal_follower(signal, training_stake=stake, stop_event=stop_event)
    except Exception:
        db_manager.finish_demo_test_run(signal["id"], error="The scheduled execution handler failed.")
        return SlotOutcome("FAILED", "execution_handler_failed",
                           "The scheduled execution handler failed. Check the run journal.", signal_id)
    else:
        db_manager.finish_demo_test_run(signal["id"])

    run = db_manager.get_demo_test_run(signal["id"])
    if not run or run["status"] == "UNRESOLVED":
        return SlotOutcome("FAILED", "execution_unresolved", "The execution result is unresolved. Check the run journal.", signal_id)
    if run["status"] == "COMPLETED":
        return SlotOutcome("COMPLETED", "execution_completed", "The broker-confirmed run reached settlement.", signal_id)
    reason = run["error"]
    if reason not in _BLOCKED_ENTRY_REASONS:
        reason = "The live execution guards blocked the signal. See the run journal for details."
    return SlotOutcome("BLOCKED", "execution_blocked", reason, signal_id)


def run_training_sessions(
    stop_event: threading.Event,
    bridge: TelegramBridge,
    scan_slot: Callable[[int], dict | None],
    verify_market: Callable[[], dict],
    verify_clock: Callable[[], bool],
    *,
    heartbeat: TrainingWorkerHeartbeat = TRAINING_WORKER_HEARTBEAT,
) -> None:
    cursor: int | None = None
    last_session: str | None = None
    next_report_check = 0
    pending: tuple[int, int, SlotOutcome] | None = None
    heartbeat.start()
    try:
        while not stop_event.is_set() and training_scheduling_enabled():
            heartbeat.attempt()
            failure: str | None = None
            try:
                now = int(time.time())
                if cursor is None:
                    cursor = db_manager.training_slot_cursor(now)
                current = execution_session_at(now)
                if current and current.key != last_session:
                    db_manager.record_training_session(current)
                    last_session = current.key
                # Catch up missed slots without executing them or letting a large
                # backlog monopolize one scheduler tick.
                for _ in range(32):
                    if pending is None:
                        if stop_event.is_set() or not training_scheduling_enabled():
                            break
                        slot = next_slot_info(cursor)
                        slot_ts, scan_start, entry_ts = (
                            slot.get("slot_ts"), slot.get("scan_start_ts"), slot.get("entry_ts")
                        )
                        if not all(isinstance(value, int) for value in (slot_ts, scan_start, entry_ts)):
                            raise RuntimeError("The scheduler could not calculate its next slot.")
                        now = int(time.time())
                        if now < scan_start:
                            break
                        session = execution_session_at(entry_ts)
                        if session is None:
                            raise RuntimeError("The calculated slot has no TRAINING session.")
                        heartbeat.phase("processing_slot")
                        db_manager.record_training_session(session)
                        if not db_manager.claim_training_slot(slot_ts, entry_ts, session.key):
                            cursor = entry_ts
                            continue
                        if now >= entry_ts:
                            outcome = SlotOutcome(
                                "SKIPPED", "missed_slot", "The worker did not reach this slot before its planned entry."
                            )
                        else:
                            try:
                                blocker = submission_blocker(now) if now >= session.start_ts else None
                                outcome = SlotOutcome("BLOCKED", "execution_policy", blocker) if blocker else _process_slot(stop_event, session, slot_ts, scan_slot, verify_market, verify_clock)
                            except Exception:
                                outcome = SlotOutcome(
                                    "FAILED", "slot_processing_failed", "An internal or upstream error interrupted this slot."
                                )
                        pending = (slot_ts, entry_ts, outcome)
                    slot_ts, entry_ts, outcome = pending
                    # If storage fails, retry only this terminal write on a future
                    # tick. The traded signal itself must never be processed again.
                    db_manager.finish_training_slot(
                        slot_ts, outcome.status, outcome.code, outcome.reason, outcome.signal_id
                    )
                    pending = None
                    cursor = entry_ts
                    if outcome.status == "FAILED":
                        failure = outcome.code
                now = int(time.time())
                if now >= next_report_check and not stop_event.is_set() and get_last_ntp_check()["ok"]:
                    next_report_check = now + 30
                    next_unprocessed_slot = next_slot_info(cursor).get("slot_ts")
                    if isinstance(next_unprocessed_slot, int):
                        heartbeat.phase("reporting")
                        _send_session_reports(bridge, now, closed_through=next_unprocessed_slot, heartbeat=heartbeat)
            except Exception as exc:
                failure = "scheduler_tick_failed"
                logger.error("Scheduled TRAINING tick failed (%s).", type(exc).__name__)
            if failure:
                heartbeat.failed(failure)
            else:
                heartbeat.succeeded()
            stop_event.wait(1.0)
    finally:
        heartbeat.stop()
