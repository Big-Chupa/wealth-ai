from __future__ import annotations

import html
import time
import sqlite3
import db_manager
from execution_policy import change_setting, snapshot
from engine import SignalMarketUnavailable
from training_policy import MAX_ORDER_STAKE
import logging
import math
import os
import threading
from datetime import datetime
from datetime import datetime
from typing import Any, Callable, Dict, Optional

import httpx

from db_manager import EmergencyStopUnavailable, get_scoreboard_stats, get_today_summary
from follower_runner import CONTROL_STATE
from ntp_clock import WAT_TZ, next_slot_info

logger = logging.getLogger(__name__)


class TelegramDeliveryError(RuntimeError):
    """A safe-to-return error that never includes the bot token or request URL."""

    def __init__(self, message: str, *, retry_safe: bool = False, retry_after: int | None = None) -> None:
        super().__init__(message)
        self.retry_safe = retry_safe
        self.retry_after = retry_after


class _RedactTelegramURL(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        return "api.telegram.org/bot" not in record.getMessage()


logging.getLogger("httpx").addFilter(_RedactTelegramURL())


def _safe(value: Any) -> str:
    return html.escape(str(value), quote=True)


class TelegramBridge:
    """Non-blocking event publisher and owner-only Telegram command bridge."""

    def __init__(
        self,
        manual_scan_callback: Optional[Callable[[], Optional[Dict[str, Any]]]] = None,
        *,
        status_callback: Callable | None = None,
        resume_check: Callable | None = None,
    ) -> None:
        self.bot_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        self.owner_chat_id = str(os.getenv("TELEGRAM_OWNER_CHAT_ID", "")).strip()
        self.client_chat_id = str(os.getenv("CLIENT_TELEGRAM_CHAT_ID", "")).strip()
        self.manual_scan_callback = manual_scan_callback
        self.status_callback = status_callback
        self.resume_check = resume_check
        self.operator_ids = set(os.getenv("TELEGRAM_OPERATOR_USER_IDS", "").replace(",", " ").split())
        self.viewer_ids = set(os.getenv("TELEGRAM_VIEWER_USER_IDS", "").replace(",", " ").split())
        self._confirmations = {}
        self._last_update_id = 0
        self._stop_event = threading.Event()
        self._poll_thread: Optional[threading.Thread] = None

    @property
    def is_configured(self) -> bool:
        return bool(self.bot_token and self.owner_chat_id)

    def send_message(self, text: str, chat_id: Optional[str] = None) -> None:
        target = str(chat_id or self.owner_chat_id)
        if not self.bot_token or not target:
            return
        try:
            self._send_to_chat(text, target)
        except TelegramDeliveryError as exc:
            logger.error("Owner Telegram notification failed: %s", exc)

    def _send_to_chat(
        self, text: str, chat_id: str, *, verify_recipient: bool = False, keyboard: dict | None = None
    ) -> Dict[str, Any]:
        if not self.bot_token:
            raise TelegramDeliveryError("TELEGRAM_BOT_TOKEN is not configured.")
        if not chat_id:
            raise TelegramDeliveryError("Telegram destination chat ID is not configured.")
        url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
        payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
        if keyboard is not None:
            payload["reply_markup"] = keyboard
        try:
            with httpx.Client(timeout=8.0) as client:
                response = client.post(url, json=payload)
        except httpx.HTTPError as exc:
            status_code = getattr(getattr(exc, "response", None), "status_code", None)
            suffix = f" (HTTP {status_code})" if status_code else ""
            raise TelegramDeliveryError(
                f"Telegram sendMessage request failed{suffix}."
            ) from None

        try:
            response.raise_for_status()
            result = response.json()
        except httpx.HTTPError as exc:
            status_code = getattr(response, "status_code", None)
            retry_after = None
            if status_code == 429:
                try:
                    seconds = response.json()["parameters"]["retry_after"]
                except (TypeError, ValueError, KeyError):
                    seconds = None
                if type(seconds) is int and 0 <= seconds <= 2**31:
                    retry_after = seconds
            raise TelegramDeliveryError(
                f"Telegram sendMessage was rejected (HTTP {status_code}).",
                retry_safe=status_code in {400, 401, 403, 404, 429},
                retry_after=retry_after,
            ) from None
        except (ValueError, AttributeError):
            raise TelegramDeliveryError(
                "Telegram sendMessage returned an invalid response."
            ) from None

        if not isinstance(result, dict) or result.get("ok") is not True:
            status_code = getattr(response, "status_code", None)
            raise TelegramDeliveryError(
                f"Telegram sendMessage was not confirmed (HTTP {status_code})."
            )
        message = result.get("result")
        message_id = message.get("message_id") if isinstance(message, dict) else None
        if type(message_id) is not int or message_id <= 0:
            raise TelegramDeliveryError(
                "Telegram returned success without a message ID; delivery is unconfirmed."
            )
        if verify_recipient:
            chat = message.get("chat")
            if not isinstance(chat, dict) or str(chat.get("id")) != str(int(chat_id)):
                raise TelegramDeliveryError("Telegram did not confirm the configured client recipient.")
        return {"delivered": True, "message_id": message_id}

    def client_configuration(self) -> Dict[str, bool]:
        return {
            "bot_configured": bool(self.bot_token),
            "client_configured": bool(self.client_chat_id),
            "owner_configured": bool(self.owner_chat_id),
            "destinations_distinct": bool(
                self.client_chat_id and self.owner_chat_id
                and self.client_chat_id != self.owner_chat_id
            ),
        }

    def verify_client_destination(self) -> None:
        if not all(self.client_configuration().values()):
            raise TelegramDeliveryError("Telegram bot and distinct client and owner chats are required.")
        try:
            client_id = int(self.client_chat_id)
            owner_id = int(self.owner_chat_id)
        except ValueError:
            raise TelegramDeliveryError("Telegram client and owner destinations must be numeric IDs.") from None
        if client_id == owner_id or not client_id or not owner_id:
            raise TelegramDeliveryError("Telegram requires distinct, valid client and owner chats.")

        def read_result(client: httpx.Client, method: str, body: Dict[str, Any]) -> Dict[str, Any]:
            try:
                response = client.post(
                    f"https://api.telegram.org/bot{self.bot_token}/{method}", json=body
                )
                response.raise_for_status()
                data = response.json()
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                raise TelegramDeliveryError(f"Telegram {method} returned HTTP {status}.", retry_safe=True) from None
            except (httpx.HTTPError, ValueError):
                raise TelegramDeliveryError(f"Telegram {method} verification failed.", retry_safe=True) from None
            if not isinstance(data, dict) or data.get("ok") is not True or not isinstance(data.get("result"), dict):
                raise TelegramDeliveryError(f"Telegram {method} verification was unconfirmed.")
            return data["result"]

        with httpx.Client(timeout=8.0) as client:
            if read_result(client, "getMe", {}).get("is_bot") is not True:
                raise TelegramDeliveryError("Telegram did not authenticate a bot.")
            if read_result(client, "getChat", {"chat_id": client_id}).get("id") != client_id:
                raise TelegramDeliveryError("Telegram returned a different client chat.")

    def send_verified_client_message(self, text: str) -> Dict[str, Any]:
        return self._send_to_chat(html.escape(text), self.client_chat_id, verify_recipient=True)

    def send_client_demo_report(self, report: Dict[str, Any]) -> Dict[str, Any]:
        target = self.client_chat_id
        if not target:
            raise TelegramDeliveryError(
                "CLIENT_TELEGRAM_CHAT_ID is not configured."
            )
        if target == self.owner_chat_id:
            raise TelegramDeliveryError(
                "Client and owner Telegram destinations must be different."
            )
        if report.get("account_type") != "DEMO":
            raise TelegramDeliveryError(
                "Refusing to send a report not explicitly marked as DEMO."
            )
        required_counts = (
            "trade_count",
            "wins",
            "losses",
            "unresolved_trades",
            "unconfirmed_order_attempts",
        )
        if not isinstance(report.get("test_date"), str) or not report["test_date"]:
            raise TelegramDeliveryError("Report date is missing; refusing delivery.")
        if any(
            type(report.get(key)) is not int or report[key] < 0
            for key in required_counts
        ):
            raise TelegramDeliveryError(
                "Report trade counts are incomplete; refusing delivery."
            )
        for key in ("total_stake", "unconfirmed_stake", "actual_profit_loss", "win_rate"):
            value = report.get(key)
            if value is not None and (
                not isinstance(value, (int, float)) or not math.isfinite(value)
            ):
                raise TelegramDeliveryError(
                    "Report contains an invalid financial value; refusing delivery."
                )

        total_stake = report.get("total_stake")
        unconfirmed_stake = report.get("unconfirmed_stake")
        profit_loss = report.get("actual_profit_loss")
        win_rate = report.get("win_rate")
        text = (
            "<b>WEALTH AI — DEMO ACCOUNT ACTIVITY</b>\n"
            f"Test date: {_safe(report['test_date'])}\n"
            f"Trades: {_safe(report['trade_count'])}\n"
            f"Wins: {_safe(report['wins'])}\n"
            f"Losses: {_safe(report['losses'])}\n"
            f"Unresolved trades: {_safe(report['unresolved_trades'])}\n"
            f"Unconfirmed order submissions: "
            f"{_safe(report['unconfirmed_order_attempts'])}\n"
            f"Total stake: {_safe(f'${total_stake:.2f}' if total_stake is not None else 'Not available — no confirmed trades')}\n"
            f"Stake in unconfirmed submissions: "
            f"{_safe(f'${unconfirmed_stake:.2f}' if unconfirmed_stake is not None else 'None recorded')}\n"
            f"Settled profit/loss: {_safe(f'${profit_loss:+.2f}' if profit_loss is not None else 'Not available — no broker-confirmed settlement')}\n"
            f"Win rate: {_safe(f'{win_rate:.1f}%' if win_rate is not None else 'Not calculable')}"
        )
        return self._send_to_chat(text, target)

    def handle_bus_event(self, event: Dict[str, Any]) -> None:
        if not self.is_configured:
            return
        event_type = event.get("type")
        if event_type == "signal":
            entry_ts = int(event.get("entry_ts", 0))
            entry_time = datetime.fromtimestamp(entry_ts, tz=WAT_TZ).strftime("%H:%M:%S")
            martingale_times = [
                datetime.fromtimestamp(int(timestamp), tz=WAT_TZ).strftime("%H:%M:%S")
                for timestamp in event.get("martingale_ts", [])
            ]
            quality = event.get("quality") or {}
            stake_plan = event.get("stake_plan") or CONTROL_STATE.get_stake_ladder()
            message = (
                "<b>WEALTH AI SIGNAL</b>\n"
                f"Pair: <b>{_safe(event.get('pair', '-'))}</b> | "
                f"<b>{_safe(event.get('direction', '-'))}</b>\n"
                f"Expiry: {_safe(event.get('expiry_min', '-'))}m | "
                f"Entry: {_safe(entry_time)} WAT\n"
                f"MG1: {_safe(martingale_times[0] if martingale_times else '-')} | "
                f"MG2: {_safe(martingale_times[1] if len(martingale_times) > 1 else '-')}\n"
                f"Quality: {_safe(quality.get('agree', 0))}/10 agree | "
                f"Ladder: {_safe(stake_plan)}"
            )
        elif event_type == "step":
            message = (
                f"<b>TRADE PLACED</b> ({_safe(event.get('id', '-'))})\n"
                f"Step {_safe(event.get('step', '-'))} | "
                f"Stake: ${_safe(event.get('stake', '-'))} | "
                f"Pos ID: <code>{_safe(event.get('position_id', '-'))}</code>"
            )
        elif event_type == "result":
            raw_profit = event.get("profit")
            profit_text = (
                f"${float(raw_profit):+.2f}"
                if raw_profit is not None
                else "P/L unavailable"
            )
            message = (
                f"<b>TRADE RESULT</b> ({_safe(event.get('id', '-'))})\n"
                f"Step {_safe(event.get('step', '-'))} → "
                f"<b>{_safe(event.get('outcome', '-'))}</b> ({_safe(profit_text)})"
            )
        elif event_type in ("follower_skipped", "execution_error"):
            message = (
                f"<b>{'FOLLOWER SKIPPED' if event_type == 'follower_skipped' else 'EXECUTION ALERT'}</b>\n"
                f"Signal: {_safe(event.get('id', '-'))}\n"
                f"Reason: {_safe(event.get('reason', 'Unspecified'))}"
            )
        else:
            return
        self.send_message(message)

    def send_daily_summary(self) -> None:
        stats = get_scoreboard_stats(days=1)
        first_win_rate = (
            f"{stats['first_trade_win_pct']}%"
            if stats["first_trade_win_pct"] is not None
            else "Not calculable"
        )
        martingale_win_rate = (
            f"{stats['after_mg_win_pct']}%"
            if stats["after_mg_win_pct"] is not None
            else "Not calculable"
        )
        lost_all_rate = (
            f"{stats['lost_all_pct']}%"
            if stats["lost_all_pct"] is not None
            else "Not calculable"
        )
        net_profit = (
            f"${float(stats['net_profit']):+.2f}"
            if stats["net_profit"] is not None
            else "Unavailable (no complete settled P/L)"
        )
        message = (
            "<b>WEALTH AI DAILY SUMMARY (9:15 PM WAT)</b>\n"
            f"Signals generated: {_safe(stats['signals_generated'])}\n"
            f"First-trade wins: {_safe(first_win_rate)}\n"
            f"Win % after Martingale: {_safe(martingale_win_rate)}\n"
            f"Lost-all: {_safe(lost_all_rate)}\n"
            f"Net profit: {_safe(net_profit)}"
        )
        self.send_message(message)

    def send_outage_alert(self, downtime_seconds: int) -> None:
        minutes = max(1, downtime_seconds // 60)
        self.send_message(
            "<b>WEALTH AI ENGINE ALERT</b>\n"
            f"Engine was down for <b>{minutes} minute(s)</b> during an active session."
        )

    _BUTTONS = [
        [("📊 Status", "status"), ("🔎 Scan", "scan")],
        [("📜 Trades", "trades"), ("💵 Stake", "stake")],
        [("⏸ Pause", "pause"), ("▶️ Resume", "resume")],
        [("❓ Help", "help"), ("🛑 Emergency stop", "emergency_stop")],
    ]

    def _reply(self, chat_id: str, text: str, *, confirm: bool = False) -> None:
        buttons = [[label for label, _ in row] for row in self._BUTTONS]
        if confirm:
            buttons.append(["Confirm", "Cancel"])
        try:
            self._send_to_chat(_safe(text), chat_id, verify_recipient=True,
                               keyboard={"keyboard": buttons, "resize_keyboard": True})
        except TelegramDeliveryError as exc:
            logger.warning("Telegram panel reply failed (%s).", type(exc).__name__)

    @staticmethod
    def _window_label(window: dict | None) -> str:
        if not window:
            return "Closed"
        from ntp_clock import get_wat_now

        start = get_wat_now(window["start_ts"]).strftime("%H:%M")
        end = get_wat_now(window["end_ts"]).strftime("%H:%M")
        return f"{window['name']} {start}–{end} WAT"

    def _panel_status(self) -> str:
        if self.status_callback is None:
            return "System status unavailable."
        system = self.status_callback()
        p = system["execution_policy"]
        risk = system["risk"]
        scanner = system.get("signal_scanner", {}).get("status", "unknown")
        automatic = system["automatic_training"]["enabled"]
        execution_enabled = automatic or risk.get("demo_test_enabled", False)
        execution = "Automatic TRAINING" if automatic else "One-shot TRAINING" if execution_enabled else "Disabled"
        if execution_enabled and (risk["emergency_stopped"] or p["paused"] or p["target_reached"] or not p["active"]):
            execution = "Blocked"
        pnl = f"${p['realised_profit']:+.2f}" if p["profit_complete"] else "Unavailable (incomplete settlement data)"
        target = f"${p['target']:.2f}"
        remaining = f"${p['remaining']:.2f}" if p["profit_complete"] else "Unavailable"
        next_window = p["next"]
        broker_connected = system.get("broker_connected")
        broker = "Connected" if broker_connected else "Unavailable" if broker_connected is False else "Unverified"
        from ntp_clock import get_wat_now

        next_date = get_wat_now(next_window["start_ts"]).date().isoformat()
        return (
            f"WEALTH AI | {'SIGNAL ONLY' if scanner == 'running' and not automatic else 'SYSTEM STATUS'}\n"
            f"Broker: {broker} | Market data: {'Verified' if system['market_verified'] else 'Unverified'}\n"
            f"Account: {system['account_type'] or 'Unverified'}\n"
            f"Scanner: {scanner} | Execution: {execution}\n"
            f"Window: {self._window_label(p['active'])}\n"
            f"Next: {next_date} {self._window_label(next_window)}\n"
            f"Daily realised profit: {pnl} | Target: {target} | Remaining: {remaining}\n"
            f"Executed today: {p['executed']} | Settled wins: {p['wins']} | Losses: {p['losses']}\n"
            f"Pause: {'Active' if p['paused'] else 'Off'} | Emergency stop: {'Active' if risk['emergency_stopped'] else 'Off'}"
            + ("\nDAILY PROFIT TARGET REACHED" if p["target_reached"] else "")
        )

    def _panel_trades(self) -> str:
        from ntp_clock import get_wat_now

        rows = [row for row in db_manager.get_demo_trade_history(50) if row["position_id"]][:8]
        if not rows:
            return "No broker-confirmed trades recorded. Telegram signals are separate."
        lines = ["Recent broker-confirmed TRAINING orders"]
        for row in rows:
            placed = row["placed"]
            try:
                entry = get_wat_now(datetime.fromisoformat(placed).timestamp()).strftime("%d %b %H:%M WAT") if placed else "Unavailable"
            except ValueError:
                entry = "Unavailable"
            profit = f"${row['profit']:+.2f}" if row["profit"] is not None else "Unavailable"
            lines.append(
                f"{row['pair'] or '?'} {row['direction'] or '?'} | ${row['stake']:.2f} | Entry {entry}\n"
                f"Expiry {row['expiry'] or '?'} seconds | Order {row['position_id']} | "
                f"{row['order_status']} ({row['result']}) | P/L {profit}"
            )
        return "\n\n".join(lines)

    def _process_command(self, chat_id: str, text: str, *, sender_id: str = "", chat_type: str = "") -> None:
        operator = bool(sender_id and chat_id == self.owner_chat_id and sender_id in self.operator_ids)
        viewer = bool(sender_id and chat_id == self.client_chat_id and (
            sender_id in self.viewer_ids or chat_type == "private" and sender_id == chat_id
        ))
        if not operator and not viewer:
            return
        button = {label: command for row in self._BUTTONS for label, command in row}
        parts = text.strip().split()
        if not parts:
            return
        command = button.get(text.strip(), parts[0].lower().lstrip("/").split("@", 1)[0])
        key = (chat_id, sender_id)
        if command in {"pause", "resume", "stop", "emergency_stop", "emergencystop", "confirm", "cancel", "target"} and not operator:
            self._reply(chat_id, "This control requires an authorised operator.")
            return
        actor = f"telegram:{sender_id}"
        try:
            if command == "status":
                self._reply(chat_id, self._panel_status())
            elif command in {"start", "help"}:
                self._reply(chat_id,
                    "Status: live system summary. Scan: fresh analysis only. Trades: broker history. "
                    "Stake: view or request /stake AMOUNT. Use /target AMOUNT for the daily threshold. "
                    "Pause, Resume, and Emergency stop are operator-only. Execution windows: "
                    "09:00–10:00 and 15:00–16:00 WAT. Maximum TRAINING stake $10 per order, "
                    "$100 and 20 orders per session. Resume and changes require confirmation.")
            elif command == "trades":
                self._reply(chat_id, self._panel_trades())
            elif command == "scan":
                if self.manual_scan_callback is None:
                    self._reply(chat_id, "Manual scan is unavailable.")
                    return
                try:
                    result = self.manual_scan_callback()
                except SignalMarketUnavailable:
                    self._reply(chat_id, "Scan blocked. Required broker market data was unavailable.")
                    return
                if result:
                    self._reply(chat_id,
                        f"Diagnostic result only | {result['pair']} {result['direction']} | "
                        f"{result['expiry_min']} minute expiry | EMA 9/21 confirmed. "
                        "No scheduled entry or broker order.")
                else:
                    self._reply(chat_id, "Scan completed. No qualifying signal.")
            elif command == "pause":
                CONTROL_STATE.set_paused(True)
                change_setting("operator_paused", True, actor)
                self._confirmations.pop(key, None)
                self._reply(chat_id, "Trading paused. New orders are blocked.")
            elif command in {"emergency_stop", "emergencystop", "stop"}:
                try:
                    already_stopped = db_manager.read_emergency_stop()
                except EmergencyStopUnavailable:
                    already_stopped = False
                if not already_stopped:
                    try:
                        CONTROL_STATE.trigger_emergency_stop(actor)
                    except EmergencyStopUnavailable:
                        self._reply(chat_id, "New orders are blocked in this process. Stop storage is unavailable.")
                        return
                else:
                    CONTROL_STATE.load_emergency_stop()
                self._confirmations.pop(key, None)
                self._reply(chat_id, "Emergency stop active. New orders are blocked.")
            elif command in {"stake", "target"}:
                status = snapshot()
                current = (status["stake"] or CONTROL_STATE.get_stake_ladder()[0]) if command == "stake" else status["target"]
                if len(parts) == 1:
                    self._reply(chat_id, f"Current {command}: ${current:.2f}." +
                                (f" Request a change with /{command} AMOUNT." if operator else ""))
                elif not operator:
                    self._reply(chat_id, "This control requires an authorised operator.")
                else:
                    from decimal import Decimal, InvalidOperation
                    try:
                        value = Decimal(parts[1])
                        limit = MAX_ORDER_STAKE if command == "stake" else 1000000
                        if (len(parts) != 2 or not value.is_finite() or not Decimal("0.01") <= value <= limit
                                or value != value.quantize(Decimal("0.01"))):
                            raise ValueError
                    except (ValueError, InvalidOperation):
                        self._reply(chat_id, "Invalid amount or amount exceeds the approved limit.")
                        return
                    self._confirmations[key] = (command, value, time.monotonic() + 120)
                    self._reply(chat_id, f"Confirm changing {command} to ${value:.2f}.", confirm=True)
            elif command == "resume":
                self._confirmations[key] = ("resume", None, time.monotonic() + 120)
                self._reply(chat_id, "Confirm the resume request. Execution checks will run again.", confirm=True)
            elif command == "cancel":
                self._confirmations.pop(key, None)
                self._reply(chat_id, "Request cancelled.")
            elif command == "confirm":
                pending = self._confirmations.pop(key, None)
                if pending is None or time.monotonic() > pending[2]:
                    self._reply(chat_id, "No current request to confirm.")
                    return
                action, value, _ = pending
                if action == "resume":
                    reason = self.resume_check() if self.resume_check else "Execution verification unavailable."
                    if reason:
                        self._reply(chat_id, reason)
                        return
                    change_setting("operator_paused", False, actor)
                    CONTROL_STATE.resume()
                    self._reply(chat_id, "Pause lifted. TRAINING execution remains subject to all order checks.")
                else:
                    if action == "stake":
                        CONTROL_STATE.save_base_stake(float(value), actor)
                    else:
                        change_setting("daily_profit_target", value, actor)
                    self._reply(chat_id, f"Saved {action}: ${value:.2f}.")
        except Exception as exc:
            logger.warning("Telegram panel command failed (%s).", type(exc).__name__)
            self._reply(chat_id, "The request could not be completed safely. Check system status.")

    def send_profit_notice(self) -> None:
        if not all(self.client_configuration().values()):
            return
        policy = snapshot()
        if not policy["target_reached"]:
            return
        key = f"daily-profit:{policy['day']}"
        if not db_manager.claim_telegram_delivery(key, "daily_profit_stop"):
            return
        try:
            self.verify_client_destination()
        except TelegramDeliveryError as exc:
            db_manager.finish_telegram_delivery(key, "FAILED", None, str(exc), retry_after=exc.retry_after)
            return
        try:
            delivery = self.send_verified_client_message(
                f"DAILY PROFIT TARGET REACHED | {policy['day']} WAT\n"
                "New order submissions are blocked for the rest of the WAT day."
            )
        except TelegramDeliveryError as exc:
            db_manager.finish_telegram_delivery(key, "FAILED" if exc.retry_safe else "UNKNOWN", None, str(exc), retry_after=exc.retry_after)
        else:
            db_manager.finish_telegram_delivery(key, "DELIVERED", delivery["message_id"], None)

    def start_polling_loop(self) -> None:
        if not self.is_configured:
            return
        if self._poll_thread is not None and self._poll_thread.is_alive():
            return
        self._stop_event.clear()
        self._poll_thread = threading.Thread(
            target=self._poll_worker,
            name="wealth-ai-telegram-poll",
            daemon=True,
        )
        self._poll_thread.start()

    def stop_polling_loop(self) -> None:
        self._stop_event.set()
        if self._poll_thread is not None:
            self._poll_thread.join(timeout=3.0)
        self._poll_thread = None

    def _poll_worker(self) -> None:
        url = f"https://api.telegram.org/bot{self.bot_token}/getUpdates"
        discard_pending_updates = True
        while not self._stop_event.is_set():
            try:
                params = (
                    {"offset": -1, "timeout": 0}
                    if discard_pending_updates
                    else {"offset": self._last_update_id + 1, "timeout": 15}
                )
                with httpx.Client(timeout=20.0) as client:
                    response = client.get(
                        url,
                        params=params,
                    )
                    response.raise_for_status()
                    data = response.json()
                if data.get("ok") is not True:
                    raise ValueError("Telegram getUpdates returned a non-success response.")
                if discard_pending_updates:
                    for update in data.get("result", []):
                        self._last_update_id = max(
                            self._last_update_id, int(update["update_id"])
                        )
                    discard_pending_updates = False
                    continue
                for update in data.get("result", []):
                    update_id = int(update["update_id"])
                    if update_id <= self._last_update_id:
                        continue
                    self._last_update_id = update_id
                    message = update.get("message") or {}
                    chat_id = str((message.get("chat") or {}).get("id") or "")
                    text = str(message.get("text") or "")
                    if text:
                        self._process_command(chat_id, text,
                                              sender_id=str((message.get("from") or {}).get("id") or ""),
                                              chat_type=str((message.get("chat") or {}).get("type") or ""))
                self.send_profit_notice()
            except (
                httpx.HTTPError,
                sqlite3.Error,
                ValueError,
                KeyError,
                TypeError,
                AttributeError,
            ) as exc:
                logger.error("Telegram polling failed (%s).", type(exc).__name__)
                self._stop_event.wait(3.0)
