from __future__ import annotations

import html
import logging
import math
import os
import threading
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
    ) -> None:
        self.bot_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        self.owner_chat_id = str(os.getenv("TELEGRAM_OWNER_CHAT_ID", "")).strip()
        self.client_chat_id = str(os.getenv("CLIENT_TELEGRAM_CHAT_ID", "")).strip()
        self.manual_scan_callback = manual_scan_callback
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
        self, text: str, chat_id: str, *, verify_recipient: bool = False
    ) -> Dict[str, Any]:
        if not self.bot_token:
            raise TelegramDeliveryError("TELEGRAM_BOT_TOKEN is not configured.")
        if not chat_id:
            raise TelegramDeliveryError("Telegram destination chat ID is not configured.")
        url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
        try:
            with httpx.Client(timeout=8.0) as client:
                response = client.post(
                    url,
                    json={"chat_id": chat_id, "text": text, "parse_mode": "HTML"},
                )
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

    def _process_command(self, chat_id: str, text: str) -> None:
        if not self.owner_chat_id or chat_id != self.owner_chat_id:
            logger.warning("Rejected Telegram command from an unauthorized chat.")
            return

        parts = text.strip().split()
        if not parts:
            return
        command = parts[0].lower().lstrip("/").split("@", 1)[0]

        if command == "status":
            next_slot = next_slot_info()
            state = "HALTED/PAUSED" if CONTROL_STATE.is_halted() else "ACTIVE (DEMO ONLY)"
            self.send_message(
                f"<b>Status:</b> {state}\n"
                f"<b>Ladder:</b> {_safe(CONTROL_STATE.get_stake_ladder())}\n"
                f"<b>Next Slot:</b> {_safe(next_slot['slot_wat'])} WAT "
                f"(Entry {_safe(next_slot['entry_wat'])} WAT)"
            )
        elif command == "pause":
            CONTROL_STATE.set_paused(True)
            self.send_message("Trading paused by owner.")
        elif command == "resume":
            CONTROL_STATE.resume()
            if CONTROL_STATE.is_halted():
                self.send_message("Emergency stop is active. An authenticated dashboard operator must clear it.")
            else:
                self.send_message("Trading resumed by owner (demo-only mode).")
        elif command in ("emergencystop", "emergency_stop", "stop"):
            try:
                CONTROL_STATE.trigger_emergency_stop("telegram-owner")
            except EmergencyStopUnavailable:
                self.send_message("New entries are blocked in this process. Emergency-stop storage is unavailable.")
            else:
                self.send_message("EMERGENCY STOP activated. New entries are blocked.")
        elif command == "stake":
            if len(parts) != 2:
                self.send_message(
                    f"Current stake ladder: {_safe(CONTROL_STATE.get_stake_ladder())}. "
                    "Usage: /stake 10"
                )
                return
            try:
                new_stake = CONTROL_STATE.set_base_stake(float(parts[1]))
            except ValueError as exc:
                self.send_message(f"Invalid stake: {_safe(exc)}")
                return
            self.send_message(
                f"Base stake set to ${new_stake:.2f}; "
                f"ladder: {_safe(CONTROL_STATE.get_stake_ladder())}"
            )
        elif command == "trades":
            today = get_today_summary()
            stats = get_scoreboard_stats(days=1)
            net_profit = (
                f"${float(stats['net_profit']):+.2f}"
                if stats["net_profit"] is not None
                else "Unavailable (no complete settled P/L)"
            )
            self.send_message(
                f"<b>Today ({_safe(today['day'])})</b>\n"
                f"Signals: {_safe(stats['signals_generated'])}\n"
                f"Confirmed steps: {_safe(len(today['steps']))}\n"
                f"Net profit: {_safe(net_profit)}"
            )
        elif command == "scan":
            if self.manual_scan_callback is None:
                self.send_message("Manual scan is unavailable.")
                return
            self.send_message("Running manual diagnostic scan...")
            try:
                result = self.manual_scan_callback()
            except Exception:
                logger.exception("Telegram-triggered diagnostic scan failed.")
                self.send_message("Diagnostic scan failed; check the server log.")
                return
            if result is None:
                self.send_message("Diagnostic scan completed with no qualifying signal.")
        elif command == "help":
            self.send_message(
                "<b>Owner commands</b>\n"
                "/status | /scan | /trades | /stake &lt;amount&gt; | "
                "/pause | /resume | /emergencystop | /help"
            )
        else:
            self.send_message("Unknown command. Send /help for owner commands.")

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
                    self._last_update_id = max(
                        self._last_update_id, int(update["update_id"])
                    )
                    message = update.get("message") or {}
                    chat_id = str((message.get("chat") or {}).get("id") or "")
                    text = str(message.get("text") or "")
                    if text.startswith("/"):
                        self._process_command(chat_id, text)
            except (
                httpx.HTTPError,
                ValueError,
                KeyError,
                TypeError,
                AttributeError,
            ) as exc:
                logger.error("Telegram polling failed (%s).", type(exc).__name__)
                self._stop_event.wait(3.0)
