from __future__ import annotations

import logging
import math
import os
import threading
import time
from contextlib import closing
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

import own_signals
from db_manager import (
    DemoLimitError,
    EmergencyStopUnavailable,
    configured_demo_test_limits,
    current_wat_day,
    get_connection,
    get_demo_order_usage,
    get_demo_test_run,
    record_demo_test_run_error,
    record_follow_step,
    record_signal_verdict,
    read_emergency_stop,
    reserve_demo_order,
    reserve_training_order,
    set_emergency_stop,
    update_demo_order,
)
from execution_policy import change_setting, same_execution_window, submission_blocker
from event_bus import SIGNAL_BUS
from iqbot.mcp import MCPError
from ntp_clock import get_last_ntp_check
from rate_limiter import CandleCache, safe_mcp_call
from training_policy import training_scheduling_enabled

logger = logging.getLogger(__name__)
_REQUIRED_CHECKS = {"last_1m_candle", "m5_trend", "m15_trend"}
MAX_ENTRY_LATENESS_SECONDS = 3
MAX_ENTRY_LEAD_SECONDS = 60
TRAINING_CANDLE_PRELOAD_SECONDS = 6
_PRE_ORDER_CANDLE_REQUIREMENTS = {
    60: (300, 260),
    300: (60, 50),
    900: (20, 8),
}


class BotControlState:
    """Thread-safe pause, stake, duplicate, and daily-risk controls."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.paused = False
        self.emergency_stopped = False
        self.base_stake = float(os.getenv("BASE_STAKE", "10.0"))
        if (
            not math.isfinite(self.base_stake)
            or self.base_stake < 0.01
            or self.base_stake > 500
        ):
            raise ValueError("BASE_STAKE must be between 0.01 and 500.00.")
        self.traded_keys: Set[str] = set()
        self._risk_reservations: Dict[str, Tuple[str, float]] = {}

    def set_paused(self, value: bool) -> None:
        with self._lock:
            self.paused = value

    def load_emergency_stop(self) -> bool:
        with self._lock:
            self.emergency_stopped = True
            try:
                self.emergency_stopped = read_emergency_stop()
            except EmergencyStopUnavailable:
                return False
            return True

    def trigger_emergency_stop(self, actor: str) -> None:
        with self._lock:
            self.emergency_stopped = True
            set_emergency_stop(True, actor)

    def clear_emergency_stop(self, actor: str) -> None:
        with self._lock:
            self.emergency_stopped = True
            set_emergency_stop(False, actor)
            self.emergency_stopped = False

    def resume(self) -> None:
        with self._lock:
            self.paused = False

    def set_base_stake(self, stake: float) -> float:
        if not math.isfinite(stake) or stake < 0.01 or stake > 500:
            raise ValueError("Stake must be between 0.01 and 500.00.")
        with self._lock:
            self.base_stake = round(float(stake), 2)
            return self.base_stake

    def get_stake_ladder(self) -> List[float]:
        with self._lock:
            base = self.base_stake
            return [round(base, 2), round(base * 2, 2), round(base * 4, 2)]

    def save_base_stake(self, stake: float, actor: str) -> None:
        with self._lock:
            change_setting("operator_stake", stake, actor)
            self.base_stake = round(stake, 2)

    def get_halt_state(self) -> Dict[str, bool]:
        with self._lock:
            return {
                "paused": self.paused or self.emergency_stopped,
                "emergency_stopped": self.emergency_stopped,
            }

    def is_halted(self) -> bool:
        with self._lock:
            return self.paused or self.emergency_stopped

    def claim_unique_signal(self, unique_key: str) -> bool:
        with self._lock:
            if unique_key in self.traded_keys:
                return False
            self.traded_keys.add(unique_key)
            return True

    def has_claimed_signal(self, unique_key: str) -> bool:
        with self._lock:
            return unique_key in self.traded_keys

    def reserve_daily_risk(
        self,
        signal_key: str,
        day: str,
        realized_risk: float,
        ladder: List[float],
        balance: float,
    ) -> bool:
        if (
            not math.isfinite(realized_risk)
            or realized_risk < 0
            or not math.isfinite(balance)
            or balance <= 0
            or any(not math.isfinite(stake) or stake <= 0 for stake in ladder)
        ):
            return False
        with self._lock:
            if not self._daily_risk_available_unlocked(
                day, realized_risk, ladder, balance
            ) or signal_key in self._risk_reservations:
                return False
            self._risk_reservations[signal_key] = (day, sum(ladder))
            return True

    def can_reserve_daily_risk(
        self,
        day: str,
        realized_risk: float,
        ladder: List[float],
        balance: float,
    ) -> bool:
        if (
            not math.isfinite(realized_risk)
            or realized_risk < 0
            or not math.isfinite(balance)
            or balance <= 0
            or any(not math.isfinite(stake) or stake <= 0 for stake in ladder)
        ):
            return False
        with self._lock:
            return self._daily_risk_available_unlocked(
                day, realized_risk, ladder, balance
            )

    def _daily_risk_available_unlocked(
        self,
        day: str,
        realized_risk: float,
        ladder: List[float],
        balance: float,
    ) -> bool:
        reserved = self._reserved_risk_unlocked(day)
        day_start_balance = balance + realized_risk
        total_risk = realized_risk + reserved + sum(ladder)
        return day_start_balance > 0 and total_risk <= day_start_balance * 0.10

    def _reserved_risk_unlocked(self, day: str) -> float:
        return sum(
            amount
            for reserved_day, amount in self._risk_reservations.values()
            if reserved_day == day
        )
    def daily_risk_snapshot(self, day: str, realized_loss: float, balance: float) -> Dict[str, float]:
        with self._lock:
            return {
                "realized_loss": round(realized_loss, 2),
                "reserved": round(self._reserved_risk_unlocked(day), 2),
                "budget": round((balance + realized_loss) * 0.10, 2),
            }

    def release_daily_risk(self, signal_key: str) -> None:
        with self._lock:
            self._risk_reservations.pop(signal_key, None)


CONTROL_STATE = BotControlState()


def signal_entry_window_open(entry_ts: int, now: float) -> bool:
    return (
        entry_ts > 0
        and entry_ts - MAX_ENTRY_LEAD_SECONDS <= now
        <= entry_ts + MAX_ENTRY_LATENESS_SECONDS
    )


def signal_entry_key(pair: str, entry_ts: int, direction: str) -> str:
    return f"{current_wat_day(entry_ts)}:{pair}:{entry_ts}:{direction.upper()}"


def signal_expiry_minutes(signal: Dict[str, Any]) -> Optional[int]:
    expiry = str(signal.get("expiry_min", "")).strip()
    return int(expiry) if expiry in ("1", "2") else None


def signal_has_required_checks(signal: Dict[str, Any]) -> bool:
    checks = signal.get("checks")
    return isinstance(checks, dict) and all(
        checks.get(name) is True for name in _REQUIRED_CHECKS
    )


class OrderBlockedBeforeSubmission(RuntimeError):
    """A final guard stopped an order before its broker RPC."""


def _skip(
    signal: Dict[str, Any], reason: str, *, persist_demo_run: bool = False
) -> None:
    logger.info("Follower skipped signal %s: %s", signal.get("id", "<unknown>"), reason)
    if persist_demo_run:
        record_demo_test_run_error(str(signal["id"]), reason)
    SIGNAL_BUS.publish(
        {"type": "follower_skipped", "id": signal.get("id"), "reason": reason}
    )


def _execution_error(
    signal: Dict[str, Any], message: str, *, persist_demo_run: bool = False
) -> None:
    logger.error("Follower stopped signal %s: %s", signal.get("id", "<unknown>"), message)
    if persist_demo_run:
        record_demo_test_run_error(str(signal["id"]), message)
    SIGNAL_BUS.publish(
        {"type": "execution_error", "id": signal.get("id"), "reason": message}
    )


def _blitz_positive_integer(value: Any, field: str) -> int:
    """Normalize numeric configuration and never send a JSON string as an order ID."""
    if type(value) is int and value > 0:
        return value
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        result = int(value)
        if result > 0:
            return result
    raise ValueError(f"Blitz requires a positive integer {field}.")


def _verify_training_order_scope(mcp_client: Any) -> None:
    """Token scope is necessary for execution; it does not certify account permission."""
    try:
        capabilities = safe_mcp_call(mcp_client, "get_capabilities", {})
    except Exception:
        raise PermissionError("Blitz token write access could not be verified.") from None
    if not isinstance(capabilities, dict) or capabilities.get("mode") != "read-write":
        raise PermissionError("The broker did not report Blitz read-write scope for this token.")


def _verify_training_balance(mcp_client: Any) -> Dict[str, Any]:
    """Return only the configured training balance; never fall back to another account."""
    client_auth = getattr(mcp_client, "is_authenticated", None)
    token_configured = bool(
        (os.getenv("IQ_MCP_TOKEN") or os.getenv("IQ_TOKEN", "")).strip()
    )
    if client_auth is False or (client_auth is None and not token_configured):
        raise PermissionError(
            "Broker authentication is not configured; refusing trade execution."
        )
    expected_id = str(os.getenv("IQ_TRAINING_BALANCE_ID", "")).strip()
    if not expected_id:
        raise PermissionError(
            "IQ_TRAINING_BALANCE_ID is not configured; refusing trade execution."
        )

    raw = safe_mcp_call(mcp_client, "list_balances", {})
    balances = raw if isinstance(raw, list) else raw.get("balances", [])
    if not isinstance(balances, list):
        raise ValueError("MCP list_balances response did not contain a balance list.")

    for balance in balances:
        balance_type = str(balance.get("type", "")).lower()
        balance_id = str(balance.get("id") or balance.get("balance_id") or "")
        if balance_type == "training" and balance_id == expected_id:
            amount = float(balance.get("amount") or balance.get("balance") or 0.0)
            if not math.isfinite(amount) or amount <= 0:
                raise PermissionError(
                    "The verified training balance has no valid positive balance."
                )
            return balance

    raise PermissionError(
        "The configured training balance was not verified; execution is blocked."
    )


def _today_realized_loss(day_str: str) -> float:
    with closing(get_connection(read_only=True)) as connection:
        row = connection.execute(
            """
            SELECT
                COALESCE(SUM(CASE WHEN UPPER(result) IN ('WIN', 'LOSS', 'EQUAL', 'CANCELED')
                                       AND profit IS NOT NULL
                                  THEN profit ELSE 0 END), 0.0) AS net,
                COALESCE(SUM(CASE WHEN UPPER(result) IN ('OPEN', 'UNKNOWN')
                                       OR (UPPER(result) IN ('WIN', 'LOSS', 'EQUAL', 'CANCELED')
                                           AND profit IS NULL)
                                  THEN stake ELSE 0 END), 0.0) AS open_risk
            FROM follow
            WHERE day = ? AND position_id IS NOT NULL AND position_id != ''
            """,
            (day_str,),
        ).fetchone()
    net = float(row["net"] if row else 0.0)
    open_risk = float(row["open_risk"] if row else 0.0)
    return abs(min(0.0, net)) + open_risk


def _find_open_blitz_asset(
    mcp_client: Any, pair_name: str, expiry_sec: int, *, expected_asset_id: Any = None
) -> Optional[Dict[str, Any]]:
    raw = safe_mcp_call(mcp_client, "list_assets", {})
    assets = raw if isinstance(raw, list) else raw.get("assets", [])
    if not isinstance(assets, list):
        raise ValueError("MCP list_assets response did not contain an asset list.")
    target = pair_name.replace(" (OTC)", "").strip().upper()

    for asset in assets:
        if not isinstance(asset, dict) or asset.get("is_open") is not True:
            continue
        if asset.get("enabled", True) is not True:
            continue
        name = str(asset.get("name") or asset.get("ticker") or "").upper()
        normalized_name = name.replace(" (OTC)", "").strip()
        expiries = asset.get("expiration_sizes_seconds") or []
        asset_id = asset.get("asset_id") or asset.get("id")
        if expected_asset_id is not None and str(asset_id) != str(expected_asset_id):
            continue
        if asset_id is not None and normalized_name == target and expiry_sec in expiries:
            return asset
    return None


def _validate_pre_order_market_data(
    mcp_client: Any, asset: Dict[str, Any]
) -> Dict[int, List[Tuple[int, float, float, float, float]]]:
    asset_id = asset.get("asset_id") or asset.get("id")
    if asset.get("is_open") is not True or asset.get("enabled", True) is not True:
        raise ValueError("The selected asset is not confirmed open and enabled.")
    if asset_id is None:
        raise ValueError("The selected open asset has no usable asset ID.")

    validated = {
        size: _read_validated_candles(mcp_client, asset_id, size)
        for size in _PRE_ORDER_CANDLE_REQUIREMENTS
    }
    _check_pre_order_freshness(validated)
    return validated


def _read_validated_candles(
    mcp_client: Any, asset_id: Any, size_seconds: int
) -> List[Tuple[int, float, float, float, float]]:
    count, _ = _PRE_ORDER_CANDLE_REQUIREMENTS[size_seconds]
    raw = safe_mcp_call(
        mcp_client, "get_candles",
        {"asset_id": asset_id, "size": size_seconds, "count": count},
    )
    return validate_market_candle_series(raw, size_seconds)


def _refresh_training_candles(
    mcp_client: Any, asset_id: Any, preloaded: Dict[int, List[Tuple[int, float, float, float, float]]]
) -> Dict[int, List[Tuple[int, float, float, float, float]]]:
    # Refresh the entry candle and any higher interval that rolled over
    # after the preload. All series still pass freshness again at submission.
    validated = {60: _read_validated_candles(mcp_client, asset_id, 60)}
    for size, candles in preloaded.items():
        latest_close = candles[-1][0] + size
        validated[size] = (
            _read_validated_candles(mcp_client, asset_id, size)
            if time.time() >= latest_close + size else candles
        )
    _check_pre_order_freshness(validated)
    return validated


def validate_market_candle_series(
    raw: Any, size_seconds: int
) -> List[Tuple[int, float, float, float, float]]:
    requested_count, required_count = _PRE_ORDER_CANDLE_REQUIREMENTS[size_seconds]
    rows = raw.get("candles", []) if isinstance(raw, dict) else raw
    if not isinstance(rows, list):
        raise ValueError(
            f"The {size_seconds}-second candle response is malformed."
        )

    checked_ts = time.time()
    candles = CandleCache.sanitize_closed(
        rows, size_seconds, now_ts=checked_ts, verify_integrity=True
    )
    if len(candles) < required_count:
        raise ValueError(
            f"The {size_seconds}-second data has only {len(candles)} "
            f"closed candles; {required_count} are required."
        )

    # The checker consumes up to 60 M5 and 20 M15 candles.
    consumed_count = (
        required_count if size_seconds == 60 else min(len(candles), requested_count)
    )
    recent = candles[-consumed_count:]
    if any(
        later[0] - earlier[0] != size_seconds
        for earlier, later in zip(recent, recent[1:])
    ):
        raise ValueError(
            f"The latest {consumed_count} {size_seconds}-second candles "
            "are incomplete."
        )
    if not all(
        all(math.isfinite(price) and price > 0 for price in candle[1:])
        and candle[3] <= candle[1] <= candle[2]
        and candle[3] <= candle[4] <= candle[2]
        and candle[3] <= candle[2]
        for candle in recent
    ):
        raise ValueError(
            f"The latest {size_seconds}-second candles contain invalid OHLC values."
        )

    _check_pre_order_freshness({size_seconds: recent})
    return recent


def _check_pre_order_freshness(candles_by_size: Dict[int, List[Any]]) -> None:
    now = time.time()
    for size_seconds, candles in candles_by_size.items():
        age_seconds = now - (candles[-1][0] + size_seconds)
        if age_seconds < 0 or age_seconds >= size_seconds:
            raise ValueError(
                f"The latest {size_seconds}-second candle is stale "
                f"(age {age_seconds:.1f}s)."
            )


def _passes_two_hour_zone(
    mcp_client: Any,
    asset: Dict[str, Any],
    direction: str,
    candles: Optional[List[Tuple[int, float, float, float, float]]] = None,
) -> bool:
    if candles is None:
        raw = safe_mcp_call(
            mcp_client,
            "get_candles",
            {
                "asset_id": asset.get("asset_id") or asset.get("id"),
                "size": 60,
                "count": 122,
            },
        )
        rows = raw.get("candles", []) if isinstance(raw, dict) else raw
        if not isinstance(rows, list):
            raise ValueError("MCP candle response did not contain a candle list.")
        candles = CandleCache.sanitize_closed(rows, 60)
    if len(candles) < 120:
        raise ValueError(
            f"2-hour zone check needs 120 closed candles; received {len(candles)}."
        )

    recent = candles[-120:]
    current_price = recent[-1][4]
    average_range = sum(candle[2] - candle[3] for candle in recent[-14:]) / 14
    if average_range <= 0:
        raise ValueError("2-hour zone check received a non-positive average range.")
    if direction == "BUY":
        return max(candle[2] for candle in recent) - current_price >= average_range
    return current_price - min(candle[3] for candle in recent) >= average_range


def _broker_settled_ts(trade: dict, now: float) -> int | None:
    for key in ("settled_at", "closed_at", "close_time"):
        value = trade.get(key)
        try:
            if type(value) in (int, float) or isinstance(value, str) and value.isdigit():
                ts = float(value)
                if ts >= 1e12:
                    ts /= 1000
            elif isinstance(value, str):
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    continue
                ts = parsed.timestamp()
            else:
                continue
        except (OverflowError, ValueError):
            continue
        if math.isfinite(ts) and 0 < ts <= now + 5:
            return int(ts)
    return None


def _poll_trade_result(
    mcp_client: Any, position_id: str, timeout_sec: float = 40.0
) -> Optional[Dict[str, Any]]:
    deadline = time.monotonic() + timeout_sec
    last_error_log = 0.0
    while time.monotonic() < deadline:
        try:
            raw = safe_mcp_call(
                mcp_client, "get_trade_history", {"limit": 25}
            )
            if isinstance(raw, list):
                trades = raw
            elif isinstance(raw, dict):
                trades = raw.get("trades") or raw.get("positions") or raw.get("history") or []
            else:
                trades = []
            for trade in trades:
                trade_id = str(trade.get("position_id") or trade.get("id") or "")
                if trade_id != str(position_id):
                    continue
                status = str(trade.get("status") or trade.get("state") or "").lower()
                raw_result = str(
                    trade.get("result") or trade.get("outcome") or ""
                ).upper()
                if raw_result == "CANCELLED":
                    raw_result = "CANCELED"
                if status not in ("closed", "settled", "finished") and raw_result not in (
                    "WIN", "LOSS", "EQUAL", "TIE", "CANCELED",
                ):
                    continue
                outcome = "EQUAL" if raw_result in ("EQUAL", "TIE") else raw_result
                raw_profit = trade.get("net_profit")
                if raw_profit is None:
                    raw_profit = trade.get("profit")
                if raw_profit is None:
                    raw_profit = trade.get("pnl")
                try:
                    parsed_profit = float(raw_profit) if raw_profit is not None else None
                except (TypeError, ValueError):
                    parsed_profit = None
                profit = (
                    parsed_profit
                    if parsed_profit is not None and math.isfinite(parsed_profit)
                    else None
                )
                if outcome not in ("WIN", "LOSS", "EQUAL", "CANCELED"):
                    if profit is None:
                        continue
                    outcome = "WIN" if profit > 0 else ("LOSS" if profit < 0 else "EQUAL")
                return {
                    "outcome": outcome,
                    "profit": profit,
                    "settled_ts": _broker_settled_ts(trade, time.time()),
                    "close_price": float(trade.get("close_price", 0.0) or 0.0),
                }
        except Exception:
            now = time.monotonic()
            if now - last_error_log >= 5:
                logger.exception("Could not poll result for position %s.", position_id)
                last_error_log = now
        time.sleep(0.5)
    return None


def _record_verdict(
    day: str, signal: Dict[str, Any], verdict: str
) -> None:
    try:
        record_signal_verdict(
            day,
            str(signal["id"]),
            verdict,
            int(signal.get("score", 0)),
            signal.get("checks", {}),
        )
    except Exception:
        logger.exception("Could not persist verdict for signal %s.", signal.get("id"))


def execute_signal_follower(
    signal: Dict[str, Any], mcp_client: Any = None, *,
    training_stake: float | None = None,
    stop_event: threading.Event | None = None,
) -> None:
    """Execute one demo-only signal, with every order tied to a confirmed position ID."""
    if os.getenv("PAPER", "1").strip() != "0":
        _skip(signal, "PAPER mode is enabled; no order was submitted.")
        return
    def execution_enabled() -> bool:
        if stop_event is not None and stop_event.is_set():
            return False
        if training_stake is not None:
            return training_scheduling_enabled()
        return os.getenv("DEMO_TEST_ENABLED", "0") == "1"

    def wait_until(target: float) -> bool:
        while time.time() < target:
            if CONTROL_STATE.is_halted() or not execution_enabled():
                return False
            time.sleep(min(0.05, max(0.0, target - time.time())))
        return not CONTROL_STATE.is_halted() and execution_enabled()

    if not execution_enabled():
        _skip(signal, "Explicit one-shot demo testing is not enabled.")
        return

    try:
        signal_id = str(signal["id"])
        pair = str(signal["pair"])
        direction = str(signal["direction"]).upper()
        if direction not in ("BUY", "SELL"):
            raise ValueError("Signal direction must be BUY or SELL.")
        expiry_min = signal_expiry_minutes(signal)
        if expiry_min is None:
            raise ValueError("Signal expiry must be 1 or 2 minutes.")
        expiry_sec = expiry_min * 60
        expected_asset_id = signal.get("asset_id") if training_stake is not None else None
        if training_stake is not None and expected_asset_id is None:
            raise ValueError("The scheduled signal is missing its verified broker asset ID.")
        entry_ts = int(signal["entry_ts"])
    except (KeyError, TypeError, ValueError) as exc:
        _execution_error(signal, f"Invalid signal payload: {exc}")
        return

    day_str = current_wat_day(entry_ts)
    unique_key = signal_entry_key(pair, entry_ts, direction)
    demo_run = get_demo_test_run(signal_id)
    if not demo_run or demo_run["status"] != "RUNNING":
        _skip(signal, "No explicitly authorized demo-test run exists for this signal.")
        return
    if CONTROL_STATE.is_halted():
        _skip(signal, "Trading is paused or emergency-stopped.", persist_demo_run=True)
        return
    if signal.get("paper") is not False or not signal_entry_window_open(entry_ts, time.time()):
        _skip(signal, "The signal is paper-only or outside its entry window.", persist_demo_run=True)
        return
    if not CONTROL_STATE.claim_unique_signal(unique_key):
        _skip(signal, "Duplicate signal lock rejected this signal.", persist_demo_run=True)
        return

    if not signal_has_required_checks(signal):
        _skip(signal, "Existing strategy checker verdict is not GOOD.", persist_demo_run=True)
        return

    configured_ladder = CONTROL_STATE.get_stake_ladder()
    ladder = [training_stake] if training_stake is not None else [configured_ladder[0]] * len(configured_ladder)
    risk_reserved = False
    final_verdict = "UNKNOWN"
    placed_any = False
    submission_started = False

    try:
        if training_stake is None:
            max_trades, max_total_stake = configured_demo_test_limits()
        if get_last_ntp_check()["ok"] is not True:
            _skip(signal, "NTP synchronization is missing or unhealthy.", persist_demo_run=True)
            return

        if mcp_client is None:
            from iqbot.mcp import create_mcp_client

            mcp_client = create_mcp_client()

        training_balance = _verify_training_balance(mcp_client)
        balance_id = _blitz_positive_integer(
            training_balance.get("balance_id", training_balance.get("id")), "balance_id",
        )
        _verify_training_order_scope(mcp_client)
        balance_amount = float(
            training_balance.get("amount") or training_balance.get("balance") or 0.0
        )

        realized_risk = _today_realized_loss(day_str)
        if not CONTROL_STATE.reserve_daily_risk(
            signal_id, day_str, realized_risk, ladder, balance_amount
        ):
            _skip(
                signal,
                "The full remaining ladder exceeds the 10% daily loss cap.",
                persist_demo_run=True,
            )
            return
        risk_reserved = True

        if time.time() > entry_ts + 3:
            _skip(signal, "Signal is more than 3 seconds late.", persist_demo_run=True)
            return

        step = 0
        final_verdict = "LOST_ALL"
        while step < len(ladder):
            if os.getenv("PAPER", "1").strip() != "0":
                final_verdict = "BLOCKED"
                _skip(signal, "PAPER mode was enabled before order submission.", persist_demo_run=True)
                break
            if not execution_enabled():
                final_verdict = "BLOCKED"
                _skip(signal, "One-shot demo authorization was disabled.", persist_demo_run=True)
                break
            if CONTROL_STATE.is_halted():
                final_verdict = "STOPPED"
                break

            preloaded = {}
            if training_stake is not None:
                if not wait_until(entry_ts - TRAINING_CANDLE_PRELOAD_SECONDS):
                    final_verdict = "STOPPED"
                    return
                try:
                    preloaded = {
                        size: _read_validated_candles(mcp_client, expected_asset_id, size)
                        for size in (300, 900)
                    }
                except ValueError as exc:
                    final_verdict = "STOPPED"
                    _skip(signal, f"Pre-entry market-data validation failed: {exc}", persist_demo_run=True)
                    break

            if not placed_any:
                if not wait_until(entry_ts):
                    final_verdict = "STOPPED"
                    return
                if time.time() > entry_ts + 3:
                    final_verdict = "STOPPED"
                    _skip(signal, "Signal missed the 3-second late-entry guard.", persist_demo_run=True)
                    break
            else:
                usage = get_demo_order_usage()
                if (
                    usage["trade_count"] >= max_trades
                    or usage["total_stake"] >= max_total_stake
                ):
                    final_verdict = "LIMIT_REACHED"
                    _skip(
                        signal,
                        "The hard demo order ceiling has been reached.",
                        persist_demo_run=True,
                    )
                    break

            if CONTROL_STATE.is_halted():
                final_verdict = "STOPPED"
                break
            if not placed_any and time.time() > entry_ts + 3:
                final_verdict = "STOPPED"
                _skip(signal, "Signal missed the 3-second late-entry guard.", persist_demo_run=True)
                break

            current_asset = (
                _find_open_blitz_asset(mcp_client, pair, expiry_sec, expected_asset_id=expected_asset_id)
                if training_stake is not None else _find_open_blitz_asset(mcp_client, pair, expiry_sec)
            )
            if current_asset is None:
                final_verdict = "STOPPED"
                _skip(
                    signal,
                    "Pair is closed or lacks the requested expiry before order submission.",
                    persist_demo_run=True,
                )
                break
            try:
                pre_order_candles = (
                    _refresh_training_candles(mcp_client, expected_asset_id, preloaded)
                    if training_stake is not None
                    else _validate_pre_order_market_data(mcp_client, current_asset)
                )
            except ValueError as exc:
                final_verdict = "STOPPED"
                _skip(
                    signal,
                    f"Final pre-order market-data validation failed: {exc}",
                    persist_demo_run=True,
                )
                break
            checker_score = own_signals.verify(
                mcp_client, current_asset, direction, pre_order_candles
            )
            if checker_score < 3:
                final_verdict = "STOPPED"
                _skip(
                    signal,
                    "Live GOOD checker verdict failed at entry.",
                    persist_demo_run=True,
                )
                break
            if not _passes_two_hour_zone(
                mcp_client,
                current_asset,
                direction,
                pre_order_candles[60],
            ):
                final_verdict = "STOPPED"
                _skip(
                    signal,
                    "Entry is too close to the opposing 2-hour high/low zone.",
                    persist_demo_run=True,
                )
                break
            if not placed_any and time.time() > entry_ts + 3:
                final_verdict = "STOPPED"
                _skip(
                    signal,
                    "Live entry checks exceeded the 3-second late-entry guard.",
                    persist_demo_run=True,
                )
                break

            asset_id = _blitz_positive_integer(
                current_asset.get("asset_id", current_asset.get("id")), "asset_id",
            )
            profit_percent = _blitz_positive_integer(current_asset.get("profit_percent"), "profit_percent")
            stake = ladder[step]

            def guard_order_submission() -> None:
                try:
                    policy_blocker = submission_blocker(time.time())
                except Exception:
                    raise OrderBlockedBeforeSubmission("Execution policy storage is unavailable.") from None
                if policy_blocker:
                    raise OrderBlockedBeforeSubmission(policy_blocker)
                try:
                    stopped = read_emergency_stop()
                except EmergencyStopUnavailable:
                    raise OrderBlockedBeforeSubmission(
                        "Persistent emergency-stop state could not be verified."
                    ) from None
                if stopped:
                    raise OrderBlockedBeforeSubmission("Persistent emergency stop is active.")
                if (
                    CONTROL_STATE.is_halted()
                    or os.getenv("PAPER", "1").strip() != "0"
                    or not execution_enabled()
                    or get_last_ntp_check()["ok"] is not True
                    or (not placed_any and not signal_entry_window_open(entry_ts, time.time()))
                ):
                    raise OrderBlockedBeforeSubmission("A final execution guard closed before submission.")
                try:
                    _check_pre_order_freshness(pre_order_candles)
                    if not own_signals.ema_confirmation(
                        pre_order_candles[60], direction, observed_ts=time.time(),
                    )["passed"]:
                        raise ValueError("Closed-candle EMA 9/21 no longer confirms the direction.")
                    if not same_execution_window(entry_ts, time.time()):
                        raise ValueError("The signal is outside its approved WAT execution window.")
                except ValueError as exc:
                    raise OrderBlockedBeforeSubmission(str(exc)) from exc

            guard_order_submission()
            if training_stake is None:
                reserve_demo_order(signal_id, step, day_str, stake, max_trades, max_total_stake)
            else:
                reserve_training_order(signal_id, day_str, stake)
            submission_started = True
            try:
                order_response = safe_mcp_call(
                    mcp_client,
                    "place_trade",
                    {
                        "balance_id": balance_id,
                        "asset_id": asset_id,
                        "direction": "call" if direction == "BUY" else "put",
                        "amount": stake,
                        "profit_percent": profit_percent,
                        "expiration_size": expiry_sec,
                    },
                    before_order=guard_order_submission,
                )
            except OrderBlockedBeforeSubmission as exc:
                update_demo_order(signal_id, step, "BLOCKED", error=str(exc))
                raise
            except Exception as exc:
                update_demo_order(
                    signal_id,
                    step,
                    "UNKNOWN",
                    error=type(exc).__name__,
                )
                final_verdict = "UNKNOWN"
                _execution_error(
                    signal,
                    "Order submission outcome is uncertain; no retry was attempted "
                    f"({type(exc).__name__}).",
                    persist_demo_run=True,
                )
                break
            position_id = (
                str(order_response.get("position_id") or order_response.get("id") or "")
                if isinstance(order_response, dict)
                else ""
            )
            if not position_id:
                update_demo_order(
                    signal_id,
                    step,
                    "UNKNOWN",
                    error="Broker response did not include a position ID.",
                )
                final_verdict = "UNKNOWN"
                _execution_error(
                    signal,
                    "Trade response did not include a position_id; no retry was attempted.",
                    persist_demo_run=True,
                )
                break

            placed_any = True
            update_demo_order(
                signal_id,
                step,
                "OPEN",
                position_id=position_id,
            )
            placed_iso = datetime.now(timezone.utc).isoformat()
            open_price = float((order_response or {}).get("open_price", 0.0) or 0.0)
            record_follow_step(
                day=day_str,
                signal_id=signal_id,
                level=step,
                pair=pair,
                direction=direction,
                expiry_sec=expiry_sec,
                stake=stake,
                position_id=position_id,
                placed_iso=placed_iso,
                open_price=open_price,
                result="OPEN",
            )
            SIGNAL_BUS.publish(
                {
                    "type": "step",
                    "id": signal_id,
                    "pair": pair,
                    "direction": direction,
                    "step": step,
                    "position_id": position_id,
                    "stake": stake,
                }
            )

            close_target = time.time() + expiry_sec
            # Pause and emergency stop block new orders, while a confirmed open
            # position still needs its broker settlement recorded.
            while time.time() < close_target:
                time.sleep(min(0.1, close_target - time.time()))

            settled = _poll_trade_result(mcp_client, position_id, timeout_sec=40.0)
            if settled is None:
                update_demo_order(
                    signal_id,
                    step,
                    "UNKNOWN",
                    position_id=position_id,
                    result="UNKNOWN",
                )
                record_follow_step(
                    day=day_str,
                    signal_id=signal_id,
                    level=step,
                    pair=pair,
                    direction=direction,
                    expiry_sec=expiry_sec,
                    stake=stake,
                    position_id=position_id,
                    placed_iso=placed_iso,
                    open_price=open_price,
                    result="UNKNOWN",
                )
                record_demo_test_run_error(
                    signal_id,
                    "Broker settlement was not confirmed before the result timeout.",
                )
                final_verdict = "UNKNOWN"
                SIGNAL_BUS.publish(
                    {
                        "type": "result",
                        "id": signal_id,
                        "step": step,
                        "outcome": "UNKNOWN",
                        "profit": 0.0,
                    }
                )
                break

            outcome = settled["outcome"]
            profit = (
                round(float(settled["profit"]), 2)
                if settled["profit"] is not None
                else None
            )
            record_follow_step(
                day=day_str,
                signal_id=signal_id,
                level=step,
                pair=pair,
                direction=direction,
                expiry_sec=expiry_sec,
                stake=stake,
                position_id=position_id,
                placed_iso=placed_iso,
                open_price=open_price,
                close_price=settled["close_price"],
                result=outcome,
                profit=profit,
            )
            update_demo_order(
                signal_id,
                step,
                "SETTLED",
                position_id=position_id,
                result=outcome,
                profit=profit,
                broker_settled_ts=settled.get("settled_ts"),
            )
            SIGNAL_BUS.publish(
                {
                    "type": "result",
                    "id": signal_id,
                    "step": step,
                    "outcome": outcome,
                    "profit": profit,
                }
            )

            if outcome == "WIN":
                final_verdict = f"WON_STEP_{step}"
                break
            if outcome == "CANCELED":
                final_verdict = "CANCELED"
                break
            if training_stake is not None:
                final_verdict = "EQUAL" if outcome == "EQUAL" else "LOST_ALL"
                break
            if outcome == "EQUAL":
                continue
            if step == 2:
                final_verdict = "LOST_ALL"
                break
            step += 1

    except OrderBlockedBeforeSubmission as exc:
        final_verdict = "BLOCKED"
        _skip(signal, str(exc), persist_demo_run=True)
    except DemoLimitError as exc:
        final_verdict = "LIMIT_REACHED" if placed_any else "BLOCKED"
        _skip(signal, str(exc), persist_demo_run=True)
    except PermissionError as exc:
        final_verdict = "BLOCKED"
        _skip(signal, str(exc), persist_demo_run=True)
        logger.warning("Demo-only guard rejected signal %s: %s", signal_id, exc)
    except MCPError as exc:
        final_verdict = (
            "UNKNOWN" if placed_any or submission_started else "BLOCKED"
        )
        _execution_error(
            signal,
            f"Broker MCP operation failed: {exc}",
            persist_demo_run=True,
        )
    except Exception as exc:
        final_verdict = (
            "UNKNOWN" if placed_any or submission_started else "BLOCKED"
        )
        logger.error(
            "Follower failed signal %s (%s).", signal_id, type(exc).__name__
        )
        _execution_error(
            signal,
            f"Execution blocked or stopped ({type(exc).__name__}).",
            persist_demo_run=True,
        )
    finally:
        if risk_reserved:
            CONTROL_STATE.release_daily_risk(signal_id)
        _record_verdict(day_str, signal, final_verdict)
