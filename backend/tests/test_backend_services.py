from __future__ import annotations

import csv
import os
import sys
import threading
import time
from contextlib import closing
from types import SimpleNamespace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

import pytest

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

import db_manager
import engine
import own_signals
import server
import follower_runner
from follower_runner import (
    CONTROL_STATE,
    _validate_pre_order_market_data,
    _verify_training_balance,
    execute_signal_follower,
)
from db_manager import (
    DemoLimitError,
    claim_demo_test_run,
    get_demo_test_report,
    reserve_demo_order,
    update_demo_order,
)
from ntp_clock import WAT_TZ, is_valid_slot
from rate_limiter import (
    SHARED_CANDLE_CACHE,
    CandleCache,
    RateLimitedMCPClient,
    TokenBucketRateLimiter,
)


@pytest.fixture
def temporary_database(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    database_path = tmp_path / "test-own.db"
    monkeypatch.setattr(db_manager, "DB_PATH", database_path)
    db_manager.init_own_database()
    db_manager.set_emergency_stop(False, "test-fixture")
    monkeypatch.setattr(CONTROL_STATE, "emergency_stopped", False)
    monkeypatch.setattr(CONTROL_STATE, "paused", False)
    return database_path


def test_historical_strategy_slot_parity() -> None:
    sample_path = BACKEND_DIR / "samples" / "own_gen.csv"
    with sample_path.open(newline="", encoding="utf-8") as sample_file:
        rows = list(csv.DictReader(sample_file))

    assert rows
    valid_signals = 0
    for row in rows:
        slot = datetime.strptime(
            f"{row['day']} {row['hm']}", "%Y-%m-%d %H:%M"
        ).replace(tzinfo=WAT_TZ)
        timestamp = int(slot.timestamp())
        assert is_valid_slot(timestamp), f"Historical slot outside strategy schedule: {row}"
        if row["pair"] not in ("-", "NONE"):
            valid_signals += 1
            assert row["direction"] in ("BUY", "SELL")
            assert 1 <= int(row["score"]) <= 4
    assert valid_signals > 0


def test_wat_session_and_eight_minute_boundaries() -> None:
    def slot(hour: int, minute: int) -> int:
        return int(datetime(2026, 12, 16, hour, minute, tzinfo=WAT_TZ).timestamp())

    assert is_valid_slot(slot(9, 2))
    assert is_valid_slot(slot(1, 58))
    assert not is_valid_slot(slot(9, 3))
    assert not is_valid_slot(slot(12, 2))
    assert not is_valid_slot(slot(2, 2))


def test_engine_reuses_strategy_and_blocks_mandatory_confluence(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
) -> None:
    from iqbot import confluence
    from rate_limiter import SHARED_CANDLE_CACHE

    assert temporary_database.is_file()
    SHARED_CANDLE_CACHE.clear()
    monkeypatch.setattr(
        own_signals,
        "score_pair",
        lambda client, asset, entry_ts: {
            "dir": "BUY",
            "score": 4,
            "move_atr": 1.0,
        },
    )
    monkeypatch.setattr(own_signals, "verify", lambda client, asset, direction: 3)
    state = {"blocked": True}
    monkeypatch.setattr(
        confluence,
        "votes",
        lambda candles, side: (
            {"RSIdiv": -1 if state["blocked"] else 1, "OrderBlock": 0},
            {},
        ),
    )

    class OfflineMarketClient:
        def __init__(self) -> None:
            self.trade_calls = 0

        def call(self, name: str, args: Dict[str, Any]) -> Any:
            if name == "list_assets":
                return {
                    "assets": [
                        {
                            "asset_id": "offline-eurusd",
                            "name": "EUR/USD",
                            "is_open": True,
                            "expiration_sizes_seconds": [60],
                        }
                    ]
                }
            if name == "get_candles":
                size = int(args["size"])
                count = int(args["count"])
                end = int(time.time() // size) * size
                start = end - count * size
                return {
                    "candles": [
                        {
                            "from": datetime.fromtimestamp(
                                start + index * size, timezone.utc
                            )
                            .isoformat()
                            .replace("+00:00", "Z"),
                            "to": datetime.fromtimestamp(
                                start + (index + 1) * size, timezone.utc
                            )
                            .isoformat()
                            .replace("+00:00", "Z"),
                            "open": 1.0,
                            "max": 1.1,
                            "min": 0.9,
                            "close": 1.05,
                        }
                        for index in range(count)
                    ]
                }
            if name == "place_trade":
                self.trade_calls += 1
                raise AssertionError("Signal scanning must never place a trade.")
            raise AssertionError(f"Unexpected offline MCP tool call: {name}")

    monkeypatch.setattr(own_signals, "ema_confirmation", lambda *_a, **_k: {"passed": True, "ema9": 1.05, "ema21": 1.0})
    market = OfflineMarketClient()
    slot = int(datetime(2026, 12, 16, 9, 2, tzinfo=WAT_TZ).timestamp())
    assert engine.scan(slot, market) is None

    state["blocked"] = False
    signal = engine.scan(slot + 8 * 60, market)
    assert signal is not None
    assert signal["checks"] == {
        "last_1m_candle": True,
        "m5_trend": True,
        "m15_trend": True,
    }
    candles = signal["candles_1m"]
    assert len(candles) == 32
    assert candles[-1]["ts"] - candles[0]["ts"] == 31 * 60
    assert (candles[-1]["open"], candles[-1]["high"], candles[-1]["low"], candles[-1]["close"]) == (1.0, 1.1, 0.9, 1.05)
    assert db_manager.get_latest_signals()[0]["candles_1m"] == candles
    assert market.trade_calls == 0


@pytest.mark.parametrize("paper_value", ["1", "true", ""])
def test_paper_mode_never_calls_mcp(
    monkeypatch: pytest.MonkeyPatch,
    paper_value: str,
) -> None:
    monkeypatch.setenv("PAPER", paper_value)

    class NoCallsClient:
        def call(self, name: str, args: Dict[str, Any]) -> None:
            raise AssertionError(f"PAPER mode called MCP tool {name}.")

    execute_signal_follower({"id": "paper-signal"}, NoCallsClient())


def test_training_balance_must_match_configured_demo_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("IQ_MCP_TOKEN", "test-token")
    monkeypatch.setenv("IQ_TRAINING_BALANCE_ID", "training-42")

    class WrongBalanceClient:
        def call(self, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
            return {
                "balances": [
                    {"type": "real", "id": "training-42", "amount": 1000},
                    {"type": "training", "id": "other-training", "amount": 1000},
                ]
            }

    with pytest.raises(PermissionError, match="was not verified"):
        _verify_training_balance(WrongBalanceClient())


def test_dashboard_login_token_authenticates_bearer_clients(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    from fastapi import HTTPException, Response
    from starlette.requests import Request

    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "viewer-password")
    monkeypatch.setattr(server, "SESSION_SECRET", "test-session-secret")
    response = Response()
    login_result = asyncio.run(
        server.login(
            server.LoginRequest(password="viewer-password"),
            response,
        )
    )
    token = login_result["token"]
    request = Request(
        {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/today",
            "raw_path": b"/today",
            "query_string": b"",
            "headers": [(b"authorization", f"Bearer {token}".encode())],
            "client": ("127.0.0.1", 12345),
            "server": ("localhost", 8099),
        }
    )

    server._require_auth(request)
    assert response.headers.get("set-cookie", "").startswith("wealth_ai_session=")

    invalid_request = Request(
        {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/today",
            "raw_path": b"/today",
            "query_string": b"",
            "headers": [(b"authorization", b"Bearer invalid-token")],
            "client": ("127.0.0.1", 12345),
            "server": ("localhost", 8099),
        }
    )
    with pytest.raises(HTTPException) as error:
        server._require_auth(invalid_request)
    assert error.value.status_code == 401


@pytest.mark.parametrize(
    ("balance_type", "balance_id"),
    [("real", "configured-training"), ("training", "other-training"), ("", "configured-training")],
)
def test_follower_rejects_non_training_balance_before_order(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
    balance_type: str,
    balance_id: str,
) -> None:
    monkeypatch.setenv("PAPER", "0")
    monkeypatch.setenv("DEMO_TEST_ENABLED", "1")
    monkeypatch.setenv("IQ_MCP_TOKEN", "test-token")
    monkeypatch.setenv("IQ_TRAINING_BALANCE_ID", "configured-training")
    CONTROL_STATE.resume()
    monkeypatch.setattr(CONTROL_STATE, "traded_keys", set())
    monkeypatch.setattr(follower_runner, "get_last_ntp_check", lambda: {"ok": True})

    class WrongBalanceClient:
        def __init__(self) -> None:
            self.calls = []

        def call(self, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
            self.calls.append(name)
            return {
                "balances": [
                    {
                        "type": balance_type,
                        "id": balance_id,
                        "amount": 1000,
                    }
                ]
            }

    market = WrongBalanceClient()
    claim_demo_test_run("wrong-balance-test", max_trades=1, max_total_stake=10)
    signal = {
        "id": "wrong-balance-test",
        "pair": "EUR/USD",
        "direction": "BUY",
        "expiry_min": 1,
        "entry_ts": int(time.time()) + 30,
        "paper": False,
        "checks": {
            "last_1m_candle": True,
            "m5_trend": True,
            "m15_trend": True,
        },
    }

    execute_signal_follower(signal, market)
    assert market.calls == ["list_balances"]


def test_missing_broker_authentication_blocks_balance_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("IQ_MCP_TOKEN", raising=False)
    monkeypatch.delenv("IQ_TOKEN", raising=False)

    class NoCallsClient:
        def call(self, name: str, args: Dict[str, Any]) -> None:
            raise AssertionError(f"Unauthenticated broker called {name}.")

    with pytest.raises(PermissionError, match="authentication is not configured"):
        _verify_training_balance(NoCallsClient())


def test_persistent_demo_trade_limit_and_duplicate_reservations(
    temporary_database: Path,
) -> None:
    claim_demo_test_run("limit-signal-1", max_trades=1, max_total_stake=10)
    reserve_demo_order(
        "limit-signal-1", 0, db_manager.current_wat_day(), 10, 1, 10
    )
    with pytest.raises(DemoLimitError, match="already been submitted"):
        reserve_demo_order(
            "limit-signal-1", 0, db_manager.current_wat_day(), 10, 1, 10
        )
    db_manager.finish_demo_test_run("limit-signal-1")
    with pytest.raises(DemoLimitError, match="trade limit"):
        claim_demo_test_run("limit-signal-2", max_trades=1, max_total_stake=10)


def test_total_stake_cap_is_enforced_before_reserving_order(
    temporary_database: Path,
) -> None:
    claim_demo_test_run("stake-cap-signal", max_trades=1, max_total_stake=9)
    with pytest.raises(DemoLimitError, match="total demo stake limit"):
        reserve_demo_order(
            "stake-cap-signal", 0, db_manager.current_wat_day(), 10, 1, 9
        )
    assert db_manager.get_demo_order_usage()["trade_count"] == 0


def test_subcent_amount_cannot_exceed_hard_stake_ceiling(temporary_database: Path) -> None:
    claim_demo_test_run("exact-cap", max_trades=1, max_total_stake=10)
    with pytest.raises(DemoLimitError, match="total demo stake"):
        reserve_demo_order("exact-cap", 0, db_manager.current_wat_day(), 10.001, 1, 10)
    assert db_manager.get_demo_order_usage()["trade_count"] == 0


@pytest.mark.parametrize(
    ("max_trades", "max_total_stake"),
    [(2, 10), (1, 10.01)],
)
def test_demo_execution_configuration_cannot_exceed_hard_ceilings(
    temporary_database: Path,
    max_trades: int,
    max_total_stake: float,
) -> None:
    with pytest.raises(ValueError):
        claim_demo_test_run(
            "over-limit-signal",
            max_trades=max_trades,
            max_total_stake=max_total_stake,
        )


def test_concurrent_demo_run_claims_only_allow_one_active_run(
    temporary_database: Path,
) -> None:
    barrier = threading.Barrier(2)
    outcomes = []
    outcome_lock = threading.Lock()

    def claim(signal_id: str) -> None:
        barrier.wait()
        try:
            claim_demo_test_run(signal_id, max_trades=1, max_total_stake=10)
            result = "claimed"
        except DemoLimitError:
            result = "blocked"
        with outcome_lock:
            outcomes.append(result)

    first = threading.Thread(target=claim, args=("concurrent-1",))
    second = threading.Thread(target=claim, args=("concurrent-2",))
    first.start()
    second.start()
    first.join(timeout=5)
    second.join(timeout=5)

    assert not first.is_alive()
    assert not second.is_alive()
    assert sorted(outcomes) == ["blocked", "claimed"]


@pytest.mark.parametrize(
    ("stale", "invalid_ohlc", "expected_error"),
    [
        (True, False, "is stale"),
        (False, True, "invalid OHLC"),
    ],
)
def test_pre_order_market_validation_rejects_stale_or_invalid_candles(
    stale: bool,
    invalid_ohlc: bool,
    expected_error: str,
) -> None:
    class CandleClient:
        def call(self, name: str, args: Dict[str, Any]) -> Dict[str, Any]:
            assert name == "get_candles"
            size = int(args["size"])
            count = int(args["count"])
            latest_close = int(time.time() // size) * size
            if stale and size == 60:
                latest_close -= 300
            first_open = latest_close - size * count
            high = 0.9 if invalid_ohlc else 1.1
            return {
                "candles": [
                    {
                        "from": first_open + index * size,
                        "open": 1.0,
                        "max": high,
                        "min": 0.9,
                        "close": 1.0,
                    }
                    for index in range(count)
                ]
            }

    asset = {"asset_id": "mock-asset", "is_open": True}
    with pytest.raises(ValueError, match=expected_error):
        _validate_pre_order_market_data(CandleClient(), asset)


@pytest.mark.parametrize(
    ("invalid_data", "error_text"),
    [
        ("stale", "stale"),
        ("ohlc", "invalid OHLC"),
        ("gap", "incomplete"),
        ("short", "only"),
        ("invalid_close", "inconsistent close timestamp"),
        ("ntp", "NTP synchronization"),
        ("paused_at_submission", "final execution guard"),
        ("window_closed_after_reservation", "Outside the approved execution windows"),
    ],
)
def test_follower_blocks_order_when_final_market_data_is_invalid(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
    invalid_data: str,
    error_text: str,
) -> None:
    import rate_limiter

    SHARED_CANDLE_CACHE.clear()
    monkeypatch.setenv("PAPER", "0")
    monkeypatch.setenv("DEMO_TEST_ENABLED", "1")
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")
    monkeypatch.setenv("IQ_MCP_TOKEN", "mock-token")
    monkeypatch.setenv("IQ_TRAINING_BALANCE_ID", "12345")
    monkeypatch.setenv("DEMO_TEST_MAX_TRADES", "1")
    monkeypatch.setenv("DEMO_TEST_MAX_TOTAL_STAKE", "10.00")
    monkeypatch.setattr(own_signals, "verify", lambda *_args: 3)
    monkeypatch.setattr(follower_runner, "_passes_two_hour_zone", lambda *_args: True)
    monkeypatch.setattr(CONTROL_STATE, "paused", False)
    monkeypatch.setattr(CONTROL_STATE, "emergency_stopped", False)
    monkeypatch.setattr(CONTROL_STATE, "traded_keys", set())
    monkeypatch.setattr(follower_runner, "get_last_ntp_check", lambda: {"ok": invalid_data != "ntp"})
    CONTROL_STATE.set_base_stake(10.0)

    at = datetime(2026, 12, 17, 9, 3, 10, tzinfo=WAT_TZ).timestamp()
    clock = {"now": at}
    monkeypatch.setattr(db_manager, "time", SimpleNamespace(time=lambda: clock["now"]))
    monkeypatch.setattr(own_signals, "ema_confirmation", lambda *_a, **_k: {"passed": True})

    def fake_sleep(seconds: float) -> None:
        clock["now"] += seconds

    monkeypatch.setattr(
        follower_runner,
        "time",
        SimpleNamespace(time=lambda: clock["now"], sleep=fake_sleep),
    )
    monkeypatch.setattr(
        rate_limiter,
        "SHARED_RATE_LIMITER",
        TokenBucketRateLimiter(max_calls_per_minute=60, burst_capacity=10),
    )

    class InvalidMarketClient:
        def __init__(self) -> None:
            self.order_attempts = 0

        def call(self, name: str, args: Dict[str, Any]) -> Any:
            if name == "get_capabilities":
                return {"mode": "read-write"}
            if name == "list_balances":
                return {
                    "balances": [
                        {
                            "type": "training",
                            "balance_id": 12345,
                            "amount": 1000,
                        }
                    ]
                }
            if name == "list_assets":
                return {
                    "assets": [
                        {
                            "asset_id": 67890,
                            "name": "AUD/USD",
                            "is_open": True,
                            "expiration_sizes_seconds": [60],
                            "profit_percent": 84,
                        }
                    ]
                }
            if name == "get_candles":
                size = int(args["size"])
                count = int(args["count"])
                latest_close = int(clock["now"] // size) * size
                if invalid_data == "stale" and size == 60:
                    latest_close -= 300
                first_open = latest_close - size * count
                high = 0.9 if invalid_data == "ohlc" else 1.1
                rows = [
                    {
                        "from": first_open + index * size,
                        "open": 1.0,
                        "max": high,
                        "min": 0.8,
                        "close": 1.0,
                    }
                    for index in range(count)
                ]
                if invalid_data == "gap" and size == 300:
                    del rows[-2]
                if invalid_data == "short" and size == 900:
                    rows = rows[-7:]
                if invalid_data == "invalid_close" and size == 60:
                    rows[-1]["to"] = rows[-1]["from"] + 59
                return {"candles": rows}
            raise AssertionError(f"Unexpected read MCP tool: {name}")

        def call_once(self, name: str, args: Dict[str, Any]) -> Any:
            assert name == "place_trade"
            self.order_attempts += 1
            raise AssertionError("Invalid final market data must block the order.")

    signal = {
        "id": f"invalid-market-{invalid_data}",
        "pair": "AUD/USD",
        "direction": "BUY",
        "expiry_min": 1,
        "entry_ts": int(clock["now"]) + 1,
        "paper": False,
        "checks": {
            "last_1m_candle": True,
            "m5_trend": True,
            "m15_trend": True,
        },
    }
    claim_demo_test_run(signal["id"], max_trades=1, max_total_stake=10)
    client = InvalidMarketClient()
    if invalid_data in {"paused_at_submission", "window_closed_after_reservation"}:
        real_reserve = follower_runner.reserve_demo_order

        def pause_after_reservation(*args: Any) -> None:
            real_reserve(*args)
            if invalid_data == "paused_at_submission":
                CONTROL_STATE.set_paused(True)
            else:
                clock["now"] = datetime(2026, 12, 17, 10, 0, tzinfo=WAT_TZ).timestamp()

        monkeypatch.setattr(follower_runner, "reserve_demo_order", pause_after_reservation)

    execute_signal_follower(signal, client)

    assert client.order_attempts == 0
    assert error_text in db_manager.get_demo_test_run(signal["id"])["error"]
    if invalid_data in {"paused_at_submission", "window_closed_after_reservation"}:
        with db_manager.get_connection(read_only=True) as connection:
            assert connection.execute("SELECT status FROM demo_test_orders").fetchone()[0] == "BLOCKED"
    else:
        assert db_manager.get_demo_order_usage()["trade_count"] == 0


def _prepare_preflight_state(
    monkeypatch: pytest.MonkeyPatch,
    signal_id: str,
    *,
    entry_ts: int | None = None,
) -> Dict[str, Any]:
    now = int(time.time())
    monkeypatch.setenv("PAPER", "0")
    monkeypatch.setenv("DEMO_TEST_ENABLED", "1")
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")
    monkeypatch.setenv("IQ_MCP_TOKEN", "mock-token")
    monkeypatch.setenv("IQ_TRAINING_BALANCE_ID", "mock-training-balance")
    monkeypatch.setenv("DEMO_TEST_MAX_TRADES", "1")
    monkeypatch.setenv("DEMO_TEST_MAX_TOTAL_STAKE", "10.00")
    monkeypatch.setitem(server._engine_metrics, "ntp_ok", True)
    monkeypatch.setattr(
        server,
        "_last_market_check",
        {"ok": True, "checked_ts": now},
    )
    monkeypatch.setattr(server, "_last_account_check_ts", now)
    monkeypatch.setattr(server, "_last_account_balance_amount", 1000.0)
    monkeypatch.setattr(
        server,
        "_last_account_balance_id",
        "mock-training-balance",
    )
    monkeypatch.setattr(CONTROL_STATE, "paused", False)
    monkeypatch.setattr(CONTROL_STATE, "emergency_stopped", False)
    monkeypatch.setattr(CONTROL_STATE, "traded_keys", set())
    signal = {
        "id": signal_id,
        "slot_ts": now,
        "entry_ts": now if entry_ts is None else entry_ts,
        "pair": "AUD/USD",
        "direction": "BUY",
        "expiry_min": 1,
        "paper": False,
        "checks": {"last_1m_candle": True, "m5_trend": True, "m15_trend": True},
    }
    db_manager.record_signal_event(signal)
    return signal


def test_readiness_blocks_missing_ntp_and_reports_pause_states(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
) -> None:
    signal = _prepare_preflight_state(monkeypatch, "ntp-pause-readiness")
    monkeypatch.setitem(server._engine_metrics, "ntp_ok", False)
    readiness = server._demo_test_readiness()
    assert readiness["status"] == "BLOCKED"
    assert "NTP synchronization is missing or unhealthy." in readiness["blockers"]

    monkeypatch.setitem(server._engine_metrics, "ntp_ok", True)
    monkeypatch.setattr(CONTROL_STATE, "paused", True)
    readiness = server._demo_test_readiness(signal["id"])
    assert readiness["paused"] is True
    assert "Trading is paused." in readiness["blockers"]

    monkeypatch.setattr(CONTROL_STATE, "paused", False)
    monkeypatch.setattr(CONTROL_STATE, "emergency_stopped", True)
    readiness = server._demo_test_readiness(signal["id"])
    assert readiness["emergency_stopped"] is True
    assert "Emergency stop is active." in readiness["blockers"]


def test_readiness_reports_stale_verification_and_daily_risk_exhaustion(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
) -> None:
    signal = _prepare_preflight_state(monkeypatch, "stale-risk-readiness")
    monkeypatch.setattr(
        server, "_last_account_check_ts", int(time.time()) - 121
    )
    readiness = server._demo_test_readiness(signal["id"])
    assert readiness["status"] == "STALE_VERIFICATION"
    assert readiness["training_balance_verified"] is False

    monkeypatch.setattr(server, "_last_account_check_ts", int(time.time()))
    monkeypatch.setattr(server, "_today_realized_loss", lambda _day: 10000.0)
    readiness = server._demo_test_readiness(signal["id"])
    assert readiness["status"] == "BLOCKED"
    assert readiness["daily_risk_available"] is False
    assert any("daily risk budget" in item.lower() for item in readiness["blockers"])


def test_readiness_reports_expired_and_duplicate_signals(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
) -> None:
    now = int(time.time())
    signal = _prepare_preflight_state(
        monkeypatch, "expired-readiness", entry_ts=now - 61
    )
    readiness = server._demo_test_readiness(signal["id"])
    assert readiness["status"] == "SIGNAL_NOT_ELIGIBLE"
    assert readiness["signal_expired"] is True
    assert any("expired" in item.lower() for item in readiness["signal_blockers"])

    eligible = _prepare_preflight_state(monkeypatch, "duplicate-readiness")
    claim_demo_test_run(eligible["id"], max_trades=1, max_total_stake=10)
    readiness = server._demo_test_readiness(eligible["id"])
    assert readiness["duplicate_signal_reservation"] is True
    assert any("reservation" in item.lower() for item in readiness["blockers"])
    assert readiness["readiness_scope"].startswith("Preflight only")


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("DEMO_TEST_MAX_TRADES", "2"),
        ("DEMO_TEST_MAX_TRADES", "1.0"),
        ("DEMO_TEST_MAX_TRADES", "0"),
        ("DEMO_TEST_MAX_TOTAL_STAKE", "10.0000000000000001"),
        ("DEMO_TEST_MAX_TOTAL_STAKE", "NaN"),
        ("DEMO_TEST_MAX_TOTAL_STAKE", "Infinity"),
        ("DEMO_TEST_MAX_TOTAL_STAKE", "-1"),
        ("DEMO_TEST_MAX_TOTAL_STAKE", "invalid"),
    ],
)
def test_readiness_serializes_invalid_limit_configuration(
    monkeypatch: pytest.MonkeyPatch, temporary_database: Path, variable: str, value: str
) -> None:
    from fastapi.testclient import TestClient

    _prepare_preflight_state(monkeypatch, "invalid-limits")
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValueError):
        db_manager.configured_demo_test_limits()
    response = TestClient(server.app).get("/demo-test/readiness")
    assert response.status_code == 200
    result = response.json()
    assert result["ready"] is False
    assert result["max_total_stake"] == 0
    assert any("limit configuration is invalid" in item for item in result["blockers"])


@pytest.mark.parametrize("ineligible_expiry", [5, 1.5, True, None])
def test_readiness_uses_requested_signal_and_only_reads(
    monkeypatch: pytest.MonkeyPatch, temporary_database: Path, ineligible_expiry: Any
) -> None:
    at = datetime(2026, 12, 17, 9, 3, tzinfo=WAT_TZ).timestamp()
    monkeypatch.setattr(time, "time", lambda: at)
    from fastapi.testclient import TestClient

    signal = _prepare_preflight_state(monkeypatch, "selected-signal", entry_ts=int(time.time()) + 30)
    latest = dict(
        signal, id="newer-signal", slot_ts=signal["slot_ts"] + 1, expiry_min=ineligible_expiry
    )
    late = dict(signal, id="late-signal", entry_ts=int(time.time()) - 5)
    db_manager.record_signal_event(latest)
    db_manager.record_signal_event(late)
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    connect = db_manager.get_connection

    def read_only_connection(*, read_only: bool = False):
        assert read_only
        return connect(read_only=True)

    def unexpected_side_effect(*_args, **_kwargs):
        pytest.fail("Readiness attempted to execute an external action or claim a run")

    monkeypatch.setattr(db_manager, "get_connection", read_only_connection)
    monkeypatch.setattr(follower_runner, "get_connection", read_only_connection)
    monkeypatch.setattr(db_manager, "claim_demo_test_run", unexpected_side_effect)
    monkeypatch.setattr(follower_runner, "reserve_demo_order", unexpected_side_effect)
    monkeypatch.setattr(server, "create_mcp_client", unexpected_side_effect)
    monkeypatch.setattr(server.tg_bridge, "start_polling_loop", unexpected_side_effect)
    client = TestClient(server.app)
    result = client.get("/demo-test/readiness", params={"signal_id": signal["id"]}).json()
    assert result["latest_signal"]["id"] == signal["id"]
    assert result["ready"] is True
    late_result = client.get("/demo-test/readiness", params={"signal_id": late["id"]}).json()
    assert late_result["ready"] is False
    assert late_result["signal_expired"] is False
    assert late_result["signal_entry_window_open"] is False
    default = client.get("/demo-test/readiness").json()
    assert default["latest_signal"]["id"] == latest["id"]
    assert any("ineligible expiry" in item for item in default["signal_blockers"])
    assert db_manager.get_demo_order_usage()["trade_count"] == 0
    assert db_manager.get_latest_demo_test_run() is None


@pytest.mark.parametrize(("scheduled", "settles", "stop_state"), [
    (False, False, None), (True, False, None), (True, True, None),
    (True, False, "stopped"), (True, False, "unavailable"), (True, False, "stopped_after_reservation"),
    (True, False, "missing_after_reservation"),
])
def test_demo_submission_is_never_retried_or_repeated(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
    scheduled: bool,
    settles: bool,
    stop_state: str | None,
) -> None:
    import rate_limiter
    from training_policy import training_session_at

    SHARED_CANDLE_CACHE.clear()
    monkeypatch.setenv("PAPER", "0")
    monkeypatch.setenv("DEMO_TEST_ENABLED", "0" if scheduled else "1")
    monkeypatch.setenv("AUTO_TRAINING_TRADING", "1" if scheduled else "0")
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")
    monkeypatch.setenv("IQ_MCP_TOKEN", "mock-token")
    monkeypatch.setenv("IQ_TRAINING_BALANCE_ID", "12345")
    monkeypatch.setenv("DEMO_TEST_MAX_TRADES", "1")
    monkeypatch.setenv("DEMO_TEST_MAX_TOTAL_STAKE", "10.00")
    monkeypatch.setattr(own_signals, "verify", lambda *_args: 3)
    monkeypatch.setattr(follower_runner, "_passes_two_hour_zone", lambda *_args: True)
    monkeypatch.setattr(CONTROL_STATE, "paused", False)
    monkeypatch.setattr(CONTROL_STATE, "emergency_stopped", False)
    monkeypatch.setattr(CONTROL_STATE, "traded_keys", set())
    monkeypatch.setattr(follower_runner, "get_last_ntp_check", lambda: {"ok": True})
    monkeypatch.setattr(follower_runner, "_poll_trade_result",
                        lambda *_args, **_kwargs: {"outcome": "EQUAL", "profit": 0.0, "close_price": 1.0})
    CONTROL_STATE.set_base_stake(10.0)

    now = datetime(2026, 12, 17, 9, 2, 55, tzinfo=WAT_TZ).timestamp()
    clock = {"now": now}
    monkeypatch.setattr(db_manager, "time", SimpleNamespace(time=lambda: clock["now"]))
    monkeypatch.setattr(own_signals, "ema_confirmation", lambda *_a, **_k: {"passed": True})
    entry_ts = int(now) + (5 if scheduled else 1)
    candle_reads = []

    def fake_sleep(seconds: float) -> None:
        clock["now"] += seconds

    monkeypatch.setattr(
        follower_runner,
        "time",
        SimpleNamespace(time=lambda: clock["now"], sleep=fake_sleep),
    )
    monkeypatch.setattr(
        rate_limiter,
        "SHARED_RATE_LIMITER",
        TokenBucketRateLimiter(max_calls_per_minute=60, burst_capacity=10),
    )

    class OrderClient:
        def __init__(self) -> None:
            self.order_attempts = 0

        def call(self, name: str, args: Dict[str, Any]) -> Any:
            if name == "get_capabilities":
                return {"mode": "read-write"}
            if name == "list_balances":
                return {
                    "balances": [
                        {
                            "type": "training",
                            "balance_id": 12345,
                            "amount": 1000,
                        }
                    ]
                }
            if name == "list_assets":
                return {
                    "assets": [
                        *([{
                            "asset_id": "other-asset",
                            "name": "AUD/USD",
                            "is_open": True,
                            "expiration_sizes_seconds": [60],
                            "profit_percent": 84,
                        }] if scheduled else []),
                        {
                            "asset_id": 67890,
                            "name": "AUD/USD",
                            "is_open": True,
                            "expiration_sizes_seconds": [60],
                            "profit_percent": 84,
                        }
                    ]
                }
            if name == "get_candles":
                size = int(args["size"])
                candle_reads.append((size, clock["now"]))
                count = int(args["count"])
                latest_close = int(clock["now"] // size) * size
                first_open = latest_close - size * count
                return {
                    "candles": [
                        {
                            "from": first_open + index * size,
                            "open": 1.0,
                            "max": 1.1,
                            "min": 0.9,
                            "close": 1.0,
                        }
                        for index in range(count)
                    ]
                }
            raise AssertionError(f"Unexpected read MCP tool: {name}")

        def call_once(self, name: str, args: Dict[str, Any]) -> Any:
            assert name == "place_trade"
            self.order_attempts += 1
            assert args["asset_id"] == 67890
            assert type(args["balance_id"]) is int and args["balance_id"] == 12345
            assert args["amount"] == 10.0
            if settles:
                return {"position_id": "confirmed-training-position"}
            raise TimeoutError("mock uncertain submission")

    signal = {
        "id": "uncertain-order-signal",
        "pair": "AUD/USD",
        "asset_id": 67890,
        "direction": "BUY",
        "expiry_min": 1,
        "slot_ts": entry_ts - 60,
        "entry_ts": entry_ts,
        "paper": False,
        "checks": {
            "last_1m_candle": True,
            "m5_trend": True,
            "m15_trend": True,
        },
    }
    client = OrderClient()
    if scheduled:
        monkeypatch.setattr(db_manager, "time", SimpleNamespace(time=lambda: clock["now"]))
        session = training_session_at(clock["now"])
        assert session is not None
        db_manager.record_training_session(session)
        db_manager.record_signal_event(signal)
        db_manager.claim_training_session_run(signal["id"], session, 10.0)
        if stop_state == "stopped":
            # The database can be stopped before the process observes it.
            db_manager.set_emergency_stop(True, "test-stop")
        elif stop_state == "unavailable":
            def unavailable():
                raise db_manager.EmergencyStopUnavailable("test storage failure")
            monkeypatch.setattr(follower_runner, "read_emergency_stop", unavailable)
        elif stop_state in ("stopped_after_reservation", "missing_after_reservation"):
            reserve = db_manager.reserve_training_order

            def reserve_then_stop(*args):
                reserve(*args)
                if stop_state == "stopped_after_reservation":
                    db_manager.set_emergency_stop(True, "test-stop-after-reservation")
                else:
                    with closing(db_manager.get_connection()) as connection, connection:
                        connection.execute("DROP TABLE emergency_stop_state")

            monkeypatch.setattr(follower_runner, "reserve_training_order", reserve_then_stop)
        execute_signal_follower(signal, client, training_stake=10.0)
        db_manager.finish_demo_test_run(signal["id"])
        if stop_state is not None:
            assert client.order_attempts == 0
            assert db_manager.get_demo_order_usage()["trade_count"] == int(stop_state.endswith("after_reservation"))
            run = db_manager.get_demo_test_run(signal["id"])
            assert run["status"] == "BLOCKED"
            assert "Persistent emergency" in run["error"]
            return
        if not settles:
            later = {**signal, "id": "next-scheduled-signal"}
            db_manager.record_signal_event(later)
            with pytest.raises(DemoLimitError, match="remains unresolved"):
                db_manager.claim_training_session_run(later["id"], session, 10.0)
    else:
        claim_demo_test_run(signal["id"], max_trades=1, max_total_stake=10)
        execute_signal_follower(signal, client)

    assert client.order_attempts == 1
    if scheduled:
        assert [size for size, checked in candle_reads if checked < entry_ts] == [300, 900]
        assert [size for size, checked in candle_reads if checked >= entry_ts] == [60]
    usage = db_manager.get_demo_order_usage()
    assert usage["trade_count"] == 1
    with db_manager.get_connection() as connection:
        status = connection.execute(
            "SELECT status FROM demo_test_orders WHERE signal_id = ?",
            (signal["id"],),
        ).fetchone()["status"]
    assert status == ("SETTLED" if settles else "UNKNOWN")


def test_interrupted_demo_run_is_not_replayed_after_restart(
    temporary_database: Path,
) -> None:
    claim_demo_test_run("interrupted-signal", max_trades=1, max_total_stake=10)
    assert db_manager.recover_interrupted_demo_test_runs() == 1
    run = db_manager.get_demo_test_run("interrupted-signal")
    assert run is not None
    assert run["status"] == "INTERRUPTED"
    assert db_manager.get_demo_order_usage()["active_run"] is None
    with pytest.raises(DemoLimitError, match="already has"):
        claim_demo_test_run("interrupted-signal", max_trades=1, max_total_stake=10)


def test_training_session_accounts_for_midnight_and_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from training_policy import training_scheduling_enabled, training_session_at

    evening = training_session_at(datetime(2026, 12, 17, 21, tzinfo=WAT_TZ).timestamp())
    overnight = training_session_at(datetime(2026, 12, 18, 1, 59, tzinfo=WAT_TZ).timestamp())
    assert evening == overnight
    assert evening is not None
    assert evening.key == "2026-12-17:night"
    assert training_session_at(datetime(2026, 12, 18, 2, tzinfo=WAT_TZ).timestamp()) is None
    monkeypatch.setenv("AUTO_TRAINING_TRADING", "1")
    monkeypatch.setenv("PAPER", "0")
    monkeypatch.setenv("DEMO_TEST_ENABLED", "0")
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")
    assert training_scheduling_enabled()
    monkeypatch.setenv("DEMO_TEST_ENABLED", "1")
    assert not training_scheduling_enabled()


@pytest.mark.parametrize(("stake", "orders", "blocker"), [
    (2.5, 20, "order ceiling"), (10.0, 10, "cumulative stake ceiling"),
])
def test_training_reservations_enforce_session_limits(
    monkeypatch: pytest.MonkeyPatch, temporary_database: Path,
    stake: float, orders: int, blocker: str,
) -> None:
    from training_policy import training_session_at

    now = int(datetime(2026, 12, 17, 10, tzinfo=WAT_TZ).timestamp())
    session = training_session_at(now)
    assert session is not None
    monkeypatch.setattr(db_manager, "time", SimpleNamespace(time=lambda: now))
    db_manager.record_training_session(session)
    for number in range(orders + 1):
        signal_id = f"recorded-training-{number}"
        db_manager.record_signal_event({
            "id": signal_id, "slot_ts": now - 60, "entry_ts": now, "paper": False,
        })
        if number == orders:
            with pytest.raises(DemoLimitError, match=blocker):
                db_manager.claim_training_session_run(signal_id, session, stake)
            break
        db_manager.claim_training_session_run(signal_id, session, stake)
        with pytest.raises(DemoLimitError, match="per-order"):
            db_manager.reserve_training_order(signal_id, "2026-12-17", 10.01)
        db_manager.reserve_training_order(signal_id, "2026-12-17", stake)
        db_manager.update_demo_order(signal_id, 0, "SETTLED", position_id=f"position-{number}",
                                     result="WIN", profit=1.0)
        db_manager.finish_demo_test_run(signal_id)

    usage = db_manager.get_training_session_usage(session.key)
    assert usage["reservations"] == usage["confirmed_orders"] == orders
    assert usage["reserved_stake"] == stake * orders
    assert usage["settled_profit_loss"] == orders


def test_training_session_reports_shortfall_once(temporary_database: Path) -> None:
    from training_policy import training_session_at
    from training_scheduler import _send_session_reports

    now = int(datetime(2026, 12, 17, 22, tzinfo=WAT_TZ).timestamp())
    session = training_session_at(now)
    assert session is not None
    db_manager.record_training_session(session)
    messages = []

    class Recipient:
        def verify_client_destination(self):
            pass

        def send_verified_client_message(self, body):
            messages.append(body)
            return {"message_id": 321}

    _send_session_reports(Recipient(), session.end_ts - 1)
    assert not messages
    _send_session_reports(Recipient(), session.end_ts)
    _send_session_reports(Recipient(), session.end_ts + 60)
    assert len(messages) == 1
    assert "NIGHT TRAINING SESSION" in messages[0]
    assert "No broker-confirmed orders." in messages[0]
    assert "Wins 0 ✅ | Losses 0 ❌ | Win rate N/A" in messages[0]
    assert "Target shortfall: 10" in messages[0]
    assert db_manager.get_telegram_deliveries()[0]["message_id"] == 321


def test_training_report_lists_only_confirmed_orders_in_its_session(temporary_database: Path) -> None:
    from training_policy import training_session_at
    from training_scheduler import _send_session_reports

    now = int(datetime(2026, 12, 17, 10, tzinfo=WAT_TZ).timestamp())
    session = training_session_at(now)
    assert session is not None
    db_manager.record_training_session(session)
    with closing(db_manager.get_connection()) as connection, connection:
        for index, (pair, direction, result) in enumerate(
            [("EUR/USD", "BUY", "WIN"), ("GBP/USD", "SELL", "LOSS"),
             ("NZD/USD", "BUY", None), ("USD/JPY", "SELL", None)]
        ):
            signal_id = str(index)
            connection.execute("INSERT INTO training_session_runs VALUES (?, ?)", (signal_id, session.key))
            position = f"test-position-{index}" if index < 3 else None
            connection.execute(
                """INSERT INTO demo_test_orders
                   (signal_id, level, day, stake, status, position_id, result, created_ts, updated_ts)
                   VALUES (?, 0, '2026-12-17', 10, ?, ?, ?, ?, ?)""",
                (signal_id, "SETTLED" if result else "OPEN" if position else "UNKNOWN",
                 position, result, now + index, now + index),
            )
            if position:
                connection.execute(
                    """INSERT INTO follow (signal, level, pair, direction, position_id, placed)
                       VALUES (?, 0, ?, ?, ?, ?)""",
                    (signal_id, pair, direction, position, f"2026-12-17T09:0{index}:00+00:00"),
                )
    messages = []
    recipient = SimpleNamespace(
        verify_client_destination=lambda: None,
        send_verified_client_message=lambda message: messages.append(message) or {"message_id": 500},
    )
    _send_session_reports(recipient, session.end_ts)

    assert len(messages) == 1
    report = messages[0]
    assert "✅ 10:00 AM EUR/USD BUY — Entry" in report
    assert "❌ 10:01 AM GBP/USD SELL — Entry · Loss" in report
    assert "⏳ 10:02 AM NZD/USD BUY — Entry · Pending settlement" in report
    assert "USD/JPY" not in report and "test-position" not in report
    assert "Wins 1 ✅ | Losses 1 ❌ | Win rate 50.0%" in report


def test_existing_daily_risk_limit_is_not_weakened() -> None:
    key = "risk-limit-test"
    assert not CONTROL_STATE.reserve_daily_risk(
        key,
        db_manager.current_wat_day(),
        realized_risk=0,
        ladder=[10, 20, 40],
        balance=100,
    )
    CONTROL_STATE.release_daily_risk(key)


def test_market_data_check_rejects_missing_candles() -> None:
    class MissingCandleClient:
        def tools(self) -> list[str]:
            return ["list_balances", "list_assets", "get_candles"]

        def call(self, name: str, args: Dict[str, Any]) -> Any:
            if name == "list_balances":
                return {"balances": [{"type": "training", "id": "test-balance"}]}
            if name == "list_assets":
                return {
                    "assets": [
                        {
                            "asset_id": "test-asset",
                            "name": "EUR/USD",
                            "is_open": True,
                        }
                    ]
                }
            if name == "get_candles":
                return {"candles": []}
            raise AssertionError(f"Unexpected market-data call: {name}")

    result = engine.check_market_data(MissingCandleClient())
    assert result["authentication"]["ok"] is True
    assert result["assets"]["ok"] is True
    assert result["candles"]["ok"] is False
    assert result["ok"] is False
    assert "required" in result["candles"]["error"]


def test_market_data_check_validates_candle_freshness_and_completeness() -> None:
    now = int(time.time())
    latest_close = now - (now % 60)
    latest_open = latest_close - 60

    class CompleteMarketClient:
        def tools(self) -> list[str]:
            return ["list_balances", "list_assets", "get_candles"]

        def call(self, name: str, args: Dict[str, Any]) -> Any:
            if name == "list_balances":
                return {"balances": [{"type": "training", "id": "test-balance"}]}
            if name == "list_assets":
                return {
                    "assets": [
                        {
                            "asset_id": "test-asset",
                            "name": "EUR/USD",
                            "is_open": True,
                        }
                    ]
                }
            if name == "get_candles":
                return {
                    "candles": [
                        {
                            "from": latest_open - (59 - index) * 60,
                            "open": 1.0,
                            "max": 1.1,
                            "min": 0.9,
                            "close": 1.05,
                        }
                        for index in range(60)
                    ]
                }
            raise AssertionError(f"Unexpected market-data call: {name}")

    result = engine.check_market_data(
        CompleteMarketClient(), now_ts=now, min_candles=60
    )
    assert result["authentication"]["ok"] is True
    assert result["candles"]["complete"] is True
    assert result["candles"]["fresh"] is True
    assert result["candles"]["latest_close_ts"] == latest_close
    assert result["ok"] is True


@pytest.mark.parametrize(
    ("missing_index", "age_minutes", "expected_error"),
    [(None, 10, "not fresh"), (30, 0, "not contiguous")],
)
def test_market_data_check_rejects_stale_or_incomplete_candles(
    missing_index: int | None,
    age_minutes: int,
    expected_error: str,
) -> None:
    now = int(time.time())
    latest_close = now - (now % 60) - age_minutes * 60
    latest_open = latest_close - 60
    timestamps = [
        latest_open - index * 60 for index in reversed(range(61))
        if index != missing_index
    ][-60:]

    class CandleClient:
        def tools(self) -> list[str]:
            return ["list_balances", "list_assets", "get_candles"]

        def call(self, name: str, args: Dict[str, Any]) -> Any:
            if name == "list_balances":
                return {"balances": [{"type": "training", "id": "test-balance"}]}
            if name == "list_assets":
                return {"assets": [{"asset_id": "test", "is_open": True}]}
            return {
                "candles": [
                    {
                        "from": timestamp,
                        "open": 1,
                        "max": 2,
                        "min": 0,
                        "close": 1.5,
                    }
                    for timestamp in timestamps
                ]
            }

    result = engine.check_market_data(
        CandleClient(), now_ts=now, min_candles=60
    )
    assert result["candles"]["ok"] is False
    assert expected_error in result["candles"]["error"]


def test_demo_execution_endpoint_blocks_while_paper_mode_is_enabled(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
    tmp_path: Path,
) -> None:
    from fastapi.testclient import TestClient

    monkeypatch.setattr(server, "LOCK_FILE", tmp_path / "paper-mode.lock")
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    monkeypatch.setattr(server, "check_ntp_drift", lambda **kwargs: (True, 0.0))
    monkeypatch.setenv("PAPER", "1")
    monkeypatch.setenv("DEMO_TEST_ENABLED", "1")
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")

    assert temporary_database.is_file()
    with TestClient(server.app) as client:
        response = client.post(
            "/demo-test/execute",
            json={"signal_id": "cannot-run", "confirm_demo_only": True},
        )

    assert response.status_code == 409
    assert "PAPER mode is enabled" in response.json()["detail"]


def test_unresolved_demo_trade_report_does_not_invent_profit(
    temporary_database: Path,
) -> None:
    day = db_manager.current_wat_day()
    claim_demo_test_run("unresolved-signal", max_trades=1, max_total_stake=10)
    reserve_demo_order("unresolved-signal", 0, day, 10, 1, 10)
    update_demo_order(
        "unresolved-signal",
        0,
        "UNKNOWN",
        position_id="unresolved-position",
        result="UNKNOWN",
    )
    db_manager.record_follow_step(
        day=day,
        signal_id="unresolved-signal",
        level=0,
        pair="EUR/USD",
        direction="BUY",
        expiry_sec=60,
        stake=10,
        position_id="unresolved-position",
        placed_iso=datetime.now(timezone.utc).isoformat(),
        result="UNKNOWN",
        profit=None,
    )

    report = get_demo_test_report(day)
    assert report["trade_count"] == 1
    assert report["unresolved_trades"] == 1
    assert report["actual_profit_loss"] is None
    assert report["win_rate"] is None


def test_demo_report_uses_actual_test_database_records(
    temporary_database: Path,
) -> None:
    day = db_manager.current_wat_day()
    claim_demo_test_run("settled-signal", max_trades=1, max_total_stake=10)
    reserve_demo_order("settled-signal", 0, day, 10, 1, 10)
    update_demo_order(
        "settled-signal",
        0,
        "SETTLED",
        position_id="settled-position",
        result="WIN",
        profit=8.4,
    )
    db_manager.record_follow_step(
        day=day,
        signal_id="settled-signal",
        level=0,
        pair="EUR/USD",
        direction="BUY",
        expiry_sec=60,
        stake=10,
        position_id="settled-position",
        placed_iso=datetime.now(timezone.utc).isoformat(),
        result="WIN",
        profit=8.4,
    )

    report = get_demo_test_report(day)
    assert report["account_type"] == "DEMO"
    assert report["trade_count"] == 1
    assert report["wins"] == 1
    assert report["losses"] == 0
    assert report["total_stake"] == 10
    assert report["actual_profit_loss"] == 8.4
    assert report["win_rate"] == 100


def test_report_and_dashboard_endpoints_return_actual_demo_records(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
    tmp_path: Path,
) -> None:
    from fastapi.testclient import TestClient

    day = db_manager.current_wat_day()
    claim_demo_test_run("api-report-signal", max_trades=1, max_total_stake=10)
    reserve_demo_order("api-report-signal", 0, day, 10, 1, 10)
    update_demo_order(
        "api-report-signal",
        0,
        "SETTLED",
        position_id="api-report-position",
        result="LOSS",
        profit=-10,
    )
    db_manager.record_follow_step(
        day=day,
        signal_id="api-report-signal",
        level=0,
        pair="EUR/USD",
        direction="SELL",
        expiry_sec=60,
        stake=10,
        position_id="api-report-position",
        placed_iso=datetime.now(timezone.utc).isoformat(),
        result="LOSS",
        profit=-10,
    )

    class MockReportBridge:
        def send_client_demo_report(self, report: Dict[str, Any]) -> Dict[str, Any]:
            assert report["account_type"] == "DEMO"
            assert report["actual_profit_loss"] == -10
            return {"delivered": True, "message_id": 456}

    monkeypatch.setattr(server, "TelegramBridge", MockReportBridge)
    monkeypatch.setattr(server, "LOCK_FILE", tmp_path / "report-api.lock")
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    monkeypatch.setattr(server, "check_ntp_drift", lambda **kwargs: (True, 0.0))
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")

    assert temporary_database.is_file()
    with TestClient(server.app) as client:
        report_response = client.get(f"/reports/demo-test/{day}")
        history_response = client.get("/trades")
        stats_response = client.get("/demo-test/stats?days=7")
        delivery_response = client.post(
            "/reports/demo-test/send",
            json={"day": day, "confirm_client_delivery": True},
        )

    assert report_response.status_code == 200
    assert report_response.json()["actual_profit_loss"] == -10
    assert history_response.json()["trades"][0]["position_id"] == "api-report-position"
    assert stats_response.json()["losses"] == 1
    assert delivery_response.status_code == 200
    assert delivery_response.json()["delivered"] is True
    assert delivery_response.json()["message_id"] == 456


def test_dashboard_ignores_legacy_rows_not_recorded_by_active_demo_path(
    temporary_database: Path,
) -> None:
    day = db_manager.current_wat_day()
    db_manager.record_gen_slot(day, "09:02", "EUR/USD", "BUY", 4, 1.0)
    db_manager.record_follow_step(
        day=day,
        signal_id="legacy-signal",
        level=0,
        pair="EUR/USD",
        direction="BUY",
        expiry_sec=60,
        stake=10,
        position_id="legacy-position",
        placed_iso=datetime.now(timezone.utc).isoformat(),
        result="WIN",
        profit=8.4,
    )

    summary = db_manager.get_today_summary(day)
    stats = db_manager.get_scoreboard_stats(days=1)
    assert summary["slots"] == []
    assert summary["steps"] == []
    assert stats["signals_generated"] == 0
    assert stats["net_profit"] is None


def test_client_report_delivery_failure_is_safe_and_explicit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import httpx
    import telegram_bridge

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "token-must-not-leak")
    monkeypatch.setenv("TELEGRAM_OWNER_CHAT_ID", "owner-chat")
    monkeypatch.setenv("CLIENT_TELEGRAM_CHAT_ID", "client-chat")

    class FailingClient:
        def __init__(self, timeout: float) -> None:
            pass

        def __enter__(self) -> "FailingClient":
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def post(self, url: str, json: Dict[str, Any]) -> None:
            raise httpx.ConnectError("offline")

    monkeypatch.setattr(telegram_bridge.httpx, "Client", FailingClient)
    bridge = telegram_bridge.TelegramBridge()
    with pytest.raises(telegram_bridge.TelegramDeliveryError) as error:
        bridge.send_client_demo_report(
            {
                "account_type": "DEMO",
                "test_date": "2026-12-16",
                "trade_count": 0,
                "wins": 0,
                "losses": 0,
                "unresolved_trades": 0,
                "unconfirmed_order_attempts": 0,
                "total_stake": None,
                "actual_profit_loss": None,
                "win_rate": None,
            }
        )
    assert "failed" in str(error.value)
    assert "token-must-not-leak" not in str(error.value)


def test_client_report_delivery_confirms_telegram_message_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import telegram_bridge

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "mock-token")
    monkeypatch.setenv("TELEGRAM_OWNER_CHAT_ID", "owner-chat")
    monkeypatch.setenv("CLIENT_TELEGRAM_CHAT_ID", "client-chat")

    class MockResponse:
        status_code = 200

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Dict[str, Any]:
            return {"ok": True, "result": {"message_id": 321}}

    class MockClient:
        def __init__(self, timeout: float) -> None:
            pass

        def __enter__(self) -> "MockClient":
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def post(self, url: str, json: Dict[str, Any]) -> MockResponse:
            assert json["chat_id"] == "client-chat"
            assert "DEMO ACCOUNT ACTIVITY" in json["text"]
            return MockResponse()

    monkeypatch.setattr(telegram_bridge.httpx, "Client", MockClient)
    delivery = telegram_bridge.TelegramBridge().send_client_demo_report(
        {
            "account_type": "DEMO",
            "test_date": "2026-12-16",
            "trade_count": 0,
            "wins": 0,
            "losses": 0,
            "unresolved_trades": 0,
            "unconfirmed_order_attempts": 0,
            "total_stake": None,
            "actual_profit_loss": None,
            "win_rate": None,
        }
    )
    assert delivery == {"delivered": True, "message_id": 321}


def test_rate_limiter_enforces_local_budget() -> None:
    limiter = TokenBucketRateLimiter(max_calls_per_minute=60, burst_capacity=1)
    assert limiter.acquire(timeout=0)
    assert not limiter.acquire(timeout=0.01)


def test_trade_submission_uses_single_call_when_supported() -> None:
    from rate_limiter import safe_mcp_call

    class SingleCallClient:
        def __init__(self) -> None:
            self.regular_calls = 0
            self.single_calls = 0

        def call(self, name: str, args: Dict[str, Any]) -> None:
            self.regular_calls += 1
            raise AssertionError("Trade submission must not use the retrying call method.")

        def call_once(self, name: str, args: Dict[str, Any]) -> Dict[str, str]:
            self.single_calls += 1
            return {"position_id": "demo-position"}

    market = SingleCallClient()
    result = safe_mcp_call(
        market,
        "place_trade",
        {"amount": 10, "balance_id": "training"},
    )
    assert result == {"position_id": "demo-position"}
    assert market.single_calls == 1
    assert market.regular_calls == 0


def test_order_rpc_is_not_replayed_after_session_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import urllib.error

    from iqbot.mcp import MCP, MCPError

    client = MCP("https://mcp.invalid", token="mock-token")
    client.sid = "mock-session"
    calls = 0

    def rejected_order(body: Dict[str, Any]) -> None:
        nonlocal calls
        calls += 1
        raise urllib.error.HTTPError(
            "https://mcp.invalid", 404, "not found", hdrs=None, fp=None
        )

    monkeypatch.setattr(client, "_post", rejected_order)
    with pytest.raises(MCPError, match="HTTP 404"):
        client.call_once("place_trade", {"amount": 10})
    assert calls == 1


def test_order_submission_requires_non_retryable_mcp_method() -> None:
    from rate_limiter import safe_mcp_call

    class RetryingClient:
        def call(self, name: str, args: Dict[str, Any]) -> None:
            raise AssertionError("Order must not fall back to the retryable call method.")

    with pytest.raises(RuntimeError, match="non-retryable order method"):
        safe_mcp_call(RetryingClient(), "place_trade", {"amount": 10})


def test_stale_candle_cache_is_not_used_for_strategy_calls() -> None:
    SHARED_CANDLE_CACHE.clear()
    SHARED_CANDLE_CACHE.merge_and_get(
        "stale-asset",
        60,
        [(int(time.time()) - 3600, 1.0, 1.1, 0.9, 1.0)],
    )
    assert RateLimitedMCPClient._cached_response("stale-asset", 60, 1) is None


def test_candle_cache_excludes_open_candles() -> None:
    candles = [
        {
            "from": "1970-01-01T00:15:40Z",
            "open": 1,
            "max": 2,
            "min": 0,
            "close": 1.5,
        },
        {
            "from": "1970-01-01T00:15:41Z",
            "open": 1,
            "max": 2,
            "min": 0,
            "close": 1.5,
        },
    ]
    assert len(CandleCache.sanitize_closed(candles, 60, now_ts=1000)) == 1


def test_today_endpoint_returns_full_backfill(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
    tmp_path: Path,
) -> None:
    from fastapi.testclient import TestClient

    import server

    assert temporary_database.is_file()
    monkeypatch.setattr(server, "LOCK_FILE", tmp_path / "wealth_ai.lock")
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    monkeypatch.setattr(server, "check_ntp_drift", lambda **kwargs: (True, 0.2))
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")
    day = db_manager.current_wat_day()
    db_manager.record_gen_slot(day, "09:02", "EUR/USD", "BUY", 4, 1.25)
    slot_ts = int(
        datetime.strptime(f"{day} 09:02", "%Y-%m-%d %H:%M")
        .replace(tzinfo=WAT_TZ)
        .timestamp()
    )
    db_manager.record_signal_event(
        {
            "id": f"{day}T09:02-EURUSD",
            "slot_ts": slot_ts,
            "entry_ts": slot_ts + 60,
            "pair": "EUR/USD",
            "direction": "BUY",
            "score": 4,
            "move_atr": 1.25,
            "paper": True,
        }
    )
    db_manager.record_conf_candidate(
        day, "09:02", "EUR/USD", "BUY", {"RSIdiv": 1}, taken=1
    )

    with TestClient(server.app) as client:
        health_response = client.get("/health")
        stats_response = client.get("/stats?days=7")
        response = client.get("/today")

    assert health_response.status_code == 200
    assert health_response.json()["demo_only"] is True
    assert stats_response.status_code == 200
    assert response.status_code == 200
    payload = response.json()
    assert payload["day"] == day
    assert payload["slots"] == [
        {
            "day": day,
            "hm": "09:02",
            "pair": "EUR/USD",
            "direction": "BUY",
            "score": 4,
            "move_atr": 1.25,
        }
    ]
    assert payload["candidates"][0]["pair"] == "EUR/USD"
    assert "why" not in payload
    assert payload["demo_only"] is True
    assert payload["stats"]["signals_generated"] == 1


def test_dashboard_password_sets_secure_http_only_cookie(
    monkeypatch: pytest.MonkeyPatch,
    temporary_database: Path,
    tmp_path: Path,
) -> None:
    from fastapi.testclient import TestClient

    import server

    monkeypatch.setattr(server, "LOCK_FILE", tmp_path / "auth-test.lock")
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "test-password")
    monkeypatch.setattr(server, "check_ntp_drift", lambda **kwargs: (True, 0.2))
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")

    with TestClient(server.app, base_url="https://testserver") as client:
        assert client.get("/today").status_code == 401
        denied = client.post(
            "/auth/login", json={"password": "incorrect"}
        )
        assert denied.status_code == 401
        login = client.post("/auth/login", json={"password": "test-password"})
        assert login.status_code == 200
        set_cookie = login.headers["set-cookie"].lower()
        assert "httponly" in set_cookie
        assert "secure" in set_cookie
        assert "samesite=strict" in set_cookie
        assert client.get("/today").status_code == 200


def test_server_lock_is_exclusive_and_releasable(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import server

    monkeypatch.setattr(server, "LOCK_FILE", tmp_path / "lock-test")
    monkeypatch.setattr(db_manager, "DB_PATH", tmp_path / "lock-test.db")
    server._acquire_single_instance_lock()
    try:
        assert (tmp_path / "lock-test.db.scheduler.lock").is_file()
        with pytest.raises(RuntimeError, match="already holds"):
            server._acquire_single_instance_lock()
    finally:
        server._release_single_instance_lock()

    server._acquire_single_instance_lock()
    server._release_single_instance_lock()


def test_dashboard_summary_uses_recorded_signals_and_settled_orders(
    monkeypatch: pytest.MonkeyPatch, temporary_database: Path
) -> None:
    from fastapi.testclient import TestClient

    signal = _prepare_preflight_state(monkeypatch, "dashboard-record")
    db_manager.record_signal_event(dict(signal, paper=True))
    db_manager.record_gen_slot(db_manager.current_wat_day(), "14:02", None, None, 0)
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    client = TestClient(server.app)
    response = client.get("/dashboard/summary")
    assert response.status_code == 200
    snapshot = response.json()
    assert snapshot["counts"] == {
        "total": 1, "buys": 1, "sells": 0, "no_signal_slots": 1, "stake_exposure": 0
    }
    assert snapshot["performance"]["win_rate"] is None
    assert snapshot["performance"]["actual_profit_loss"] is None
    assert client.get("/signals/latest").json()["signals"][0]["paper"] is True
    assert client.get("/trades").json()["trades"] == []


def test_manual_scan_reuses_a_recorded_slot_and_never_sends_an_order(
    monkeypatch: pytest.MonkeyPatch, temporary_database: Path
) -> None:
    from fastapi.testclient import TestClient

    slot = int(time.time())
    calls = []
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    monkeypatch.setitem(server._engine_metrics, "ntp_ok", True)
    monkeypatch.setattr(server, "next_slot_info", lambda _now: {
        "slot_ts": slot, "scan_start_ts": slot - 5,
    })

    def fake_scan(slot_ts, **kwargs):
        calls.append(slot_ts)
        assert kwargs["raise_on_broker_failure"] is True
        hm = datetime.fromtimestamp(slot_ts, tz=WAT_TZ).strftime("%H:%M")
        db_manager.record_gen_slot(db_manager.current_wat_day(slot_ts), hm, None, None, 0)
        return None

    monkeypatch.setattr(server, "scan", fake_scan)
    client = TestClient(server.app)
    first, second = (client.post("/signals/scan") for _ in range(2))
    assert first.status_code == second.status_code == 200
    assert first.json()["signal"] is None
    assert second.json()["order_submitted"] is False
    assert "already evaluated" in second.json()["message"]
    assert calls == [slot]
    assert db_manager.get_demo_order_usage()["trade_count"] == 0


@pytest.mark.parametrize("failure", [None, "rejected", "unknown"])
def test_client_telegram_reports_record_status_and_prevent_repeat_delivery(
    monkeypatch: pytest.MonkeyPatch, temporary_database: Path, failure: str | None
) -> None:
    from fastapi.testclient import TestClient
    from telegram_bridge import TelegramDeliveryError

    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    monkeypatch.setattr(server.tg_bridge, "verify_client_destination", lambda: None)
    attempts = []

    def fake_send(text):
        attempts.append(text)
        if failure and len(attempts) == 1:
            raise TelegramDeliveryError("Mock send failed.", retry_safe=failure == "rejected")
        return {"delivered": True, "message_id": 234}

    monkeypatch.setattr(server.tg_bridge, "send_verified_client_message", fake_send)
    client = TestClient(server.app)
    body = {"kind": "integration_test", "confirm_client_delivery": True}
    first = client.post("/telegram/report", json=body)
    assert first.status_code == (502 if failure else 200)
    history = client.get("/telegram/status").json()["deliveries"]
    assert history[0]["status"] == {None: "DELIVERED", "rejected": "FAILED", "unknown": "UNKNOWN"}[failure]
    second = client.post("/telegram/report", json=body)
    assert second.status_code == (200 if failure == "rejected" else 409)
    assert len(attempts) == (2 if failure == "rejected" else 1)
    assert "TELEGRAM INTEGRATION TEST" in attempts[0]
    assert "Settled P/L: N/A" in attempts[0]


def test_failed_telegram_authentication_is_visible_without_sending(
    monkeypatch: pytest.MonkeyPatch, temporary_database: Path
) -> None:
    from fastapi.testclient import TestClient
    from telegram_bridge import TelegramDeliveryError

    def unauthorized():
        raise TelegramDeliveryError("Telegram getMe returned HTTP 404.")

    def unexpected_send(_text):
        pytest.fail("A report must never send after Telegram authentication fails")

    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    monkeypatch.setattr(server.tg_bridge, "verify_client_destination", unauthorized)
    monkeypatch.setattr(server.tg_bridge, "send_verified_client_message", unexpected_send)
    client = TestClient(server.app)
    response = client.post(
        "/telegram/report", json={"kind": "system", "confirm_client_delivery": True}
    )
    assert response.status_code == 502
    assert client.get("/telegram/status").json()["deliveries"][0]["status"] == "FAILED"
