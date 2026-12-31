from datetime import datetime, timezone

import pytest

import db_manager
import engine
import signal_only
from iqbot import confluence
from ntp_clock import next_slot_info
from telegram_bridge import TelegramDeliveryError
from training_policy import training_session_at


@pytest.fixture
def journal(tmp_path, monkeypatch):
    monkeypatch.setattr(db_manager, "DB_PATH", tmp_path / "test.sqlite3")
    monkeypatch.setattr(db_manager, "DB_PROFILE", "development")
    for key, value in {"SIGNAL_ONLY_ENABLED": "1", "PAPER": "1", "DEMO_TEST_ENABLED": "0",
                       "DISABLE_BACKGROUND_WORKERS": "1", "AUTO_TRAINING_TRADING": "0"}.items():
        monkeypatch.setenv(key, value)
    db_manager.init_own_database()
    return tmp_path


@pytest.fixture
def slot(journal, monkeypatch):
    start = int(datetime(2026, 12, 20, 8, tzinfo=timezone.utc).timestamp())
    slot = next_slot_info(start)
    monkeypatch.setattr(signal_only.time, "time", lambda: slot["slot_ts"])
    return slot


class Broker:
    def __init__(self, *, broken=False):
        self.calls = []
        self.broken = broken

    def call(self, name, args):
        self.calls.append((name, args))
        if name == "list_assets":
            if self.broken:
                raise RuntimeError("Unavailable")
            return [{"asset_id": 78192, "name": "EUR/USD (OTC)", "is_open": True, "expiration_sizes_seconds": [60, 120]}]
        assert name == "get_candles"
        size = args["size"]
        now = int(signal_only.time.time())
        close = now - now % size
        return {"candles": [
            {"from": datetime.fromtimestamp(close - index * size, timezone.utc).isoformat(),
             "open": 1.0, "max": 1.01, "min": 0.99, "close": 1.0}
            for index in range(args["count"], 0, -1)
        ]}


class Telegram:
    def __init__(self, error=None):
        self.messages = []
        self.error = error

    def client_configuration(self):
        return {"configured": True}

    def verify_client_destination(self):
        pass

    def send_verified_client_message(self, text):
        self.messages.append(text)
        if self.error:
            raise self.error
        return {"message_id": 42}


def test_scanner_evaluates_actual_strategy_on_three_timeframes_without_execution(slot):
    broker = Broker()
    client = signal_only.MarketDataClient(broker)
    with pytest.raises(ValueError):
        client.call("place_trade")
    signal_only.scan_slot(slot, client)
    calls = list(broker.calls)
    signal_only.scan_slot(slot, client)
    assert broker.calls == calls
    assert {args["size"] for name, args in calls if name == "get_candles"} == {60, 300, 900}
    result = signal_only.scanner_status(slot["slot_ts"])
    assert result["latest_slot"]["reason"] == "No qualifying signals."
    assert result["last_successful_scan_ts"] == slot["slot_ts"]
    assert db_manager.get_latest_signals() == []
    assert db_manager.get_demo_trade_history() == []
    assert db_manager.read_emergency_stop() is True


def test_blocked_and_failed_slots_have_distinct_outcomes(slot, monkeypatch):
    signal_only.scan_slot(slot, signal_only.MarketDataClient(Broker(broken=True)))
    result = signal_only.scanner_status(slot["slot_ts"])
    assert result["latest_slot"]["status"] == "BLOCKED"
    assert result["last_failed_scan_ts"] is None
    next_slot = next_slot_info(slot["entry_ts"])
    monkeypatch.setattr(signal_only.time, "time", lambda: next_slot["slot_ts"])

    def fail(*args, **kwargs):
        raise ValueError("Do not persist raw errors.")

    monkeypatch.setattr(signal_only, "scan", fail)
    signal_only.scan_slot(next_slot, signal_only.MarketDataClient(Broker()))
    result = signal_only.scanner_status(next_slot["slot_ts"])
    assert result["latest_slot"]["status"] == "FAILED"
    assert result["last_failed_scan_ts"] == next_slot["slot_ts"]
    assert "Do not persist" not in result["last_issue"]["reason"]


def test_qualified_signal_and_notifications_deduplicate_with_active_stop(slot, monkeypatch):
    monkeypatch.setattr("own_signals.score_pair", lambda *_: {"dir": "BUY", "score": 4})
    monkeypatch.setattr("own_signals.verify", lambda *_: 3)
    monkeypatch.setattr("own_signals.ema_confirmation", lambda *_a, **_k: {"passed": True, "ema9": 1.1, "ema21": 1.0})
    monkeypatch.setattr(confluence, "votes", lambda *_: ({"RSIdiv": 1, "OrderBlock": 1}, {}))
    signal_only.scan_slot(slot, signal_only.MarketDataClient(Broker()))
    [event] = db_manager.get_latest_signals()
    assert event["paper"] and event["signal_only"]
    assert "stake_plan" not in event
    assert db_manager.get_demo_trade_history() == []
    assert db_manager.read_emergency_stop() is True
    bridge = Telegram()
    signal_only.send_pending(bridge, slot["slot_ts"])
    signal_only.send_pending(bridge, slot["slot_ts"])
    [message] = bridge.messages
    assert signal_only.NOTICE_HEADER in message
    assert "EUR/USD" in message and "(OTC)" in message
    assert "Direction: BUY" in message
    assert "Entry Time: 9:03 AM WAT" in message
    assert "Expiration: 1 minute" in message
    assert "Level 1 → 9:04 AM WAT" in message
    assert "Level 2 → 9:05 AM WAT" in message
    assert "Level 3" not in message
    assert "Check: 4/4 (100%)" in message
    assert "1-min expiry" in message
    assert "Forward test" not in message

    two_minute_alert = signal_only.signal_message({**event, "expiry_min": 2})
    assert "Check: 3/4 (75%)" in two_minute_alert
    assert "Check: 4/4" not in two_minute_alert


def test_uncertain_report_is_never_retried_and_night_uses_opening_date(journal, monkeypatch):
    at_midnight = int(datetime(2026, 12, 20, 23, tzinfo=timezone.utc).timestamp())
    session = training_session_at(at_midnight)
    assert session.key == "2026-12-20:night"
    signal_only.enroll_session(session)
    monkeypatch.setattr(signal_only.time, "time", lambda: session.end_ts)
    bridge = Telegram(TelegramDeliveryError("Delivery uncertain."))
    signal_only.send_pending(bridge, session.end_ts)
    signal_only.send_pending(bridge, session.end_ts)
    [message] = bridge.messages
    assert "No scans completed." in message and "NIGHT SIGNAL SESSION" in message
    assert "2026-12-20 21:00:00 WAT to 2026-12-21 02:00:00 WAT" in message
    [delivery] = db_manager.get_telegram_deliveries()
    assert delivery["status"] == "UNKNOWN"


def test_scan_closed_session_without_qualifying_signals(slot, monkeypatch):
    signal_only.scan_slot(slot, signal_only.MarketDataClient(Broker()))
    session = training_session_at(slot["slot_ts"])
    monkeypatch.setattr(signal_only.time, "time", lambda: session.end_ts)
    bridge = Telegram()
    signal_only.send_pending(bridge, session.end_ts)
    signal_only.send_pending(bridge, session.end_ts)
    [message] = bridge.messages
    assert "No qualifying signals." in message and "Completed scans: 1" in message


def test_worker_configuration_and_staleness(journal, monkeypatch):
    signal_only.require_safe_configuration()
    signal_only.set_scanner_state("running")
    now = int(signal_only.time.time())
    assert signal_only.scanner_status(now)["status"] == "running"
    assert signal_only.scanner_status(now + 241)["status"] == "stale"
    monkeypatch.setenv("PAPER", "0")
    with pytest.raises(RuntimeError):
        signal_only.require_safe_configuration()


def test_unclaimed_signal_insert_rolls_back(journal):
    event = {"id": "unclaimed", "slot_ts": 1, "paper": True, "signal_only": True}
    with pytest.raises(RuntimeError):
        db_manager.record_signal_event(event, signal_only_slot=1)
    assert db_manager.get_latest_signals() == []


def test_signal_schema_is_additive_on_reinitialization(journal):
    db_manager.set_emergency_stop(False, "test-operator")
    db_manager.record_signal_event({"id": "historical", "slot_ts": 1})
    db_manager.init_own_database()
    assert db_manager.get_signal_event("historical")["id"] == "historical"
    assert db_manager.read_emergency_stop() is False
    with pytest.raises(RuntimeError):
        signal_only.require_safe_configuration()



def test_dedicated_worker_tick_runs_with_execution_and_legacy_workers_disabled(slot, monkeypatch):
    vendor = Broker()
    monkeypatch.setattr(signal_only, "create_mcp_client", lambda: vendor)

    class OneTick:
        stopped = False

        def wait(self, seconds):
            self.stopped = True

        def is_set(self):
            return self.stopped

    signal_only.run(OneTick(), Telegram())
    status = signal_only.scanner_status(slot["slot_ts"])
    assert status["status"] == "stopped"
    assert status["latest_slot"]["status"] == "COMPLETED"
    assert status["last_successful_scan_ts"] == slot["slot_ts"]
    assert db_manager.read_emergency_stop() is True
    assert db_manager.get_demo_trade_history() == []



def test_parallel_scan_preserves_full_candle_history_for_strategy(slot, monkeypatch):
    engine.SHARED_CANDLE_CACHE.clear()
    checked = []

    def score(client, asset, entry_ts):
        candles = client.call("get_candles", {"asset_id": asset["asset_id"], "size": 60, "count": 300})
        checked.append(len(candles["candles"]))
        return None

    monkeypatch.setattr("own_signals.score_pair", score)
    broker = Broker()
    signal_only.scan_slot(slot, signal_only.MarketDataClient(broker, client_factory=lambda: broker))
    assert checked == [300]
    assert len(broker.calls) == 4
    assert signal_only.scanner_status(slot["slot_ts"])["latest_slot"]["status"] == "COMPLETED"


def test_signal_alerts_can_run_without_session_reports(slot):
    session = training_session_at(slot["slot_ts"])
    signal_only.enroll_session(session)
    bridge = Telegram()
    signal_only.send_pending(bridge, session.end_ts, session_reports=False)
    assert bridge.messages == []
