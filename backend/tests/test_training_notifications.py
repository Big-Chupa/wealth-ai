import threading
from datetime import datetime
from types import SimpleNamespace

import pytest

import db_manager
from ntp_clock import WAT_TZ
from telegram_bridge import TelegramDeliveryError
from training_notifications import DELIVERY_KIND, _tracking_start, send_pending_notices
from training_policy import training_session_at
from follower_runner import CONTROL_STATE


@pytest.fixture
def journal(monkeypatch, tmp_path):
    monkeypatch.setattr(db_manager, "DB_PATH", tmp_path / "notifications.sqlite3")
    db_manager.init_own_database()
    db_manager.set_emergency_stop(False, "isolated-test")
    monkeypatch.setattr(CONTROL_STATE, "paused", False)
    monkeypatch.setattr(CONTROL_STATE, "emergency_stopped", False)
    now = int(datetime(2026, 12, 18, 9, 2, tzinfo=WAT_TZ).timestamp())
    monkeypatch.setattr(db_manager.time, "time", lambda: now)
    session = training_session_at(now)
    assert session
    db_manager.record_training_session(session)
    return now, session


def _record_signal(now, session, *, paper=False):
    signal_id = "notification-test"
    assert db_manager.claim_training_slot(now, now + 60, session.key)
    db_manager.record_signal_event({
        "id": signal_id, "slot_ts": now, "entry_ts": now + 60, "pair": "EUR/USD",
        "direction": "BUY", "expiry_min": 1, "paper": paper,
        "checks": {"last_1m_candle": True, "m5_trend": True, "m15_trend": True},
    })
    return signal_id


def test_training_notifications_use_records_and_never_repeat(journal):
    now, session = journal
    start = _tracking_start(now)
    assert _tracking_start(now + 10) == start
    signal_id = _record_signal(now, session)
    messages = []

    def send(text):
        messages.append(text)
        return {"message_id": len(messages)}

    bridge = SimpleNamespace(verify_client_destination=lambda: None, send_verified_client_message=send)
    stop = threading.Event()
    for _ in range(2):
        send_pending_notices(bridge, stop, now, start)
    assert len(messages) == 1
    assert "TRAINING SIGNAL" in messages[0] and "EUR/USD BUY" in messages[0]

    db_manager.claim_training_session_run(signal_id, session, 10.0)
    db_manager.reserve_training_order(signal_id, db_manager.current_wat_day(now), 10.0)
    send_pending_notices(bridge, stop, now, start)
    assert len(messages) == 1
    db_manager.update_demo_order(signal_id, 0, "OPEN", position_id="fixture-private-position")
    send_pending_notices(bridge, stop, now, start)
    db_manager.update_demo_order(signal_id, 0, "SETTLED", result="WIN", profit=8.5)
    for _ in range(2):
        send_pending_notices(bridge, stop, now, start)

    assert len(messages) == 3
    assert "Broker confirmed submission" in messages[1]
    assert "WIN · P/L +8.50" in messages[2]
    assert all("fixture-private-position" not in body for body in messages)
    assert {row["status"] for row in db_manager.get_telegram_deliveries()} == {"DELIVERED"}


def test_paper_signals_and_uncertain_telegram_deliveries_are_not_sent(journal):
    now, session = journal
    signal_id = _record_signal(now, session, paper=True)
    calls = []

    def send(text):
        calls.append(text)
        raise TelegramDeliveryError("Mock timeout after dispatch")

    bridge = SimpleNamespace(verify_client_destination=lambda: None, send_verified_client_message=send)
    stop = threading.Event()
    send_pending_notices(bridge, stop, now, now)
    assert calls == []
    db_manager.finish_training_slot(now, "FAILED", "clock_verification_failed", "Clock check failed.", signal_id)
    for _ in range(2):
        send_pending_notices(bridge, stop, now, now)
    assert len(calls) == 1
    assert "clock verification failed" in calls[0]
    assert db_manager.get_telegram_deliveries()[0]["status"] == "UNKNOWN"

    assert db_manager.claim_telegram_delivery("training-alert:indeterminate-restart", DELIVERY_KIND)
    assert db_manager.recover_interrupted_training_reports() == 1
    later = db_manager.get_telegram_deliveries()
    assert all(row["status"] == "UNKNOWN" for row in later)


def test_old_or_expired_signals_do_not_replay(journal):
    now, session = journal
    _record_signal(now, session)
    calls = []
    bridge = SimpleNamespace(
        verify_client_destination=lambda: None, send_verified_client_message=lambda text: calls.append(text),
    )
    send_pending_notices(bridge, threading.Event(), now, now + 1)
    send_pending_notices(bridge, threading.Event(), now + 60, now)
    db_manager.set_emergency_stop(True, "isolated-test")
    send_pending_notices(bridge, threading.Event(), now, now)
    assert calls == []
