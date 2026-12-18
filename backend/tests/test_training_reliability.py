from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

import db_manager
import server
import training_scheduler
from follower_runner import BotControlState
from ntp_clock import WAT_TZ, next_slot_info
from telegram_bridge import TelegramDeliveryError
from training_policy import training_session_at
from training_worker_status import TrainingWorkerHeartbeat


@pytest.fixture
def isolated_db(monkeypatch, tmp_path):
    monkeypatch.setattr(db_manager, "DB_PATH", tmp_path / "operational.sqlite3")
    db_manager.init_own_database()
    return db_manager.DB_PATH


class OneTick:
    def __init__(self, heartbeat):
        self.heartbeat = heartbeat
        self.observation = None

    def is_set(self):
        return self.observation is not None

    def wait(self, _seconds):
        self.observation = self.heartbeat.snapshot(enabled=True)
        return True


def test_automatic_heartbeat_and_health_are_independent(monkeypatch, isolated_db):
    now = datetime(2026, 12, 17, 8, 50, tzinfo=WAT_TZ).timestamp()
    pulse = TrainingWorkerHeartbeat(lambda: now, lambda: now)
    stop = OneTick(pulse)
    legacy_heartbeat = 123
    monkeypatch.setitem(server._engine_metrics, "last_heartbeat_ts", legacy_heartbeat)
    monkeypatch.setattr(server, "TRAINING_WORKER_HEARTBEAT", pulse)
    monkeypatch.setattr(server, "training_scheduling_enabled", lambda: True)
    monkeypatch.setattr(training_scheduler, "training_scheduling_enabled", lambda: True)
    monkeypatch.setattr(training_scheduler, "get_last_ntp_check", lambda: {"ok": False})
    monkeypatch.setattr(training_scheduler, "time", SimpleNamespace(time=lambda: now))
    training_scheduler.run_training_sessions(
        stop, None, pytest.fail, pytest.fail, pytest.fail, heartbeat=pulse
    )
    assert stop.observation["status"] == "running"
    assert stop.observation["last_attempted_tick_ts"] == int(now)
    assert stop.observation["last_successful_tick_ts"] == int(now)
    payload = TestClient(server.app).get("/health").json()
    assert payload["last_heartbeat_ts"] == legacy_heartbeat
    assert payload["automatic_training_worker"]["status"] == "stopped"
    assert not payload["automatic_training_worker"]["healthy"]


def test_heartbeat_detects_stale_ticks_and_keeps_last_safe_error():
    clock = {"wall": 100, "mono": 12}
    pulse = TrainingWorkerHeartbeat(lambda: clock["wall"], lambda: clock["mono"])
    pulse.start()
    pulse.attempt()
    pulse.succeeded()
    clock.update(wall=101, mono=13)
    pulse.attempt()
    pulse.failed("market_verification_failed")
    after_error = pulse.snapshot(enabled=True)
    assert after_error["last_successful_tick_ts"] == 100
    assert after_error["last_attempted_tick_ts"] == 101
    assert after_error["last_error_ts"] == 101
    assert after_error["last_error"] == "market_verification_failed"
    assert not after_error["healthy"]
    clock.update(wall=70, mono=13 + pulse.IDLE_TIMEOUT_SEC)
    assert pulse.snapshot(enabled=True)["status"] == "stale"
    pulse.attempt()
    pulse.phase("processing_slot")
    clock["mono"] += pulse.BUSY_TIMEOUT_SEC - 1
    assert pulse.snapshot(enabled=True)["status"] == "running"
    clock["mono"] += 1
    assert pulse.snapshot(enabled=True)["status"] == "stale"


@pytest.mark.parametrize(("market_ok", "reason_code"), [
    (False, "market_verification_failed"), (True, "training_verification_failed"),
])
def test_failed_prescan_verification_is_recorded(monkeypatch, isolated_db, market_ok, reason_code):
    now = datetime(2026, 12, 17, 9, 1, tzinfo=WAT_TZ).timestamp()
    pulse = TrainingWorkerHeartbeat(lambda: now, lambda: now)
    stop = OneTick(pulse)
    db_manager.set_emergency_stop(False, "test-operator")
    controls = BotControlState()
    assert controls.load_emergency_stop()
    monkeypatch.setattr(training_scheduler, "CONTROL_STATE", controls)
    monkeypatch.setattr(training_scheduler, "training_scheduling_enabled", lambda: True)
    monkeypatch.setattr(training_scheduler, "get_last_ntp_check", lambda: {"ok": False})
    monkeypatch.setattr(training_scheduler, "time", SimpleNamespace(time=lambda: now))
    training_scheduler.run_training_sessions(
        stop, None, pytest.fail,
        lambda: {"market_data": {"ok": market_ok}, "training_balance_verified": False},
        lambda: True,
        heartbeat=pulse,
    )
    history = db_manager.get_training_slot_history(10)
    assert len(history) == 1
    assert history[0]["status"] == "FAILED"
    assert history[0]["reason_code"] == reason_code
    assert history[0]["reason"] and history[0]["completed_ts"]
    assert stop.observation["last_error"] == reason_code
    assert stop.observation["last_successful_tick_ts"] is None


def test_missed_slot_catchup_does_not_call_strategy(monkeypatch, isolated_db):
    start = datetime(2026, 12, 17, 9, 1, tzinfo=WAT_TZ).timestamp()
    now = start + 180
    db_manager.training_slot_cursor(int(start))
    pulse = TrainingWorkerHeartbeat(lambda: now, lambda: now)
    monkeypatch.setattr(training_scheduler, "training_scheduling_enabled", lambda: True)
    monkeypatch.setattr(training_scheduler, "get_last_ntp_check", lambda: {"ok": False})
    monkeypatch.setattr(training_scheduler, "time", SimpleNamespace(time=lambda: now))
    training_scheduler.run_training_sessions(
        OneTick(pulse), None, pytest.fail, pytest.fail, pytest.fail, heartbeat=pulse
    )
    slot = db_manager.get_training_slot_history(10)[0]
    assert slot["slot_ts"] == next_slot_info(start)["slot_ts"]
    assert slot["status"] == "SKIPPED"
    assert slot["reason_code"] == "missed_slot"


def test_slot_claim_is_atomic_and_terminal_result_is_immutable(isolated_db):
    def claim(_index):
        return db_manager.claim_training_slot(100, 160, "test-session")

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(claim, range(2))) == [False, True]
    db_manager.finish_training_slot(100, "COMPLETED", "test_success", "Completed in test.")
    db_manager.finish_training_slot(100, "FAILED", "repeat", "Repeated write.")
    assert db_manager.claim_training_slot(100, 160, "test-session") is False
    assert db_manager.get_training_slot_history(2)[0]["reason_code"] == "test_success"
    assert db_manager.claim_training_slot(200, 260, "test-session")
    assert db_manager.recover_interrupted_training_slots() == 1
    assert db_manager.get_training_slot_history(2)[0]["reason_code"] == "interrupted"


def test_stop_requires_explicit_authorized_clear(monkeypatch, isolated_db):
    controls = BotControlState()
    assert controls.load_emergency_stop()
    assert controls.is_halted()
    monkeypatch.setattr(server, "CONTROL_STATE", controls)
    client = TestClient(server.app)
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    assert client.post("/training/stop/clear", json={"confirm_clear": True}).status_code == 403
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "test-only-password")
    assert client.post("/training/stop/clear", json={"confirm_clear": True}).status_code == 401
    headers = {"Authorization": f"Bearer {server._sign_session_token(4102444800)}"}
    assert client.post("/training/stop/clear", headers=headers, json={}).status_code == 400
    assert client.post("/training/stop/clear", headers=headers, json={"confirm_clear": "true"}).status_code == 422
    controls.set_paused(True)
    reply = client.post("/training/stop/clear", headers=headers, json={"confirm_clear": True})
    assert reply.status_code == 200
    assert reply.json() == {"paused": True, "emergency_stopped": False}
    assert db_manager.read_emergency_stop() is False
    reply = client.post("/training/stop", headers=headers, json={"confirm_stop": True})
    assert reply.status_code == 200
    controls.resume()
    assert controls.is_halted()
    with closing(db_manager.get_connection(read_only=True)) as con:
        audit = con.execute("SELECT stopped, changed_by, changed_ts FROM emergency_stop_audit ORDER BY id").fetchall()
    assert [(r["stopped"], r["changed_by"]) for r in audit] == [
        (1, "schema-initialization"), (0, "authenticated-dashboard-operator"),
        (1, "authenticated-dashboard-operator"),
    ]
    assert all(r["changed_ts"] > 0 for r in audit)


def test_stop_load_fails_closed(monkeypatch, tmp_path):
    monkeypatch.setattr(db_manager, "DB_PATH", tmp_path / "missing.sqlite3")
    controls = BotControlState()
    assert not controls.load_emergency_stop()
    controls.resume()
    assert controls.is_halted()
    assert not db_manager.DB_PATH.exists()


def test_additive_migration_preserves_history_and_stop_across_restart(monkeypatch, tmp_path):
    path = tmp_path / "previous.sqlite3"
    monkeypatch.setattr(db_manager, "DB_PATH", path)
    with closing(sqlite3.connect(path)) as conn:
        conn.executescript("""
            CREATE TABLE gen(day TEXT, hm TEXT, pair TEXT, direction TEXT, score INTEGER,
                             move_atr REAL, PRIMARY KEY(day, hm));
            INSERT INTO gen VALUES ('2026-12-17','09:02','AUD/USD','BUY',3,0.5);
            CREATE TABLE telegram_deliveries(report_key TEXT PRIMARY KEY, kind TEXT NOT NULL,
                status TEXT NOT NULL, attempts INTEGER NOT NULL, message_id INTEGER, error TEXT,
                updated_ts INTEGER NOT NULL);
            INSERT INTO telegram_deliveries VALUES ('historical','training_session','DELIVERED',1,314,NULL,100);
            CREATE TABLE demo_test_orders(signal_id TEXT NOT NULL, level INTEGER NOT NULL, day TEXT NOT NULL,
                stake REAL NOT NULL, status TEXT NOT NULL, position_id TEXT UNIQUE, result TEXT, profit REAL,
                error TEXT, created_ts INTEGER NOT NULL, updated_ts INTEGER NOT NULL, PRIMARY KEY(signal_id, level));
            INSERT INTO demo_test_orders
            VALUES ('historical-test-order',0,'2026-12-17',10,'SETTLED','mock-reference','EQUAL',0,NULL,100,160);
        """)
    db_manager.init_own_database()
    assert db_manager.read_emergency_stop() is True
    first = BotControlState()
    assert first.load_emergency_stop() and first.is_halted()
    first.clear_emergency_stop("test-operator")
    first.trigger_emergency_stop("test-operator")
    db_manager.init_own_database()
    restarted = BotControlState()
    assert restarted.load_emergency_stop() and restarted.is_halted()
    assert db_manager.get_telegram_deliveries()[0]["message_id"] == 314
    with closing(db_manager.get_connection(read_only=True)) as conn:
        assert conn.execute("SELECT pair FROM gen").fetchone()["pair"] == "AUD/USD"
        saved_order = conn.execute("SELECT signal_id, position_id, status, stake FROM demo_test_orders").fetchone()
        assert tuple(saved_order) == ("historical-test-order", "mock-reference", "SETTLED", 10.0)
        assert conn.execute("SELECT COUNT(*) FROM emergency_stop_audit").fetchone()[0] == 3
    restarted.clear_emergency_stop("test-operator")
    db_manager.init_own_database()
    assert db_manager.read_emergency_stop() is False


def test_dashboard_can_page_slot_history_read_only(monkeypatch, isolated_db):
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    db_manager.claim_training_slot(100, 160, "test-session")
    db_manager.claim_training_slot(200, 260, "test-session")
    db_manager.record_training_scan_metrics(200, 2, 0, {"Required expiry unavailable": 2})
    db_manager.finish_training_slot(200, "BLOCKED", "test", "Blocked in test.")
    client = TestClient(server.app)
    page = client.get("/training/slots", params={"limit": 1}).json()
    assert page["slots"][0]["slot_ts"] == page["next_before_slot_ts"] == 200
    assert page["slots"][0]["rejection_counts"] == {"Required expiry unavailable": 2}
    next_page = client.get("/training/slots", params={"before_slot_ts": page["next_before_slot_ts"]}).json()
    assert [row["slot_ts"] for row in next_page["slots"]] == [100]


def test_three_sessions_close_at_existing_wat_boundaries(isolated_db):
    def at(day, hour):
        return int(datetime(2026, 12, day, hour, tzinfo=WAT_TZ).timestamp())

    sessions = [training_session_at(at(17, hour)) for hour in (9, 14, 21)]
    assert [session.name for session in sessions] == ["Morning", "Afternoon", "Night"]
    assert [session.end_ts for session in sessions] == [at(17, 12), at(17, 18), at(18, 2)]
    assert training_session_at(at(18, 0)) == sessions[-1]
    assert all(training_session_at(session.end_ts) is None for session in sessions)
    for session in sessions:
        db_manager.record_training_session(session)
    messages = []
    bridge = SimpleNamespace(verify_client_destination=lambda: None,
                             send_verified_client_message=lambda text: messages.append(text) or {"message_id": len(messages)})
    for session in sessions:
        training_scheduler._send_session_reports(bridge, session.end_ts, closed_through=session.end_ts - 1)
        assert len(messages) == sessions.index(session)
        training_scheduler._send_session_reports(bridge, session.end_ts)
    assert [message.splitlines()[0].split("| ")[1].split()[0] for message in messages] == ["MORNING", "AFTERNOON", "NIGHT"]
    assert "2026-12-18 02:00 WAT" in messages[-1]
    assert len(db_manager.get_telegram_deliveries()) == 3


def test_session_report_retries_definitive_failure_without_replaying_uncertain_attempt(monkeypatch, isolated_db):
    session = training_session_at(datetime(2026, 12, 17, 10, tzinfo=WAT_TZ).timestamp())
    db_manager.record_training_session(session)
    now = session.end_ts
    monkeypatch.setattr(db_manager.time, "time", lambda: now)
    calls = []

    def send(_):
        calls.append(now)
        raise TelegramDeliveryError("Test delivery error", retry_safe=len(calls) == 1, retry_after=180)

    bridge = SimpleNamespace(verify_client_destination=lambda: None, send_verified_client_message=send)
    training_scheduler._send_session_reports(bridge, now)
    assert db_manager.get_telegram_deliveries()[0]["status"] == "FAILED"
    now += 179
    training_scheduler._send_session_reports(bridge, now)
    assert len(calls) == 1
    now += 1
    training_scheduler._send_session_reports(bridge, now)
    assert db_manager.get_telegram_deliveries()[0]["status"] == "UNKNOWN"
    now += 1000
    db_manager.init_own_database()
    training_scheduler._send_session_reports(bridge, now)
    assert len(calls) == 2
    assert db_manager.get_telegram_deliveries()[0]["attempts"] == 2


def test_interrupted_report_and_signal_metrics_remain_durable(isolated_db):
    session = training_session_at(datetime(2026, 12, 17, 10, tzinfo=WAT_TZ).timestamp())
    db_manager.record_training_session(session)
    db_manager.claim_training_slot(session.start_ts, session.start_ts + 60, session.key)
    db_manager.record_training_scan_metrics(session.start_ts, 3, 1, {"Required expiry unavailable": 2})
    db_manager.finish_training_slot(session.start_ts, "COMPLETED", "execution_completed", "Settled.", "sample")
    key = f"training-session:{session.key}"
    assert db_manager.claim_telegram_delivery(key, "training_session")
    assert db_manager.recover_interrupted_training_reports() == 1
    assert db_manager.get_telegram_deliveries()[0]["status"] == "UNKNOWN"
    assert not db_manager.claim_telegram_delivery(key, "training_session")
    metrics = db_manager.get_training_session_slot_report(session.key)
    assert (metrics["detected"], metrics["qualified"], metrics["rejections"]) == (
        3, 1, [("Required expiry unavailable", 2)]
    )


def test_startup_report_requires_auth_verified_worker_and_clear_stop(monkeypatch, isolated_db):
    snapshot = {"automatic_training": {"enabled": True,
                                       "worker": {"healthy": True, "started_ts": 123},
                                       "session": None},
                "broker_connected": True, "training_verified": True, "market_verified": True}
    monkeypatch.setattr(server, "_dashboard_summary", lambda: snapshot)
    monkeypatch.setitem(server._engine_metrics, "ntp_ok", True)
    monkeypatch.setattr(server, "CONTROL_STATE", BotControlState())
    messages = []
    monkeypatch.setattr(server.tg_bridge, "verify_client_destination", lambda: None)
    monkeypatch.setattr(server.tg_bridge, "send_verified_client_message",
                        lambda text: messages.append(text) or {"message_id": 128})
    client = TestClient(server.app)
    body = {"kind": "startup", "confirm_client_delivery": True}
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "")
    assert client.post("/telegram/report", json=body).status_code == 403
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "test-only-password")
    login = client.post("/auth/login", json={"password": "test-only-password"})
    headers = {"Authorization": f"Bearer {login.json()['token']}"}
    assert client.post("/telegram/report", json=body, headers=headers).status_code == 409
    assert not messages
    db_manager.set_emergency_stop(False, "isolated-test")
    assert client.post("/telegram/report", json=body, headers=headers).json()["message_id"] == 128
    assert client.post("/telegram/report", json=body, headers=headers).status_code == 409
    assert len(messages) == 1 and "IQ Option TRAINING" in messages[0]
