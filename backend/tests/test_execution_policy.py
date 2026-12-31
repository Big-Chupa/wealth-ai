from datetime import datetime, timezone, timedelta

import pytest

import db_manager
import own_signals
import execution_policy as policy
from follower_runner import CONTROL_STATE
from telegram_bridge import TelegramBridge
from training_policy import next_execution_slot_info

WAT = timezone(timedelta(hours=1))


def wat(day, hour, minute=0):
    return int(datetime(2026, 12, day, hour, minute, tzinfo=WAT).timestamp())


@pytest.fixture
def journal(tmp_path, monkeypatch):
    monkeypatch.setattr(db_manager, "DB_PATH", tmp_path / "controls.sqlite3")
    monkeypatch.setattr(db_manager, "DB_PROFILE", "development")
    monkeypatch.setattr(CONTROL_STATE, "paused", False)
    monkeypatch.setattr(CONTROL_STATE, "emergency_stopped", False)
    monkeypatch.setattr(CONTROL_STATE, "base_stake", 10.0)
    db_manager.init_own_database()
    return tmp_path


@pytest.mark.parametrize(("hour", "minute", "allowed"), [(8, 59, False), (9, 0, True),
    (9, 59, True), (10, 0, False), (14, 59, False), (15, 0, True),
    (15, 59, True), (16, 0, False), (21, 0, False)])
def test_execution_windows(journal, hour, minute, allowed):
    now = wat(23, hour, minute)
    assert (policy.submission_blocker(now) is None) == allowed
    next_entry = next_execution_slot_info(now)["entry_ts"]
    assert policy.execution_windows(next_entry)["active"] is not None


@pytest.mark.parametrize(("entry", "submission", "allowed"), [
    ((8, 59), (9, 0), False),
    ((9, 0), (9, 0), True),
    ((9, 59), (10, 0), False),
    ((9, 59), (15, 0), False),
    ((15, 0), (15, 0), True),
    ((15, 59), (16, 0), False),
])
def test_entry_and_submission_must_share_a_window(entry, submission, allowed):
    assert policy.same_execution_window(wat(23, *entry), wat(23, *submission)) == allowed


def test_dashboard_settings_are_operator_only_persistent_and_audited(journal, monkeypatch):
    from fastapi.testclient import TestClient
    import server

    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "viewer-fixture")
    monkeypatch.setattr(server, "OPERATOR_PASSWORD", "operator-fixture")
    operator = TestClient(server.app, base_url="https://testserver", headers={"X-Wealth-AI-Web": "1"})
    viewer = TestClient(server.app, base_url="https://testserver", headers={"X-Wealth-AI-Web": "1"})
    route = "/training/settings"
    stake = {"setting": "stake", "amount": 7.25}
    assert operator.post(route, json=stake).status_code == 401
    assert viewer.post("/auth/login", json={"password": "viewer-fixture"}).status_code == 200
    assert viewer.post(route, json=stake).status_code == 403
    assert operator.post("/auth/login", json={"password": "operator-fixture"}).status_code == 200
    for amount in (0, 10.01, 7.251, True, "7.25"):
        assert operator.post(route, json={**stake, "amount": amount}).status_code == 422
    assert operator.post(route, json=stake).json() == stake
    assert operator.post(route, json={"setting": "daily_profit_target", "amount": 55}).status_code == 200
    assert CONTROL_STATE.get_stake_ladder()[0] == 7.25
    db_manager.init_own_database()
    assert policy.snapshot()["stake"] == 7.25
    assert policy.snapshot()["target"] == 55
    assert db_manager.read_emergency_stop()
    assert db_manager.get_demo_order_usage()["total_stake"] == 0
    with db_manager._connection(read_only=True) as db:
        rows = db.execute("SELECT actor, setting FROM operator_control_audit ORDER BY rowid").fetchall()
    assert [tuple(row) for row in rows] == [
        ("authenticated-dashboard-operator", "operator_stake"),
        ("authenticated-dashboard-operator", "daily_profit_target"),
    ]


def order(db, key, status, position, result, profit, timestamp):
    db.execute("""INSERT INTO demo_test_orders(signal_id, level, day, stake, status,
              position_id, result, profit, created_ts, updated_ts)
              VALUES (?, 0, ?, 10, ?, ?, ?, ?, ?, ?)""",
              (key, db_manager.current_wat_day(timestamp), status, position, result, profit, timestamp, timestamp))


def test_realised_latch_survives_restart_and_rolls_at_lagos_midnight(journal):
    at = wat(23, 9)
    with db_manager._connection() as db:
        order(db, "settled", "SETTLED", "broker-1", "WIN", 53.05, at)
        order(db, "loss", "SETTLED", "broker-2", "LOSS", -3.05, at)
        order(db, "pending", "OPEN", "broker-3", None, 100, at)
        order(db, "unconfirmed", "SETTLED", None, "WIN", 100, at)
    assert policy.snapshot(at)["realised_profit"] == 50
    assert policy.submission_blocker(at) == "Daily profit target reached."
    db_manager.init_own_database()
    assert policy.snapshot(at)["target_reached"]
    assert policy.snapshot(wat(24, 0))["realised_profit"] == 0
    assert not policy.snapshot(wat(24, 0))["target_reached"]
    assert db_manager.read_emergency_stop()
    with db_manager._connection(read_only=True) as db:
        assert db.execute("SELECT COUNT(*) FROM demo_test_orders").fetchone()[0] == 4


def test_missing_broker_profit_fails_closed_and_pause_persists(journal):
    at = wat(23, 15)
    with db_manager._connection() as db:
        order(db, "settled", "SETTLED", "broker", "WIN", None, at)
    assert policy.submission_blocker(at) == "Settled daily profit is incomplete."
    policy.change_setting("operator_paused", True, "test")
    db_manager.init_own_database()
    assert policy.submission_blocker(at) == "Trading is paused by the operator."


def candles(prices):
    return [(i * 60, price, price, price, price) for i, price in enumerate(prices)]


def test_ema_agreement_no_lookahead_and_bad_history():
    rising = candles(list(range(100, 140)) + [1])
    falling = candles(list(range(140, 100, -1)) + [2000])
    cutoff = 40 * 60
    assert own_signals.ema_confirmation(rising, "BUY", observed_ts=cutoff)["passed"]
    assert not own_signals.ema_confirmation(rising, "SELL", observed_ts=cutoff)["passed"]
    assert own_signals.ema_confirmation(falling, "SELL", observed_ts=cutoff)["passed"]
    assert not own_signals.ema_confirmation(falling, "BUY", observed_ts=cutoff)["passed"]
    assert not own_signals.ema_confirmation(rising[:20], "BUY", observed_ts=cutoff)["passed"]
    assert not own_signals.ema_confirmation(rising[:25] + rising[26:], "BUY", observed_ts=cutoff)["passed"]


def test_all_eight_telegram_buttons_and_confirmed_settings(journal, monkeypatch):
    monkeypatch.setenv("TELEGRAM_OWNER_CHAT_ID", "11")
    monkeypatch.setenv("CLIENT_TELEGRAM_CHAT_ID", "22")
    monkeypatch.setenv("TELEGRAM_OPERATOR_USER_IDS", "11")
    at = wat(23, 9)
    monkeypatch.setattr(policy.time, "time", lambda: at)
    replies = []
    scans = []
    system = lambda: {"execution_policy": policy.snapshot(), "risk": {"emergency_stopped": db_manager.read_emergency_stop()},
                      "signal_scanner": {"status": "running"}, "automatic_training": {"enabled": False},
                      "account_type": None, "market_verified": True}
    bridge = TelegramBridge(lambda: scans.append("diagnostic"), status_callback=system,
                            resume_check=lambda: "Emergency stop is active." if db_manager.read_emergency_stop() else None)
    monkeypatch.setattr(bridge, "_send_to_chat", lambda body, chat, **kwargs: replies.append((body, chat, kwargs)))
    operator = lambda text: bridge._process_command("11", text, sender_id="11", chat_type="private")
    viewer = lambda text: bridge._process_command("22", text, sender_id="22", chat_type="private")
    bridge._process_command("11", "/pause", sender_id="44")
    assert not replies
    viewer("/pause")
    assert "authorised operator" in replies[-1][0] and not policy.snapshot()["paused"]
    for row in bridge._BUTTONS:
        for label, command in row:
            if command in {"status", "scan", "trades", "stake", "help"}:
                operator(label)
    assert scans == ["diagnostic"]
    assert len(replies[-1][2]["keyboard"]["keyboard"]) == 4
    assert "Daily realised profit" in replies[1][0]
    operator("/stake 999")
    assert "Invalid amount" in replies[-1][0]
    operator("/stake 8")
    assert policy.snapshot()["stake"] is None
    operator("Confirm")
    operator("Confirm")
    assert policy.snapshot()["stake"] == 8
    operator("/target 51")
    operator("Confirm")
    assert policy.snapshot()["target"] == 51
    operator("⏸ Pause")
    assert policy.snapshot()["paused"]
    operator("▶️ Resume")
    operator("Confirm")
    assert policy.snapshot()["paused"]
    assert "Emergency stop" in replies[-1][0]
    db_manager.set_emergency_stop(False, "test-recovery")
    operator("🛑 Emergency stop")
    assert db_manager.read_emergency_stop()
    assert "active" in replies[-1][0]
    with db_manager._connection(read_only=True) as db:
        assert db.execute("SELECT COUNT(*) FROM operator_control_audit").fetchone()[0] == 3



def test_broker_settlement_clock_controls_wat_day(journal, monkeypatch):
    received = wat(24, 0)
    settled = received - 4
    monkeypatch.setattr(policy.time, "time", lambda: received)
    with db_manager._connection() as db:
        order(db, "settles-at-midnight", "OPEN", "confirmed-position", None, None, received)
    db_manager.update_demo_order(
        "settles-at-midnight", 0, "SETTLED", position_id="confirmed-position",
        result="WIN", profit=52, broker_settled_ts=settled,
    )
    assert policy.snapshot(settled)["target_reached"]
    assert policy.snapshot(settled)["realised_profit"] == 52
    assert policy.snapshot(received)["realised_profit"] == 0
    assert not policy.snapshot(received)["target_reached"]


def test_new_tables_migrate_a_copy_of_legacy_journal(journal, monkeypatch):
    import sqlite3

    source_path = db_manager.DB_PATH
    with db_manager._connection() as db:
        order(db, "historical", "SETTLED", "historical-position", "LOSS", -4, wat(22, 15))
        db.execute("INSERT INTO kv VALUES ('legacy-setting', 'preserve')")
        db.execute("INSERT INTO telegram_deliveries VALUES ('legacy-alert', 'signal_only_signal', 'DELIVERED', 1, 17, NULL, 1)")
        for table in ("order_settlement_clock", "daily_profit_stops", "operator_control_audit", "ema_scan_checks"):
            db.execute("DROP TABLE " + table)
    copy_path = journal / "migration-copy.sqlite3"
    source = sqlite3.connect(source_path)
    copy = sqlite3.connect(copy_path)
    try:
        source.backup(copy)
    finally:
        copy.close()
        source.close()
    monkeypatch.setattr(db_manager, "DB_PATH", copy_path)
    monkeypatch.setattr(db_manager, "DB_PROFILE", "production")
    db_manager.init_own_database()
    db_manager.init_own_database()
    assert db_manager.read_emergency_stop()
    assert db_manager.get_telegram_deliveries()[0]["message_id"] == 17
    with db_manager._connection(read_only=True) as db:
        assert db.execute("SELECT v FROM kv WHERE k='legacy-setting'").fetchone()[0] == "preserve"
        assert db.execute("SELECT profit FROM demo_test_orders WHERE signal_id='historical'").fetchone()[0] == -4
        assert db.execute("SELECT count(*) FROM ema_scan_checks").fetchone()[0] == 0


def test_resume_does_not_override_persisted_stop_or_closed_window(journal, monkeypatch):
    monkeypatch.setattr(policy.time, "time", lambda: wat(23, 9))
    policy.change_setting("operator_paused", True, "operator")
    with pytest.raises(ValueError, match="blocks resume"):
        policy.change_setting("operator_paused", False, "operator")
    db_manager.set_emergency_stop(False, "test-recovery")
    monkeypatch.setattr(policy.time, "time", lambda: wat(23, 10))
    with pytest.raises(ValueError, match="blocks resume"):
        policy.change_setting("operator_paused", False, "operator")
    monkeypatch.setattr(policy.time, "time", lambda: wat(23, 15))
    policy.change_setting("operator_paused", False, "operator")
    assert not policy.snapshot()["paused"]
