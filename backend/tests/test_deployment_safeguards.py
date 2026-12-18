import os
import sqlite3
import subprocess
import sys
import threading
from contextlib import closing
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import db_manager
import server
from deploy.backup_sqlite import create_backup
from follower_runner import BotControlState


@pytest.fixture
def startup(monkeypatch, tmp_path):
    database = tmp_path / "startup.sqlite3"
    monkeypatch.setattr(db_manager, "DB_PATH", database)
    monkeypatch.setattr(db_manager, "DB_PROFILE", "development")
    monkeypatch.setattr(server, "LOCK_FILE", tmp_path / "checkout.lock")
    monkeypatch.setattr(server, "CONTROL_STATE", BotControlState())
    monkeypatch.delenv("WEALTH_AI_LEGACY_LOCK_PATH", raising=False)
    monkeypatch.setenv("PAPER", "0")
    monkeypatch.setenv("AUTO_TRAINING_TRADING", "1")
    monkeypatch.setenv("DEMO_TEST_ENABLED", "0")
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")
    monkeypatch.setattr(server, "_refresh_clock", lambda: True)
    monkeypatch.setattr(server.tg_bridge, "stop_polling_loop", lambda: None)
    worker_called = threading.Event()
    monkeypatch.setattr(server, "run_training_sessions", lambda *_: worker_called.set())
    return database, worker_called


def test_migration_failure_rolls_back_and_prevents_scheduler_start(monkeypatch, tmp_path, startup):
    database, worker_called = startup
    schema = tmp_path / "broken.sql"
    schema.write_text(db_manager.SCHEMA_PATH.read_text(encoding="utf-8") + "\nINVALID SQL;", encoding="utf-8")
    monkeypatch.setattr(db_manager, "SCHEMA_PATH", schema)

    with pytest.raises(sqlite3.OperationalError), TestClient(server.app):
        pytest.fail("Backend accepted requests after a migration failure")

    assert not worker_called.is_set()
    assert server._instance_locks is None
    with closing(sqlite3.connect(database)) as connection:
        assert connection.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall() == []


def test_missing_stop_after_migration_prevents_scheduler_start(monkeypatch, startup):
    _, worker_called = startup

    def migrate_with_unavailable_stop():
        db_manager.init_own_database()
        with closing(db_manager.get_connection()) as connection, connection:
            connection.execute("DROP TABLE emergency_stop_state")

    monkeypatch.setattr(server, "init_own_database", migrate_with_unavailable_stop)
    with pytest.raises(RuntimeError, match="emergency-stop state is unavailable"), TestClient(server.app):
        pytest.fail("Backend accepted requests without a readable stop")

    assert server.CONTROL_STATE.is_halted()
    assert not worker_called.is_set()
    assert server._instance_locks is None


def test_scheduler_starts_after_migration_stop_load_and_recovery(monkeypatch, startup):
    _, worker_called = startup
    db_manager.init_own_database()
    assert db_manager.claim_training_slot(60, 120, "test-session")
    with closing(db_manager.get_connection()) as connection, connection:
        connection.execute("INSERT INTO demo_test_runs (signal_id, status, requested_ts) VALUES ('interrupted', 'RUNNING', 1)")
        connection.execute("DROP TABLE emergency_stop_audit")

    observed = []

    def scheduler(*_):
        with closing(db_manager.get_connection(read_only=True)) as connection:
            audit_table_exists = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='emergency_stop_audit'"
            ).fetchone() is not None
        observed.append((audit_table_exists, server.CONTROL_STATE.is_halted(),
                         db_manager.get_demo_test_run("interrupted")["status"],
                         db_manager.get_training_slot_history(1)[0]["status"]))
        worker_called.set()

    monkeypatch.setattr(server, "run_training_sessions", scheduler)
    with TestClient(server.app):
        assert worker_called.wait(3)
    assert observed == [(True, True, "INTERRUPTED", "FAILED")]


def test_recovery_failure_prevents_scheduler_start(startup):
    _, worker_called = startup
    db_manager.init_own_database()
    with closing(db_manager.get_connection()) as connection, connection:
        connection.execute("INSERT INTO demo_test_runs (signal_id, status, requested_ts) VALUES ('interrupted', 'RUNNING', 1)")
        connection.execute("""
            CREATE TRIGGER fail_recovery BEFORE UPDATE ON demo_test_runs
            BEGIN SELECT RAISE(ABORT, 'simulated recovery failure'); END
        """)

    with pytest.raises(sqlite3.IntegrityError, match="simulated recovery failure"), TestClient(server.app):
        pytest.fail("Backend accepted requests after recovery failed")

    assert not worker_called.is_set()
    assert server._instance_locks is None
    assert db_manager.get_demo_test_run("interrupted")["status"] == "RUNNING"


def _child(code, database, checkout_lock, **settings):
    env = dict(
        os.environ, PYTHON_DOTENV_DISABLED="1", WEALTH_AI_DB_PROFILE="development",
        OWN_DB_PATH=str(database), WEALTH_AI_LEGACY_LOCK_PATH="", PAPER="1",
        AUTO_TRAINING_TRADING="0", DEMO_TEST_ENABLED="0", DISABLE_BACKGROUND_WORKERS="1",
    )
    env.update(settings)
    return subprocess.run(
        [sys.executable, "-B", "-c", code, str(checkout_lock)],
        cwd=Path(server.__file__).parent, env=env, check=True, capture_output=True,
        text=True, timeout=15,
    )


@pytest.mark.parametrize("cleared", [False, True])
def test_new_process_loads_saved_stop_after_startup(monkeypatch, tmp_path, startup, cleared):
    database, _ = startup
    db_manager.init_own_database()
    if cleared:
        monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "test-only-password")
        client = TestClient(server.app)
        login = client.post("/auth/login", json={"password": "test-only-password"})
        assert login.status_code == 200
        headers = {"Authorization": f"Bearer {login.json()['token']}"}
        response = client.post("/training/stop/clear", json={"confirm_clear": True}, headers=headers)
        assert response.status_code == 200

    result = _child(
        """
import sys
from pathlib import Path
from fastapi.testclient import TestClient
import server
server.LOCK_FILE = Path(sys.argv[1])
server._refresh_clock = lambda: True
server.tg_bridge.stop_polling_loop = lambda: None
with TestClient(server.app):
    print(server.CONTROL_STATE.is_halted())
""",
        database, tmp_path / "new-checkout.lock",
    )
    assert result.stdout.strip() == str(not cleared)
    assert db_manager.read_emergency_stop() is not cleared


_TRY_LOCK = """
import sys
from pathlib import Path
import server
server.LOCK_FILE = Path(sys.argv[1])
try:
    server._acquire_single_instance_lock()
except RuntimeError as error:
    assert "Could not acquire Wealth AI process locks" in str(error)
    print("blocked")
else:
    print("acquired")
    server._release_single_instance_lock()
"""


def test_database_lock_blocks_separate_checkout_until_release(startup, tmp_path):
    database, _ = startup
    server._acquire_single_instance_lock()
    try:
        assert _child(_TRY_LOCK, database, tmp_path / "other-checkout.lock").stdout.strip() == "blocked"
    finally:
        server._release_single_instance_lock()
    assert _child(_TRY_LOCK, database, tmp_path / "other-checkout.lock").stdout.strip() == "acquired"


def test_replacement_honors_old_checkout_lock(startup, tmp_path):
    database, _ = startup
    legacy = tmp_path / "old-checkout.lock"
    with legacy.open("w+b") as handle:
        handle.write(b"1234")
        handle.flush()
        server._lock_instance_file(handle)
        assert _child(_TRY_LOCK, database, tmp_path / "replacement.lock",
                      WEALTH_AI_LEGACY_LOCK_PATH=str(legacy)).stdout.strip() == "blocked"
    assert _child(_TRY_LOCK, database, tmp_path / "replacement.lock",
                  WEALTH_AI_LEGACY_LOCK_PATH=str(legacy)).stdout.strip() == "acquired"


@pytest.mark.parametrize("setting", [None, "", "relative/own.db"])
def test_production_requires_explicit_absolute_database(setting):
    with pytest.raises(ValueError, match="absolute OWN_DB_PATH"):
        db_manager.resolve_database_path("production", setting)


def test_development_default_is_separate_and_relative_paths_are_checkout_scoped(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    assert db_manager.resolve_database_path("development", None) == db_manager.BASE_DIR / ".local" / "own.db"
    assert db_manager.resolve_database_path("development", "test.db") == db_manager.BASE_DIR / "test.db"


def test_production_refuses_missing_wrong_and_non_sqlite_files(monkeypatch, tmp_path):
    database = tmp_path / "database.sqlite3"
    monkeypatch.setattr(db_manager, "DB_PATH", database)
    monkeypatch.setattr(db_manager, "DB_PROFILE", "production")
    with pytest.raises(RuntimeError, match="existing database"):
        db_manager.init_own_database()
    with pytest.raises(sqlite3.OperationalError):
        db_manager.get_connection()
    assert not database.exists()

    with closing(sqlite3.connect(database)) as connection:
        connection.execute("CREATE TABLE unrelated (x)")
    with pytest.raises(RuntimeError, match="existing Wealth AI schema"):
        db_manager.init_own_database()
    database.write_bytes(b"not SQLite")
    with pytest.raises(RuntimeError, match="not a readable SQLite database"):
        db_manager.init_own_database()
    assert list(tmp_path.iterdir()) == [database]


def test_production_accepts_existing_database_and_preserves_history(monkeypatch, startup):
    database, _ = startup
    db_manager.init_own_database()
    with closing(db_manager.get_connection()) as connection, connection:
        connection.execute("INSERT INTO kv VALUES ('test-history', 'retained')")
    monkeypatch.setattr(db_manager, "DB_PROFILE", "production")
    assert db_manager.resolve_database_path("production", str(database)) == database
    db_manager.init_own_database()
    with closing(db_manager.get_connection(read_only=True)) as connection:
        assert connection.execute("SELECT v FROM kv WHERE k='test-history'").fetchone()["v"] == "retained"


def test_production_requires_explicit_access_settings(monkeypatch):
    monkeypatch.setattr(db_manager, "DB_PROFILE", "production")
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "test-viewer")
    monkeypatch.setattr(server, "OPERATOR_PASSWORD", "test-viewer")
    monkeypatch.setattr(server, "CONFIGURED_SESSION_SECRET", "x" * 40)
    monkeypatch.setenv("DEMO_TEST_ENABLED", "0")
    monkeypatch.setenv("DISABLE_BACKGROUND_WORKERS", "1")
    with pytest.raises(RuntimeError, match="distinct viewer and operator"):
        server._validate_production_access()
    monkeypatch.setattr(server, "OPERATOR_PASSWORD", "test-operator")
    server._validate_production_access()
    monkeypatch.setenv("DEMO_TEST_ENABLED", "1")
    with pytest.raises(RuntimeError, match="one-shot execution"):
        server._validate_production_access()


def test_viewer_cannot_clear_or_use_operator_controls(monkeypatch, startup):
    db_manager.init_own_database()
    monkeypatch.setattr(db_manager, "DB_PROFILE", "production")
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "test-viewer")
    monkeypatch.setattr(server, "OPERATOR_PASSWORD", "test-operator")
    assert server.CONTROL_STATE.load_emergency_stop()
    client = TestClient(server.app)
    assert client.get("/health").status_code == 401
    viewer = client.post("/auth/login", json={"password": "test-viewer"}).json()
    token = viewer["token"]
    headers = {"Authorization": f"Bearer {token}"}
    assert client.get("/health", headers=headers).status_code == 200
    assert client.get("/dashboard/summary", headers=headers).json()["can_operate"] is False
    assert client.post("/training/stop/clear", headers=headers, json={"confirm_clear": True}).status_code == 403
    assert client.post("/telegram/report", headers=headers, json={"kind": "system", "confirm_client_delivery": True}).status_code == 403
    forged = {"Authorization": f"Bearer operator.{token}"}
    assert client.post("/training/stop/clear", headers=forged, json={"confirm_clear": True}).status_code == 401
    assert db_manager.read_emergency_stop() is True
    operator = client.post("/auth/login", json={"password": "test-operator"}).json()
    headers = {"Authorization": "Bearer " + operator["token"]}
    assert client.post("/training/stop/clear", headers=headers, json={"confirm_clear": False}).status_code == 400
    assert client.post("/training/stop/clear", headers=headers, json={"confirm_clear": True}).status_code == 200
    assert db_manager.read_emergency_stop() is False


def test_online_backup_preserves_committed_wal_and_stop_without_overwriting(startup, tmp_path):
    source, _ = startup
    db_manager.init_own_database()
    destination = tmp_path / "copy.sqlite3"
    with closing(db_manager.get_connection()) as connection:
        connection.execute("INSERT INTO kv VALUES ('committed-in-wal', 'yes')")
        connection.commit()
        assert source.with_name(source.name + "-wal").stat().st_size > 0
        create_backup(source, destination)
    with closing(sqlite3.connect(destination)) as copy:
        assert copy.execute("SELECT v FROM kv WHERE k='committed-in-wal'").fetchone() == ("yes",)
        assert copy.execute("SELECT stopped FROM emergency_stop_state").fetchone() == (1,)
    with pytest.raises(FileExistsError):
        create_backup(source, destination)


def test_browser_uses_http_only_session_and_requires_write_header(monkeypatch, startup):
    db_manager.init_own_database()
    monkeypatch.setattr(db_manager, "DB_PROFILE", "production")
    monkeypatch.setattr(server, "DASHBOARD_PASSWORD", "test-viewer")
    monkeypatch.setattr(server, "OPERATOR_PASSWORD", "test-operator")
    assert server.CONTROL_STATE.load_emergency_stop()
    browser = TestClient(server.app, base_url="https://dashboard.example")
    login = browser.post("/auth/login", json={"password": "test-operator", "cookie_only": True})
    assert login.status_code == 200
    assert "token" not in login.json()
    cookie = login.headers["set-cookie"]
    assert all(field in cookie for field in ("HttpOnly", "Secure", "SameSite=strict"))
    assert browser.get("/dashboard/summary").json()["can_operate"] is True
    assert browser.post("/training/stop/clear", json={"confirm_clear": True}).status_code == 403
    assert db_manager.read_emergency_stop() is True
    headers = {"X-Wealth-AI-Web": "1"}
    assert browser.post("/training/stop/clear", json={"confirm_clear": True}, headers=headers).status_code == 200
    assert browser.post("/auth/logout", headers=headers).status_code == 204
    assert browser.get("/dashboard/summary").status_code == 401
