from __future__ import annotations

import json
import math
import os
import re
import sqlite3
import time
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Dict, Iterator, Optional

from ntp_clock import WAT_TZ
from training_policy import MAX_ORDER_STAKE, SESSION_MAX_ORDERS, SESSION_MAX_STAKE, TrainingSession

BASE_DIR = Path(__file__).resolve().parent
DB_PROFILE = os.getenv("WEALTH_AI_DB_PROFILE", "development").strip()


def resolve_database_path(profile: str, setting: str | None) -> Path:
    if profile not in {"development", "production"}:
        raise ValueError("WEALTH_AI_DB_PROFILE must be development or production.")
    raw = setting.strip() if setting else ""
    if profile == "production" and (not raw or not Path(raw).is_absolute()):
        raise ValueError("Production requires an absolute OWN_DB_PATH.")
    path = Path(raw) if raw else BASE_DIR / ".local" / "own.db"
    return (BASE_DIR / path).resolve()


DB_PATH = resolve_database_path(DB_PROFILE, os.getenv("OWN_DB_PATH"))
SCHEMA_PATH = BASE_DIR / "database" / "own_schema.sql"
MAX_DEMO_TEST_TRADES = 1
MAX_DEMO_TEST_TOTAL_STAKE = 10.00


class DemoLimitError(RuntimeError):
    """Raised when a persistent demo-test reservation cannot be granted."""


class EmergencyStopUnavailable(RuntimeError):
    """The emergency-stop record could not be safely read or written."""


def validate_demo_test_limits(max_trades: int, max_total_stake: float) -> None:
    if type(max_trades) is not int or max_trades < 1:
        raise ValueError("Demo-test trade limit must be a positive integer.")
    if max_trades > MAX_DEMO_TEST_TRADES:
        raise ValueError("Demo-test trade limit cannot exceed one.")
    if (
        not 0 < max_total_stake <= MAX_DEMO_TEST_TOTAL_STAKE
    ):
        raise ValueError(
            "Demo-test total stake limit must be greater than 0 and at most $10.00."
        )


def configured_demo_test_limits() -> tuple[int, float]:
    try:
        max_trades = int(os.getenv("DEMO_TEST_MAX_TRADES", str(MAX_DEMO_TEST_TRADES)))
        requested_stake = Decimal(
            os.getenv("DEMO_TEST_MAX_TOTAL_STAKE", str(MAX_DEMO_TEST_TOTAL_STAKE))
        )
    except (ValueError, InvalidOperation) as exc:
        raise ValueError("Demo-test limits must be valid numbers.") from exc
    if not requested_stake.is_finite() or requested_stake > MAX_DEMO_TEST_TOTAL_STAKE:
        raise ValueError("Demo-test total stake limit must be at most $10.00 and finite.")
    max_total_stake = float(requested_stake)
    validate_demo_test_limits(max_trades, max_total_stake)
    return max_trades, max_total_stake


def _connect_database(*, read_only: bool = False) -> sqlite3.Connection:
    if not read_only and DB_PROFILE == "development":
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    mode = "ro" if read_only else ("rw" if DB_PROFILE == "production" else "rwc")
    return sqlite3.connect(
        f"{DB_PATH.as_uri()}?mode={mode}", timeout=15.0, check_same_thread=False, uri=True
    )


def _validate_production_database() -> None:
    if not DB_PATH.is_file() or DB_PATH.stat().st_nlink != 1:
        raise RuntimeError("Production OWN_DB_PATH must name an existing database without hard links.")
    try:
        with _connection(read_only=True) as connection:
            tables = {row["name"] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )}
    except sqlite3.Error:
        raise RuntimeError("Production OWN_DB_PATH is not a readable SQLite database.") from None
    if not {"signals", "demo_test_runs", "demo_test_orders", "training_sessions"} <= tables:
        raise RuntimeError("Production OWN_DB_PATH does not contain the existing Wealth AI schema.")


def get_connection(*, read_only: bool = False) -> sqlite3.Connection:
    connection = _connect_database(read_only=read_only)
    connection.row_factory = sqlite3.Row
    if not read_only:
        connection.execute("PRAGMA journal_mode=WAL;")
        connection.execute("PRAGMA synchronous=NORMAL;")
    return connection


@contextmanager
def _connection(*, read_only: bool = False) -> Iterator[sqlite3.Connection]:
    connection = get_connection(read_only=read_only)
    try:
        with connection:
            yield connection
    finally:
        connection.close()


def init_own_database() -> None:
    """Initialize the authoritative schema, backing up an existing database first."""
    if not SCHEMA_PATH.is_file():
        raise FileNotFoundError(f"Authoritative schema file not found: {SCHEMA_PATH}")

    if DB_PROFILE == "production":
        _validate_production_database()
    if DB_PATH.is_file() and DB_PATH.stat().st_size > 0:
        backup_path = DB_PATH.with_name(f"own.backup_{time.time_ns()}.db")
        source = _connect_database(read_only=True)
        backup = sqlite3.connect(str(backup_path), timeout=15.0)
        try:
            source.backup(backup)
            backup.commit()
        except Exception:
            backup.close()
            source.close()
            if backup_path.exists():
                backup_path.unlink()
            raise
        else:
            backup.close()
            source.close()

    schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
    schema_sql = re.sub(
        r"(?im)^(\s*CREATE\s+TABLE\s+)(?!IF\s+NOT\s+EXISTS\b)",
        r"\1IF NOT EXISTS ",
        schema_sql,
    )
    connection = _connect_database()
    try:
        connection.executescript(f"BEGIN IMMEDIATE;\n{schema_sql}\nCOMMIT;")
        connection.execute("PRAGMA journal_mode=WAL;")
        connection.execute("PRAGMA synchronous=NORMAL;")
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def current_wat_day(utc_ts: Optional[float] = None) -> str:
    current = datetime.now(WAT_TZ) if utc_ts is None else datetime.fromtimestamp(
        utc_ts, tz=WAT_TZ
    )
    return current.strftime("%Y-%m-%d")


def _read_emergency_stop(connection: sqlite3.Connection) -> bool:
    row = connection.execute(
        "SELECT stopped FROM emergency_stop_state WHERE singleton = 1"
    ).fetchone()
    if row is None or type(row["stopped"]) is not int or row["stopped"] not in (0, 1):
        raise EmergencyStopUnavailable("Persistent emergency-stop state is missing or invalid.")
    return bool(row["stopped"])


def read_emergency_stop() -> bool:
    try:
        with _connection(read_only=True) as connection:
            return _read_emergency_stop(connection)
    except sqlite3.Error:
        raise EmergencyStopUnavailable("Persistent emergency-stop state could not be read.") from None


def set_emergency_stop(stopped: bool, actor: str) -> None:
    if not actor:
        raise ValueError("An emergency-stop action requires an audit actor.")
    now = int(time.time())
    try:
        with _connection() as connection:
            # Sync stop and audit updates before acknowledging them.
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("BEGIN IMMEDIATE")
            _read_emergency_stop(connection)
            connection.execute(
                "UPDATE emergency_stop_state SET stopped=?, changed_ts=?, changed_by=? WHERE singleton=1",
                (stopped, now, actor),
            )
            connection.execute(
                "INSERT INTO emergency_stop_audit (stopped, changed_ts, changed_by) VALUES (?, ?, ?)",
                (stopped, now, actor),
            )
    except sqlite3.Error:
        raise EmergencyStopUnavailable("Persistent emergency-stop action could not be recorded.") from None


def training_slot_cursor(now: int) -> int:
    """Resume from the last claimed slot, or from the first time tracking was enabled."""
    with _connection() as connection:
        connection.execute(
            "INSERT OR IGNORE INTO kv (k, v) VALUES ('training_slot_tracking_started_ts', ?)",
            (str(now),),
        )
        row = connection.execute(
            """SELECT COALESCE(
                   (SELECT MAX(entry_ts) FROM training_slot_outcomes),
                   (SELECT v FROM kv WHERE k = 'training_slot_tracking_started_ts')
               )"""
        ).fetchone()
        return int(row[0])


def claim_training_slot(slot_ts: int, entry_ts: int, session_key: str) -> bool:
    with _connection() as connection:
        cursor = connection.execute(
            """INSERT INTO training_slot_outcomes
               (slot_ts, entry_ts, session_key, status, reason_code, reason, started_ts)
               VALUES (?, ?, ?, 'PROCESSING', 'processing', 'Scheduled slot claimed.', ?)
               ON CONFLICT(slot_ts) DO NOTHING""",
            (slot_ts, entry_ts, session_key, int(time.time())),
        )
        return cursor.rowcount == 1


def finish_training_slot(
    slot_ts: int, status: str, reason_code: str, reason: str, signal_id: Optional[str] = None
) -> None:
    if status not in {"COMPLETED", "SKIPPED", "BLOCKED", "FAILED"}:
        raise ValueError("A slot must finish with a terminal status.")
    with _connection() as connection:
        connection.execute(
            """UPDATE training_slot_outcomes SET status=?, reason_code=?, reason=?, signal_id=?, completed_ts=?
               WHERE slot_ts=? AND status='PROCESSING'""",
            (status, reason_code, reason, signal_id, int(time.time()), slot_ts),
        )


def recover_interrupted_training_slots() -> int:
    with _connection() as connection:
        cursor = connection.execute(
            """UPDATE training_slot_outcomes SET status='FAILED', reason_code='interrupted',
               reason='The process stopped before the slot completed. This slot will not be replayed.',
               completed_ts=? WHERE status='PROCESSING'""",
            (int(time.time()),),
        )
        return cursor.rowcount


def get_training_slot_history(limit: int, before_slot_ts: Optional[int] = None) -> list[Dict[str, Any]]:
    with _connection(read_only=True) as connection:
        rows = connection.execute(
            """SELECT s.*, m.rejection_counts
               FROM training_slot_outcomes AS s
               LEFT JOIN training_scan_metrics AS m ON m.slot_ts = s.slot_ts
               WHERE (? IS NULL OR s.slot_ts < ?)
               ORDER BY s.slot_ts DESC LIMIT ?""",
            (before_slot_ts, before_slot_ts, min(200, max(1, limit))),
        ).fetchall()
    return [{**dict(row), "rejection_counts": json.loads(row["rejection_counts"] or "{}")} for row in rows]


def record_gen_slot(
    day: str,
    hm: str,
    pair: Optional[str],
    direction: Optional[str],
    score: int = 0,
    move_atr: float = 0.0,
) -> None:
    with _connection() as connection:
        connection.execute(
            """
            INSERT INTO gen (day, hm, pair, direction, score, move_atr)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(day, hm) DO UPDATE SET
                pair=excluded.pair,
                direction=excluded.direction,
                score=excluded.score,
                move_atr=excluded.move_atr
            """,
            (day, hm, pair or "NONE", direction or "", score, move_atr),
        )


def record_signal_event(signal: Dict[str, Any], *, signal_only_slot: int | None = None) -> None:
    signal_id = str(signal["id"])
    slot_ts = int(signal["slot_ts"])
    with _connection() as connection:
        if signal_only_slot is not None:
            if signal_only_slot != slot_ts or signal.get("paper") is not True or signal.get("signal_only") is not True:
                raise ValueError("Invalid signal-only record.")
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute("SELECT 1 FROM signals WHERE signal_id = ?", (signal_id,)).fetchone()
            if existing:
                raise RuntimeError("The signal-only record would overwrite an existing signal.")
        connection.execute(
            """
            INSERT INTO signals (signal_id, day, slot_ts, created_ts, payload_json)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(signal_id) DO UPDATE SET
                day=excluded.day,
                slot_ts=excluded.slot_ts,
                created_ts=excluded.created_ts,
                payload_json=excluded.payload_json
            """,
            (
                signal_id,
                current_wat_day(slot_ts),
                slot_ts,
                int(time.time()),
                json.dumps(signal, separators=(",", ":"), allow_nan=False),
            ),
        )
        if signal_only_slot is not None:
            completed = connection.execute(
                """UPDATE signal_only_slots SET status = 'COMPLETED', reason = 'Qualifying signal recorded.',
                          completed_ts = ?, signal_id = ? WHERE slot_ts = ? AND status = 'PROCESSING'""",
                (int(time.time()), signal_id, slot_ts),
            )
            if completed.rowcount != 1:
                raise RuntimeError("The signal-only slot was not claimed.")


def get_latest_signals(limit: int = 20) -> list[Dict[str, Any]]:
    bounded_limit = min(max(int(limit), 1), 100)
    with _connection(read_only=True) as connection:
        rows = connection.execute(
            """
            SELECT payload_json FROM signals
            ORDER BY slot_ts DESC LIMIT ?
            """,
            (bounded_limit,),
        ).fetchall()
    return [json.loads(row["payload_json"]) for row in rows]


def get_signal_event(signal_id: str) -> Optional[Dict[str, Any]]:
    with _connection(read_only=True) as connection:
        row = connection.execute(
            "SELECT payload_json FROM signals WHERE signal_id = ?",
            (signal_id,),
        ).fetchone()
    return json.loads(row["payload_json"]) if row else None


def get_demo_order_usage() -> Dict[str, Any]:
    with _connection(read_only=True) as connection:
        row = connection.execute(
            """
            SELECT COUNT(*) AS trade_count, COALESCE(SUM(stake), 0.0) AS total_stake
            FROM demo_test_orders
            """
        ).fetchone()
        active_run = connection.execute(
            """
            SELECT signal_id, status, requested_ts
            FROM demo_test_runs
            WHERE status IN ('RUNNING', 'PENDING')
            ORDER BY requested_ts DESC LIMIT 1
            """
        ).fetchone()
    return {
        "trade_count": int(row["trade_count"]),
        "total_stake": round(float(row["total_stake"]), 2),
        "active_run": dict(active_run) if active_run else None,
    }


def claim_demo_test_run(
    signal_id: str,
    max_trades: int,
    max_total_stake: float,
) -> None:
    validate_demo_test_limits(max_trades, max_total_stake)
    now = int(time.time())
    with _connection() as connection:
        connection.execute("BEGIN IMMEDIATE")
        if connection.execute(
            "SELECT 1 FROM demo_test_runs WHERE signal_id = ?", (signal_id,)
        ).fetchone():
            raise DemoLimitError("This signal already has a demo-test request.")
        if connection.execute(
            """
            SELECT 1 FROM demo_test_runs
            WHERE status IN ('RUNNING', 'PENDING') LIMIT 1
            """
        ).fetchone():
            raise DemoLimitError("Another demo test is already running.")
        usage = connection.execute(
            """
            SELECT COUNT(*) AS trade_count, COALESCE(SUM(stake), 0.0) AS total_stake
            FROM demo_test_orders
            """
        ).fetchone()
        if int(usage["trade_count"]) >= max_trades:
            raise DemoLimitError("The configured demo trade limit has been reached.")
        if float(usage["total_stake"]) >= max_total_stake:
            raise DemoLimitError("The configured total demo stake limit has been reached.")
        connection.execute(
            """
            INSERT INTO demo_test_runs (signal_id, status, requested_ts)
            VALUES (?, 'RUNNING', ?)
            """,
            (signal_id, now),
        )


def reserve_demo_order(
    signal_id: str,
    level: int,
    day: str,
    stake: float,
    max_trades: int,
    max_total_stake: float,
) -> None:
    validate_demo_test_limits(max_trades, max_total_stake)
    if not math.isfinite(stake) or stake <= 0:
        raise ValueError("Demo order stake and configured limits must be positive.")
    now = int(time.time())
    with _connection() as connection:
        connection.execute("BEGIN IMMEDIATE")
        run = connection.execute(
            "SELECT status FROM demo_test_runs WHERE signal_id = ?", (signal_id,)
        ).fetchone()
        if not run or run["status"] != "RUNNING":
            raise DemoLimitError("No active, explicitly authorized demo test exists.")
        if connection.execute(
            "SELECT 1 FROM demo_test_orders WHERE signal_id = ? AND level = ?",
            (signal_id, level),
        ).fetchone():
            raise DemoLimitError("This signal step has already been submitted or reserved.")
        usage = connection.execute(
            """
            SELECT COUNT(*) AS trade_count, COALESCE(SUM(stake), 0.0) AS total_stake
            FROM demo_test_orders
            """
        ).fetchone()
        if int(usage["trade_count"]) >= max_trades:
            raise DemoLimitError("The configured demo trade limit has been reached.")
        if float(usage["total_stake"]) + stake > max_total_stake:
            raise DemoLimitError("This order would exceed the total demo stake limit.")
        connection.execute(
            """
            INSERT INTO demo_test_orders (
                signal_id, level, day, stake, status, created_ts, updated_ts
            ) VALUES (?, ?, ?, ?, 'SUBMITTING', ?, ?)
            """,
            (signal_id, level, day, stake, now, now),
        )


def record_training_session(session: TrainingSession) -> None:
    with _connection() as connection:
        connection.execute(
            """
            INSERT OR IGNORE INTO training_sessions (session_key, name, start_ts, end_ts)
            VALUES (?, ?, ?, ?)
            """,
            (session.key, session.name, session.start_ts, session.end_ts),
        )


TRAINING_REPORT_MAX_ATTEMPTS = 3
TRAINING_REPORT_RETRY_SECONDS = 120


def unreported_training_sessions(now: int, *, closed_through: int | None = None) -> list[TrainingSession]:
    with _connection(read_only=True) as connection:
        rows = connection.execute(
            """
            SELECT session_key, name, start_ts, end_ts FROM training_sessions AS s
            LEFT JOIN telegram_deliveries AS t ON t.report_key = 'training-session:' || s.session_key
            LEFT JOIN kv AS retry ON retry.k = 'telegram_retry_after:' || t.report_key
            WHERE end_ts <= ?
            AND (t.report_key IS NULL OR
                 (t.status = 'FAILED' AND t.attempts < ? AND t.updated_ts <= ?
                  AND COALESCE(CAST(retry.v AS INTEGER), 0) <= ?))
            AND NOT EXISTS (
                SELECT 1 FROM training_session_runs AS tr
                JOIN demo_test_runs AS r ON r.signal_id = tr.signal_id
                WHERE tr.session_key = s.session_key AND r.status IN ('RUNNING', 'PENDING')
            )
            ORDER BY end_ts
            """,
            (min(now, closed_through) if closed_through is not None else now,
             TRAINING_REPORT_MAX_ATTEMPTS, now - TRAINING_REPORT_RETRY_SECONDS, now),
        ).fetchall()
    return [TrainingSession(*row) for row in rows]


def _training_session_usage(connection: sqlite3.Connection, session_key: str) -> Dict[str, Any]:
    rows = connection.execute(
        """
        SELECT o.stake, o.status, o.position_id, o.result, o.profit
        FROM training_session_runs AS s
        JOIN demo_test_orders AS o ON o.signal_id = s.signal_id
        WHERE s.session_key = ?
        """,
        (session_key,),
    ).fetchall()
    confirmed = [row for row in rows if row["position_id"]]
    settled = [row for row in confirmed if row["status"] == "SETTLED"]
    return {
        "reservations": len(rows),
        "reserved_stake": round(sum(float(row["stake"]) for row in rows), 2),
        "confirmed_orders": len(confirmed),
        "wins": sum(row["result"] == "WIN" for row in settled),
        "losses": sum(row["result"] == "LOSS" for row in settled),
        "ties": sum(row["result"] == "EQUAL" for row in settled),
        "unresolved": sum(row["status"] in {"SUBMITTING", "OPEN", "UNKNOWN"} for row in rows),
        "blocked": sum(row["status"] == "BLOCKED" for row in rows),
        "settled_profit_loss": (
            round(sum(float(row["profit"]) for row in settled), 2)
            if settled and all(row["profit"] is not None for row in settled)
            else None
        ),
    }


def get_training_session_usage(session_key: str) -> Dict[str, Any]:
    with _connection(read_only=True) as connection:
        return _training_session_usage(connection, session_key)


def get_training_session_report_orders(session_key: str) -> list[Dict[str, Any]]:
    with _connection(read_only=True) as connection:
        rows = connection.execute(
            """
            SELECT o.level, o.status, o.result, f.pair, f.direction, f.placed, s.payload_json
            FROM training_session_runs AS tr
            JOIN demo_test_orders AS o ON o.signal_id = tr.signal_id
            LEFT JOIN signals AS s ON s.signal_id = o.signal_id
            LEFT JOIN follow AS f ON f.position_id = o.position_id
            WHERE tr.session_key = ? AND o.position_id IS NOT NULL AND o.position_id <> ''
            ORDER BY o.created_ts, o.signal_id, o.level
            """,
            (session_key,),
        ).fetchall()
    orders = []
    for row in rows:
        order = dict(row)
        signal = json.loads(order.pop("payload_json") or "{}")
        order["pair"] = order["pair"] or signal.get("pair")
        order["direction"] = order["direction"] or signal.get("direction")
        orders.append(order)
    return orders


def record_training_scan_metrics(slot_ts: int, detected: int, qualified: int, rejections: Dict[str, int]) -> None:
    with _connection() as connection:
        connection.execute(
            "INSERT OR IGNORE INTO training_scan_metrics VALUES (?, ?, ?, ?)",
            (slot_ts, detected, qualified, json.dumps(rejections)),
        )


def get_training_session_slot_report(session_key: str) -> Dict[str, Any]:
    with _connection(read_only=True) as connection:
        rows = connection.execute(
            """SELECT status, reason_code, reason, COUNT(*) AS slots,
                      COUNT(signal_id) AS recorded_signals
               FROM training_slot_outcomes WHERE session_key = ?
               GROUP BY status, reason_code, reason ORDER BY slots DESC, reason_code""",
            (session_key,),
        ).fetchall()
        metrics = connection.execute(
            """SELECT m.detected, m.qualified, m.rejection_counts
               FROM training_scan_metrics AS m
               JOIN training_slot_outcomes AS s ON s.slot_ts = m.slot_ts
               WHERE s.session_key = ?""",
            (session_key,),
        ).fetchall()
    rejections: Counter[str] = Counter()
    for metric in metrics:
        rejections.update(json.loads(metric["rejection_counts"]))
    completed = sum(row["slots"] for row in rows
                    if row["status"] == "COMPLETED" or row["recorded_signals"])
    return {
        "detected": sum(row["detected"] for row in metrics),
        "qualified": sum(row["qualified"] for row in metrics),
        "rejections": rejections.most_common(),
        "metrics_available": bool(metrics) or completed == 0,
        "scans_with_metrics": len(metrics),
        "recorded_signals": sum(row["recorded_signals"] for row in rows),
        "skipped": sum(row["slots"] for row in rows if row["status"] == "SKIPPED"),
        "failed": sum(row["slots"] for row in rows if row["status"] == "FAILED"),
        "blocked": sum(row["slots"] for row in rows if row["status"] == "BLOCKED"),
        "reasons": [(row["slots"], row["reason"]) for row in rows
                    if row["status"] in {"SKIPPED", "FAILED", "BLOCKED"}
                    or row["reason_code"] == "no_qualifying_signal"],
    }


def _check_training_session_budget(
    connection: sqlite3.Connection, session_key: str, stake: float
) -> None:
    if not math.isfinite(stake) or not 0.01 <= stake <= MAX_ORDER_STAKE or round(stake, 2) != stake:
        raise DemoLimitError("The training order stake is outside the approved per-order limit.")
    if connection.execute(
        "SELECT 1 FROM demo_test_orders WHERE status IN ('SUBMITTING', 'OPEN', 'UNKNOWN') LIMIT 1"
    ).fetchone():
        raise DemoLimitError("A previous broker submission remains unresolved.")
    usage = _training_session_usage(connection, session_key)
    if usage["reservations"] >= SESSION_MAX_ORDERS:
        raise DemoLimitError("The training session order ceiling has been reached.")
    if round(usage["reserved_stake"] + stake, 2) > SESSION_MAX_STAKE:
        raise DemoLimitError("The training session cumulative stake ceiling has been reached.")


def claim_training_session_run(signal_id: str, session: TrainingSession, stake: float) -> None:
    with _connection() as connection:
        connection.execute("BEGIN IMMEDIATE")
        recorded_session = connection.execute(
            "SELECT start_ts, end_ts FROM training_sessions WHERE session_key = ?", (session.key,)
        ).fetchone()
        if recorded_session is None or tuple(recorded_session) != (session.start_ts, session.end_ts):
            raise DemoLimitError("The training session is not recorded with these bounds.")
        if connection.execute(
            """
            SELECT 1 FROM demo_test_runs
            WHERE signal_id = ? OR status IN ('RUNNING', 'PENDING') LIMIT 1
            """,
            (signal_id,),
        ).fetchone():
            raise DemoLimitError("This signal already has a run or another run is active.")
        signal = connection.execute(
            "SELECT slot_ts, payload_json FROM signals WHERE signal_id = ?", (signal_id,)
        ).fetchone()
        if signal is None:
            raise DemoLimitError("The strategy signal is not recorded.")
        payload = json.loads(signal["payload_json"])
        start_ts = session.start_ts
        end_ts = session.end_ts
        if payload.get("paper") is not False or not (
            start_ts <= signal["slot_ts"] <= payload["entry_ts"] < end_ts
        ):
            raise DemoLimitError("The signal is outside its authorized training session.")
        _check_training_session_budget(connection, session.key, stake)
        connection.execute(
            "INSERT INTO demo_test_runs (signal_id, status, requested_ts) VALUES (?, 'RUNNING', ?)",
            (signal_id, int(time.time())),
        )
        connection.execute(
            "INSERT INTO training_session_runs (signal_id, session_key) VALUES (?, ?)",
            (signal_id, session.key),
        )


def reserve_training_order(signal_id: str, day: str, stake: float) -> None:
    with _connection() as connection:
        connection.execute("BEGIN IMMEDIATE")
        session = connection.execute(
            """
            SELECT s.session_key, s.start_ts, s.end_ts
            FROM training_session_runs AS t
            JOIN training_sessions AS s ON s.session_key = t.session_key
            JOIN demo_test_runs AS r ON r.signal_id = t.signal_id
            WHERE t.signal_id = ? AND r.status = 'RUNNING'
            """,
            (signal_id,),
        ).fetchone()
        now = int(time.time())
        if session is None or not session["start_ts"] <= now < session["end_ts"]:
            raise DemoLimitError("The claimed training session is no longer open.")
        _check_training_session_budget(connection, session["session_key"], stake)
        if connection.execute(
            "SELECT 1 FROM demo_test_orders WHERE signal_id = ?", (signal_id,)
        ).fetchone():
            raise DemoLimitError("This strategy signal already has an order reservation.")
        connection.execute(
            """
            INSERT INTO demo_test_orders (
                signal_id, level, day, stake, status, created_ts, updated_ts
            ) VALUES (?, 0, ?, ?, 'SUBMITTING', ?, ?)
            """,
            (signal_id, day, stake, now, now),
        )


def update_demo_order(
    signal_id: str,
    level: int,
    status: str,
    *,
    position_id: Optional[str] = None,
    result: Optional[str] = None,
    profit: Optional[float] = None,
    error: Optional[str] = None,
    broker_settled_ts: int | None = None,
) -> None:
    allowed_statuses = {"SUBMITTING", "OPEN", "UNKNOWN", "SETTLED", "BLOCKED"}
    if status not in allowed_statuses:
        raise ValueError("Invalid demo order status.")
    now = int(time.time())
    with _connection() as connection:
        connection.execute(
            """
            UPDATE demo_test_orders
            SET status = ?,
                position_id = COALESCE(?, position_id),
                result = COALESCE(?, result),
                profit = COALESCE(?, profit),
                error = ?,
                updated_ts = ?
            WHERE signal_id = ? AND level = ?
            """,
            (
                status,
                str(position_id) if position_id else None,
                result,
                profit,
                error,
                now,
                signal_id,
                level,
            ),
        )
        if status == "SETTLED":
            from execution_policy import latch_target

            if position_id and broker_settled_ts is not None:
                connection.execute(
                    "INSERT OR IGNORE INTO order_settlement_clock VALUES (?, ?)",
                    (str(position_id), broker_settled_ts),
                )
            latch_target(connection, broker_settled_ts if broker_settled_ts is not None else now)


def finish_demo_test_run(signal_id: str, error: Optional[str] = None) -> None:
    with _connection() as connection:
        rows = connection.execute(
            "SELECT status FROM demo_test_orders WHERE signal_id = ?",
            (signal_id,),
        ).fetchall()
        statuses = {row["status"] for row in rows}
        if statuses.intersection({"SUBMITTING", "OPEN", "UNKNOWN"}):
            final_status = "UNRESOLVED"
        elif "SETTLED" in statuses:
            final_status = "COMPLETED"
        else:
            final_status = "BLOCKED"
        connection.execute(
            """
            UPDATE demo_test_runs
            SET status = ?, completed_ts = ?, error = COALESCE(?, error)
            WHERE signal_id = ?
            """,
            (final_status, int(time.time()), error, signal_id),
        )


def record_demo_test_run_error(signal_id: str, error: str) -> None:
    with _connection() as connection:
        connection.execute(
            """
            UPDATE demo_test_runs SET error = ?
            WHERE signal_id = ? AND status IN ('RUNNING', 'PENDING')
            """,
            (error, signal_id),
        )


def get_latest_demo_test_run() -> Optional[Dict[str, Any]]:
    with _connection(read_only=True) as connection:
        row = connection.execute(
            """
            SELECT signal_id, status, requested_ts, completed_ts, error
            FROM demo_test_runs ORDER BY requested_ts DESC LIMIT 1
            """
        ).fetchone()
    return dict(row) if row else None


def get_demo_test_run(signal_id: str) -> Optional[Dict[str, Any]]:
    with _connection(read_only=True) as connection:
        row = connection.execute(
            """
            SELECT signal_id, status, requested_ts, completed_ts, error
            FROM demo_test_runs WHERE signal_id = ?
            """,
            (signal_id,),
        ).fetchone()
    return dict(row) if row else None


def recover_interrupted_demo_test_runs() -> int:
    now = int(time.time())
    with _connection() as connection:
        cursor = connection.execute(
            """
            UPDATE demo_test_runs
            SET status = 'INTERRUPTED',
                completed_ts = ?,
                error = 'Process stopped before finalization; reconcile recorded orders.'
            WHERE status IN ('RUNNING', 'PENDING')
            """,
            (now,),
        )
    return cursor.rowcount


def get_demo_trade_history(limit: int = 100) -> list[Dict[str, Any]]:
    bounded_limit = min(max(int(limit), 1), 500)
    with _connection(read_only=True) as connection:
        rows = connection.execute(
            """
            SELECT o.signal_id AS signal, o.level, o.day, o.stake,
                   o.position_id, f.pair, s.payload_json,
                   f.direction, f.expiry, f.placed, f.open_price, f.close_price,
                   COALESCE(f.result, o.result, o.status) AS result,
                   COALESCE(f.profit, o.profit) AS profit,
                   o.status AS order_status
            FROM demo_test_orders AS o
            LEFT JOIN follow AS f ON f.position_id = o.position_id
            LEFT JOIN signals AS s ON s.signal_id = o.signal_id
            ORDER BY o.created_ts DESC LIMIT ?
            """,
            (bounded_limit,),
        ).fetchall()
    trades = []
    for row in rows:
        trade = dict(row)
        signal = json.loads(trade.pop("payload_json") or "{}")
        trade["pair"] = trade["pair"] or signal.get("pair")
        trade["direction"] = trade["direction"] or signal.get("direction")
        trade["entry_ts"] = signal.get("entry_ts")
        if trade["expiry"] is None and signal.get("expiry_min") in (1, 2):
            trade["expiry"] = signal["expiry_min"] * 60
        if trade["order_status"] != "SETTLED" or not trade["position_id"]:
            trade["profit"] = None
        trades.append(trade)
    return trades


def get_demo_test_report(day: Optional[str] = None) -> Dict[str, Any]:
    target_day = day or current_wat_day()
    try:
        datetime.strptime(target_day, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError("Report date must use YYYY-MM-DD format.") from exc

    with _connection() as connection:
        rows = connection.execute(
            """
            SELECT o.stake, o.position_id, o.status AS order_status,
                   COALESCE(f.result, o.result) AS result,
                   COALESCE(f.profit, o.profit) AS profit
            FROM demo_test_orders AS o
            LEFT JOIN follow AS f ON f.position_id = o.position_id
            WHERE o.day = ?
            ORDER BY o.created_ts
            """,
            (target_day,),
        ).fetchall()

    confirmed_orders = [row for row in rows if row["position_id"]]
    resolved = [
        row
        for row in confirmed_orders
        if row["order_status"] == "SETTLED"
        and str(row["result"] or "").upper() in {"WIN", "LOSS", "EQUAL", "CANCELED"}
    ]
    wins = sum(str(row["result"] or "").upper() == "WIN" for row in resolved)
    losses = sum(str(row["result"] or "").upper() == "LOSS" for row in resolved)
    unresolved = len(confirmed_orders) - len(resolved)
    unconfirmed = [row for row in rows if not row["position_id"]]
    profit_is_complete = bool(resolved) and all(
        row["profit"] is not None for row in resolved
    )
    return {
        "account_type": "DEMO",
        "test_date": target_day,
        "trade_count": len(confirmed_orders),
        "wins": int(wins),
        "losses": int(losses),
        "unresolved_trades": unresolved,
        "unconfirmed_order_attempts": len(unconfirmed),
        "total_stake": round(
            sum(float(row["stake"]) for row in confirmed_orders), 2
        )
        if confirmed_orders
        else None,
        "unconfirmed_stake": round(
            sum(float(row["stake"]) for row in unconfirmed), 2
        )
        if unconfirmed
        else None,
        "actual_profit_loss": round(
            sum(float(row["profit"]) for row in resolved), 2
        )
        if profit_is_complete
        else None,
        "win_rate": round(wins / (wins + losses) * 100, 1)
        if wins + losses
        else None,
        "settled_trades": len(resolved),
    }


def get_demo_test_stats(days: int = 7) -> Dict[str, Any]:
    day_count = min(max(int(days), 1), 365)
    today = datetime.strptime(current_wat_day(), "%Y-%m-%d").date()
    first_day = (today - timedelta(days=day_count - 1)).isoformat()
    today_text = today.isoformat()
    with _connection(read_only=True) as connection:
        rows = connection.execute(
            """
            SELECT o.stake, o.position_id, o.status AS order_status,
                   COALESCE(f.result, o.result) AS result,
                   COALESCE(f.profit, o.profit) AS profit
            FROM demo_test_orders AS o
            LEFT JOIN follow AS f ON f.position_id = o.position_id
            WHERE o.day BETWEEN ? AND ?
            """,
            (first_day, today_text),
        ).fetchall()
    confirmed = [row for row in rows if row["position_id"]]
    settled = [
        row
        for row in confirmed
        if row["order_status"] == "SETTLED"
        and str(row["result"] or "").upper() in {"WIN", "LOSS", "EQUAL", "CANCELED"}
    ]
    wins = sum(str(row["result"] or "").upper() == "WIN" for row in settled)
    losses = sum(str(row["result"] or "").upper() == "LOSS" for row in settled)
    unresolved = len(confirmed) - len(settled)
    profit_is_complete = bool(settled) and all(
        row["profit"] is not None for row in settled
    )
    return {
        "days": day_count,
        "trade_count": len(confirmed),
        "wins": int(wins),
        "losses": int(losses),
        "unresolved_trades": unresolved,
        "unconfirmed_order_attempts": sum(not row["position_id"] for row in rows),
        "total_stake": round(sum(float(row["stake"]) for row in confirmed), 2)
        if confirmed
        else None,
        "actual_profit_loss": round(
            sum(float(row["profit"]) for row in settled), 2
        )
        if profit_is_complete
        else None,
        "win_rate": round(wins / (wins + losses) * 100, 1)
        if wins + losses
        else None,
    }


def get_dashboard_counts() -> Dict[str, Any]:
    with _connection(read_only=True) as connection:
        signals = connection.execute(
            """
            SELECT COUNT(*) AS total,
                   COUNT(CASE WHEN json_extract(payload_json, '$.direction') = 'BUY' THEN 1 END) AS buys,
                   COUNT(CASE WHEN json_extract(payload_json, '$.direction') = 'SELL' THEN 1 END) AS sells
            FROM signals
            """
        ).fetchone()
        scans = connection.execute(
            "SELECT COUNT(*) FROM gen WHERE pair IS NULL OR UPPER(pair) IN ('NONE', '-')"
        ).fetchone()[0]
        exposure = connection.execute(
            """
            SELECT COALESCE(SUM(stake), 0)
            FROM demo_test_orders WHERE status IN ('SUBMITTING', 'OPEN', 'UNKNOWN')
            """
        ).fetchone()[0]
    return {**dict(signals), "no_signal_slots": scans, "stake_exposure": round(exposure, 2)}


def get_scan_outcome(slot_ts: int) -> Optional[Dict[str, Any]]:
    with _connection(read_only=True) as connection:
        row = connection.execute(
            "SELECT payload_json FROM signals WHERE slot_ts = ? LIMIT 1", (slot_ts,)
        ).fetchone()
        if row:
            return {"signal": json.loads(row[0])}
        hm = datetime.fromtimestamp(slot_ts, WAT_TZ).strftime("%H:%M")
        seen = connection.execute(
            "SELECT 1 FROM gen WHERE day = ? AND hm = ?", (current_wat_day(slot_ts), hm)
        ).fetchone()
        return {"signal": None} if seen else None


def get_telegram_deliveries() -> list[Dict[str, Any]]:
    with _connection(read_only=True) as connection:
        rows = connection.execute(
            """
            SELECT report_key, kind, status, attempts, message_id, error, updated_ts
            FROM telegram_deliveries ORDER BY updated_ts DESC, report_key LIMIT 25
            """
        ).fetchall()
    return [dict(row) for row in rows]


def claim_telegram_delivery(report_key: str, kind: str, *, allow_retry: bool = True) -> bool:
    now = int(time.time())
    automatic = kind in {"training_session", "training_notification", "signal_only_signal", "signal_only_session", "daily_profit_stop"}
    retry_before = now - TRAINING_REPORT_RETRY_SECONDS if automatic else now
    maximum_attempts = TRAINING_REPORT_MAX_ATTEMPTS if automatic else 2**31
    retry_key = f"telegram_retry_after:{report_key}"
    with _connection() as connection:
        claim = connection.execute(
            """
            INSERT INTO telegram_deliveries (report_key, kind, status, attempts, updated_ts)
            VALUES (?, ?, 'SENDING', 1, ?)
            ON CONFLICT(report_key) DO UPDATE SET
                status = 'SENDING', attempts = attempts + 1,
                updated_ts = excluded.updated_ts, error = NULL
            WHERE telegram_deliveries.status = 'FAILED' AND ?
              AND telegram_deliveries.updated_ts <= ? AND telegram_deliveries.attempts < ?
              AND COALESCE((SELECT CAST(v AS INTEGER) FROM kv WHERE k = ?), 0) <= ?
            """,
            (report_key, kind, now, allow_retry, retry_before, maximum_attempts, retry_key, now),
        )
        if claim.rowcount == 1:
            connection.execute("DELETE FROM kv WHERE k = ?", (retry_key,))
        return claim.rowcount == 1


def recover_interrupted_training_reports() -> int:
    with _connection() as connection:
        cursor = connection.execute(
            """UPDATE telegram_deliveries SET status = 'UNKNOWN', updated_ts = ?,
                      error = 'Process exited before Telegram delivery could be recorded.'
               WHERE kind IN ('training_session', 'training_notification', 'startup', 'daily_profit_stop') AND status = 'SENDING'""",
            (int(time.time()),),
        )
    return cursor.rowcount


def finish_telegram_delivery(
    report_key: str, status: str, message_id: Optional[int], error: Optional[str],
    *, retry_after: int | None = None,
) -> None:
    now = int(time.time())
    with _connection() as connection:
        delivery = connection.execute(
            """
            UPDATE telegram_deliveries SET status = ?, message_id = ?, error = ?, updated_ts = ?
            WHERE report_key = ? AND status = 'SENDING'
            """,
            (status, message_id, error, now, report_key),
        )
        if delivery.rowcount == 1 and status == "FAILED" and retry_after is not None:
            connection.execute(
                "INSERT OR REPLACE INTO kv (k, v) VALUES (?, ?)",
                (f"telegram_retry_after:{report_key}", str(now + retry_after)),
            )


def record_conf_candidate(
    day: str, hm: str, pair: str, direction: str, votes: Dict[str, int], taken: int
) -> None:
    if taken not in (0, 1):
        raise ValueError("taken must be 0 or 1.")
    with _connection() as connection:
        connection.execute(
            "INSERT INTO conf (day, hm, pair, direction, votes, taken) VALUES (?, ?, ?, ?, ?, ?)",
            (day, hm, pair, direction, json.dumps(votes), taken),
        )


def record_follow_step(
    day: str,
    signal_id: str,
    level: int,
    pair: str,
    direction: str,
    expiry_sec: int,
    stake: float,
    position_id: str,
    placed_iso: str,
    open_price: float = 0.0,
    close_price: float = 0.0,
    result: str = "OPEN",
    profit: Optional[float] = 0.0,
) -> None:
    if not position_id:
        raise ValueError("Refusing to record a trade step without a confirmed position_id.")

    with _connection() as connection:
        existing = connection.execute(
            "SELECT id FROM follow WHERE position_id = ?", (str(position_id),)
        ).fetchone()
        if existing:
            connection.execute(
                """
                UPDATE follow
                SET close_price = ?, result = ?, profit = ?
                WHERE position_id = ?
                """,
                (close_price, result, profit, str(position_id)),
            )
        else:
            connection.execute(
                """
                INSERT INTO follow (
                    day, signal, level, pair, direction, expiry, stake, position_id,
                    placed, open_price, close_price, result, profit
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    day,
                    signal_id,
                    level,
                    pair,
                    direction,
                    expiry_sec,
                    stake,
                    str(position_id),
                    placed_iso,
                    open_price,
                    close_price,
                    result,
                    profit,
                ),
            )


def record_signal_verdict(
    day: str, signal_id: str, verdict_label: str, score: int, checks: Dict[str, Any]
) -> None:
    with _connection() as connection:
        connection.execute(
            """
            INSERT INTO verdict (day, signal, verdict, score, checks)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(day, signal) DO UPDATE SET
                verdict=excluded.verdict,
                score=excluded.score,
                checks=excluded.checks
            """,
            (day, signal_id, verdict_label, score, json.dumps(checks)),
        )


def record_forward_test(
    day: str,
    signal_id: str,
    n: int = 1,
    first: float = 0.0,
    lostall: float = 0.0,
    ev: float = 0.0,
) -> None:
    with _connection() as connection:
        connection.execute(
            """
            INSERT INTO fwd (day, signal, n, first, lostall, ev)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(day, signal) DO UPDATE SET
                n=excluded.n,
                first=excluded.first,
                lostall=excluded.lostall,
                ev=excluded.ev
            """,
            (day, signal_id, n, first, lostall, ev),
        )


def get_today_summary(day: Optional[str] = None) -> Dict[str, Any]:
    target_day = day or current_wat_day()
    with _connection() as connection:
        signal_rows = connection.execute(
            "SELECT payload_json FROM signals WHERE day = ? ORDER BY slot_ts",
            (target_day,),
        ).fetchall()
        slots = []
        signal_ids = set()
        signal_keys = set()
        for row in signal_rows:
            event = json.loads(row["payload_json"])
            slot_ts = int(event["slot_ts"])
            hm = datetime.fromtimestamp(slot_ts, tz=WAT_TZ).strftime("%H:%M")
            signal_ids.add(str(event["id"]))
            signal_keys.add((hm, str(event.get("pair", "")), str(event.get("direction", ""))))
            slots.append(
                {
                    "day": target_day,
                    "hm": hm,
                    "pair": event.get("pair"),
                    "direction": event.get("direction"),
                    "score": event.get("score", 0),
                    "move_atr": event.get("move_atr", 0.0),
                }
            )
        steps = [
            dict(row)
            for row in connection.execute(
                """
                SELECT f.id, o.day, o.signal_id AS signal, o.level, f.pair,
                       f.direction, f.expiry, o.stake, o.position_id, f.placed,
                       f.open_price, f.close_price,
                       COALESCE(f.result, o.result, o.status) AS result,
                       COALESCE(f.profit, o.profit) AS profit
                FROM demo_test_orders AS o
                JOIN follow AS f ON f.position_id = o.position_id
                WHERE o.day = ?
                ORDER BY o.created_ts
                """,
                (target_day,),
            ).fetchall()
        ]
        all_verdicts = [
            dict(row)
            for row in connection.execute(
                "SELECT day, signal, verdict, score, checks FROM verdict WHERE day = ?",
                (target_day,),
            ).fetchall()
        ]
        verdicts = [row for row in all_verdicts if row["signal"] in signal_ids]
        all_candidates = [
            dict(row)
            for row in connection.execute(
                "SELECT day, hm, pair, direction, votes, taken FROM conf WHERE day = ? ORDER BY rowid",
                (target_day,),
            ).fetchall()
        ]
        candidates = [
            row
            for row in all_candidates
            if (row["hm"], row["pair"], row["direction"]) in signal_keys
        ]

    return {
        "day": target_day,
        "slots": slots,
        "steps": steps,
        "verdicts": verdicts,
        "candidates": candidates,
    }


def get_scoreboard_stats(days: int = 1) -> Dict[str, Any]:
    day_count = max(1, int(days))
    with _connection() as connection:
        day_rows = connection.execute(
            "SELECT DISTINCT day FROM signals ORDER BY day DESC LIMIT ?", (day_count,)
        ).fetchall()
        target_days = [row["day"] for row in day_rows] or [current_wat_day()]
        placeholders = ",".join("?" for _ in target_days)
        generated = connection.execute(
            f"""
            SELECT COUNT(*) AS count FROM signals
            WHERE day IN ({placeholders})
            """,
            target_days,
        ).fetchone()["count"]
        confirmed_steps = [
            dict(row)
            for row in connection.execute(
                f"""
                SELECT o.signal_id AS signal, o.level,
                       UPPER(COALESCE(f.result, o.result)) AS result,
                       COALESCE(f.profit, o.profit) AS profit
                FROM demo_test_orders AS o
                JOIN follow AS f ON f.position_id = o.position_id
                WHERE o.day IN ({placeholders})
                  AND UPPER(COALESCE(f.result, o.result)) IN ('WIN', 'LOSS', 'EQUAL', 'CANCELED')
                """,
                target_days,
            ).fetchall()
        ]

    traded_signals = {row["signal"] for row in confirmed_steps}
    first_wins = {
        row["signal"]
        for row in confirmed_steps
        if row["level"] == 0 and row["result"] == "WIN"
    }
    any_wins = {row["signal"] for row in confirmed_steps if row["result"] == "WIN"}
    lost_all = traded_signals - any_wins
    signal_count = len(traded_signals)

    return {
        "days": day_count,
        "signals_generated": generated,
        "signals_traded": signal_count,
        "total_trades": len(confirmed_steps),
        "first_trade_win_pct": round(len(first_wins) / signal_count * 100, 1)
        if signal_count
        else None,
        "after_mg_win_pct": round(len(any_wins) / signal_count * 100, 1)
        if signal_count
        else None,
        "lost_all_count": len(lost_all),
        "lost_all_pct": round(len(lost_all) / signal_count * 100, 1)
        if signal_count
        else None,
        "net_profit": round(
            sum(float(row["profit"]) for row in confirmed_steps), 2
        )
        if confirmed_steps and all(row["profit"] is not None for row in confirmed_steps)
        else None,
    }



def record_ema_check(slot_ts: int, pair: str, direction: str, result: dict, observed_ts: float) -> None:
    with _connection() as db:
        db.execute(
            "INSERT INTO ema_scan_checks(slot_ts, pair, direction, checked_ts, details) VALUES (?, ?, ?, ?, ?)",
            (slot_ts, pair, direction, int(observed_ts), json.dumps(result, allow_nan=False)),
        )



def record_scan_audit(key: str, status: str, start_ts: int, signal: dict | None = None) -> None:
    payload = json.dumps({"status": status, "started_ts": start_ts, "updated_ts": int(time.time()),
                          "signal": signal}, allow_nan=False)
    with _connection() as db:
        db.execute("INSERT OR REPLACE INTO kv(k, v) VALUES (?, ?)", (key, payload))



def latest_ema_check() -> dict | None:
    with _connection(read_only=True) as db:
        row = db.execute(
            "SELECT pair, direction, checked_ts, details FROM ema_scan_checks ORDER BY id DESC LIMIT 1"
        ).fetchone()
    return {**json.loads(row["details"]), **{key: row[key] for key in ("pair", "direction", "checked_ts")}} if row else None



def claim_scan_audit(key: str, now: int) -> bool:
    with _connection() as db:
        claim = db.execute(
            "INSERT OR IGNORE INTO kv(k, v) VALUES (?, ?)",
            (key, json.dumps({"status": "STARTED", "started_ts": now})),
        )
        return claim.rowcount == 1
