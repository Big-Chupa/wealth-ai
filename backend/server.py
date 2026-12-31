from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import math
import os
import secrets
import threading
import time
from collections import defaultdict
from contextlib import ExitStack, asynccontextmanager, closing
from pathlib import Path
from typing import Any, BinaryIO, Callable, Dict, Literal, Optional

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field, StrictBool
from sse_starlette.sse import EventSourceResponse
import uvicorn

load_dotenv()

import db_manager  # noqa: E402
from db_manager import (  # noqa: E402
    current_wat_day,
    get_connection,
    get_scoreboard_stats,
    get_today_summary,
    init_own_database,
)
from engine import SignalMarketUnavailable, check_market_data, scan  # noqa: E402
from event_bus import SIGNAL_BUS  # noqa: E402
from follower_runner import (  # noqa: E402
    CONTROL_STATE,
    MAX_ENTRY_LATENESS_SECONDS,
    _today_realized_loss,
    _verify_training_balance,
    execute_signal_follower,
    signal_entry_key,
    signal_entry_window_open,
    signal_expiry_minutes,
    signal_has_required_checks,
)
from iqbot.mcp import create_mcp_client  # noqa: E402
from ntp_clock import (  # noqa: E402
    check_ntp_drift,
    get_last_ntp_check,
    get_session_name,
    get_wat_now,
    next_slot_info,
)
from telegram_bridge import TelegramBridge, TelegramDeliveryError  # noqa: E402
from training_policy import (  # noqa: E402
    MAX_ORDER_STAKE,
    SESSION_MAX_ORDERS,
    SESSION_MAX_STAKE,
    SESSION_TARGET,
    training_scheduling_enabled,
    training_session_at,
)
from execution_policy import change_setting, same_execution_window, snapshot as execution_snapshot
from training_policy import execution_session_at
from signal_only import MarketDataClient, scanner_status  # noqa: E402
from training_scheduler import ScheduledScanSkipped, run_training_sessions  # noqa: E402
from training_notifications import run_training_notifications  # noqa: E402
from training_worker_status import TRAINING_WORKER_HEARTBEAT  # noqa: E402

logger = logging.getLogger(__name__)
BACKEND_DIR = Path(__file__).resolve().parent
LOCK_FILE = BACKEND_DIR / "wealth_ai.lock"
DASHBOARD_PASSWORD = os.getenv("DASHBOARD_PASSWORD", "").strip()
OPERATOR_PASSWORD = os.getenv("DASHBOARD_OPERATOR_PASSWORD", "").strip()
CONFIGURED_SESSION_SECRET = os.getenv("SESSION_SECRET", "").strip()
SESSION_SECRET = CONFIGURED_SESSION_SECRET or secrets.token_hex(32)


def _positive_env_int(name: str, default: int) -> int:
    raw = os.getenv(name, str(default))
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer.") from exc
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer.")
    return value


MAX_SSE_PER_IP = _positive_env_int("MAX_SSE_PER_IP", 5)
_allowed_origins = [
    origin.strip()
    for origin in os.getenv(
        "DASHBOARD_ALLOWED_ORIGINS",
        "",
    ).split(",")
    if origin.strip()
]
if DASHBOARD_PASSWORD and "*" in _allowed_origins:
    raise ValueError("DASHBOARD_ALLOWED_ORIGINS cannot contain '*' with password auth.")

_active_sse_by_ip: Dict[str, int] = defaultdict(int)
_sse_lock = threading.Lock()
_instance_locks: Optional[ExitStack] = None
_engine_metrics: Dict[str, Any] = {
    "started_at": int(time.time()),
    "last_heartbeat_ts": int(time.time()),
    "last_slot_ts": None,
    "ntp_ok": False,
    "ntp_offset_sec": -1.0,
    "ntp_source": None,
    "ntp_stratum": None,
    "ntp_error": "NTP check has not run.",
    "paper_mode": os.getenv("PAPER", "1").strip() != "0",
    "demo_only": True,
}
_probe_lock = threading.Lock()
_scan_lock = threading.Lock()
_last_market_check: Optional[Dict[str, Any]] = None
_last_market_success_ts: Optional[int] = None
_last_account_check_ts: Optional[int] = None
_last_account_balance_amount: Optional[float] = None
_last_account_balance_id: Optional[str] = None


def _lock_instance_file(handle: BinaryIO) -> None:
    handle.seek(0)
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        import fcntl

        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


def _acquire_single_instance_lock() -> None:
    """Fence the canonical database and any instance using the legacy checkout lock."""
    global _instance_locks
    if _instance_locks is not None:
        raise RuntimeError("This process already holds the Wealth AI locks.")

    database = db_manager.DB_PATH
    if db_manager.DB_PROFILE == "development":
        database.parent.mkdir(parents=True, exist_ok=True)
    database_lock = database.with_name(f"{database.name}.scheduler.lock")
    paths = {LOCK_FILE.resolve(): "a+b", database_lock: "a+b"}
    legacy_setting = os.getenv("WEALTH_AI_LEGACY_LOCK_PATH", "").strip()
    if legacy_setting:
        legacy_lock = Path(legacy_setting)
        if not legacy_lock.is_absolute() or not legacy_lock.is_file():
            raise RuntimeError("WEALTH_AI_LEGACY_LOCK_PATH must be an existing absolute lock file.")
        paths[legacy_lock.resolve()] = "r+b"

    with ExitStack() as locks:
        try:
            for path, mode in paths.items():
                handle = locks.enter_context(path.open(mode))
                _lock_instance_file(handle)
        except OSError:
            raise RuntimeError(
                "Could not acquire Wealth AI process locks. Check for another runner or inaccessible lock files."
            ) from None
        _instance_locks = locks.pop_all()


def _release_single_instance_lock() -> None:
    global _instance_locks
    if _instance_locks is not None:
        _instance_locks.close()
        _instance_locks = None


def _sign_session_token(expires_ts: int, role: str = "viewer") -> str:
    payload = f"wealth_ai_{role}:{expires_ts}"
    signature = hmac.new(
        SESSION_SECRET.encode("utf-8"),
        payload.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    return f"operator.{expires_ts}.{signature}" if role == "operator" else f"{expires_ts}.{signature}"


def _verified_role(token: Optional[str]) -> str | None:
    if not token or "." not in token:
        return None
    role = "operator" if token.startswith("operator.") else "viewer"
    expires, separator, _ = token.removeprefix("operator.").partition(".")
    if not separator:
        return None
    try:
        expires_ts = int(expires)
    except ValueError:
        return None
    if time.time() > expires_ts:
        return None
    expected = _sign_session_token(expires_ts, role)
    return role if hmac.compare_digest(token.encode("utf-8"), expected.encode("utf-8")) else None


def _dashboard_role(request: Request) -> str:
    if db_manager.DB_PROFILE != "production" and not DASHBOARD_PASSWORD and not OPERATOR_PASSWORD:
        return "local"
    cookie_token = request.cookies.get("wealth_ai_session")
    authorization = request.headers.get("authorization", "")
    bearer_token = (
        authorization[7:].strip()
        if authorization.lower().startswith("bearer ")
        else None
    )
    role = _verified_role(bearer_token) if bearer_token else _verified_role(cookie_token)
    if not role:
        raise HTTPException(status_code=401, detail="Authentication required.")
    return role


def _require_auth(request: Request) -> None:
    _dashboard_role(request)


def _can_operate(role: str) -> bool:
    return role == "operator" or (db_manager.DB_PROFILE != "production" and not OPERATOR_PASSWORD)


def _require_operator(request: Request) -> None:
    if not _can_operate(_dashboard_role(request)):
        raise HTTPException(status_code=403, detail="Operator access required.")
    if (request.cookies.get("wealth_ai_session") and not request.headers.get("authorization", "").lower().startswith("bearer ")
        and request.headers.get("x-wealth-ai-web") != "1"):
        raise HTTPException(status_code=403, detail="Browser request header required.")


def _validate_production_access() -> None:
    if db_manager.DB_PROFILE != "production":
        return
    if (not DASHBOARD_PASSWORD or not OPERATOR_PASSWORD or DASHBOARD_PASSWORD == OPERATOR_PASSWORD
        or len(CONFIGURED_SESSION_SECRET.encode("utf-8")) < 32):
        raise RuntimeError("Production requires distinct viewer and operator passwords and a persistent session signing secret.")
    if "*" in _allowed_origins:
        raise RuntimeError("Production does not support wildcard dashboard origins.")
    if os.getenv("DEMO_TEST_ENABLED", "0") != "0" or os.getenv("DISABLE_BACKGROUND_WORKERS", "1") != "1":
        raise RuntimeError("Production requires one-shot execution and legacy workers to stay disabled.")


def _manual_scan() -> Optional[Dict[str, Any]]:
    if not _engine_metrics["ntp_ok"]:
        raise RuntimeError("Manual scan is disabled because NTP drift is not verified.")
    now = int(time.time())
    next_slot = next_slot_info(now)
    slot_ts = next_slot.get("slot_ts")
    scan_start = next_slot.get("scan_start_ts")
    if not isinstance(slot_ts, int) or not isinstance(scan_start, int):
        return None
    if now < scan_start:
        return None
    return scan(slot_ts, stake_plan=CONTROL_STATE.get_stake_ladder())


def _run_demo_test(signal: Dict[str, Any]) -> None:
    signal_id = str(signal["id"])
    error: Optional[str] = None
    try:
        execute_signal_follower(signal)
    except Exception as exc:
        error = type(exc).__name__
        logger.error("One-shot demo test failed (%s).", error)
    finally:
        try:
            db_manager.finish_demo_test_run(signal_id, error=error)
        except Exception:
            logger.exception("Could not finalize demo-test state for signal %s.", signal_id)


_telegram_scan_lock = threading.Lock()


def _telegram_scan() -> dict | None:
    if not _telegram_scan_lock.acquire(blocking=False):
        raise RuntimeError("Another Telegram scan is running.")
    now = int(time.time())
    key = f"telegram_scan:{now // 60}"
    try:
        if not db_manager.claim_scan_audit(key, now):
            raise RuntimeError("A Telegram analysis already ran this minute.")
        try:
            result = scan(now - now % 60, mcp_client=MarketDataClient(create_mcp_client(), client_factory=create_mcp_client),
                          raise_on_broker_failure=True, signal_only=True, diagnostic=True)
        except SignalMarketUnavailable:
            db_manager.record_scan_audit(key, "BLOCKED", now)
            raise
        except Exception:
            db_manager.record_scan_audit(key, "FAILED", now)
            raise
        db_manager.record_scan_audit(key, "QUALIFIED" if result else "NO_SIGNAL", now, result)
        return result
    finally:
        _telegram_scan_lock.release()


def _telegram_resume_blocker() -> str | None:
    if os.getenv("PAPER", "1") != "0" or not training_scheduling_enabled():
        return "Automatic TRAINING execution is disabled."
    if db_manager.read_emergency_stop() or CONTROL_STATE.get_halt_state()["emergency_stopped"]:
        return "Emergency stop is active."
    state = execution_snapshot()
    if state["active"] is None or state["target_reached"] or not state["profit_complete"]:
        return "The active window or daily profit protection does not permit execution."
    if not _refresh_clock():
        return "Clock verification failed."
    verification = _refresh_demo_verification()
    if not verification["market_data"]["ok"] or not verification["training_balance_verified"]:
        return "Market data or TRAINING account could not be verified."
    with _probe_lock:
        balance = _last_account_balance_amount
    from follower_runner import _today_realized_loss

    session = execution_session_at(time.time())
    if session is None or db_manager.read_emergency_stop():
        return "The execution window has closed or emergency stop is active."
    usage = db_manager.get_training_session_usage(session.key)
    stake = CONTROL_STATE.get_stake_ladder()[0]
    if (balance is None or stake > MAX_ORDER_STAKE or usage["reservations"] >= SESSION_MAX_ORDERS
            or usage["reserved_stake"] + stake > SESSION_MAX_STAKE or usage["unresolved"]
            or not CONTROL_STATE.can_reserve_daily_risk(
                db_manager.current_wat_day(), _today_realized_loss(db_manager.current_wat_day()), [stake], balance)):
        return "Existing execution and risk checks do not permit a new order."
    refreshed = execution_snapshot()
    if refreshed["target_reached"] or not refreshed["profit_complete"]:
        return "Daily profit protection blocks execution."
    return None


tg_bridge = TelegramBridge(
    manual_scan_callback=_telegram_scan,
    status_callback=lambda: _dashboard_summary(),
    resume_check=_telegram_resume_blocker,
)


def _handle_telegram_event(event: Dict[str, Any]) -> None:
    if os.getenv("DISABLE_BACKGROUND_WORKERS", "1").strip() != "0":
        return
    tg_bridge.handle_bus_event(event)


SIGNAL_BUS.register_telegram_listener(_handle_telegram_event)


def _check_and_record_downtime_outage() -> None:
    now = int(time.time())
    with closing(get_connection()) as connection:
        row = connection.execute(
            "SELECT v FROM kv WHERE k = 'last_alive_ts'"
        ).fetchone()
        if row:
            try:
                last_alive = int(row["v"])
            except (TypeError, ValueError):
                logger.warning("Ignoring malformed last_alive_ts database value.")
            else:
                gap = now - last_alive
                if gap > 600 and get_session_name(now) is not None:
                    tg_bridge.send_outage_alert(gap)
        connection.execute(
            """
            INSERT INTO kv (k, v) VALUES ('last_alive_ts', ?)
            ON CONFLICT(k) DO UPDATE SET v=excluded.v
            """,
            (str(now),),
        )
        connection.commit()


def _heartbeat_worker(stop_event: threading.Event) -> None:
    last_summary_day = ""
    while not stop_event.is_set():
        now = int(time.time())
        _engine_metrics["last_heartbeat_ts"] = now
        SIGNAL_BUS.publish({"type": "heartbeat", "server_ts": now})
        try:
            with closing(get_connection()) as connection:
                connection.execute(
                    """
                    INSERT INTO kv (k, v) VALUES ('last_alive_ts', ?)
                    ON CONFLICT(k) DO UPDATE SET v=excluded.v
                    """,
                    (str(now),),
                )
                connection.commit()
        except Exception:
            logger.exception("Heartbeat could not update the database.")

        wat_now = get_wat_now(now)
        today = wat_now.strftime("%Y-%m-%d")
        summary_due = wat_now.hour > 21 or (
            wat_now.hour == 21 and wat_now.minute >= 15
        )
        if (
            summary_due
            and last_summary_day != today
        ):
            last_summary_day = today
            try:
                tg_bridge.send_daily_summary()
            except Exception:
                logger.exception("Daily Telegram summary failed.")
        stop_event.wait(15.0)


def _scheduler_worker(stop_event: threading.Event) -> None:
    executed_slots = set()
    while not stop_event.is_set():
        if not _engine_metrics["ntp_ok"]:
            stop_event.wait(5.0)
            continue

        now = int(time.time())
        next_slot = next_slot_info(now)
        slot_ts = next_slot.get("slot_ts")
        scan_start_ts = next_slot.get("scan_start_ts")
        if (
            isinstance(slot_ts, int)
            and isinstance(scan_start_ts, int)
            and now >= scan_start_ts
            and slot_ts not in executed_slots
        ):
            executed_slots.add(slot_ts)
            executed_slots = {
                executed for executed in executed_slots if executed >= now - 86400
            }
            _engine_metrics["last_slot_ts"] = slot_ts
            try:
                scan(
                    slot_ts,
                    stake_plan=CONTROL_STATE.get_stake_ladder(),
                )
            except Exception:
                logger.exception("Scheduled scan failed for slot %s.", slot_ts)
        stop_event.wait(0.5)


def _refresh_clock() -> bool:
    ntp_ok, offset = check_ntp_drift(max_drift_sec=1.0)
    diagnostics = get_last_ntp_check()
    _engine_metrics.update(
        ntp_ok=ntp_ok,
        ntp_offset_sec=offset,
        ntp_source=diagnostics["source"],
        ntp_stratum=diagnostics["stratum"],
        ntp_error=diagnostics["error"],
    )
    if not ntp_ok:
        logger.error("NTP drift is outside 1.0 second or unavailable; scheduled scans are disabled.")
    return ntp_ok


def _scan_scheduled_training_slot(slot_ts: int) -> Optional[Dict[str, Any]]:
    if not _scan_lock.acquire(blocking=False):
        raise ScheduledScanSkipped("scanner_busy", "Another strategy scan was already running.")
    try:
        if not training_scheduling_enabled():
            raise ScheduledScanSkipped("scheduler_disabled", "Automatic TRAINING was disabled before scanning.")
        if db_manager.get_scan_outcome(slot_ts) is not None:
            raise ScheduledScanSkipped("existing_scan", "A strategy scan was already recorded for this slot.")
        _engine_metrics["last_slot_ts"] = slot_ts
        result = scan(slot_ts, stake_plan=CONTROL_STATE.get_stake_ladder()[:1], raise_on_broker_failure=True)
        if result is None and db_manager.get_scan_outcome(slot_ts) is None:
            raise RuntimeError("The strategy scan returned without recording a result.")
        return result
    finally:
        _scan_lock.release()


@asynccontextmanager
async def lifespan(app: FastAPI):
    del app
    _validate_production_access()
    _acquire_single_instance_lock()
    stop_event = threading.Event()
    training_thread: Optional[threading.Thread] = None
    notification_thread: Optional[threading.Thread] = None
    try:
        if os.getenv("AUTO_TRAINING_TRADING", "0") == "1":
            if not training_scheduling_enabled():
                raise RuntimeError("Automatic TRAINING mode requires PAPER=0 and the one-shot and legacy workers disabled.")
            if CONTROL_STATE.get_stake_ladder()[0] > MAX_ORDER_STAKE:
                raise RuntimeError("Configured stake exceeds the approved automatic TRAINING per-order cap.")
        init_own_database()
        saved_controls = execution_snapshot()
        CONTROL_STATE.set_paused(saved_controls["paused"])
        if saved_controls["stake"] is not None:
            if saved_controls["stake"] > MAX_ORDER_STAKE:
                raise RuntimeError("Persisted stake exceeds the approved per-order cap.")
            CONTROL_STATE.set_base_stake(saved_controls["stake"])
        if not CONTROL_STATE.load_emergency_stop():
            raise RuntimeError("Persistent emergency-stop state is unavailable; backend startup refused.")
        recovered_runs = db_manager.recover_interrupted_demo_test_runs()
        if recovered_runs:
            logger.warning(
                "Marked %s interrupted demo-test run(s) for manual reconciliation.",
                recovered_runs,
            )
        recovered_slots = db_manager.recover_interrupted_training_slots()
        if recovered_slots:
            logger.warning("Marked %s interrupted scheduled slots as failed without replay.", recovered_slots)
        db_manager.recover_interrupted_training_reports()
        _refresh_clock()
        SIGNAL_BUS.bind_loop(asyncio.get_running_loop())
        if training_scheduling_enabled():
            training_thread = threading.Thread(
                target=run_training_sessions,
                args=(stop_event, tg_bridge, _scan_scheduled_training_slot,
                      _refresh_demo_verification, _refresh_clock),
                name="wealth-ai-training-sessions",
                daemon=True,
            )
            training_thread.start()
            if os.getenv("TELEGRAM_TRAINING_NOTIFICATIONS", "0") == "1" and all(tg_bridge.client_configuration().values()):
                notification_thread = threading.Thread(
                    target=run_training_notifications, args=(stop_event, tg_bridge),
                    name="wealth-ai-training-notifications", daemon=True,
                )
                notification_thread.start()
        elif os.getenv("DISABLE_BACKGROUND_WORKERS", "1").strip() == "0":
            _check_and_record_downtime_outage()
            threading.Thread(
                target=_heartbeat_worker,
                args=(stop_event,),
                name="wealth-ai-heartbeat",
                daemon=True,
            ).start()
            threading.Thread(
                target=_scheduler_worker,
                args=(stop_event,),
                name="wealth-ai-scheduler",
                daemon=True,
            ).start()
        if os.getenv("TELEGRAM_CONTROL_ENABLED", "0") == "1" or os.getenv("DISABLE_BACKGROUND_WORKERS", "1") == "0":
            tg_bridge.start_polling_loop()
        yield
    finally:
        stop_event.set()
        try:
            for worker in (training_thread, notification_thread):
                if worker is not None and worker.ident is not None:
                    worker.join(timeout=5.0)
            tg_bridge.stop_polling_loop()
        finally:
            if any(worker is not None and worker.is_alive() for worker in (training_thread, notification_thread)):
                logger.error("A TRAINING worker did not exit; retaining instance locks until process exit.")
            else:
                _release_single_instance_lock()


app = FastAPI(
    title="Wealth AI Backend",
    version="1.0.0",
    lifespan=lifespan,
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=_allowed_origins,
    allow_credentials=bool(DASHBOARD_PASSWORD),
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization"],
)


class LoginRequest(BaseModel):
    password: str = Field(min_length=1)
    cookie_only: StrictBool = False


class DemoTestExecutionRequest(BaseModel):
    signal_id: str = Field(min_length=1, max_length=160)
    confirm_demo_only: bool = False


class DemoReportDeliveryRequest(BaseModel):
    day: Optional[str] = None
    confirm_client_delivery: bool = False


class ClientReportRequest(BaseModel):
    kind: Literal["system", "signal", "integration_test", "startup"]
    signal_id: Optional[str] = Field(default=None, min_length=1, max_length=160)
    confirm_client_delivery: bool = False


class TrainingStopRequest(BaseModel):
    confirm_stop: bool = False


class TrainingStopClearRequest(BaseModel):
    confirm_clear: StrictBool = False


class ExecutionSettingRequest(BaseModel):
    setting: Literal["stake", "daily_profit_target"]
    amount: float = Field(strict=True, allow_inf_nan=False)


@app.post("/auth/login")
async def login(body: LoginRequest, response: Response) -> Dict[str, Any]:
    if not DASHBOARD_PASSWORD and not OPERATOR_PASSWORD and db_manager.DB_PROFILE != "production":
        return {"authenticated": True, "mode": "local_unauthenticated"}
    supplied = body.password.encode("utf-8")
    operator = bool(OPERATOR_PASSWORD) and hmac.compare_digest(supplied, OPERATOR_PASSWORD.encode("utf-8"))
    viewer = bool(DASHBOARD_PASSWORD) and hmac.compare_digest(supplied, DASHBOARD_PASSWORD.encode("utf-8"))
    if not operator and not viewer:
        raise HTTPException(status_code=401, detail="Invalid dashboard password.")
    role = "operator" if operator else "viewer"
    expires_ts = int(time.time()) + 86400
    token = _sign_session_token(expires_ts, role)
    response.set_cookie(
        key="wealth_ai_session",
        value=token,
        httponly=True,
        secure=True,
        samesite="strict",
        max_age=86400,
    )
    return {
        "authenticated": True,
        "expires_ts": expires_ts,
        **({} if body.cookie_only else {"token": token}),
        "role": role,
    }


@app.post("/auth/logout", status_code=204)
async def logout(request: Request) -> Response:
    if request.headers.get("x-wealth-ai-web") != "1":
        raise HTTPException(status_code=403, detail="Browser request header required.")
    response = Response(status_code=204)
    response.delete_cookie("wealth_ai_session", secure=True, httponly=True, samesite="strict")
    return response


@app.get("/health")
async def health(request: Request) -> Dict[str, Any]:
    if db_manager.DB_PROFILE == "production":
        _require_auth(request)
    now = int(time.time())
    next_slot = next_slot_info(now)
    return {
        "status": "ok" if _engine_metrics["ntp_ok"] else "degraded",
        "server_ts": now,
        "wat_time": get_wat_now(now).strftime("%H:%M:%S (WAT)"),
        "session": get_session_name(now),
        "next_slot": next_slot,
        "demo_only": True,
        "paper_mode": os.getenv("PAPER", "1").strip() != "0",
        "background_workers_enabled": os.getenv("DISABLE_BACKGROUND_WORKERS", "1").strip() == "0",
        "automatic_training_enabled": training_scheduling_enabled(),
        "automatic_training_worker": TRAINING_WORKER_HEARTBEAT.snapshot(enabled=training_scheduling_enabled()),
        "halted": CONTROL_STATE.is_halted(),
        "stake_ladder": CONTROL_STATE.get_stake_ladder(),
        "ntp_ok": _engine_metrics["ntp_ok"],
        "ntp_offset_sec": _engine_metrics["ntp_offset_sec"],
        "ntp_source": _engine_metrics["ntp_source"],
        "ntp_stratum": _engine_metrics["ntp_stratum"],
        "ntp_error": _engine_metrics["ntp_error"],
        "last_heartbeat_ts": _engine_metrics["last_heartbeat_ts"],
        "last_slot_ts": _engine_metrics["last_slot_ts"],
    }


@app.get("/broker/status")
async def broker_status(request: Request) -> Dict[str, Any]:
    _require_auth(request)
    with _probe_lock:
        probe = _last_market_check
        account_checked_ts = _last_account_check_ts
    return {
        "authentication_configured": bool(
            (os.getenv("IQ_MCP_TOKEN") or os.getenv("IQ_TOKEN", "")).strip()
        ),
        "last_market_check": probe,
        "training_balance_verified_ts": account_checked_ts,
    }


@app.post("/market-data/check")
def verify_market_data(request: Request) -> Dict[str, Any]:
    _require_operator(request)
    result = check_market_data()
    with _probe_lock:
        global _last_market_check, _last_account_check_ts, _last_market_success_ts
        global _last_account_balance_amount, _last_account_balance_id
        _last_market_check = result
        if result.get("ok"):
            _last_market_success_ts = result["checked_ts"]
        _last_account_check_ts = None
        _last_account_balance_amount = None
        _last_account_balance_id = None
    return result


@app.get("/market-data/status")
async def market_data_status(request: Request) -> Dict[str, Any]:
    _require_auth(request)
    with _probe_lock:
        return {
            "last_check": _last_market_check,
            "training_balance_verified_ts": _last_account_check_ts,
        }


@app.post("/demo-test/verify")
def verify_demo_readiness(request: Request) -> Dict[str, Any]:
    _require_operator(request)
    return _refresh_demo_verification()


def _refresh_demo_verification() -> Dict[str, Any]:
    global _last_market_check, _last_account_check_ts, _last_market_success_ts
    global _last_account_balance_amount, _last_account_balance_id
    result = check_market_data()
    with _probe_lock:
        _last_market_check = result
        if result.get("ok"):
            _last_market_success_ts = result["checked_ts"]
        _last_account_check_ts = None
        _last_account_balance_amount = None
        _last_account_balance_id = None
    account_verified = False
    account_error: Optional[str] = None
    if result.get("ok"):
        try:
            client = create_mcp_client()
            balance = _verify_training_balance(client)
            balance_id = str(
                balance.get("id") or balance.get("balance_id") or ""
            )
            balance_amount = float(
                balance.get("amount") or balance.get("balance") or 0.0
            )
            account_verified = True
            with _probe_lock:
                _last_account_check_ts = int(time.time())
                _last_account_balance_amount = balance_amount
                _last_account_balance_id = balance_id
        except Exception as exc:
            account_error = f"Training account could not be verified ({type(exc).__name__})."
    return {
        "market_data": result,
        "training_balance_verified": account_verified,
        "account_error": account_error,
    }


def _demo_test_readiness(signal_id: Optional[str] = None) -> Dict[str, Any]:
    limit_error: Optional[str] = None
    try:
        max_trades, max_total_stake = db_manager.configured_demo_test_limits()
    except ValueError as exc:
        limit_error = str(exc)
        max_trades, max_total_stake = 0, 0.0
    usage = db_manager.get_demo_order_usage()
    if signal_id is None:
        latest = db_manager.get_latest_signals(1)
        signal = latest[0] if latest else None
    else:
        signal = db_manager.get_signal_event(signal_id)
    now = time.time()
    with _probe_lock:
        market_check = _last_market_check
        account_checked_ts = _last_account_check_ts
        account_balance_amount = _last_account_balance_amount
        account_balance_id = _last_account_balance_id
    market_age = (
        int(now) - int(market_check.get("checked_ts", 0))
        if market_check
        else None
    )
    account_age = int(now) - account_checked_ts if account_checked_ts is not None else None
    market_fresh = bool(
        market_check
        and market_check.get("ok")
        and market_age is not None
        and 0 <= market_age <= 120
    )
    account_fresh = bool(
        account_age is not None and 0 <= account_age <= 120
    )
    try:
        signal_entry_ts = int(signal.get("entry_ts", 0)) if signal else 0
    except (TypeError, ValueError):
        signal_entry_ts = 0
    signal_expiry_min = signal_expiry_minutes(signal) if signal else None
    signal_is_paper = signal is None or signal.get("paper") is not False
    entry_late_by_sec = int(now) - signal_entry_ts if signal else None
    signal_has_valid_expiry = signal_expiry_min is not None
    signal_expiry_ts = (
        signal_entry_ts + signal_expiry_min * 60
        if signal_entry_ts > 0 and signal_expiry_min is not None
        else None
    )
    signal_expired = bool(
        signal_expiry_ts is not None and now >= signal_expiry_ts
    )
    entry_window_open = bool(
        signal
        and not signal_is_paper
        and signal_has_valid_expiry
        and signal_entry_window_open(signal_entry_ts, now)
    )
    remaining_trades = max(0, max_trades - usage["trade_count"])
    remaining_stake = max(0.0, max_total_stake - usage["total_stake"])
    stake_ladder = CONTROL_STATE.get_stake_ladder()
    next_order_stake = stake_ladder[0]
    operational_blockers = []
    verification_blockers = []
    signal_blockers = []
    halt_state = CONTROL_STATE.get_halt_state()
    ntp_ok = bool(_engine_metrics.get("ntp_ok"))
    policy = execution_snapshot(now)
    if policy["active"] is None:
        operational_blockers.append("Outside the approved WAT execution windows.")
    elif signal_entry_ts > 0 and not same_execution_window(signal_entry_ts, now):
        signal_blockers.append("The signal entry is outside the current WAT execution window.")
    if policy["target_reached"]:
        operational_blockers.append("Daily profit target reached.")
    if not policy["profit_complete"]:
        operational_blockers.append("Settled daily profit is incomplete.")
    if policy["paused"] and not halt_state["paused"]:
        operational_blockers.append("Trading is paused by the operator.")
    if limit_error:
        operational_blockers.append(
            f"Demo execution limit configuration is invalid: {limit_error}"
        )
    if os.getenv("PAPER", "1").strip() != "0":
        operational_blockers.append("PAPER mode is enabled.")
    if os.getenv("DEMO_TEST_ENABLED", "0") != "1":
        operational_blockers.append("Explicit demo testing is disabled.")
    if not (os.getenv("IQ_MCP_TOKEN") or os.getenv("IQ_TOKEN", "")).strip():
        operational_blockers.append("Broker authentication is not configured.")
    if not os.getenv("IQ_TRAINING_BALANCE_ID", "").strip():
        operational_blockers.append("IQ_TRAINING_BALANCE_ID is not configured.")
    if halt_state["emergency_stopped"]:
        operational_blockers.append("Emergency stop is active.")
    if halt_state["paused"]:
        operational_blockers.append("Trading is paused.")
    if not ntp_ok:
        operational_blockers.append("NTP synchronization is missing or unhealthy.")
    if not market_fresh:
        verification_blockers.append(
            "Market-data verification is missing or stale."
        )
    if not account_fresh:
        verification_blockers.append(
            "Training-balance verification is missing or stale."
        )
    expected_balance_id = os.getenv("IQ_TRAINING_BALANCE_ID", "").strip()
    account_verified = (
        account_fresh
        and bool(expected_balance_id)
        and account_balance_id == expected_balance_id
        and account_balance_amount is not None
        and math.isfinite(account_balance_amount)
        and account_balance_amount > 0
    )
    if account_fresh and not account_verified:
        verification_blockers.append(
            "The cached training-balance verification no longer matches configuration."
        )
    if remaining_trades <= 0:
        operational_blockers.append("The configured demo trade limit has been reached.")
    if remaining_stake <= 0:
        operational_blockers.append(
            "The configured total demo stake limit has been reached."
        )
    elif next_order_stake > remaining_stake:
        operational_blockers.append(
            "The next stake exceeds the remaining total demo stake limit."
        )
    risk_available = False
    risk_error: Optional[str] = None
    daily_risk = None
    if account_verified and account_balance_amount is not None:
        try:
            day = current_wat_day(signal_entry_ts if entry_window_open else now)
            realized_risk = _today_realized_loss(day)
            risk_available = CONTROL_STATE.can_reserve_daily_risk(
                day,
                realized_risk,
                stake_ladder,
                account_balance_amount,
            )
            if math.isfinite(realized_risk) and realized_risk >= 0:
                daily_risk = CONTROL_STATE.daily_risk_snapshot(day, realized_risk, account_balance_amount)
        except Exception as exc:
            risk_error = type(exc).__name__
    if not risk_available:
        operational_blockers.append(
            "The daily risk budget is exhausted or could not be verified."
            if risk_error is None
            else f"Daily risk-budget verification failed ({risk_error})."
        )
    if usage["active_run"]:
        operational_blockers.append(
            "Another one-shot demo test is already running."
        )
    duplicate_signal_run = (
        db_manager.get_demo_test_run(str(signal.get("id")))
        if signal and signal.get("id") is not None
        else None
    )
    if duplicate_signal_run:
        operational_blockers.append(
            "The selected signal already has a demo-test reservation."
        )
    pair = signal.get("pair") if signal else None
    direction = str(signal.get("direction", "")).upper() if signal else ""
    valid_asset_direction = (
        isinstance(pair, str) and bool(pair.strip()) and direction in ("BUY", "SELL")
    )
    if entry_window_open and valid_asset_direction and CONTROL_STATE.has_claimed_signal(
        signal_entry_key(pair, signal_entry_ts, direction)
    ):
        operational_blockers.append("This entry already has a duplicate signal lock.")
    if signal is None:
        signal_blockers.append("No matching strategy signal is recorded for preflight.")
    else:
        if signal_is_paper:
            signal_blockers.append("The selected strategy signal is paper-only.")
        if not signal_has_valid_expiry:
            signal_blockers.append("The selected strategy signal has an ineligible expiry.")
        if signal_expired:
            signal_blockers.append("The selected strategy signal has expired.")
        elif not signal_entry_window_open(signal_entry_ts, now):
            signal_blockers.append(
                "The selected strategy signal is outside the permitted entry window."
            )
        if not valid_asset_direction:
            signal_blockers.append("The selected strategy signal has an invalid asset or direction.")
        if not signal_has_required_checks(signal):
            signal_blockers.append("The selected strategy signal lacks a GOOD checker verdict.")
    blockers = operational_blockers + verification_blockers + signal_blockers
    if verification_blockers:
        readiness_status = "STALE_VERIFICATION"
    elif signal_blockers:
        readiness_status = "SIGNAL_NOT_ELIGIBLE"
    elif operational_blockers:
        readiness_status = "BLOCKED"
    else:
        readiness_status = "READY_FOR_PREFLIGHT"
    preflight_ready = readiness_status == "READY_FOR_PREFLIGHT"
    return {
        "status": readiness_status,
        "ready": preflight_ready,
        "ready_for_preflight": preflight_ready,
        "readiness_scope": (
            "Preflight only; execution repeats independent safety checks and may "
            "still be rejected."
        ),
        "blockers": blockers,
        "operational_blockers": operational_blockers,
        "verification_blockers": verification_blockers,
        "signal_blockers": signal_blockers,
        "paper_mode": os.getenv("PAPER", "1").strip() != "0",
        "demo_test_enabled": os.getenv("DEMO_TEST_ENABLED", "0") == "1",
        "emergency_stopped": halt_state["emergency_stopped"],
        "paused": halt_state["paused"],
        "ntp_ok": ntp_ok,
        "ntp_source": _engine_metrics.get("ntp_source"),
        "ntp_stratum": _engine_metrics.get("ntp_stratum"),
        "ntp_offset_sec": _engine_metrics.get("ntp_offset_sec"),
        "max_trades": max_trades,
        "trades_used": usage["trade_count"],
        "trades_remaining": remaining_trades,
        "max_total_stake": max_total_stake,
        "stake_reserved": usage["total_stake"],
        "stake_remaining": remaining_stake,
        "next_order_stake": next_order_stake,
        "market_data_verified": market_fresh,
        "training_balance_verified": account_verified,
        "market_data_verification_age_seconds": market_age,
        "training_verification_age_seconds": account_age,
        "daily_risk_available": risk_available,
        "daily_risk": daily_risk,
        "daily_risk_error": risk_error,
        "signal_entry_ts": signal_entry_ts or None,
        "signal_entry_late_by_seconds": entry_late_by_sec,
        "signal_entry_deadline_ts": (
            signal_entry_ts + MAX_ENTRY_LATENESS_SECONDS if signal_entry_ts else None
        ),
        "signal_expiry_ts": signal_expiry_ts,
        "signal_expired": signal_expired,
        "signal_entry_window_open": entry_window_open,
        "duplicate_signal_reservation": bool(duplicate_signal_run),
        "active_run": usage["active_run"],
        "latest_signal": signal,
        "latest_run": db_manager.get_latest_demo_test_run(),
    }


@app.get("/demo-test/readiness")
async def demo_test_readiness(
    request: Request,
    signal_id: Optional[str] = Query(default=None, min_length=1, max_length=160),
) -> Dict[str, Any]:
    _require_auth(request)
    return _demo_test_readiness(signal_id)


@app.get("/demo-test/status")
async def demo_test_status(request: Request) -> Dict[str, Any]:
    _require_auth(request)
    return {
        "latest_run": db_manager.get_latest_demo_test_run(),
        "usage": db_manager.get_demo_order_usage(),
    }


@app.post("/demo-test/execute", status_code=202)
def execute_demo_test(
    body: DemoTestExecutionRequest, request: Request
) -> Dict[str, Any]:
    _require_operator(request)
    if os.getenv("PAPER", "1").strip() != "0":
        raise HTTPException(
            status_code=409,
            detail="PAPER mode is enabled; demo order execution is blocked.",
        )
    if os.getenv("DEMO_TEST_ENABLED", "0") != "1":
        raise HTTPException(status_code=403, detail="One-shot demo testing is disabled.")
    if body.confirm_demo_only is not True:
        raise HTTPException(
            status_code=400,
            detail="Explicit confirmation of DEMO-ONLY execution is required.",
        )
    readiness = _demo_test_readiness(body.signal_id)
    if not readiness["ready"]:
        raise HTTPException(
            status_code=409,
            detail={"message": "Demo test is not ready.", "blockers": readiness["blockers"]},
        )
    signal = readiness["latest_signal"]
    if not signal or signal.get("paper") is not False:
        raise HTTPException(
            status_code=404,
            detail="No eligible non-paper strategy signal exists for this ID.",
        )
    signal_entry_ts = int(signal.get("entry_ts", 0))
    now = time.time()
    if not same_execution_window(signal_entry_ts, now) or not signal_entry_window_open(signal_entry_ts, now):
        raise HTTPException(
            status_code=409,
            detail="The requested strategy signal is outside its entry window.",
        )

    try:
        db_manager.claim_demo_test_run(
            body.signal_id,
            max_trades=readiness["max_trades"],
            max_total_stake=readiness["max_total_stake"],
        )
    except db_manager.DemoLimitError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None

    worker = threading.Thread(
        target=_run_demo_test,
        args=(signal,),
        name=f"wealth-ai-demo-test-{body.signal_id}",
        daemon=True,
    )
    worker.start()
    return {"signal_id": body.signal_id, "status": "RUNNING"}


@app.get("/signals/latest")
async def latest_signals(
    request: Request, limit: int = Query(default=20, ge=1, le=100)
) -> Dict[str, Any]:
    _require_auth(request)
    return {"signals": db_manager.get_latest_signals(limit)}


@app.post("/signals/scan")
def scan_now(request: Request) -> Dict[str, Any]:
    _require_operator(request)
    if training_scheduling_enabled():
        raise HTTPException(status_code=409, detail="The TRAINING scheduler owns strategy scans in automatic mode.")
    if not _engine_metrics["ntp_ok"]:
        raise HTTPException(
            status_code=503,
            detail="Manual scan is disabled because NTP drift is not verified.",
        )
    if not _scan_lock.acquire(blocking=False):
        raise HTTPException(status_code=409, detail="A strategy scan is already running.")
    try:
        now = int(time.time())
        slot = next_slot_info(now)
        slot_ts = slot.get("slot_ts")
        scan_start = slot.get("scan_start_ts")
        if not isinstance(slot_ts, int) or not isinstance(scan_start, int) or now < scan_start:
            raise HTTPException(status_code=409, detail="The next strategy scan window is not open yet.")
        recorded = db_manager.get_scan_outcome(slot_ts)
        if recorded is not None:
            return {
                **recorded,
                "message": "This slot was already evaluated. Showing its recorded outcome.",
                "order_submitted": False,
            }
        signal = scan(slot_ts, stake_plan=CONTROL_STATE.get_stake_ladder(), raise_on_broker_failure=True)
    except HTTPException:
        raise
    except Exception as exc:
        logger.error("Manual signal scan failed (%s).", type(exc).__name__)
        raise HTTPException(status_code=502, detail=f"Signal scan failed ({type(exc).__name__}).") from None
    finally:
        _scan_lock.release()
    return {
        "signal": signal,
        "message": (
            "A strategy signal was recorded."
            if signal
            else "Scan completed without a qualifying strategy signal."
        ),
        "order_submitted": False,
    }


def _dashboard_summary() -> Dict[str, Any]:
    readiness = _demo_test_readiness()
    with _probe_lock:
        probe = _last_market_check
        last_success = _last_market_success_ts
        training_checked = _last_account_check_ts
    market_verified = readiness["market_data_verified"]
    scanner = scanner_status(int(time.time()))
    scanner["telegram_configured"] = all(tg_bridge.client_configuration().values())
    scheduled = training_scheduling_enabled()
    session = execution_session_at(time.time()) if scheduled else None
    policy = execution_snapshot()
    if policy["stake"] is None:
        policy["stake"] = CONTROL_STATE.get_stake_ladder()[0]
    training = {
        "enabled": scheduled,
        "worker": TRAINING_WORKER_HEARTBEAT.snapshot(enabled=scheduled),
        "target": SESSION_TARGET,
        "max_orders": SESSION_MAX_ORDERS,
        "max_stake": SESSION_MAX_STAKE,
        "max_order_stake": MAX_ORDER_STAKE,
        "session": (
            {"name": session.name, "start_ts": session.start_ts, "end_ts": session.end_ts,
             **db_manager.get_training_session_usage(session.key)}
            if session else None
        ),
    }
    return {
        "strategy": {"name": "own_signals with iqbot.confluence", "timeframes": [1, 5, 15]},
        "broker_connected": bool(probe and probe.get("authentication", {}).get("ok")) if probe else None,
        "training_verified": readiness["training_balance_verified"],
        "account_type": "TRAINING" if readiness["training_balance_verified"] else None,
        "market_verified": market_verified,
        "open_assets": probe.get("assets", {}).get("open_count") if market_verified and probe else None,
        "last_market_success_ts": last_success,
        "last_training_check_ts": training_checked,
        "counts": db_manager.get_dashboard_counts(),
        "performance": db_manager.get_demo_test_stats(365),
        "performance_periods": {
            "today": db_manager.get_demo_test_stats(1)["actual_profit_loss"],
            "last_7_days": db_manager.get_demo_test_stats(7)["actual_profit_loss"],
            "last_30_days": db_manager.get_demo_test_stats(30)["actual_profit_loss"],
        },
        "automatic_training": training,
        "signal_scanner": scanner,
        "execution_policy": policy,
        "latest_ema_check": db_manager.latest_ema_check(),
        "risk": {
            key: readiness[key] for key in (
                "status", "max_trades", "trades_used", "max_total_stake", "stake_reserved",
                "next_order_stake", "daily_risk_available", "daily_risk", "blockers",
                "emergency_stopped", "paused", "demo_test_enabled",
            )
        },
    }


@app.get("/dashboard/summary")
def dashboard_summary(request: Request) -> Dict[str, Any]:
    role = _dashboard_role(request)
    return {
        **_dashboard_summary(),
        "can_operate": _can_operate(role),
        "auth_required": role != "local",
        "manual_scan_available": db_manager.DB_PROFILE != "production" and not training_scheduling_enabled(),
    }


@app.post("/training/settings")
def update_execution_setting(body: ExecutionSettingRequest, request: Request) -> Dict[str, Any]:
    _require_operator(request)
    actor = "authenticated-dashboard-operator" if (DASHBOARD_PASSWORD or OPERATOR_PASSWORD) else "local-dashboard-operator"
    try:
        if body.setting == "stake":
            CONTROL_STATE.save_base_stake(body.amount, actor)
        else:
            change_setting(body.setting, body.amount, actor)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from None
    return {"setting": body.setting, "amount": body.amount}


@app.post("/training/stop")
def stop_automatic_training(body: TrainingStopRequest, request: Request) -> Dict[str, Any]:
    _require_operator(request)
    if body.confirm_stop is not True:
        raise HTTPException(status_code=400, detail="Confirm stopping automatic TRAINING orders.")
    if not DASHBOARD_PASSWORD and (request.client is None or request.client.host not in {"127.0.0.1", "::1"}):
        raise HTTPException(status_code=403, detail="Emergency stop requires local access or dashboard authentication.")
    actor = "authenticated-dashboard-operator" if (DASHBOARD_PASSWORD or OPERATOR_PASSWORD) else "local-dashboard-operator"
    try:
        CONTROL_STATE.trigger_emergency_stop(actor)
    except db_manager.EmergencyStopUnavailable:
        raise HTTPException(status_code=503, detail="Orders are blocked in this process. Persistent stop storage is unavailable.") from None
    return CONTROL_STATE.get_halt_state()


@app.post("/training/stop/clear")
def clear_automatic_training_stop(body: TrainingStopClearRequest, request: Request) -> Dict[str, Any]:
    if not DASHBOARD_PASSWORD and not OPERATOR_PASSWORD:
        raise HTTPException(status_code=403, detail="Configure dashboard authentication before clearing an emergency stop.")
    _require_operator(request)
    if body.confirm_clear is not True:
        raise HTTPException(status_code=400, detail="Explicitly confirm clearing the emergency stop.")
    try:
        CONTROL_STATE.clear_emergency_stop("authenticated-dashboard-operator")
    except db_manager.EmergencyStopUnavailable:
        raise HTTPException(status_code=503, detail="Persistent stop storage is unavailable. Orders remain blocked.") from None
    return CONTROL_STATE.get_halt_state()


@app.get("/training/slots")
def training_slot_history(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
    before_slot_ts: Optional[int] = Query(default=None, gt=0),
) -> Dict[str, Any]:
    _require_auth(request)
    slots = db_manager.get_training_slot_history(limit, before_slot_ts)
    return {"slots": slots, "next_before_slot_ts": slots[-1]["slot_ts"] if len(slots) == limit else None}


@app.get("/telegram/status")
def telegram_status(request: Request) -> Dict[str, Any]:
    _require_auth(request)
    return {
        "configuration": tg_bridge.client_configuration(),
        "deliveries": db_manager.get_telegram_deliveries(),
    }


def _report_time(ts: Any) -> str:
    return get_wat_now(ts).strftime("%Y-%m-%d %H:%M:%S WAT") if ts is not None else "N/A"


def _deliver_client_report(
    key: str, kind: str, send: Callable[[], Dict[str, Any]]
) -> Dict[str, Any]:
    if not db_manager.claim_telegram_delivery(key, kind):
        raise HTTPException(status_code=409, detail="This report is already delivered, in progress or unconfirmed.")
    try:
        result = send()
    except TelegramDeliveryError as exc:
        status = "FAILED" if exc.retry_safe else "UNKNOWN"
        db_manager.finish_telegram_delivery(key, status, None, str(exc), retry_after=exc.retry_after)
        raise HTTPException(status_code=502, detail=str(exc)) from None
    db_manager.finish_telegram_delivery(key, "DELIVERED", result["message_id"], None)
    return {"report_key": key, "status": "DELIVERED", "message_id": result["message_id"]}


@app.post("/telegram/report")
def send_client_report(body: ClientReportRequest, request: Request) -> Dict[str, Any]:
    if body.kind == "startup" and not DASHBOARD_PASSWORD:
        raise HTTPException(status_code=403, detail="Startup reports require dashboard authentication.")
    _require_operator(request)
    if body.confirm_client_delivery is not True:
        raise HTTPException(status_code=400, detail="Explicit confirmation of client delivery is required.")
    system = _dashboard_summary()
    mode = "PAPER" if os.getenv("PAPER", "1").strip() != "0" else "DEMO"
    if body.kind == "startup":
        worker = system["automatic_training"]["worker"]
        try:
            stop_active = db_manager.read_emergency_stop()
        except db_manager.EmergencyStopUnavailable:
            raise HTTPException(status_code=503, detail="Persistent emergency stop is unavailable.") from None
        if (not _engine_metrics["ntp_ok"] or not system["automatic_training"]["enabled"]
            or not worker["healthy"] or not worker["started_ts"] or stop_active or CONTROL_STATE.is_halted()
            or not all(system[name] for name in ("broker_connected", "training_verified", "market_verified"))):
            raise HTTPException(status_code=409, detail="The TRAINING startup checks have not all passed.")
        key = f"training-startup:{worker['started_ts']}"
        session = system["automatic_training"]["session"]
        text = (
            "WEALTH AI | TRAINING STARTUP\n"
            f"Worker started {_report_time(worker['started_ts'])}\n"
            f"Session: {session['name'] if session else 'Between scheduled sessions'}\n"
            "IQ Option TRAINING account, market data and clock verified.\n"
            "Automatic worker healthy. Emergency stop clear.\n"
            f"Limits: ${MAX_ORDER_STAKE:.2f} per order | ${SESSION_MAX_STAKE:.2f} per session | {SESSION_MAX_ORDERS} orders."
        )
    elif body.kind == "signal":
        signal = db_manager.get_signal_event(body.signal_id) if body.signal_id else None
        if signal is None:
            raise HTTPException(status_code=404, detail="The selected recorded signal was not found.")
        readiness = _demo_test_readiness(signal["id"])
        expiry = signal_expiry_minutes(signal)
        if not signal.get("pair") or signal.get("direction") not in ("BUY", "SELL") or expiry is None:
            raise HTTPException(status_code=422, detail="The recorded signal is incomplete.")
        key = f"signal:{signal['id']}"
        order_confirmed = any(
            trade["signal"] == signal["id"] and trade["position_id"]
            for trade in db_manager.get_demo_trade_history(500)
        )
        text = (
            f"WEALTH AI | RECORDED SIGNAL\n{signal['pair']} {signal['direction']}\n"
            f"Signal: {_report_time(signal.get('slot_ts'))}\nEntry: {_report_time(signal.get('entry_ts'))}\n"
            f"Expiry: {expiry} min\nTimeframes: 1m, 5m, 15m\nStrategy: {system['strategy']['name']}\n"
            f"Recorded mode: {'PAPER' if signal.get('paper') else 'DEMO'}\n"
            f"Preflight: {'; '.join(readiness['signal_blockers']) or 'Signal checks passed'}\n"
            f"Broker order confirmed: {'yes' if order_confirmed else 'none recorded'}"
        )
    else:
        key = "integration-test:v1" if body.kind == "integration_test" else f"system:{current_wat_day()}"
        title = "TELEGRAM INTEGRATION TEST" if body.kind == "integration_test" else "SYSTEM STATUS"
        counts, trades, risk = system["counts"], system["performance"], system["risk"]
        profit = trades["actual_profit_loss"]
        win_rate = trades["win_rate"]
        text = (
            f"WEALTH AI | {title}\nMode: {mode}\n"
            f"Backend: {'healthy' if _engine_metrics['ntp_ok'] else 'degraded'}\n"
            f"Broker connection: {'verified' if system['broker_connected'] else 'unverified'}\n"
            f"Training account: {'verified' if system['training_verified'] else 'unverified'}\n"
            f"Market data: {'verified' if system['market_verified'] else 'unverified or stale'}\n"
            f"Strategy: {system['strategy']['name']} | manual scans\n"
            f"Recorded signals: {counts['total']}\n"
            f"Confirmed demo trades (365 days): {trades['trade_count']}\n"
            f"Settled wins / losses: {trades['wins']} / {trades['losses']}\n"
            f"Win rate: {f'{win_rate:.1f}%' if win_rate is not None else 'N/A'}\n"
            f"Settled P/L: {f'${profit:+.2f}' if profit is not None else 'N/A'}\n"
            f"Demo limits: {risk['max_trades']} order, ${risk['max_total_stake']:.2f} cumulative\n"
            "This report does not submit a broker order."
        )
    def verify_and_send() -> Dict[str, Any]:
        try:
            tg_bridge.verify_client_destination()
        except TelegramDeliveryError as exc:
            raise TelegramDeliveryError(str(exc), retry_safe=True, retry_after=exc.retry_after) from None
        return tg_bridge.send_verified_client_message(text)

    return _deliver_client_report(key, body.kind, verify_and_send)


@app.get("/trades")
async def demo_trade_history(
    request: Request, limit: int = Query(default=100, ge=1, le=500)
) -> Dict[str, Any]:
    _require_auth(request)
    return {"trades": db_manager.get_demo_trade_history(limit)}


@app.get("/demo-test/stats")
async def demo_test_stats(
    request: Request, days: int = Query(default=7, ge=1, le=365)
) -> Dict[str, Any]:
    _require_auth(request)
    return db_manager.get_demo_test_stats(days=days)


@app.get("/reports/demo-test/{day}")
async def demo_test_report(day: str, request: Request) -> Dict[str, Any]:
    _require_auth(request)
    try:
        return db_manager.get_demo_test_report(day)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None


@app.post("/reports/demo-test/send")
def send_demo_test_report(
    body: DemoReportDeliveryRequest, request: Request
) -> Dict[str, Any]:
    _require_operator(request)
    if body.confirm_client_delivery is not True:
        raise HTTPException(
            status_code=400,
            detail="Explicit confirmation of client report delivery is required.",
        )
    try:
        report = db_manager.get_demo_test_report(body.day)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    delivery = _deliver_client_report(
        f"demo:{report['test_date']}", "demo",
        lambda: TelegramBridge().send_client_demo_report(report),
    )
    return {
        "delivered": True,
        "message_id": delivery["message_id"],
        "test_date": report["test_date"],
        "account_type": "DEMO",
    }


@app.get("/today")
async def today(request: Request) -> Dict[str, Any]:
    _require_auth(request)
    summary = get_today_summary(current_wat_day())
    summary["server_ts"] = int(time.time())
    summary["next_slot"] = next_slot_info()
    summary["stats"] = get_scoreboard_stats(days=1)
    summary["stake_ladder"] = CONTROL_STATE.get_stake_ladder()
    summary["halted"] = CONTROL_STATE.is_halted()
    summary["demo_only"] = True
    summary["paper_mode"] = os.getenv("PAPER", "1").strip() != "0"
    return summary


@app.get("/stats")
async def stats(
    request: Request, days: int = Query(default=7, ge=1, le=365)
) -> Dict[str, Any]:
    _require_auth(request)
    return get_scoreboard_stats(days=days)


def _client_ip(request: Request) -> str:
    remote = request.client.host if request.client else "unknown"
    if remote in ("127.0.0.1", "::1"):
        forwarded = request.headers.get("x-forwarded-for", "").split(",", 1)[0].strip()
        if forwarded:
            return forwarded
    return remote


@app.get("/stream")
async def stream(request: Request) -> EventSourceResponse:
    _require_auth(request)
    client_ip = _client_ip(request)
    with _sse_lock:
        if _active_sse_by_ip[client_ip] >= MAX_SSE_PER_IP:
            raise HTTPException(
                status_code=429,
                detail="Too many concurrent SSE connections from this IP.",
            )
        _active_sse_by_ip[client_ip] += 1

    queue = SIGNAL_BUS.subscribe()

    async def event_generator():
        try:
            yield {
                "event": "message",
                "data": json.dumps(
                    {"type": "heartbeat", "server_ts": int(time.time())}
                ),
            }
            while not await request.is_disconnected():
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield {"event": "message", "data": payload}
                except asyncio.TimeoutError:
                    yield {
                        "event": "message",
                        "data": json.dumps(
                            {"type": "heartbeat", "server_ts": int(time.time())}
                        ),
                    }
        finally:
            SIGNAL_BUS.unsubscribe(queue)
            with _sse_lock:
                _active_sse_by_ip[client_ip] = max(
                    0, _active_sse_by_ip[client_ip] - 1
                )

    return EventSourceResponse(
        event_generator(),
        ping=15,
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


if __name__ == "__main__":
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    uvicorn.run(
        "server:app",
        host="127.0.0.1",
        proxy_headers=False,
        port=_positive_env_int("PORT", 8099),
        reload=False,
    )
