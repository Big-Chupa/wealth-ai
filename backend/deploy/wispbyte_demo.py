"""Run the existing FastAPI dashboard with opt-in scheduled TRAINING operation."""

import json
import os
import sqlite3
import subprocess
import sys
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from starlette.concurrency import run_in_threadpool
from starlette.responses import JSONResponse

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = ROOT / "data" / "demo.sqlite3"
CONFIG_PATH = ROOT / "data" / "dashboard-secrets.json"
BOOTSTRAP = ROOT / "data" / "initialize-demo"
READ_ROUTES = {
    "/health", "/dashboard/summary", "/signals/latest", "/training/slots",
    "/trades", "/telegram/status", "/stream", "/deriv/status", "/deriv/telegram",
}
AUTH_ROUTES = {"/auth/login", "/auth/logout"}
DERIV_POST_ROUTES = {"/deriv/snapshot", "/deriv/telegram/report"}
SETTINGS_ROUTE = "/training/settings"
OPERATOR_VERIFICATION = "/demo-test/verify"
TRAINING_CONTROLS = {"/training/stop", "/training/stop/clear"}
INTEGRATION_KEYS = (
    "IQ_MCP_TOKEN", "IQ_TRAINING_BALANCE_ID", "TELEGRAM_BOT_TOKEN",
    "TELEGRAM_OWNER_CHAT_ID", "CLIENT_TELEGRAM_CHAT_ID",
)


def load_integration_secrets():
    path = ROOT / "data" / "integration-secrets.json"
    if path.is_file():
        settings = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(settings, dict) or any(
            key not in INTEGRATION_KEYS or not isinstance(value, str)
            for key, value in settings.items()
        ):
            raise RuntimeError("Hosted integration configuration has unsupported keys or values.")
        for key, value in settings.items():
            os.environ[key] = value.strip()


def prepare_database():
    if not DB_PATH.exists():
        if not BOOTSTRAP.is_file():
            raise RuntimeError("Existing cloud demo SQLite database is missing.")
        with sqlite3.connect(DB_PATH) as db:
            db.executescript((ROOT / "database" / "own_schema.sql").read_text(encoding="utf-8"))
        BOOTSTRAP.unlink()
    with sqlite3.connect(f"{DB_PATH.as_uri()}?mode=rw", uri=True) as db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT OR IGNORE INTO kv (k, v) VALUES (?, ?)", ("cloud_demo_instance", uuid.uuid4().hex))
        db.execute("INSERT OR IGNORE INTO kv (k, v) VALUES ('cloud_demo_boots', '0')")
        db.execute("UPDATE kv SET v = CAST(v AS INTEGER) + 1 WHERE k = 'cloud_demo_boots'")
        records = dict(db.execute("SELECT k, v FROM kv WHERE k IN ('cloud_demo_instance', 'cloud_demo_boots')"))
    print(f"Cloud demo SQLite instance {records['cloud_demo_instance'][:12]}, boot {records['cloud_demo_boots']}", flush=True)


def main():
    os.umask(0o077)
    config = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    load_integration_secrets()
    port = int(os.environ.get("SERVER_PORT") or os.environ["PORT"])
    os.environ.update(
        WEALTH_AI_DB_PROFILE="production",
        OWN_DB_PATH=str(DB_PATH),
        PYTHON_DOTENV_DISABLED="1",
        PAPER="1",
        AUTO_TRAINING_TRADING="0",
        DEMO_TEST_ENABLED="0",
        DISABLE_BACKGROUND_WORKERS="1",
        TELEGRAM_TRAINING_NOTIFICATIONS="0",
        DASHBOARD_ALLOWED_ORIGINS=config["dashboard_origin"],
        DASHBOARD_PASSWORD=config["viewer"],
        DASHBOARD_OPERATOR_PASSWORD=config["operator"],
        SESSION_SECRET=config["session"],
    )
    run_signal_scanner = os.environ.get("SIGNAL_ONLY_ENABLED") == "1"
    if run_signal_scanner and os.environ.get("WEALTH_AI_HOSTED_TRAINING") == "1":
        raise RuntimeError("Signal-only scanning and hosted TRAINING execution are mutually exclusive.")
    prepare_database()
    sys.path.insert(0, str(ROOT))
    from follower_runner import _blitz_positive_integer, _verify_training_balance, _verify_training_order_scope
    from iqbot.mcp import create_mcp_client
    from deriv_dashboard import dashboard_router
    from deriv_telegram import DerivReports
    from server import app, tg_bridge, _can_operate, _dashboard_role, _require_auth, _require_operator
    from telegram_bridge import TelegramDeliveryError

    feed_db = ROOT / "data" / "deriv-dashboard.sqlite3"
    automatic_after = int(os.environ.get("DERIV_TELEGRAM_AUTOMATIC_AFTER_TS", "0"))
    reports = DerivReports(tg_bridge, automatic_after=max(0, automatic_after))
    app.include_router(dashboard_router(feed_db, ROOT / "data" / "deriv-dashboard-token",
                                        _require_auth, on_snapshot=reports.publish_due if automatic_after > 0 else None))
    app.include_router(reports.router(feed_db, _dashboard_role, _can_operate, _require_operator))
    original_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def hosted_lifespan(application):
        telegram_verified = False
        if all(tg_bridge.client_configuration().values()):
            try:
                await run_in_threadpool(tg_bridge.verify_client_destination)
            except TelegramDeliveryError as exc:
                print(f"Hosted Telegram verification failed: {exc}", flush=True)
            else:
                telegram_verified = True
                print("Hosted Telegram bot and client chat verified. No message sent.", flush=True)
        else:
            print("Hosted Telegram bot and distinct destinations are not configured.", flush=True)

        if os.environ.get("WEALTH_AI_HOSTED_TRAINING") == "1" and telegram_verified:
            try:
                def verify_training_readiness():
                    client = create_mcp_client()
                    balance = _verify_training_balance(client)
                    _blitz_positive_integer(balance.get("balance_id", balance.get("id")), "balance_id")
                    _verify_training_order_scope(client)

                await run_in_threadpool(verify_training_readiness)
            except Exception as exc:
                print(f"Hosted TRAINING startup verification failed ({type(exc).__name__}).", flush=True)
            else:
                os.environ.update(PAPER="0", AUTO_TRAINING_TRADING="1", TELEGRAM_TRAINING_NOTIFICATIONS="1")
                print("Hosted TRAINING balance and token read-write scope verified. Account execution remains unconfirmed; existing emergency stop applies.", flush=True)

        async with original_lifespan(application):
            await run_in_threadpool(reports.recover)
            scanner = None
            if run_signal_scanner:
                from signal_only import require_safe_configuration
                await run_in_threadpool(require_safe_configuration)
                scanner = subprocess.Popen(
                    [sys.executable, "-B", str(ROOT / "signal_only.py")], cwd=ROOT,
                )
            try:
                yield
            finally:
                if scanner is not None and scanner.poll() is None:
                    scanner.terminate()
                    try:
                        await run_in_threadpool(scanner.wait, 20)
                    except subprocess.TimeoutExpired:
                        scanner.kill()
                        await run_in_threadpool(scanner.wait)

    app.router.lifespan_context = hosted_lifespan

    async def public_app(scope, receive, send):
        if scope["type"] == "lifespan":
            await app(scope, receive, send)
            return
        if scope["type"] == "http":
            route = scope["path"].removeprefix("/api")
            method = scope["method"]
            if scope["path"].startswith("/api/") and (
                (method in {"GET", "HEAD"} and route in READ_ROUTES)
                or (method == "POST" and (
                    route in AUTH_ROUTES or route in DERIV_POST_ROUTES or route in {OPERATOR_VERIFICATION, SETTINGS_ROUTE}
                    or (route in TRAINING_CONTROLS and os.environ["AUTO_TRAINING_TRADING"] == "1")
                ))
            ):
                await app({**scope, "path": route, "raw_path": route.encode("ascii")}, receive, send)
                return
            await JSONResponse({"detail": "API route not available."}, status_code=404)(scope, receive, send)

    uvicorn.run(public_app, host="0.0.0.0", port=port, proxy_headers=False)


if __name__ == "__main__":
    main()
