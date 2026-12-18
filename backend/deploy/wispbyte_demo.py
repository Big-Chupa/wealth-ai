"""Serve the existing FastAPI dashboard in an execution-disabled demo container."""

import json
import os
import sqlite3
import sys
import uuid
from pathlib import Path

import uvicorn
from starlette.responses import JSONResponse

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = ROOT / "data" / "demo.sqlite3"
CONFIG_PATH = ROOT / "data" / "dashboard-secrets.json"
BOOTSTRAP = ROOT / "data" / "initialize-demo"
READ_ROUTES = {
    "/health", "/dashboard/summary", "/signals/latest", "/training/slots",
    "/trades", "/telegram/status", "/stream",
}
AUTH_ROUTES = {"/auth/login", "/auth/logout"}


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
    prepare_database()
    sys.path.insert(0, str(ROOT))
    from server import app

    async def public_app(scope, receive, send):
        if scope["type"] == "lifespan":
            await app(scope, receive, send)
            return
        if scope["type"] == "http":
            route = scope["path"].removeprefix("/api")
            method = scope["method"]
            if scope["path"].startswith("/api/") and (
                (method in {"GET", "HEAD"} and route in READ_ROUTES)
                or (method == "POST" and route in AUTH_ROUTES)
            ):
                await app({**scope, "path": route, "raw_path": route.encode("ascii")}, receive, send)
                return
            await JSONResponse({"detail": "API route not available."}, status_code=404)(scope, receive, send)

    uvicorn.run(public_app, host="0.0.0.0", port=port, proxy_headers=False)


if __name__ == "__main__":
    main()
