"""Receive read-only Deriv demo snapshots and serve them to dashboard sessions."""

import json
import secrets
import sqlite3
import time
from contextlib import closing
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from starlette.background import BackgroundTask
from starlette.concurrency import run_in_threadpool


STALE_AFTER_SECONDS = 150
MAX_SNAPSHOT_BYTES = 16_384
Timestamp = Annotated[int, Field(gt=0, le=4_102_444_800)]
Count = Annotated[int, Field(ge=0)]
Market = Literal["R_10", "R_25", "R_50"]
Direction = Literal["BUY", "SELL"]


class SnapshotModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class SettledTrade(SnapshotModel):
    entry_ts: Timestamp
    symbol: Market
    direction: Direction
    expiry_seconds: Literal[60, 120]
    stake_cents: Annotated[int, Field(ge=1, le=1000)]
    profit_cents: int
    source: Literal["strategy", "test"]


class Slot(SnapshotModel):
    entry_ts: Timestamp
    status: Literal["PROCESSING", "INTERRUPTED", "NO_SIGNAL", "SUBMITTED", "BLOCKED", "FAILED"]
    source: Literal["strategy", "test"]
    symbol: Market | None = None
    direction: Direction | None = None


class Risk(SnapshotModel):
    stake_cents: Annotated[int, Field(ge=1, le=1000)]
    expiry_seconds: Literal[60, 120]
    max_order_stake_cents: Count
    max_session_stake_cents: Count
    max_session_orders: Count
    daily_target_cents: Count
    window_start_hours: list[Literal[9, 15]]


class SessionReport(SnapshotModel):
    start_ts: Timestamp
    end_ts: Timestamp
    recorded_slots: Count
    no_signal: Count
    blocked: Count
    failed: Count
    interrupted: Count
    confirmed_orders: Count
    unresolved: Count
    confirmed_stake_cents: Count
    settled_profit_cents: int
    wins: Count
    losses: Count
    break_even: Count
    tests_excluded: Count


class DemoSnapshot(SnapshotModel):
    account_mode: Literal["DEMO"]
    currency: Literal["USD"]
    heartbeat_ts: Timestamp
    phase: Literal["waiting", "scanning", "settlement"]
    emergency_stopped: bool
    next_entry_ts: Timestamp
    last_slot: Slot | None
    unresolved_orders: Count
    settled_trades: Annotated[list[SettledTrade], Field(max_length=25)]
    recent_slots: Annotated[list[Slot], Field(max_length=25)] | None = None
    risk: Risk | None = None
    last_closed_session: SessionReport | None = None


def load_snapshot(database):
    if database.is_file():
        with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True, timeout=2)) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='snapshot'").fetchone():
                row = db.execute("SELECT data FROM snapshot WHERE id=1").fetchone()
                if row:
                    return json.loads(row[0])
    return None


def dashboard_router(database, token_file, require_auth, on_snapshot=None):
    """Use separate storage and an independent, publish-only feed credential."""
    router = APIRouter()

    def store(snapshot):
        with closing(sqlite3.connect(database, timeout=2)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS snapshot (
                        id INTEGER PRIMARY KEY CHECK (id = 1), heartbeat INTEGER NOT NULL, data TEXT NOT NULL)""")
            cursor = db.execute("""INSERT INTO snapshot VALUES (1, ?, ?)
                        ON CONFLICT(id) DO UPDATE SET heartbeat=excluded.heartbeat, data=excluded.data
                        WHERE excluded.heartbeat >= snapshot.heartbeat""",
                                (snapshot.heartbeat_ts, snapshot.model_dump_json(exclude_unset=True)))
            return cursor.rowcount == 1

    @router.post("/deriv/snapshot", status_code=204)
    async def accept_snapshot(request: Request):
        try:
            expected = token_file.read_bytes().strip()
        except OSError:
            raise HTTPException(503, "Deriv dashboard feed is unavailable.") from None
        supplied = request.headers.get("authorization", "").encode("utf-8")
        if len(expected) < 32 or not secrets.compare_digest(supplied, b"Bearer " + expected):
            raise HTTPException(401, "Invalid Deriv dashboard feed credential.")

        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > MAX_SNAPSHOT_BYTES:
                raise HTTPException(413, "Deriv dashboard snapshot is too large.")
            body.extend(chunk)
        try:
            snapshot = DemoSnapshot.model_validate_json(body)
        except ValidationError:
            raise HTTPException(422, "Invalid Deriv demo snapshot.") from None
        now = int(time.time())
        if not now - STALE_AFTER_SECONDS <= snapshot.heartbeat_ts <= now + 15:
            raise HTTPException(422, "Deriv worker heartbeat is outside the allowed time window.")
        stored = await run_in_threadpool(store, snapshot)
        tasks = BackgroundTask(on_snapshot, snapshot) if stored and on_snapshot is not None else None
        return Response(status_code=204, headers={"Cache-Control": "no-store"}, background=tasks)

    @router.get("/deriv/status", dependencies=[Depends(require_auth)])
    def read_snapshot():
        return JSONResponse({"snapshot": load_snapshot(database), "server_ts": int(time.time()),
                             "stale_after_seconds": STALE_AFTER_SECONDS}, headers={"Cache-Control": "no-store"})

    return router
