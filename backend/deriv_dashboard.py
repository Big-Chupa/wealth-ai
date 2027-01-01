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
from starlette.concurrency import run_in_threadpool


STALE_AFTER_SECONDS = 150
MAX_SNAPSHOT_BYTES = 16_384
Timestamp = Annotated[int, Field(gt=0, le=4_102_444_800)]


class SnapshotModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class SettledTrade(SnapshotModel):
    entry_ts: Timestamp
    symbol: Literal["R_10", "R_25", "R_50"]
    direction: Literal["BUY", "SELL"]
    expiry_seconds: Literal[60, 120]
    stake_cents: Annotated[int, Field(ge=1, le=1000)]
    profit_cents: int
    source: Literal["strategy", "test"]


class Slot(SnapshotModel):
    entry_ts: Timestamp
    status: Literal["PROCESSING", "INTERRUPTED", "NO_SIGNAL", "SUBMITTED", "BLOCKED", "FAILED"]
    source: Literal["strategy", "test"]


class DemoSnapshot(SnapshotModel):
    account_mode: Literal["DEMO"]
    currency: Literal["USD"]
    heartbeat_ts: Timestamp
    phase: Literal["waiting", "scanning", "settlement"]
    emergency_stopped: bool
    next_entry_ts: Timestamp
    last_slot: Slot | None
    unresolved_orders: Annotated[int, Field(ge=0)]
    settled_trades: Annotated[list[SettledTrade], Field(max_length=25)]


def dashboard_router(database, token_file, require_auth):
    """Use separate storage and an independent, publish-only feed credential."""
    router = APIRouter()

    def store(snapshot):
        with closing(sqlite3.connect(database, timeout=2)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS snapshot (
                        id INTEGER PRIMARY KEY CHECK (id = 1), heartbeat INTEGER NOT NULL, data TEXT NOT NULL)""")
            db.execute("""INSERT INTO snapshot VALUES (1, ?, ?)
                        ON CONFLICT(id) DO UPDATE SET heartbeat=excluded.heartbeat, data=excluded.data
                        WHERE excluded.heartbeat >= snapshot.heartbeat""",
                       (snapshot.heartbeat_ts, snapshot.model_dump_json()))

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
        await run_in_threadpool(store, snapshot)
        return Response(status_code=204, headers={"Cache-Control": "no-store"})

    @router.get("/deriv/status", dependencies=[Depends(require_auth)])
    def read_snapshot():
        row = None
        if database.is_file():
            with closing(sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True, timeout=2)) as db:
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='snapshot'").fetchone():
                    row = db.execute("SELECT data FROM snapshot WHERE id=1").fetchone()
        return JSONResponse({"snapshot": json.loads(row[0]) if row else None, "server_ts": int(time.time()),
                             "stale_after_seconds": STALE_AFTER_SECONDS}, headers={"Cache-Control": "no-store"})

    return router
