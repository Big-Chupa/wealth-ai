from types import SimpleNamespace
import time

from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient

from deriv_dashboard import STALE_AFTER_SECONDS, dashboard_router
from deriv_pilot.dashboard import snapshot
from deriv_pilot.journal import Journal


def test_demo_snapshot_is_authenticated_durable_and_monotonic(tmp_path):
    journal = Journal(tmp_path / "pilot.db", create=True)
    now = int(time.time())
    selection = SimpleNamespace(symbol="R_50", direction="BUY")
    journal.set_stop(False, "fixture")
    journal.claim_slot("smoke", now)
    journal.reserve(now, now, selection, 60, 100)
    journal.finish_slot("smoke", now, "SUBMITTED", "Verified demo test.", selection, 60)
    with journal.write() as db:
        db.execute("UPDATE orders SET status='OPEN',contract=424242 WHERE entry=?", (now,))
    journal.settle(424242, 88)
    journal.reserve(now + 60, now, selection, 120, 100)
    data = snapshot(journal, now, "waiting", now + 180)

    assert data["unresolved_orders"] == 1
    assert data["settled_trades"] == [{"entry_ts": now, "symbol": "R_50", "direction": "BUY",
                                       "expiry_seconds": 60, "stake_cents": 100,
                                       "profit_cents": 88, "source": "test"}]
    assert "424242" not in str(data)

    def require_auth(request: Request):
        if request.cookies.get("session") != "fixture":
            raise HTTPException(401)

    token_file = tmp_path / "dashboard-token"
    token_file.write_text("fixture-token-that-is-long-enough-abcdef", encoding="utf-8")
    feed_db = tmp_path / "dashboard.db"
    auth = {"Authorization": "Bearer " + token_file.read_text()}
    viewer = {"Cookie": "session=fixture"}

    def app():
        result = FastAPI()
        result.include_router(dashboard_router(feed_db, token_file, require_auth))
        return result

    with TestClient(app()) as client:
        assert client.get("/deriv/status", headers=viewer).json()["snapshot"] is None
        assert client.get("/deriv/status", headers=auth).status_code == 401
        assert client.post("/deriv/snapshot", headers=viewer, json=data).status_code == 401
        assert client.post("/deriv/snapshot", headers=auth, json={**data, "account_mode": "REAL"}).status_code == 422
        assert client.post("/deriv/snapshot", headers=auth, content=b"x" * 16385).status_code == 413
        assert client.post("/deriv/snapshot", headers=auth, json=data).status_code == 204
        older = {**data, "heartbeat_ts": now - 1, "settled_trades": []}
        assert client.post("/deriv/snapshot", headers=auth, json=older).status_code == 204
        expired = {**data, "heartbeat_ts": now - STALE_AFTER_SECONDS - 1}
        assert client.post("/deriv/snapshot", headers=auth, json=expired).status_code == 422

    with TestClient(app()) as client:
        answer = client.get("/deriv/status", headers=viewer)
        assert answer.headers["cache-control"] == "no-store"
        assert answer.json()["snapshot"] == data
