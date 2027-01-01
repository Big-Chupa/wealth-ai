from datetime import datetime
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient

import db_manager
from deriv_dashboard import DemoSnapshot, dashboard_router
from deriv_pilot.dashboard import snapshot
from deriv_pilot.journal import Journal
from deriv_telegram import DerivReports, REPORT_KIND, report_key
from ntp_clock import WAT_TZ
from telegram_bridge import TelegramDeliveryError


@pytest.fixture
def report_fixture(monkeypatch, tmp_path):
    start = int(datetime(2027, 1, 1, 15, 0, tzinfo=WAT_TZ).timestamp())
    now = start + 3720
    monkeypatch.setattr(db_manager.time, "time", lambda: now)
    monkeypatch.setattr(db_manager, "DB_PATH", tmp_path / "delivery.sqlite3")
    db_manager.init_own_database()
    journal = Journal(tmp_path / "deriv.sqlite3", create=True)
    journal.set_stop(False, "fixture")
    buy = SimpleNamespace(symbol="R_50", direction="BUY")
    for index, mode in enumerate(("run", "smoke", "run", "run"), 1):
        entry = start + index * 180
        journal.claim_slot(mode, entry)
        status = ("SUBMITTED", "SUBMITTED", "NO_SIGNAL", "BLOCKED")[index - 1]
        journal.finish_slot(mode, entry, status, "fixture", buy if index <= 2 else None, 60)
    with journal.write() as db:
        db.executemany("INSERT INTO orders VALUES (?,?,?,?,?,?,?,?,?,?)", (
            (start + 180, start, "2027-01-01", "R_50", "BUY", 60, 100, "SETTLED", 1111, 88),
            (start + 360, start, "2027-01-01", "R_50", "BUY", 60, 100, "SETTLED", 2222, 88),
            (start + 720, start, "2027-01-01", "R_50", "BUY", 60, 100, "UNKNOWN", None, None),
        ))
    data = snapshot(journal, now, "waiting", now + 3600, settings=(60, 100, (9, 15)))
    messages = []
    bridge = SimpleNamespace(client_configuration=lambda: {"configured": True}, verify_client_destination=lambda: None,
                             send_verified_client_message=lambda text: messages.append(text) or {"message_id": 48})
    return start, data, bridge, messages


def test_deriv_report_uses_actual_strategy_results_and_requires_operator(report_fixture, tmp_path):
    start, data, bridge, messages = report_fixture
    feed = tmp_path / "feed.sqlite3"
    token = tmp_path / "token"
    token.write_text("fixture-deriv-feed-token-long-enough", encoding="ascii")

    def role(request: Request):
        value = request.headers.get("x-fixture-role")
        if value not in {"viewer", "operator"}:
            raise HTTPException(401)
        return value

    def require_operator(request: Request):
        if role(request) != "operator":
            raise HTTPException(403)

    app = FastAPI()
    reports = DerivReports(bridge)
    app.include_router(dashboard_router(feed, token, role))
    app.include_router(reports.router(feed, role, lambda access: access == "operator", require_operator))
    with TestClient(app) as client:
        assert client.get("/deriv/telegram").status_code == 401
        assert client.post("/deriv/snapshot", headers={"Authorization": "Bearer " + token.read_text()}, json=data).status_code == 204
        viewer = {"x-fixture-role": "viewer"}
        operator = {"x-fixture-role": "operator"}
        preview = client.get("/deriv/telegram", headers=viewer).json()
        assert preview["can_send"] is False
        assert preview["preview"]["session_start_ts"] == start
        text = preview["preview"]["text"]
        assert "DERIV USD DEMO" in text and "Confirmed strategy orders 1 | Unresolved 1" in text
        assert "Settled demo P/L +0.88 USD" in text and "excluded from strategy totals: 1" in text
        report = {"session_start_ts": start, "confirm_client_delivery": True}
        assert client.post("/deriv/telegram/report", headers=viewer, json=report).status_code == 403
        assert client.post("/deriv/telegram/report", headers=operator, json={**report, "confirm_client_delivery": False}).status_code == 422
        assert client.post("/deriv/telegram/report", headers=operator, json=report).json()["message_id"] == 48
        assert client.post("/deriv/telegram/report", headers=operator, json=report).status_code == 409
        assert messages == [text]


def test_automatic_reports_do_not_backfill_or_retry_uncertain_delivery(report_fixture):
    start, data, bridge, messages = report_fixture
    demo = DemoSnapshot.model_validate(data)
    DerivReports(bridge, automatic_after=start + 3600).publish_due(demo)
    assert not messages

    def uncertain(text):
        messages.append(text)
        raise TelegramDeliveryError("Mock transport failure after dispatch")

    bridge.send_verified_client_message = uncertain
    reports = DerivReports(bridge, automatic_after=start)
    reports.publish_due(demo)
    reports.publish_due(demo)
    assert len(messages) == 1
    assert db_manager.get_telegram_deliveries()[0]["status"] == "UNKNOWN"
    with pytest.raises(HTTPException) as blocked:
        reports.deliver(demo.last_closed_session)
    assert blocked.value.status_code == 409

    pending = report_key(start + 6 * 3600)
    assert db_manager.claim_telegram_delivery(pending, REPORT_KIND)
    DerivReports.recover()
    assert {row["status"] for row in db_manager.get_telegram_deliveries()} == {"UNKNOWN"}
