"""Publish Deriv USD demo reports using the existing Telegram delivery ledger."""

import time
from typing import Literal

from fastapi import APIRouter, HTTPException, Request
from starlette.responses import JSONResponse

import db_manager
from deriv_dashboard import DemoSnapshot, SnapshotModel, STALE_AFTER_SECONDS, Timestamp, load_snapshot
from ntp_clock import get_wat_now
from telegram_bridge import TelegramDeliveryError


REPORT_KIND = "deriv_session"


class ReportRequest(SnapshotModel):
    session_start_ts: Timestamp
    confirm_client_delivery: Literal[True]


def report_key(start):
    return f"deriv-demo-session:{start}"


def format_report(session):
    start = get_wat_now(session.start_ts)
    end = get_wat_now(session.end_ts)
    name = "MORNING" if start.hour == 9 else "AFTERNOON"
    activity = "No strategy slots recorded." if not session.recorded_slots else (
        f"Recorded strategy slots {session.recorded_slots} | No signal {session.no_signal} | "
        f"Blocked {session.blocked} | Failed {session.failed} | Interrupted {session.interrupted}"
    )
    message = (
        f"WEALTH AI | DERIV USD DEMO\n{name} SESSION\n"
        f"{start:%Y-%m-%d} · {start:%H:%M}–{end:%H:%M} WAT\n\n"
        f"{activity}\n"
        f"Confirmed strategy orders {session.confirmed_orders} | Unresolved {session.unresolved}\n"
        f"Wins {session.wins} | Losses {session.losses} | Break-even {session.break_even}\n"
        f"Confirmed demo stake ${session.confirmed_stake_cents / 100:.2f}\n"
        f"Settled demo P/L {session.settled_profit_cents / 100:+.2f} USD"
    )
    if session.tests_excluded:
        message += f"\nOne-off demo test orders excluded from strategy totals: {session.tests_excluded}"
    return message


def closed_session(snapshot):
    if snapshot is None or not 0 <= int(time.time()) - snapshot.heartbeat_ts <= STALE_AFTER_SECONDS:
        return None
    report = snapshot.last_closed_session
    if report is None or report.end_ts - report.start_ts != 3600 or report.end_ts + 120 > snapshot.heartbeat_ts:
        return None
    start = get_wat_now(report.start_ts)
    return report if start.hour in (9, 15) and start.minute == 0 and start.second == 0 else None


class DerivReports:
    def __init__(self, bridge, *, automatic_after=0):
        self.bridge = bridge
        self.automatic_after = automatic_after

    def deliver(self, session, *, automatic=False):
        key = report_key(session.start_ts)
        if not all(self.bridge.client_configuration().values()):
            raise HTTPException(503, "Configure the client Telegram destination first.")
        if not db_manager.claim_telegram_delivery(key, REPORT_KIND, allow_retry=not automatic):
            raise HTTPException(409, "This Deriv report has already been attempted or delivered.")
        try:
            self.bridge.verify_client_destination()
        except TelegramDeliveryError as exc:
            db_manager.finish_telegram_delivery(key, "FAILED", None, str(exc), retry_after=exc.retry_after)
            raise HTTPException(502, str(exc)) from None
        try:
            result = self.bridge.send_verified_client_message(format_report(session))
        except TelegramDeliveryError as exc:
            db_manager.finish_telegram_delivery(key, "FAILED" if exc.retry_safe else "UNKNOWN", None,
                                                str(exc), retry_after=exc.retry_after)
            raise HTTPException(502, str(exc)) from None
        db_manager.finish_telegram_delivery(key, "DELIVERED", result["message_id"], None)
        return {"status": "DELIVERED", "message_id": result["message_id"]}

    def publish_due(self, snapshot):
        session = closed_session(snapshot)
        if self.automatic_after and session is not None and session.end_ts > self.automatic_after:
            try:
                self.deliver(session, automatic=True)
            except HTTPException as exc:
                if exc.status_code != 409:
                    print(f"Deriv Telegram report delivery requires review (HTTP {exc.status_code}).", flush=True)

    @staticmethod
    def recover():
        with db_manager._connection() as db:
            db.execute("""UPDATE telegram_deliveries SET status='UNKNOWN', updated_ts=?,
                          error='Service restarted before Telegram delivery could be confirmed.'
                          WHERE kind=? AND status='SENDING'""", (int(time.time()), REPORT_KIND))

    def router(self, feed_database, dashboard_role, can_operate, require_operator):
        router = APIRouter()

        def report_from_feed():
            snapshot = load_snapshot(feed_database)
            return closed_session(DemoSnapshot.model_validate(snapshot)) if snapshot is not None else None

        @router.get("/deriv/telegram")
        def status(request: Request):
            operator = can_operate(dashboard_role(request))
            report = report_from_feed()
            with db_manager._connection(read_only=True) as db:
                rows = db.execute("""SELECT report_key,status,message_id,updated_ts FROM telegram_deliveries
                                   WHERE kind=? ORDER BY updated_ts DESC, report_key LIMIT 25""", (REPORT_KIND,)).fetchall()
            configured = all(self.bridge.client_configuration().values())
            attempted = report is not None and any(row["report_key"] == report_key(report.start_ts)
                                                   and row["status"] != "FAILED" for row in rows)
            data = {"automatic": bool(self.automatic_after), "configured": configured,
                    "can_send": bool(operator and configured and not attempted and report is not None),
                    "preview": {"session_start_ts": report.start_ts, "text": format_report(report)} if report else None,
                    "deliveries": [{key: row[key] for key in ("status", "message_id", "updated_ts")} for row in rows]}
            return JSONResponse(data, headers={"Cache-Control": "no-store"})

        @router.post("/deriv/telegram/report")
        def send(body: ReportRequest, request: Request):
            require_operator(request)
            report = report_from_feed()
            if report is None or report.start_ts != body.session_start_ts:
                raise HTTPException(409, "Refresh the latest session report preview before sending.")
            return self.deliver(report)

        return router
