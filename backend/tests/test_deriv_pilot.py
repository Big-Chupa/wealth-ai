import json
import sqlite3
from contextlib import nullcontext
from datetime import datetime

import pytest

from deriv_pilot import __main__ as pilot
from deriv_pilot import broker
from deriv_pilot.broker import PilotError
from deriv_pilot.journal import Journal
from ntp_clock import WAT_TZ


def wat(hour, minute):
    return int(datetime(2026, 12, 31, hour, minute, tzinfo=WAT_TZ).timestamp())


@pytest.fixture
def journal(tmp_path):
    return Journal(tmp_path / "deriv-demo.sqlite3", create=True)


@pytest.fixture
def selection():
    return pilot.Selection("R_10", "BUY", ())


class FakeWire:
    def __init__(self, response):
        self.sent = []
        self.response = response

    def send(self, payload):
        self.sent.append(json.loads(payload))

    def recv(self, **kwargs):
        if isinstance(self.response, Exception):
            raise self.response
        return json.dumps({"req_id": self.sent[-1]["req_id"], **self.response})


def test_public_transport_cannot_buy_and_demo_url_is_pinned():
    wire = FakeWire({})
    with pytest.raises(PilotError, match="unavailable"):
        broker.Socket(wire, broker.PUBLIC_ACTIONS).request("buy", "quote")
    assert not wire.sent
    base = "wss://api.derivws.com/trading/v1/options/ws/"
    assert broker.demo_url(base + "demo?otp=fixture")
    for bad in ("real?otp=fixture", "demo?otp=", "demo?otp=a&otp=b",
                "demo?otp=a&extra=b", "demo?otp=a#fragment"):
        with pytest.raises(PilotError):
            broker.demo_url(base + bad)
    with pytest.raises(PilotError):
        broker.demo_url("wss://api.derivws.com@evil.invalid/trading/v1/options/ws/demo?otp=fixture")


def test_real_account_cannot_request_an_otp(monkeypatch):
    calls = []

    def rest(client, method, path):
        calls.append((method, path))
        return [{"account_id": "test-identity", "account_type": "real", "status": "active", "currency": "USD"}]

    monkeypatch.setattr(broker, "_rest", rest)
    with pytest.raises(PilotError, match="not a verified active USD demo"):
        with broker.demo_socket("test-identity", "fixture", "fixture"):
            pytest.fail("Unexpected WebSocket")
    assert calls == [("GET", broker.ACCOUNTS)]


def test_connection_helper_lists_only_active_usd_demo_accounts(monkeypatch):
    active_demo = {"account_id": "DEMO123", "account_type": "demo", "status": "active", "currency": "USD"}

    def rest(client, method, path):
        assert (method, path) == ("GET", broker.ACCOUNTS)
        return [active_demo, {**active_demo, "account_id": "REAL123", "account_type": "real"},
                {**active_demo, "account_id": "DEMOEUR", "currency": "EUR"},
                {**active_demo, "account_id": "DEMOPAUSED", "status": "inactive"}]

    monkeypatch.setattr(broker, "_rest", rest)
    assert broker.list_demo_account_ids("fixture", "fixture") == ["DEMO123"]


@pytest.mark.parametrize("entry,now,allowed", [
    (wat(9, 3), wat(9, 3), True),
    (wat(9, 59), wat(10, 0), False),
    (wat(10, 0), wat(10, 0), False),
    (wat(15, 3), wat(15, 3) + 3, True),
    (wat(15, 3), wat(15, 3) + 4, False),
    (wat(15, 59), wat(16, 0), False),
    (wat(16, 0), wat(16, 0), False),
    (wat(15, 0), wat(14, 59), False),
])
def test_wat_entry_boundaries(entry, now, allowed):
    if allowed:
        assert pilot.guard_entry(entry, now)
    else:
        with pytest.raises(PilotError, match="WAT entry"):
            pilot.guard_entry(entry, now)


def test_database_isolation_and_persistent_stop(journal, tmp_path):
    assert journal.summary()["emergency_stopped"]
    journal.set_stop(False, "fixture")
    assert not Journal(journal.path).summary()["emergency_stopped"]
    journal.set_stop(True, "fixture")
    assert Journal(journal.path).summary()["emergency_stopped"]
    other = tmp_path / "iq-untouched.sqlite3"
    with sqlite3.connect(other) as db:
        db.execute("CREATE TABLE existing (id INTEGER)")
    initial = other.read_bytes()
    with pytest.raises(PilotError):
        Journal(other)
    with pytest.raises(FileExistsError):
        Journal(other, create=True)
    assert other.read_bytes() == initial


def test_buy_and_broker_settlement(journal, selection, monkeypatch):
    entry = wat(9, 3)
    monkeypatch.setattr(pilot.time, "time", lambda: entry)
    journal.set_stop(False, "fixture")
    wire = FakeWire({"buy": {"contract_id": 1234, "buy_price": 1}})
    pilot.submit(journal, broker.Socket(wire, broker.DEMO_ACTIONS), selection, entry, "q", 60, 100)
    assert wire.sent == [{"buy": "q", "price": 1, "req_id": 1}]
    assert journal.summary()["orders"] == {"OPEN": 1}
    contract = FakeWire({"proposal_open_contract": {"contract_id": 1234, "underlying_symbol": "R_10",
                                                   "currency": "USD", "is_sold": 1, "profit": "0.90"}})
    pilot.settle_open(journal, broker.Socket(contract, broker.DEMO_ACTIONS))
    assert journal.summary()["settled_net_cents"] == 90
    assert journal.summary()["orders"] == {"SETTLED": 1}


def test_unknown_submission_is_recorded_without_retry(journal, selection, monkeypatch):
    at = wat(15, 3)
    monkeypatch.setattr(pilot.time, "time", lambda: at)
    journal.set_stop(False, "fixture")
    wire = FakeWire(TimeoutError())
    demo = broker.Socket(wire, broker.DEMO_ACTIONS)
    with pytest.raises(PilotError, match="acknowledgement uncertain"):
        pilot.submit(journal, demo, selection, at, "q", 120, 100)
    assert len(wire.sent) == 1
    reopened = Journal(journal.path)
    assert reopened.summary()["orders"] == {"UNKNOWN": 1}
    with pytest.raises(PilotError, match="unresolved"):
        reopened.reserve(at + 480, wat(15, 0), selection, 60, 100)


def test_stop_after_reservation_blocks_actual_send(journal, selection, monkeypatch):
    entry = wat(9, 3)
    monkeypatch.setattr(pilot.time, "time", lambda: entry)
    journal.set_stop(False, "fixture")
    original = journal.reserve

    def reserve(*args):
        original(*args)
        journal.set_stop(True, "fixture")

    monkeypatch.setattr(journal, "reserve", reserve)
    wire = FakeWire({})
    with pytest.raises(PilotError, match="Emergency stop"):
        pilot.submit(journal, broker.Socket(wire, broker.DEMO_ACTIONS), selection, entry, "q", 60, 100)
    assert not wire.sent
    assert journal.summary()["orders"] == {"SKIPPED": 1}


@pytest.mark.parametrize("stake,count", [(1000, 10), (100, 20)])
def test_stake_and_session_ceiling(journal, selection, stake, count):
    session = wat(9, 0)
    journal.set_stop(False, "fixture")
    assert journal.claim_slot("run", session)
    assert not journal.claim_slot("run", session)
    with pytest.raises(PilotError, match="limit"):
        journal.reserve(session, session, selection, 60, 1001)
    for offset in range(count):
        journal.reserve(session + offset, session, selection, 60, stake)
        with journal.write() as db:
            db.execute("UPDATE orders SET status='SETTLED',profit=0 WHERE entry=?", (session + offset,))
    with pytest.raises(PilotError, match="limit"):
        journal.reserve(session + count, session, selection, 60, stake)


def test_deriv_candles_exclude_active_candle_and_fail_closed_on_gaps():
    raw = [{"epoch": t, "open": "100", "high": "102", "low": "99", "close": "101"}
           for t in (60, 120, 180, 240)]
    market = broker.Socket(FakeWire({"candles": raw}), broker.PUBLIC_ACTIONS)
    assert [r[0] for r in broker.candles(market, "R_10", 60, 3, 240)] == [60, 120, 180]
    missing = broker.Socket(FakeWire({"candles": [raw[0], raw[2], raw[3]]}), broker.PUBLIC_ACTIONS)
    with pytest.raises(PilotError, match="non-contiguous"):
        broker.candles(missing, "R_10", 60, 3, 240)


def test_observe_records_a_proposal_without_opening_a_private_session(journal, selection, monkeypatch):
    entry = wat(9, 3)
    monkeypatch.setattr(pilot.time, "time", lambda: entry - 30)
    wire = FakeWire({"proposal": {"id": "quote", "ask_price": 1}})
    monkeypatch.setattr(broker, "public_socket", lambda: nullcontext(broker.Socket(wire, broker.PUBLIC_ACTIONS)))
    monkeypatch.setattr(pilot, "choose", lambda market, at: selection)
    monkeypatch.setattr(pilot, "configured_demo", lambda: pytest.fail("Observation opened a private session"))
    pilot.process_slot(journal, "observe", entry, 120, 100)
    assert journal.summary()["orders"] == {}
    assert journal.summary()["latest_slot"]["status"] == "QUALIFIED"
    assert len(wire.sent) == 1 and wire.sent[0]["duration"] == 120 and "buy" not in wire.sent[0]


def test_observation_preflight_requests_both_demo_expiries_but_never_buys(journal, monkeypatch):
    wire = FakeWire({"proposal": {"id": "quote", "ask_price": 1}})
    demo = broker.Socket(wire, broker.DEMO_ACTIONS)
    demo.available_cents = 10000
    monkeypatch.setattr(pilot, "configured_demo", lambda: nullcontext(demo))
    monkeypatch.setattr(pilot, "public_probe", lambda stake: {"R_10": {"proposal_expiries": [60, 120]}})
    monkeypatch.setattr(broker, "public_socket", lambda: nullcontext(None))
    monkeypatch.setattr(pilot, "choose", lambda market, entry: None)

    result = pilot.observation_preflight(journal, 60, 100)
    assert result["strategy_observation"] == "no_qualifying_signal"
    assert result["orders_submitted"] == 0
    assert journal.summary()["emergency_stopped"] and not journal.summary()["orders"]
    assert [(row["duration"], row["contract_type"]) for row in wire.sent] == [
        (60, "CALL"), (60, "PUT"), (120, "CALL"), (120, "PUT"),
    ]


def test_restart_holds_a_persisted_reservation_for_review(journal, selection):
    journal.set_stop(False, "fixture")
    entry = wat(9, 3)
    assert journal.claim_slot("run", entry)
    journal.reserve(entry, wat(9, 0), selection, 60, 100)
    with Journal(journal.path).runner_lock():
        with pytest.raises(PilotError, match="Another worker"):
            with Journal(journal.path).runner_lock():
                pytest.fail("Concurrent worker acquired the pilot lock")
        state = journal.summary()
        assert state["orders"] == {"UNKNOWN": 1}
        assert state["latest_slot"]["status"] == "INTERRUPTED"


def test_daily_profit_stop_uses_confirmed_settlements(journal, selection):
    entry = wat(9, 3)
    journal.set_stop(False, "fixture")
    journal.reserve(entry, wat(9, 0), selection, 60, 100)
    with journal.write() as db:
        db.execute("UPDATE orders SET status='SETTLED',profit=5000 WHERE entry=?", (entry,))
    with pytest.raises(PilotError, match="profit target"):
        journal.reserve(wat(15, 3), wat(15, 0), selection, 60, 100)


@pytest.mark.parametrize("value", ["2027-01-01T15:04:00+01:00", "2027-01-01T16:03:00+01:00",
                                  "2027-01-01T14:03:00Z", "2027-01-01T15:03:01+01:00"])
def test_smoke_entry_rejects_unapproved_time(monkeypatch, value):
    monkeypatch.setenv("DERIV_PILOT_SMOKE_ENTRY_WAT", value)
    with pytest.raises(PilotError):
        pilot.configured_smoke_entry()


def test_smoke_slot_uses_one_fixed_demo_order_and_preserves_duplicate_guard(journal, monkeypatch):
    entry = wat(15, 3)
    now = [entry - 120]
    opened_at = []
    monkeypatch.setenv("DERIV_PILOT_SMOKE_ENTRY_WAT", "2026-12-31T15:03:00+01:00")
    assert pilot.configured_smoke_entry() == entry
    monkeypatch.setattr(pilot.time, "time", lambda: now[0])
    monkeypatch.setattr(pilot, "wait_until", lambda target: now.__setitem__(0, target))
    monkeypatch.setattr(pilot, "choose", lambda *args: pytest.fail("Smoke slot should not use the strategy"))
    monkeypatch.setattr(pilot, "verify_clock", lambda market: None)
    monkeypatch.setattr(broker, "public_socket", lambda: nullcontext(None))
    wire = FakeWire({"buy": {"contract_id": 4321, "buy_price": 1}})
    demo = broker.Socket(wire, broker.DEMO_ACTIONS)
    demo.available_cents = 1000
    def connect_demo():
        opened_at.append(now[0])
        return nullcontext(demo)

    monkeypatch.setattr(pilot, "configured_demo", connect_demo)
    monkeypatch.setattr(broker, "proposal", lambda channel, symbol, side, expiry, stake:
                        "proposal" if (symbol, side, expiry, stake) == ("R_50", "BUY", 60, 100) else None)
    journal.set_stop(False, "fixture")
    pilot.process_smoke_slot(journal, entry)
    pilot.process_smoke_slot(journal, entry)
    assert wire.sent == [{"buy": "proposal", "price": 1, "req_id": 1}]
    assert opened_at == [entry - pilot.CONNECT_SECONDS]
    assert journal.summary()["orders"] == {"OPEN": 1}
    assert journal.summary()["latest_slot"]["mode"] == "smoke"
