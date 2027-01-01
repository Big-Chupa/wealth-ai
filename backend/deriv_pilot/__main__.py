"""Entry point for an isolated Deriv demo pilot. Run from the backend directory."""

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import getpass
import json
import os
import sys
import time

import own_signals
from iqbot import confluence
from iqbot.indicators import C
from ntp_clock import get_wat_now, next_slot_info
from training_policy import MAX_ORDER_STAKE

from . import broker
from .broker import PilotError
from .dashboard import publish_dashboard
from .journal import Journal

START_HOURS = (9, 15)
ENTRY_LATENESS = 3
CONNECT_SECONDS = 30
PREPARE_SECONDS = 9
SMOKE_STAKE_CENTS = 100
SMOKE_EXPIRY_SECONDS = 60


@dataclass(frozen=True)
class Selection:
    symbol: str
    direction: str
    rank: tuple


def window_start(timestamp):
    local = get_wat_now(timestamp)
    if local.hour not in START_HOURS:
        return None
    return int(local.replace(minute=0, second=0, microsecond=0).timestamp())


def next_pilot_slot(now):
    slot = next_slot_info(now)
    while slot["entry_ts"] is not None and window_start(slot["entry_ts"]) is None:
        slot = next_slot_info(slot["entry_ts"])
    if slot["entry_ts"] is None:
        raise PilotError("No Deriv pilot slot found.")
    return slot


class StrategySnapshot:
    def __init__(self, rows):
        self.rows = rows

    def call(self, name, params):
        if name != "get_candles" or params.get("size") != 60:
            raise PilotError("Unsupported request for the strategy snapshot.")
        return {"candles": [
            {"from": datetime.fromtimestamp(start, timezone.utc).isoformat(),
             "open": opening, "max": high, "min": low, "close": close}
            for start, opening, high, low, close in self.rows[-params["count"]:]
        ]}


def choose(market, entry):
    passing = []
    usable = 0
    for symbol in broker.SYMBOLS:
        try:
            observed = time.time()
            snapshot = {size: broker.candles(market, symbol, size, count, observed)
                        for size, count in ((60, 300), (300, 60), (900, 20))}
        except PilotError:
            continue
        usable += 1
        asset = {"asset_id": symbol}
        scored = own_signals.score_pair(StrategySnapshot(snapshot[60]), asset, entry)
        if not scored:
            continue
        side = scored["dir"]
        if own_signals.verify(None, asset, side, snapshot) != 3:
            continue
        if not own_signals.ema_confirmation(snapshot[60], side, observed_ts=observed)["passed"]:
            continue
        source = [C(start, start + 60, opening, high, low, close)
                  for start, opening, high, low, close in snapshot[60]]
        votes, _ = confluence.votes(source, 1 if side == "BUY" else -1)
        if any(votes[name] == -1 for name in ("RSIdiv", "OrderBlock")):
            continue
        agree, against = confluence.summary(votes)
        passing.append(Selection(symbol, side, (scored["score"], agree - against, agree, scored["move_atr"])))
    if not usable:
        raise PilotError("No synthetic symbol had current, complete 1-, 5- and 15-minute candles.")
    return max(passing, key=lambda candidate: candidate.rank, default=None)


def verify_entry(market, selection, snapshot_time):
    rows = broker.candles(market, selection.symbol, 60, 120, snapshot_time)
    last = rows[-1]
    direction = 1 if selection.direction == "BUY" else -1
    if (last[4] - last[1]) * direction <= 0:
        raise PilotError("The last closed one-minute candle disagrees at entry.")
    if not own_signals.ema_confirmation(rows, selection.direction, observed_ts=snapshot_time)["passed"]:
        raise PilotError("The entry EMA check failed.")
    price = rows[-1][4]
    avg = sum(row[2] - row[3] for row in rows[-14:]) / 14
    room = max(row[2] for row in rows) - price if selection.direction == "BUY" else price - min(row[3] for row in rows)
    if avg <= 0 or room < avg:
        raise PilotError("The entry is too close to the opposing two-hour zone.")


def verify_clock(market):
    start = time.time()
    remote = market.request("time", 1, timeout=2).get("time")
    end = time.time()
    if type(remote) is not int or end - start > 2 or not start - 2 <= remote <= end + 1:
        raise PilotError("The Deriv clock could not confirm local entry timing.")


def wait_until(timestamp, heartbeat=None, phase="waiting"):
    if heartbeat:
        heartbeat(phase)
    while (remaining := timestamp - time.time()) > 0:
        time.sleep(min(remaining, 1))
        if heartbeat:
            heartbeat(phase)


def guard_entry(entry, now):
    session = window_start(entry)
    if session is None or session != window_start(now) or not entry <= now <= entry + ENTRY_LATENESS:
        raise PilotError("Outside the permitted WAT entry window.")
    return session


def submit(journal, demo, selection, entry, quote, expiry, stake):
    session = guard_entry(entry, time.time())
    journal.reserve(entry, session, selection, expiry, stake)
    attempted = False
    with journal.write() as db:
        def guard():
            nonlocal attempted
            if journal.stopped(db):
                raise PilotError("Emergency stop is active.")
            if not db.execute("SELECT 1 FROM orders WHERE entry=? AND status='PENDING'", (entry,)).fetchone():
                raise PilotError("The pilot reservation could not be verified.")
            guard_entry(entry, time.time())
            attempted = True

        try:
            receipt = demo.request("buy", quote, price=stake / 100, before_send=guard).get("buy", {})
            contract = receipt.get("contract_id")
            if type(contract) is not int or contract <= 0 or not 0 < broker.cents(receipt.get("buy_price")) <= stake:
                raise PilotError("Deriv buy acknowledgement was incomplete.")
        except Exception as exc:
            state = "UNKNOWN" if attempted else "SKIPPED"
            db.execute("UPDATE orders SET status=? WHERE entry=? AND status='PENDING'", (state, entry))
            error = ("Buy acknowledgement uncertain. New buys remain blocked."
                     if attempted else str(exc) if isinstance(exc, PilotError) else "Buy blocked before submission.")
        else:
            db.execute("UPDATE orders SET status='OPEN',contract=? WHERE entry=? AND status='PENDING'",
                       (contract, entry))
            error = None
    if error:
        raise PilotError(error)


def settle_open(journal, demo):
    pending = journal.open_order()
    if pending is None:
        return
    contract = pending["contract"]
    result = demo.request("proposal_open_contract", 1, contract_id=contract).get("proposal_open_contract", {})
    if (result.get("contract_id") != contract or result.get("currency") != "USD"
            or result.get("underlying_symbol") != pending["symbol"]):
        raise PilotError("The open Deriv demo contract could not be verified.")
    if result.get("is_sold") == 1:
        journal.settle(contract, broker.cents(result.get("profit")))


def configured_demo():
    return broker.demo_socket(os.getenv("DERIV_DEMO_ACCOUNT_ID"), os.getenv("DERIV_APP_ID"),
                              os.getenv("DERIV_PILOT_PAT"))


def execute_selection(journal, selection, entry, expiry, stake, *, check_entry=True):
    with journal.read() as db:
        if journal.stopped(db):
            raise PilotError("Emergency stop is active.")
    # Open new sockets near entry instead of keeping scan sockets idle between phases.
    wait_until(entry - CONNECT_SECONDS)
    with configured_demo() as demo, broker.public_socket() as market:
        settle_open(journal, demo)
        if demo.available_cents < stake:
            raise PilotError("The verified USD demo balance is below the configured stake.")
        wait_until(entry - PREPARE_SECONDS)
        verify_clock(market)
        quote = broker.proposal(demo, selection.symbol, selection.direction, expiry, stake)
        wait_until(entry)
        if check_entry:
            verify_entry(market, selection, entry)
        submit(journal, demo, selection, entry, quote, expiry, stake)


def process_slot(journal, mode, entry, expiry, stake):
    if not journal.claim_slot(mode, entry):
        return
    selection = None
    try:
        if time.time() >= entry:
            raise PilotError("The scan did not start before the planned entry.")
        with broker.public_socket() as market:
            selection = choose(market, entry)
            if time.time() >= entry:
                raise PilotError("The strategy evaluation missed the planned entry.")
            if not selection:
                journal.finish_slot(mode, entry, "NO_SIGNAL", "No synthetic signal qualified.")
                return
            if mode == "observe":
                broker.proposal(market, selection.symbol, selection.direction, expiry, stake)
                journal.finish_slot(mode, entry, "QUALIFIED", "Public proposal available; observation only.", selection, expiry)
                return
        execute_selection(journal, selection, entry, expiry, stake)
        journal.finish_slot(mode, entry, "SUBMITTED", "Deriv acknowledged a demo contract.", selection, expiry)
    except PilotError as exc:
        journal.finish_slot(mode, entry, "BLOCKED", str(exc), selection, expiry)
    except Exception as exc:
        journal.finish_slot(mode, entry, "FAILED", f"Pilot operation failed ({type(exc).__name__}).", selection, expiry)


def configured_smoke_entry():
    value = os.getenv("DERIV_PILOT_SMOKE_ENTRY_WAT")
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise PilotError("The demo test requires a full ISO-8601 WAT entry timestamp.") from None
    if parsed.utcoffset() != timedelta(hours=1) or parsed.second or parsed.microsecond:
        raise PilotError("The demo test must specify a full WAT entry minute.")
    entry = int(parsed.timestamp())
    if window_start(entry) is None or next_pilot_slot(entry - 1)["entry_ts"] != entry:
        raise PilotError("The demo test must use an approved scheduled entry.")
    return entry


def process_smoke_slot(journal, entry):
    """Execute at most one explicitly scheduled, strategy-independent demo test."""
    mode = "smoke"
    if not journal.claim_slot(mode, entry):
        return
    selection = Selection("R_50", "BUY", ())
    expiry, stake = SMOKE_EXPIRY_SECONDS, SMOKE_STAKE_CENTS
    try:
        if time.time() >= entry:
            raise PilotError("The demo test did not start before its planned entry.")
        execute_selection(journal, selection, entry, expiry, stake, check_entry=False)
        status, note = "SUBMITTED", "One-off demo execution test; Deriv acknowledged a contract."
    except PilotError as exc:
        status, note = "BLOCKED", str(exc)
    except Exception as exc:
        status, note = "FAILED", f"Demo execution test failed ({type(exc).__name__})."
    journal.finish_slot(mode, entry, status, note, selection, expiry)
    print(f"Deriv demo execution test {status}. {note}", flush=True)


def loop(journal, mode, expiry, stake, smoke_entry=None, heartbeat=None):
    while True:
        slot = next_pilot_slot(time.time())
        entry = slot["entry_ts"]
        wait_until(slot["scan_start_ts"], heartbeat)
        if heartbeat:
            heartbeat("scanning")
        test_slot = mode == "run" and entry == smoke_entry
        if test_slot:
            process_smoke_slot(journal, entry)
        else:
            process_slot(journal, mode, entry, expiry, stake)
        if mode == "run" and journal.open_order() is not None:
            wait_until(entry + (SMOKE_EXPIRY_SECONDS if test_slot else expiry) + 5, heartbeat, "settlement")
            try:
                with configured_demo() as demo:
                    settle_open(journal, demo)
            except PilotError:
                print("Demo settlement is pending verification.", flush=True)
        wait_until(entry + 1, heartbeat)


def public_probe(stake=100):
    results = {}
    with broker.public_socket() as market:
        verify_clock(market)
        for symbol in broker.SYMBOLS:
            snapshot = {size: len(broker.candles(market, symbol, size, count, time.time()))
                        for size, count in ((60, 300), (300, 60), (900, 20))}
            for expiry in broker.EXPIRIES:
                for side in ("BUY", "SELL"):
                    broker.proposal(market, symbol, side, expiry, stake)
            results[symbol] = {"closed_candles": snapshot, "proposal_expiries": broker.EXPIRIES}
    return results


def pilot_settings():
    expiry = int(os.getenv("DERIV_PILOT_EXPIRY_SECONDS", "60"))
    stake = broker.cents(os.getenv("DERIV_PILOT_STAKE_USD", "1.00"))
    if expiry not in broker.EXPIRIES or not 0 < stake <= MAX_ORDER_STAKE * 100:
        raise PilotError("Expiry must be 60 or 120 seconds and stake must be within the $10 cap.")
    return expiry, stake


def observation_preflight(journal, expiry, stake):
    status = journal.summary()
    if not status["emergency_stopped"]:
        raise PilotError("Stop the Deriv pilot before running its observation preflight.")
    if any(status["orders"].get(state) for state in ("PENDING", "UNKNOWN", "OPEN")):
        raise PilotError("Resolve outstanding Deriv pilot submissions before preflight.")
    markets = public_probe(stake)
    planned_entry = next_pilot_slot(time.time())["entry_ts"]
    with broker.public_socket() as market:
        selection = choose(market, planned_entry)
    with configured_demo() as demo:
        if demo.available_cents < stake:
            raise PilotError("The verified USD demo balance is below the configured stake.")
        for contract_expiry in broker.EXPIRIES:
            for side in ("BUY", "SELL"):
                broker.proposal(demo, broker.SYMBOLS[0], side, contract_expiry, stake)
    return {
        "public_markets": markets,
        "strategy_observation": "qualified" if selection else "no_qualifying_signal",
        "authenticated_demo_quotes": list(broker.EXPIRIES),
        "selected_expiry_seconds": expiry,
        "stake_usd": stake / 100,
        "next_entry_wat": get_wat_now(planned_entry).isoformat(),
        "orders_submitted": 0,
    }


def main(*, dashboard_config=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("probe", "init", "list-demo-accounts", "check-account", "status",
                                            "preflight", "observe", "arm", "stop", "reconcile", "run"))
    parser.add_argument("--confirm-demo-only", action="store_true", help="Required for the explicit arm command.")
    args = parser.parse_args()
    try:
        if args.command == "probe":
            print(json.dumps(public_probe()))
            return 0
        if args.command == "list-demo-accounts":
            print(json.dumps(broker.list_demo_account_ids(os.getenv("DERIV_APP_ID"), os.getenv("DERIV_PILOT_PAT"))))
            return 0
        if args.command == "check-account":
            with configured_demo():
                print("Deriv active USD demo account and demo WebSocket verified.")
            return 0
        journal = Journal(os.getenv("DERIV_PILOT_DB", ""), create=args.command == "init")
        if args.command in ("init", "status"):
            print(json.dumps(journal.summary()))
        elif args.command == "preflight":
            print(json.dumps(observation_preflight(journal, *pilot_settings())))
        elif args.command == "reconcile":
            if journal.open_order() is not None:
                with configured_demo() as demo:
                    settle_open(journal, demo)
            print(json.dumps(journal.summary()))
        elif args.command in ("arm", "stop"):
            if args.command == "arm":
                if not args.confirm_demo_only:
                    raise PilotError("Arming requires --confirm-demo-only.")
                with configured_demo():
                    pass
            journal.set_stop(args.command == "stop", getpass.getuser())
            print(json.dumps(journal.summary()))
        else:
            if args.command == "run" and os.getenv("DERIV_PILOT_EXECUTE") != "1":
                raise PilotError("Set DERIV_PILOT_EXECUTE=1 to use the demo runner.")
            expiry, stake = pilot_settings()
            smoke_entry = configured_smoke_entry() if args.command == "run" else None
            with journal.runner_lock():
                if args.command == "run":
                    with journal.read() as db:
                        if journal.stopped(db):
                            raise PilotError("Emergency stop is active. Use observe until authorized to arm.")
                    with configured_demo() as demo:
                        settle_open(journal, demo)
                    next_entry = get_wat_now(next_pilot_slot(time.time())["entry_ts"]).isoformat()
                    print(f"Deriv demo worker ready. Next planned entry {next_entry}.", flush=True)
                    if smoke_entry is not None and smoke_entry > time.time():
                        at = get_wat_now(smoke_entry).isoformat()
                        print(f"One-off Deriv demo execution test scheduled for {at}.", flush=True)
                config = dashboard_config if args.command == "run" else None
                with publish_dashboard(config, journal, next_pilot_slot, settings=(expiry, stake, START_HOURS)) as heartbeat:
                    loop(journal, args.command, expiry, stake, smoke_entry, heartbeat)
    except KeyboardInterrupt:
        return 0
    except Exception as exc:
        error = str(exc) if isinstance(exc, PilotError) else f"Deriv pilot operation failed ({type(exc).__name__})."
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
