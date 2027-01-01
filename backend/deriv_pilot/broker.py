"""Deriv Options transport restricted to the public and demo environments."""

from contextlib import contextmanager
from decimal import Decimal, InvalidOperation
import json
import math
import re
import time
from urllib.parse import parse_qs, urlsplit

import httpx
from websockets.sync.client import connect

HOST = "api.derivws.com"
ACCOUNTS = "/trading/v1/options/accounts"
DEMO_PATH = "/trading/v1/options/ws/demo"
PUBLIC_URL = f"wss://{HOST}/trading/v1/options/ws/public"
SYMBOLS = ("R_10", "R_25", "R_50")
EXPIRIES = (60, 120)
PUBLIC_ACTIONS = {"contracts_for", "ticks_history", "proposal", "time"}
DEMO_ACTIONS = {"balance", "proposal_open_contract", "proposal", "buy"}
USD_DEMO_FIELDS = {"account_type": "demo", "status": "active", "currency": "USD"}


class PilotError(RuntimeError):
    """A sanitized operational error that can be recorded in the pilot journal."""


def cents(value):
    try:
        amount = Decimal(str(value))
        if amount.is_finite() and abs(amount) <= 1_000_000 and amount * 100 == int(amount * 100):
            return int(amount * 100)
    except (InvalidOperation, ValueError):
        pass
    raise PilotError("Invalid monetary value.")


def demo_url(value):
    try:
        url = urlsplit(value)
        query = parse_qs(url.query, keep_blank_values=True, strict_parsing=True)
        if (url.scheme == "wss" and url.netloc == HOST and url.path == DEMO_PATH
                and not url.fragment and set(query) == {"otp"}
                and len(query["otp"]) == 1 and query["otp"][0]
                and url.geturl() == value and not any(c.isspace() for c in value)):
            return value
    except (TypeError, ValueError, AttributeError):
        pass
    raise PilotError("Deriv did not return an approved demo WebSocket URL.")


class Socket:
    def __init__(self, socket, actions):
        self.socket = socket
        self.actions = actions
        self.sequence = 0

    def request(self, action, value, *, before_send=None, timeout=5, **fields):
        if action not in self.actions:
            raise PilotError("Operation is unavailable on this Deriv connection.")
        self.sequence += 1
        payload = json.dumps({action: value, **fields, "req_id": self.sequence}, allow_nan=False)
        if before_send is not None:
            before_send()
        # Exactly one send. A lost acknowledgement can never cause a second buy.
        self.socket.send(payload)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            reply = json.loads(self.socket.recv(timeout=max(0, deadline - time.monotonic())))
            if not isinstance(reply, dict) or reply.get("req_id") != self.sequence:
                continue
            if reply.get("error"):
                raise PilotError(f"Deriv rejected {action}.")
            return reply
        raise PilotError(f"Deriv did not acknowledge {action}.")


@contextmanager
def public_socket():
    with connect(PUBLIC_URL, open_timeout=8, close_timeout=2) as socket:
        yield Socket(socket, PUBLIC_ACTIONS)


def _rest(client, method, path):
    try:
        response = client.request(method, path)
        response.raise_for_status()
        return response.json()["data"]
    except (httpx.HTTPError, TypeError, ValueError, KeyError):
        raise PilotError("Deriv demo authorization failed.") from None


def _account_client(app_id, token):
    if not app_id or not token:
        raise PilotError("Deriv App ID and PAT are required.")
    return httpx.Client(base_url=f"https://{HOST}", follow_redirects=False, timeout=7,
                        headers={"Authorization": f"Bearer {token}", "Deriv-App-ID": app_id})


def list_demo_account_ids(app_id, token):
    with _account_client(app_id, token) as client:
        accounts = _rest(client, "GET", ACCOUNTS)
    if not isinstance(accounts, list):
        raise PilotError("Deriv returned an invalid account list.")
    return sorted({account_id for account in accounts if isinstance(account, dict)
                   and all(account.get(key) == value for key, value in USD_DEMO_FIELDS.items())
                   and isinstance(account_id := account.get("account_id"), str)
                   and re.fullmatch(r"[A-Za-z0-9_-]{1,48}", account_id)})


@contextmanager
def demo_socket(account_id, app_id, token):
    if not account_id or not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", account_id):
        raise PilotError("A valid Deriv demo account ID is required.")
    with _account_client(app_id, token) as client:
        accounts = _rest(client, "GET", ACCOUNTS)
        matches = [a for a in accounts if isinstance(a, dict) and a.get("account_id") == account_id] if isinstance(accounts, list) else []
        if len(matches) != 1 or any(matches[0].get(k) != v for k, v in USD_DEMO_FIELDS.items()):
            raise PilotError("The configured account is not a verified active USD demo account.")
        otp = _rest(client, "POST", f"{ACCOUNTS}/{account_id}/otp")
        url = demo_url(otp.get("url") if isinstance(otp, dict) else None)

    try:
        with connect(url, open_timeout=8, close_timeout=2) as socket:
            if socket.request.path.split("?", 1)[0] != DEMO_PATH or socket.request.headers.get("Host") != HOST:
                raise PilotError("The authenticated WebSocket is outside Deriv demo.")
            channel = Socket(socket, DEMO_ACTIONS)
            balance = channel.request("balance", 1).get("balance", {})
            if balance.get("loginid") != account_id or balance.get("currency") != "USD":
                raise PilotError("The WebSocket did not verify the configured USD demo account.")
            channel.available_cents = cents(balance.get("balance"))
            yield channel
    except PilotError:
        raise
    except Exception:
        # Transport exceptions can contain the one-time authorization URL.
        raise PilotError("The Deriv demo connection could not complete the operation.") from None


def candles(socket, symbol, size, count, observed):
    raw = socket.request("ticks_history", symbol, end="latest", style="candles",
                         granularity=size, count=count + 1).get("candles", [])
    rows = []
    for candle in raw:
        start = candle.get("epoch")
        if type(start) is not int or start % size or start > observed:
            raise PilotError("Deriv returned an invalid candle timestamp.")
        if start + size > observed:
            continue
        opening, high, low, close = (float(candle[key]) for key in ("open", "high", "low", "close"))
        if not all(math.isfinite(x) and x > 0 for x in (opening, high, low, close)):
            raise PilotError("Deriv returned an invalid candle price.")
        if not low <= min(opening, close) <= max(opening, close) <= high:
            raise PilotError("Deriv returned inconsistent OHLC data.")
        rows.append((start, opening, high, low, close))
    closed = sorted(rows)[-count:]
    if (len(closed) != count or closed[-1][0] + size != int(observed) // size * size
            or any(b[0] - a[0] != size for a, b in zip(closed, closed[1:]))):
        raise PilotError("Deriv closed candle data is stale, incomplete or non-contiguous.")
    return closed


def proposal(socket, symbol, direction, expiry, stake_cents):
    if symbol not in SYMBOLS or direction not in {"BUY", "SELL"} or expiry not in EXPIRIES:
        raise PilotError("Unsupported Deriv synthetic contract.")
    reply = socket.request("proposal", 1, amount=stake_cents / 100, basis="stake", currency="USD",
                           contract_type={"BUY": "CALL", "SELL": "PUT"}[direction],
                           duration=expiry, duration_unit="s", underlying_symbol=symbol).get("proposal", {})
    quote_id = reply.get("id")
    if not isinstance(quote_id, str) or not quote_id or not 0 < cents(reply.get("ask_price")) <= stake_cents:
        raise PilotError("Deriv proposal is missing or above the configured stake.")
    return quote_id
