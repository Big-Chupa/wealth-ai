"""Strategy scoring and candle checks used by the FastAPI engine."""

import time
from datetime import datetime


PAIRS = ["EUR/USD", "GBP/USD", "USD/JPY", "USD/CHF", "AUD/USD", "USD/CAD", "NZD/USD",
         "EUR/JPY", "GBP/JPY", "AUD/JPY", "NZD/JPY", "CHF/JPY", "EUR/GBP"]


def ema(v, n):
    k = 2 / (n + 1); e = v[0]
    for x in v[1:]:
        e = x * k + e * (1 - k)
    return e


def call(m, name, args=None):
    for i in range(12):
        try:
            return m.call(name, args)
        except Exception as ex:
            if "rate_limited" not in str(ex) or i == 11:
                raise
            time.sleep(2)


def score_pair(m, asset, entry_ts):
    raw = call(m, "get_candles", {"asset_id": asset["asset_id"], "size": 60, "count": 300})["candles"]
    cs = []
    for x in raw:
        t0 = datetime.fromisoformat(x["from"].replace("Z", "+00:00")).timestamp()
        if t0 + 60 <= time.time():                      # closed candles only
            cs.append((x["open"], x["max"], x["min"], x["close"]))
    if len(cs) < 260:
        return None
    closes = [c[3] for c in cs]
    move = closes[-1] - cs[-5][0]
    if move == 0:
        return None
    s = 1 if move > 0 else -1
    m5 = closes[4::5]
    last = cs[-1]
    checks = [(last[3] - last[0]) * s > 0,
              (ema(m5, 20) - ema(m5, 50)) * s >= 0,
              (closes[-1] - closes[-120]) * s >= 0]
    if not checks[0] or sum(checks) < 2:               # GOOD (with the 1-min expiry point) + last candle with
        return None
    hi = max(c[1] for c in cs[-30:]); lo = min(c[2] for c in cs[-30:])
    pos = (closes[-1] - lo) / ((hi - lo) or 1e-9)
    if (s == 1 and pos > 0.85) or (s == -1 and pos < 0.15):   # 13 Dec: same chasing rule as the entry check (with a margin)
        return None
    hi2 = max(c[1] for c in cs[-120:]); lo2 = min(c[2] for c in cs[-120:])
    rng = sum(c[1] - c[2] for c in cs[-14:]) / 14
    if (s == 1 and hi2 - closes[-1] < 1.0 * rng) or (s == -1 and closes[-1] - lo2 < 1.0 * rng):   # 13 Dec (user): respect 2-hour supply/demand zones
        return None
    tr = [max(a[1], b[3]) - min(a[2], b[3]) for b, a in zip(cs[-31:-1], cs[-30:])]
    atr = sum(tr) / len(tr) or 1e-9
    return {"dir": "BUY" if s == 1 else "SELL", "score": sum(checks) + 1, "move_atr": abs(move) / atr}


def verify(m, asset, d, closed_candles=None):
    """Same rules as the follow checker: last closed 1-min candle, M5 EMA20/50, M15 last 2 hours (real M5/M15 candles)."""
    from iqbot.indicators import C, to_candles

    def checker_candles(size, count):
        if closed_candles is None:
            return to_candles(call(m, "get_candles", {
                "asset_id": asset["asset_id"], "size": size, "count": count,
            })["candles"])
        return [
            C(start, start + size, opening, high, low, close)
            for start, opening, high, low, close in closed_candles[size][-count:]
        ]

    c1 = checker_candles(60, 60)
    c5 = checker_candles(300, 60)
    c15 = checker_candles(900, 20)
    c1 = [k for k in c1 if k.t <= time.time() + 1]
    last = c1[-1] if c1[-1].t <= time.time() else c1[-2]
    s = 1 if d == "BUY" else -1
    sg = lambda v: (v > 0) - (v < 0)
    if sg(last.c - last.o) * s != 1:
        return 0
    # 13 Dec (user: "Always follow the trend"): own signals need BOTH trends clearly WITH the signal
    m5_with = sg(ema([k.c for k in c5], 20) - ema([k.c for k in c5], 50)) * s == 1
    m15_with = sg(c15[-1].c - c15[-8].o) * s == 1
    return 1 + m5_with + m15_with



def ema_confirmation(candles, direction, *, observed_ts):
    """Compare the 9/21 EMA on contiguous closed one-minute candles."""
    import math

    closed = [row for row in candles if row[0] + 60 <= observed_ts]
    if len(closed) < 21 or direction not in {"BUY", "SELL"}:
        return {"passed": False, "ema9": None, "ema21": None, "reason": "Insufficient closed EMA history."}
    if any(right[0] - left[0] != 60 for left, right in zip(closed, closed[1:])):
        return {"passed": False, "ema9": None, "ema21": None, "reason": "EMA candle history has gaps."}
    if observed_ts - (closed[-1][0] + 60) >= 60:
        return {"passed": False, "ema9": None, "ema21": None, "reason": "EMA history is stale."}
    prices = [row[4] for row in closed]
    if not all(math.isfinite(price) and price > 0 for price in prices):
        return {"passed": False, "ema9": None, "ema21": None, "reason": "Invalid EMA candle prices."}
    fast, slow = ema(prices, 9), ema(prices, 21)
    passed = fast > slow if direction == "BUY" else fast < slow
    return {"passed": passed, "ema9": fast, "ema21": slow, "reason": None if passed else "EMA trend disagrees."}
