"""16 Dec (user): ten extra quality checks for the bot's OWN signals.

Each check votes for the signal's direction: +1 = agrees, -1 = against, 0 = neutral.
Works on closed 1-minute candles (iqbot.indicators.C tuples, oldest first).
Used by own_signals.py; the per-check votes are stored in own.db so the daily study can learn which checks matter.

Checks already in the bot before 16 Dec (kept as they were): last-candle direction, M5 EMA20/50 trend,
M15 two-hour trend, 30-minute range zone, 2-hour high/low zone, entry-time zone check.
New here: Fair Value Gap, Order Block, EMA 9/21/50/200, RSI divergence, MACD, support & resistance levels,
Bollinger Bands, Stochastic, candlestick patterns, ATR volatility filter.
"""
from iqbot import indicators as ind
from iqbot import smc
from iqbot import candles as cdl

NAMES = ["FVG", "OrderBlock", "EMA9/21/50/200", "RSIdiv", "MACD", "S/R", "Bollinger", "Stochastic", "Candle", "ATR"]


def _stoch(c, n=14, k_s=3, d_s=3):
    raw = []
    for i in range(len(c)):
        w = c[max(0, i - n + 1):i + 1]
        hi, lo = max(x.h for x in w), min(x.l for x in w)
        raw.append(50.0 if hi == lo else 100 * (c[i].c - lo) / (hi - lo))
    sma = lambda v, n: [sum(v[max(0, i - n + 1):i + 1]) / len(v[max(0, i - n + 1):i + 1]) for i in range(len(v))]
    k = sma(raw, k_s)
    return k, sma(k, d_s)


def _rsi_div(c, r, side, look=20):
    w = list(range(len(c) - look, len(c)))
    h = look // 2
    if side == "bull":
        i1 = min(w[:h], key=lambda i: c[i].l); i2 = min(w[h:], key=lambda i: c[i].l)
        return c[i2].l < c[i1].l and r[i2] > r[i1]
    i1 = max(w[:h], key=lambda i: c[i].h); i2 = max(w[h:], key=lambda i: c[i].h)
    return c[i2].h > c[i1].h and r[i2] < r[i1]


def votes(c, s):
    """c = closed 1-min candles (at least 260), s = +1 BUY / -1 SELL. Returns (dict name -> vote, dict name -> reason)."""
    v, why = {}, {}
    closes = [k.c for k in c]
    px = closes[-1]
    atrs = ind.atr(c, 14)
    a = atrs[-1] or 1e-9
    side, opp = ("bull", "bear") if s == 1 else ("bear", "bull")

    # 1. Fair Value Gap: price sitting in / just above an unfilled gap on our side = +1; an opposite gap right ahead = -1
    g = smc.fvgs(c, 40)
    mine = [x for x in g if x["side"] == side and x["bottom"] - 0.5 * a <= px <= x["top"] + 0.5 * a]
    ahead = [x for x in g if x["side"] == opp and ((s == 1 and 0 <= x["bottom"] - px <= 1.0 * a) or (s == -1 and 0 <= px - x["top"] <= 1.0 * a))]
    v["FVG"] = -1 if ahead else (1 if mine else 0)
    why["FVG"] = "opposite gap just ahead" if ahead else ("price at a gap on our side" if mine else "no gap nearby")

    # 2. Order Block
    st = smc.structure(c, 2)
    obs = smc.order_blocks(c, st["events"], atrs, 60)
    mine = [x for x in obs if x["side"] == side and x["bottom"] - 0.5 * a <= px <= x["top"] + 0.5 * a]
    ahead = [x for x in obs if x["side"] == opp and ((s == 1 and 0 <= x["bottom"] - px <= 1.0 * a) or (s == -1 and 0 <= px - x["top"] <= 1.0 * a))]
    v["OrderBlock"] = -1 if ahead else (1 if mine else 0)
    why["OrderBlock"] = "opposite order block just ahead" if ahead else ("price at an order block on our side" if mine else "no block nearby")

    # 3. EMA 9/21/50/200 stack
    e = [ind.ema(closes, n)[-1] for n in (9, 21, 50, 200)]
    up = e[0] > e[1] > e[2] > e[3]; dn = e[0] < e[1] < e[2] < e[3]
    v["EMA9/21/50/200"] = 1 if (up and s == 1) or (dn and s == -1) else (-1 if (up and s == -1) or (dn and s == 1) else 0)
    why["EMA9/21/50/200"] = "EMAs stacked with us" if v["EMA9/21/50/200"] == 1 else ("EMAs stacked against us" if v["EMA9/21/50/200"] == -1 else "EMAs mixed")

    # 4. RSI divergence
    r = ind.rsi(closes, 14)
    if _rsi_div(c, r, opp):
        v["RSIdiv"], why["RSIdiv"] = -1, "RSI divergence against us"
    elif _rsi_div(c, r, side):
        v["RSIdiv"], why["RSIdiv"] = 1, "RSI divergence with us"
    else:
        v["RSIdiv"], why["RSIdiv"] = 0, "no divergence"

    # 5. MACD histogram
    _, _, hist = ind.macd(closes)
    v["MACD"] = 1 if hist[-1] * s > 0 else (-1 if hist[-1] * s < 0 else 0)
    why["MACD"] = "MACD with us" if v["MACD"] == 1 else "MACD against us"

    # 6. Support & resistance (swing clusters with 2+ touches)
    lv = [x["price"] for x in smc.levels(c[-240:], 3, tol=0.3 * a) if x["touches"] >= 2]
    block = [p for p in lv if (s == 1 and 0 < p - px <= 0.7 * a) or (s == -1 and 0 < px - p <= 0.7 * a)]
    base = [p for p in lv if (s == 1 and 0 <= px - p <= 0.7 * a) or (s == -1 and 0 <= p - px <= 0.7 * a)]
    v["S/R"] = -1 if block else (1 if base else 0)
    why["S/R"] = "a level right ahead blocks the move" if block else ("bouncing off a level" if base else "clear path")

    # 7. Bollinger Bands (20, 2)
    bb = ind.bollinger(closes, 20, 2.0)
    if (s == 1 and px > bb["upper"]) or (s == -1 and px < bb["lower"]):
        v["Bollinger"], why["Bollinger"] = -1, "already outside the band (stretched)"
    elif (px - bb["mid"]) * s > 0:
        v["Bollinger"], why["Bollinger"] = 1, "on our side of the middle band, inside the bands"
    else:
        v["Bollinger"], why["Bollinger"] = 0, "on the other side of the middle band"

    # 8. Stochastic (14,3,3)
    k, d = _stoch(c)
    if (s == 1 and k[-1] > 80) or (s == -1 and k[-1] < 20):
        v["Stochastic"], why["Stochastic"] = -1, f"stochastic {'overbought' if s == 1 else 'oversold'} ({k[-1]:.0f})"
    elif (k[-1] - d[-1]) * s > 0:
        v["Stochastic"], why["Stochastic"] = 1, "stochastic %K crossed with us"
    else:
        v["Stochastic"], why["Stochastic"] = 0, "stochastic neutral"

    # 9. Candlestick patterns on the last closed candle
    avg = sum(x.h - x.l for x in c[-15:-1]) / 14
    p = cdl.describe(c, len(c) - 1, a, avg)["patterns"]
    good = {"bull_engulfing", "bull_rejection"} if s == 1 else {"bear_engulfing", "bear_rejection"}
    bad = {"bear_engulfing", "bear_rejection"} if s == 1 else {"bull_engulfing", "bull_rejection"}
    if bad & set(p) or "abnormal_range" in p:
        v["Candle"], why["Candle"] = -1, "pattern against us: " + ", ".join(sorted((bad & set(p)) | ({"abnormal_range"} & set(p))))
    elif good & set(p):
        v["Candle"], why["Candle"] = 1, "pattern with us: " + ", ".join(sorted(good & set(p)))
    else:
        v["Candle"], why["Candle"] = 0, "no clear pattern"

    # 10. ATR volatility filter: dead market (< 0.6x usual) or wild spike (> 2x usual) = -1
    usual = sorted(atrs[-120:])[60]
    ratio = a / (usual or 1e-9)
    v["ATR"] = -1 if ratio < 0.6 or ratio > 2.0 else 1
    why["ATR"] = f"volatility {ratio:.1f}x usual" + (" (too quiet)" if ratio < 0.6 else " (too wild)" if ratio > 2.0 else " (normal)")
    return v, why


def summary(v):
    agree = sum(1 for x in v.values() if x == 1)
    against = sum(1 for x in v.values() if x == -1)
    return agree, against
