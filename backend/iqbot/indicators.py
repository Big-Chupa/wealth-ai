"""Technical indicators. All functions take plain lists and return lists aligned with the input."""
from collections import namedtuple
from datetime import datetime

C = namedtuple("C", "t0 t o h l c")  # t0/t = candle open/close time (epoch seconds)


def to_candles(raw):
    def ts(s):
        return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
    return [C(ts(k["from"]), ts(k["to"]), k["open"], k["max"], k["min"], k["close"]) for k in raw]


def ema(x, n):
    if not x:
        return []
    k, out = 2 / (n + 1), [x[0]]
    for v in x[1:]:
        out.append(v * k + out[-1] * (1 - k))
    return out


def rsi(x, n=14):
    out = [50.0] * len(x)
    if len(x) <= n:
        return out
    g = sum(max(x[i] - x[i - 1], 0) for i in range(1, n + 1)) / n
    l = sum(max(x[i - 1] - x[i], 0) for i in range(1, n + 1)) / n
    for i in range(n, len(x)):
        if i > n:
            d = x[i] - x[i - 1]
            g = (g * (n - 1) + max(d, 0)) / n
            l = (l * (n - 1) + max(-d, 0)) / n
        out[i] = 100.0 if l == 0 else 100 - 100 / (1 + g / l)
    return out


def atr(c, n=14):
    if not c:
        return []
    tr = [c[0].h - c[0].l] + [max(c[i].h - c[i].l, abs(c[i].h - c[i - 1].c), abs(c[i].l - c[i - 1].c))
                              for i in range(1, len(c))]
    out, a = [], tr[0]
    for i, v in enumerate(tr):
        a = v if i == 0 else (a * (n - 1) + v) / n
        out.append(a)
    return out


def macd(x, fast=12, slow=26, sig=9):
    m = [a - b for a, b in zip(ema(x, fast), ema(x, slow))]
    s = ema(m, sig)
    return m, s, [a - b for a, b in zip(m, s)]


def bollinger(x, n=20, k=2.0):
    if len(x) < n:
        return None
    w = x[-n:]
    mid = sum(w) / n
    sd = (sum((v - mid) ** 2 for v in w) / n) ** 0.5
    return {"mid": mid, "upper": mid + k * sd, "lower": mid - k * sd, "width": (2 * k * sd) / mid if mid else 0}


def median(v):
    s = sorted(v)
    return s[len(s) // 2] if s else 0
