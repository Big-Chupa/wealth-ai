"""Smart Money Concepts: swings, BOS/CHoCH, liquidity sweeps, FVGs, order blocks, premium/discount, S/R levels.
Everything uses closed candles only."""


def swings(c, k=2):
    """Fractal swing points. Returns (highs, lows) as lists of (index, price). Only confirmed swings (k candles after)."""
    hs, ls = [], []
    for i in range(k, len(c) - k):
        if all(c[i].h > c[j].h for j in range(i - k, i)) and all(c[i].h >= c[j].h for j in range(i + 1, i + k + 1)):
            hs.append((i, c[i].h))
        if all(c[i].l < c[j].l for j in range(i - k, i)) and all(c[i].l <= c[j].l for j in range(i + 1, i + k + 1)):
            ls.append((i, c[i].l))
    return hs, ls


def structure(c, k=2):
    """Walk candles and record closes beyond the latest swing high/low.
    Returns {'trend': 'bull'|'bear'|None, 'events': [(idx, 'BOS'|'CHoCH', 'bull'|'bear', level)]}"""
    hs, ls = swings(c, k)
    hi_map = {i + k: (i, p) for i, p in hs}   # a swing becomes known k candles later
    lo_map = {i + k: (i, p) for i, p in ls}
    last_h = last_l = None
    trend, events = None, []
    broken_h = broken_l = None
    for j in range(len(c)):
        if j in hi_map:
            last_h = hi_map[j]
        if j in lo_map:
            last_l = lo_map[j]
        if last_h and last_h != broken_h and c[j].c > last_h[1]:
            events.append((j, "CHoCH" if trend == "bear" else "BOS", "bull", last_h[1]))
            trend, broken_h = "bull", last_h
        elif last_l and last_l != broken_l and c[j].c < last_l[1]:
            events.append((j, "CHoCH" if trend == "bull" else "BOS", "bear", last_l[1]))
            trend, broken_l = "bear", last_l
    return {"trend": trend, "events": events, "swing_highs": hs, "swing_lows": ls}


def sweeps(c, hs, ls, atr_val, lookback=5, tol=0.1):
    """Liquidity sweeps in the last `lookback` candles: wick beyond a prior swing level, close back inside.
    Equal highs/lows (two swings within tol*ATR) count as stronger liquidity."""
    out = []
    n = len(c)
    for j in range(max(0, n - lookback), n):
        prior_l = [(i, p) for i, p in ls if i < j - 1][-6:]
        prior_h = [(i, p) for i, p in hs if i < j - 1][-6:]
        for i, p in prior_l:
            if c[j].l < p and c[j].c > p:
                eq = any(abs(p - q) <= tol * atr_val for ii, q in prior_l if ii != i)
                out.append({"idx": j, "side": "bull", "level": p, "equal": eq})
        for i, p in prior_h:
            if c[j].h > p and c[j].c < p:
                eq = any(abs(p - q) <= tol * atr_val for ii, q in prior_h if ii != i)
                out.append({"idx": j, "side": "bear", "level": p, "equal": eq})
    return out


def fvgs(c, lookback=40):
    """Three-candle imbalances that are not fully filled yet."""
    out = []
    n = len(c)
    for i in range(max(2, n - lookback), n):
        a, b = c[i - 2], c[i]
        if a.h < b.l:
            top, bot, side = b.l, a.h, "bull"
        elif a.l > b.h:
            top, bot, side = a.l, b.h, "bear"
        else:
            continue
        later = c[i + 1:]
        if side == "bull" and any(k.l <= bot for k in later):
            continue
        if side == "bear" and any(k.h >= top for k in later):
            continue
        touched = any(k.l <= top for k in later) if side == "bull" else any(k.h >= bot for k in later)
        out.append({"idx": i, "side": side, "top": top, "bottom": bot, "touched": touched})
    return out


def order_blocks(c, events, atr_vals, lookback=60):
    """Order block = last opposite candle before a displacement leg that produced a BOS/CHoCH.
    Invalidated once price closes through it."""
    out = []
    n = len(c)
    for (j, kind, side, lvl) in events:
        if j < n - lookback:
            continue
        a = atr_vals[j] if j < len(atr_vals) else atr_vals[-1]
        start = max(0, j - 10)
        leg = c[start:j + 1]
        if not any(abs(k.c - k.o) > 1.2 * a for k in leg):   # demand real displacement
            continue
        for i in range(j - 1, start - 1, -1):
            k = c[i]
            if (side == "bull" and k.c < k.o) or (side == "bear" and k.c > k.o):
                later = c[j + 1:]
                if side == "bull" and any(x.c < k.l for x in later):
                    break
                if side == "bear" and any(x.c > k.h for x in later):
                    break
                out.append({"idx": i, "side": side, "top": k.h, "bottom": k.l, "from_event": kind})
                break
    return out


def premium_discount(price, hs, ls):
    """Position of price inside the latest dealing range (last swing high & low). 0 = low, 1 = high."""
    if not hs or not ls:
        return None, None, None
    hi, lo = hs[-1][1], ls[-1][1]
    if hi <= lo:
        return None, None, None
    return (price - lo) / (hi - lo), lo, hi


def levels(c, k=3, tol=None):
    """Support/resistance levels: swing points clustered together; strength = number of touches."""
    hs, ls = swings(c, k)
    pts = sorted([p for _, p in hs] + [p for _, p in ls])
    if not pts:
        return []
    tol = tol or (pts[-1] - pts[0]) * 0.01
    clusters, cur = [], [pts[0]]
    for p in pts[1:]:
        if p - cur[-1] <= tol:
            cur.append(p)
        else:
            clusters.append(cur); cur = [p]
    clusters.append(cur)
    return [{"price": sum(cl) / len(cl), "touches": len(cl)} for cl in clusters]


def sd_zones(c, atr_vals, lookback=150, max_base=3, impulse_atr=2.0):
    """Classic supply & demand zones: a short BASE (1-3 small candles) followed by a strong DEPARTURE.
      demand = base then a strong rally (drop-base-rally / rally-base-rally); zone = lowest base low .. highest base body
      supply = base then a strong drop (rally-base-drop / drop-base-drop);   zone = lowest base body .. highest base high
    A zone is valid until a candle CLOSES beyond its far edge. 'touches' = how many times price came back into it
    after it formed (fresh = 0). Strength = size of the departure in ATRs."""
    out = []
    n = len(c)
    for i in range(max(1, n - lookback), n - 2):
        a = atr_vals[i] if i < len(atr_vals) else atr_vals[-1]
        if not a:
            continue
        for b in range(1, max_base + 1):                  # base = candles i .. i+b-1
            j = i + b                                      # departure starts here
            if j + 1 >= n:
                break
            base = c[i:j]
            if any((k.h - k.l) > 1.0 * a or abs(k.c - k.o) > 0.5 * (k.h - k.l) + 1e-12 and (k.h - k.l) > 0.6 * a for k in base):
                break                                      # base candles must be small / indecisive
            dep = c[j:j + 3]
            big = max(dep, key=lambda k: abs(k.c - k.o))
            if abs(big.c - big.o) < 1.2 * a:
                continue
            lo, hi = min(k.l for k in base), max(k.h for k in base)
            body_hi, body_lo = max(max(k.o, k.c) for k in base), min(min(k.o, k.c) for k in base)
            move_up = max(k.h for k in dep) - hi
            move_dn = lo - min(k.l for k in dep)
            if big.c > big.o and move_up >= impulse_atr * a:
                side, top, bottom, strength = "bull", body_hi, lo, move_up / a
            elif big.c < big.o and move_dn >= impulse_atr * a:
                side, top, bottom, strength = "bear", hi, body_lo, move_dn / a
            else:
                continue
            if top - bottom < 0.15 * a:                    # give the zone a minimum thickness
                if side == "bull":
                    top = bottom + 0.15 * a
                else:
                    bottom = top - 0.15 * a
            later = c[j + 3:]
            if side == "bull" and any(k.c < bottom for k in later):
                break                                      # broken
            if side == "bear" and any(k.c > top for k in later):
                break
            touches, inside = 0, False
            for k in later[:-3] if len(later) > 3 else []:  # returns before the most recent 3 candles
                hit = k.l <= top if side == "bull" else k.h >= bottom
                if hit and not inside:
                    touches += 1
                inside = hit
            out.append({"idx": i, "side": side, "top": top, "bottom": bottom, "strength": round(strength, 1),
                        "touches": touches, "base": b})
            break
    # keep the most recent zone where several overlap
    out.sort(key=lambda z: z["idx"])
    keep = []
    for z in out:
        keep = [k for k in keep if not (k["side"] == z["side"] and k["bottom"] <= z["top"] and z["bottom"] <= k["top"])]
        keep.append(z)
    return keep
