"""Candle-by-candle analysis: every closed candle is described by its full structure, not just its colour."""


def describe(c, i, atr_val, avg_range):
    """Return a dict describing candle c[i] relative to its neighbours and recent volatility."""
    k = c[i]
    rng = max(k.h - k.l, 1e-12)
    body = abs(k.c - k.o)
    up_w = k.h - max(k.o, k.c)
    lo_w = min(k.o, k.c) - k.l
    d = {
        "dir": "bull" if k.c > k.o else "bear" if k.c < k.o else "flat",
        "body_ratio": body / rng,                    # how much of the range is body
        "upper_wick": up_w / rng,
        "lower_wick": lo_w / rng,
        "close_loc": (k.c - k.l) / rng,              # 1 = closed at the high, 0 = at the low
        "size": rng / avg_range if avg_range else 1,  # range vs recent average range
        "body_atr": body / atr_val if atr_val else 0,
        "patterns": [],
    }
    p = d["patterns"]
    if d["size"] > 2.5:
        p.append("abnormal_range")
    if d["body_ratio"] < 0.2:
        p.append("indecision")
    if d["body_ratio"] > 0.7 and d["body_atr"] > 1.0:
        p.append("displacement")
    if d["lower_wick"] > 0.55 and d["close_loc"] > 0.6:
        p.append("bull_rejection")       # hammer / pin bar
    if d["upper_wick"] > 0.55 and d["close_loc"] < 0.4:
        p.append("bear_rejection")       # shooting star
    if i > 0:
        pv = c[i - 1]
        if k.c > k.o and pv.c < pv.o and k.c >= pv.o and k.o <= pv.c and body > abs(pv.c - pv.o):
            p.append("bull_engulfing")
        if k.c < k.o and pv.c > pv.o and k.c <= pv.o and k.o >= pv.c and body > abs(pv.c - pv.o):
            p.append("bear_engulfing")
        if k.h <= pv.h and k.l >= pv.l:
            p.append("inside_bar")
        if k.h > pv.h and k.l < pv.l:
            p.append("outside_bar")
        if k.c > pv.h:
            p.append("closed_above_prev_high")
        if k.c < pv.l:
            p.append("closed_below_prev_low")
    return d


def evidence(d, direction):
    """Score 0..1 of how strongly one candle supports `direction` ('call'/'put')."""
    bull = direction == "call"
    p = d["patterns"]
    if "indecision" in p or "inside_bar" in p:
        return 0.0, "indecision / inside bar - no confirmation"
    if (d["dir"] == "bull") != bull:
        # opposite-coloured candle can still confirm if it is a clear rejection in our favour
        if ("bull_rejection" if bull else "bear_rejection") in p:
            return 0.45, "opposite colour but strong rejection wick in our favour"
        return 0.0, "candle closed against the direction"
    s, why = 0.3, ["closed in direction"]
    loc = d["close_loc"] if bull else 1 - d["close_loc"]
    if loc > 0.75:
        s += 0.2; why.append("closed near the extreme")
    if d["body_ratio"] > 0.55:
        s += 0.15; why.append("solid body")
    if ("bull_engulfing" if bull else "bear_engulfing") in p:
        s += 0.25; why.append("engulfing")
    if ("bull_rejection" if bull else "bear_rejection") in p:
        s += 0.2; why.append("rejection wick")
    if ("closed_above_prev_high" if bull else "closed_below_prev_low") in p:
        s += 0.15; why.append("closed beyond previous candle")
    if "displacement" in p:
        s += 0.1; why.append("displacement")
    opp_wick = d["upper_wick"] if bull else d["lower_wick"]
    if opp_wick > 0.45:
        s -= 0.25; why.append("long opposing wick")
    if "abnormal_range" in p:
        s -= 0.3; why.append("abnormally large candle (exhaustion risk)")
    return max(0.0, min(1.0, s)), ", ".join(why)


def strength(c, i, direction, lookback=15):
    """Candle strength 0..1 for `direction`, per spec: body/range, close position, wick-to-body,
    range vs the previous 10-20 candles, and the preceding candles. Returns (score, label, chase_flag)."""
    k = c[i]
    prev = c[max(0, i - lookback):i]
    avg = sum(x.h - x.l for x in prev) / len(prev) if prev else (k.h - k.l)
    rng = max(k.h - k.l, 1e-12)
    body = abs(k.c - k.o)
    bull = direction == "call"
    up_w, lo_w = k.h - max(k.o, k.c), min(k.o, k.c) - k.l
    with_dir = (k.c > k.o) if bull else (k.c < k.o)
    close_pos = (k.c - k.l) / rng if bull else (k.h - k.c) / rng
    opp_wick, fav_wick = (up_w, lo_w) if bull else (lo_w, up_w)
    rel = rng / avg if avg else 1
    chase = rel > 2.5
    why = []
    if not with_dir:
        if fav_wick / rng > 0.55 and close_pos > 0.55:      # pin bar rejecting in our favour
            return 0.4, "opposite colour, but strong rejection wick in our favour", chase
        return 0.0, "closed against the direction", chase
    s = 0.25 * min(1, body / rng / 0.7)                         # body-to-range
    s += 0.25 * close_pos                                       # close near the extreme
    s += 0.15 * max(0.0, 1 - opp_wick / (body + 1e-12))         # small opposing wick vs body
    s += 0.15 * (0 if chase else 1 if rel >= 1.0 else 0.6 if rel >= 0.6 else 0.2)
    why.append(f"body {body / rng:.0%} of range, close at {close_pos:.0%}, size {rel:.1f}x avg")
    if i > 0:
        pv = c[i - 1]
        engulf = (k.c >= pv.o and k.o <= pv.c and pv.c < pv.o) if bull else (k.c <= pv.o and k.o >= pv.c and pv.c > pv.o)
        beyond = k.c > pv.h if bull else k.c < pv.l
        if engulf and body > abs(pv.c - pv.o):
            s += 0.12; why.append("engulfing")
        if beyond:
            s += 0.08; why.append("closed beyond previous candle")
        if fav_wick / rng > 0.35:
            s += 0.05; why.append("rejection wick")
    if body / rng < 0.2:
        s, why = min(s, 0.2), why + ["indecision (doji-like) - context only"]
    if chase:
        why.append("abnormally large - chasing risk")
    return round(min(1.0, s), 2), ", ".join(why), chase
