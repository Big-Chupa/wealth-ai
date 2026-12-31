from __future__ import annotations

import logging
import math
import os
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

import db_manager
from event_bus import SIGNAL_BUS
from ntp_clock import WAT_TZ, is_night_session, is_valid_slot
from rate_limiter import (
    SHARED_CANDLE_CACHE,
    CandleCache,
    rate_limited_client,
)

logger = logging.getLogger(__name__)


class SignalMarketUnavailable(RuntimeError):
    """Market data cannot support a signal-only evaluation."""


def _filter_blitz_assets(
    assets: List[Dict[str, Any]], allowed_pairs: List[str]
) -> List[Dict[str, Any]]:
    allowed = set(allowed_pairs)
    eligible = []
    for asset in assets:
        if not asset.get("is_open"):
            continue
        pair = str(asset.get("name") or asset.get("ticker") or "").replace(" (OTC)", "")
        expiries = asset.get("expiration_sizes_seconds") or []
        if pair in allowed and (60 in expiries or 120 in expiries):
            eligible.append(asset)
    return eligible


def _closed_indicator_candles(asset_id: Any) -> List[Any]:
    from iqbot.indicators import C

    rows = SHARED_CANDLE_CACHE.get(asset_id, 60)
    return [C(open_ts, open_ts + 60, open_price, high, low, close) for (
        open_ts,
        open_price,
        high,
        low,
        close,
    ) in rows]


def _publish_no_signal(slot_ts: int, reason: str) -> None:
    db_manager.record_gen_slot(
        db_manager.current_wat_day(slot_ts),
        datetime.fromtimestamp(slot_ts, tz=WAT_TZ).strftime("%H:%M"),
        None,
        None,
        score=0,
    )
    SIGNAL_BUS.publish({"type": "no_signal", "slot_ts": slot_ts, "reason": reason})


def check_market_data(
    mcp_client: Any = None,
    *,
    now_ts: Optional[int] = None,
    max_age_seconds: int = 120,
    min_candles: int = 60,
) -> Dict[str, Any]:
    """Verify broker read access and real, recent, contiguous one-minute candles."""
    checked_ts = int(time.time()) if now_ts is None else int(now_ts)
    result: Dict[str, Any] = {
        "ok": False,
        "checked_ts": checked_ts,
        "authentication": {"ok": False, "error": None},
        "assets": {"ok": False, "count": None, "open_count": None, "error": None},
        "candles": {
            "ok": False,
            "asset": None,
            "count": 0,
            "required_count": min_candles,
            "latest_close_ts": None,
            "age_seconds": None,
            "fresh": False,
            "complete": False,
            "valid_ohlc": False,
            "error": None,
        },
        "errors": [],
    }

    try:
        if mcp_client is None:
            from iqbot.mcp import create_mcp_client

            mcp_client = create_mcp_client()
        token = getattr(mcp_client, "is_authenticated", None)
        if token is False:
            raise PermissionError("Broker authentication is not configured.")
        if not callable(getattr(mcp_client, "tools", None)):
            raise TypeError("MCP client cannot verify authentication status.")
        available_tools = mcp_client.tools()
        if not isinstance(available_tools, list):
            raise ValueError("MCP tools/list returned an invalid response.")
        result["authentication"] = {
            "ok": True,
            "error": None,
            "read_tools_available": {
                name: name in available_tools
                for name in ("list_balances", "list_assets", "get_candles")
            },
        }
        missing_tools = [
            name for name in ("list_balances", "list_assets", "get_candles")
            if name not in available_tools
        ]
        if missing_tools:
            error = (
                "Authenticated MCP session is missing required market-data tools: "
                + ", ".join(missing_tools)
            )
            if "list_balances" in missing_tools:
                result["authentication"] = {"ok": False, "error": error}
            result["assets"]["error"] = error
            result["candles"]["error"] = error
            result["errors"].append(error)
            return result
        raw_balances = mcp_client.call("list_balances", {})
        balances = (
            raw_balances
            if isinstance(raw_balances, list)
            else raw_balances.get("balances", [])
        )
        if not isinstance(balances, list) or not balances:
            raise PermissionError(
                "MCP authentication was not verified by a balance response."
            )
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        result["authentication"] = {"ok": False, "error": error}
        result["errors"].append(error)
        result["assets"]["error"] = "Skipped because authentication was not verified."
        result["candles"]["error"] = "Skipped because authentication was not verified."
        return result

    try:
        raw_assets = mcp_client.call("list_assets", {})
        assets = raw_assets if isinstance(raw_assets, list) else raw_assets.get("assets", [])
        if not isinstance(assets, list):
            raise ValueError("MCP list_assets response did not contain an asset list.")
        open_assets = [
            asset for asset in assets
            if isinstance(asset, dict)
            and asset.get("is_open") is True
            and asset.get("enabled") is not False
            and (asset.get("asset_id") is not None or asset.get("id") is not None)
        ]
        result["assets"] = {
            "ok": bool(open_assets),
            "count": len(assets),
            "open_count": len(open_assets),
            "error": None if open_assets else "No open assets with an asset ID were returned.",
        }
        if not open_assets:
            result["errors"].append(result["assets"]["error"])
            result["candles"]["error"] = "Skipped because no open asset was available."
            return result
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        result["assets"]["error"] = error
        result["candles"]["error"] = "Skipped because asset retrieval failed."
        result["errors"].append(error)
        return result

    asset = open_assets[0]
    asset_id = asset.get("asset_id", asset.get("id"))
    asset_name = str(asset.get("name") or asset.get("ticker") or "unknown")
    result["candles"]["asset"] = asset_name
    try:
        raw_candles = mcp_client.call(
            "get_candles",
            {"asset_id": asset_id, "size": 60, "count": max(min_candles + 1, 120)},
        )
        rows = raw_candles.get("candles", []) if isinstance(raw_candles, dict) else raw_candles
        if not isinstance(rows, list):
            raise ValueError("MCP candle response did not contain a candle list.")
        candles = CandleCache.sanitize_closed(rows, 60, now_ts=checked_ts)
        result["candles"]["count"] = len(candles)
        if len(candles) < min_candles:
            raise ValueError(
                f"Only {len(candles)} closed candles were returned; "
                f"{min_candles} are required."
            )

        recent = candles[-min_candles:]
        complete = all(
            later[0] - earlier[0] == 60
            for earlier, later in zip(recent, recent[1:])
        )
        valid_ohlc = all(
            all(math.isfinite(price) for price in candle[1:])
            and candle[3] <= candle[1] <= candle[2]
            and candle[3] <= candle[4] <= candle[2]
            and candle[3] <= candle[2]
            for candle in recent
        )
        latest_close_ts = recent[-1][0] + 60
        age_seconds = checked_ts - latest_close_ts
        fresh = 0 <= age_seconds <= max_age_seconds
        result["candles"].update(
            {
                "latest_close_ts": latest_close_ts,
                "age_seconds": age_seconds,
                "fresh": fresh,
                "complete": complete,
                "valid_ohlc": valid_ohlc,
                "ok": fresh and complete and valid_ohlc,
            }
        )
        if not complete:
            result["candles"]["error"] = (
                f"The latest {min_candles} closed candles are not contiguous."
            )
        elif not valid_ohlc:
            result["candles"]["error"] = (
                "The latest closed candles contain invalid OHLC values."
            )
        elif not fresh:
            result["candles"]["error"] = (
                f"The latest candle is not fresh (age {age_seconds}s; "
                f"maximum {max_age_seconds}s)."
            )
        if not result["candles"]["ok"]:
            result["errors"].append(result["candles"]["error"])
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        result["candles"]["error"] = error
        result["errors"].append(error)

    result["ok"] = (
        result["authentication"]["ok"]
        and result["assets"]["ok"]
        and result["candles"]["ok"]
    )
    return result


def _prefetch_signal_candles(client: Any, assets: List[Dict[str, Any]]) -> Dict[Any, Dict[int, tuple]]:
    """Read independent candle series concurrently before ranking the same candidates."""
    from follower_runner import validate_market_candle_series

    requests = [
        (asset["asset_id"], size)
        for asset in assets if asset.get("asset_id") is not None
        for size in (60, 300, 900)
    ]
    def read_series(asset_id: Any, size: int) -> tuple:
        raw = client.call("get_candles", {"asset_id": asset_id, "size": size, "count": 300})
        validated = validate_market_candle_series(raw, size)
        rows = raw.get("candles", []) if isinstance(raw, dict) else raw
        full_history = CandleCache.sanitize_closed(rows, size, verify_integrity=True) if size == 60 else validated
        return validated, full_history

    collected: Dict[Any, Dict[int, tuple]] = {}
    with ThreadPoolExecutor(max_workers=6, thread_name_prefix="signal-candles") as readers:
        pending = [
            (asset_id, size, readers.submit(read_series, asset_id, size))
            for asset_id, size in requests
        ]
        for asset_id, size, request in pending:
            try:
                candles = request.result()
            except Exception as exc:
                logger.info("Signal-only candle read could not be validated (%ss; %s).", size, type(exc).__name__)
            else:
                collected.setdefault(asset_id, {})[size] = candles
    return collected


class _SignalCandleSnapshot:
    """Keep strategy scoring on the same strictly validated one-minute snapshot."""

    def __init__(self, candles: Dict[int, Any]):
        self.candles = candles

    def call(self, name: str, arguments: dict) -> dict:
        if name != "get_candles" or arguments["size"] not in self.candles:
            raise ValueError("Strategy requested data outside the validated scan snapshot.")
        series = self.candles[arguments["size"]][-arguments["count"]:]
        return {"candles": [
            {"from": datetime.fromtimestamp(start, tz=WAT_TZ).isoformat(),
             "open": opening, "max": high, "min": low, "close": close}
            for start, opening, high, low, close in series
        ]}


def scan(
    slot_ts: int,
    mcp_client: Any = None,
    stake_plan: Optional[List[float]] = None,
    *,
    raise_on_broker_failure: bool = False,
    signal_only: bool = False,
    diagnostic: bool = False,
) -> Optional[Dict[str, Any]]:
    """Evaluate one valid WAT slot using the existing strategy and confluence checks."""
    if diagnostic and not signal_only:
        raise ValueError('Diagnostic scans must be signal-only.')
    if not diagnostic and not is_valid_slot(slot_ts):
        SIGNAL_BUS.publish(
            {"type": "skipped", "slot_ts": slot_ts, "reason": "Not a configured signal slot."}
        )
        return None

    import own_signals
    from iqbot import confluence
    from iqbot.mcp import MCP
    from follower_runner import validate_market_candle_series

    slot_wat = datetime.fromtimestamp(slot_ts, tz=WAT_TZ)
    day = db_manager.current_wat_day(slot_ts)
    hm = slot_wat.strftime("%H:%M")
    entry_ts = slot_ts + 60
    night_mode = is_night_session(slot_ts)

    if signal_only and (mcp_client is None or stake_plan is not None or not raise_on_broker_failure):
        raise ValueError("Signal-only scans require a strict market-data client and no stake plan.")
    if mcp_client is None:
        mcp_url = os.getenv("IQ_MCP_URL", "https://blitz-options.mcp.iqoption.com")
        mcp_token = os.getenv("IQ_MCP_TOKEN") or os.getenv("IQ_TOKEN", "")
        mcp_client = MCP(mcp_url, token=mcp_token)
    client = rate_limited_client(mcp_client)

    try:
        raw_assets = client.call("list_assets", {})
        assets = raw_assets if isinstance(raw_assets, list) else raw_assets.get("assets", [])
        if not isinstance(assets, list):
            raise ValueError("MCP list_assets response did not contain an asset list.")
    except Exception as exc:
        logger.warning("Could not retrieve assets for slot %s (%s).", hm, type(exc).__name__)
        if signal_only:
            raise SignalMarketUnavailable("Broker asset list unavailable.") from None
        if raise_on_broker_failure:
            raise RuntimeError("Broker asset retrieval failed.") from None
        _publish_no_signal(slot_ts, f"Asset list unavailable ({type(exc).__name__}).")
        return None

    eligible_assets = _filter_blitz_assets(assets, own_signals.PAIRS)
    if signal_only and not eligible_assets:
        raise SignalMarketUnavailable("No open strategy assets with supported expiry.")
    candle_snapshot = _prefetch_signal_candles(client, eligible_assets) if signal_only else {}
    passing: List[Dict[str, Any]] = []
    market_evaluations = 0
    detected = 0
    strategy_errors = 0
    rejections: Counter[str] = Counter()

    for asset in eligible_assets:
        candidate_detected = False
        asset_id = asset.get("asset_id")
        pair = str(asset.get("name") or asset.get("ticker") or "").replace(" (OTC)", "")
        if asset_id is None:
            logger.warning("Skipping asset %s without an asset_id.", pair)
            continue
        if signal_only and len(candle_snapshot.get(asset_id, {})) != 3:
            continue

        market_ready = False
        try:
            validated_candles = {}
            if signal_only:
                validated_candles = {size: entry[0] for size, entry in candle_snapshot[asset_id].items()}
            else:
                for timeframe in (60, 300, 900):
                    raw = client.call(
                        "get_candles",
                        {"asset_id": asset_id, "size": timeframe, "count": 300},
                    )
                    if raise_on_broker_failure:
                        validated_candles[timeframe] = validate_market_candle_series(raw, timeframe)

            market_ready = True
            strategy_client = (
                _SignalCandleSnapshot({60: candle_snapshot[asset_id][60][1]}) if signal_only else client
            )
            scored = own_signals.score_pair(strategy_client, asset, entry_ts)
            market_evaluations += 1
            if not scored:
                continue
            candidate_detected = True
            detected += 1

            direction = scored.get("direction") or scored.get("dir")
            if direction not in ("BUY", "SELL"):
                rejections["Unsupported direction"] += 1
                logger.warning("Strategy returned an unsupported direction for %s.", pair)
                continue

            verification_score = (
                own_signals.verify(client, asset, direction, validated_candles)
                if raise_on_broker_failure else own_signals.verify(client, asset, direction)
            )
            if verification_score < 3:
                rejections["Candle or trend verification failed"] += 1
                SIGNAL_BUS.publish(
                    {
                        "type": "skipped",
                        "pair": pair,
                        "direction": direction,
                        "slot_ts": slot_ts,
                        "reason": "Existing candle/trend verification did not pass.",
                    }
                )
                continue

            checks = scored.get("checks")
            if not isinstance(checks, dict) or not checks:
                checks = {
                    "last_1m_candle": True,
                    "m5_trend": True,
                    "m15_trend": True,
                }

            expiry_min = 2 if night_mode and direction == "SELL" else 1
            if expiry_min * 60 not in (asset.get("expiration_sizes_seconds") or []):
                rejections["Required expiry unavailable"] += 1
                continue

            closed_1m = _closed_indicator_candles(asset_id)
            if len(closed_1m) < 260:
                rejections["Insufficient closed candle history"] += 1
                logger.warning(
                    "Skipping %s: confluence requires 260 closed 1-minute candles; received %d.",
                    pair,
                    len(closed_1m),
                )
                continue

            series = validated_candles.get(60) or SHARED_CANDLE_CACHE.get(asset_id, 60)
            if signal_only:
                series = candle_snapshot[asset_id][60][1]
            observed_ts = time.time() if diagnostic else min(time.time(), entry_ts)
            ema_result = own_signals.ema_confirmation(series, direction, observed_ts=observed_ts)
            db_manager.record_ema_check(slot_ts, pair, direction, ema_result, observed_ts)
            if not ema_result["passed"]:
                rejections[ema_result["reason"]] += 1
                continue

            side = 1 if direction == "BUY" else -1
            votes, reasons = confluence.votes(closed_1m, side)
            agree_count, against_count = confluence.summary(votes)
            blocked_checks = [
                name
                for name in ("RSIdiv", "OrderBlock")
                if votes.get(name, 0) == -1
            ]

            if blocked_checks:
                rejections["Mandatory check failed: " + " and ".join(blocked_checks)] += 1
                if not signal_only:
                    db_manager.record_conf_candidate(day, hm, pair, direction, votes, taken=0)
                SIGNAL_BUS.publish(
                    {
                        "type": "skipped",
                        "pair": pair,
                        "direction": direction,
                        "slot_ts": slot_ts,
                        "failed": blocked_checks,
                    }
                )
                continue

            score = int(scored.get("score", 0))
            passing.append(
                {
                    "pair": pair,
                    "asset": asset,
                    "direction": direction,
                    "expiry_min": expiry_min,
                    "score": score,
                    "move_atr": float(scored.get("move_atr", 0.0)),
                    "checks": checks,
                    "ema_confirmation": ema_result,
                    "votes": votes,
                    "reasons": reasons,
                    "agree": agree_count,
                    "against": against_count,
                    "candles_1m": [
                        {"ts": candle.t0, "open": candle.o, "high": candle.h,
                         "low": candle.l, "close": candle.c}
                        for candle in closed_1m[-32:]
                    ],
                }
            )
        except Exception as exc:
            if market_ready:
                strategy_errors += 1
            if candidate_detected:
                rejections["Evaluation interrupted"] += 1
            logger.warning("Skipping %s after failed market evaluation (%s).", pair, type(exc).__name__)

    if raise_on_broker_failure and not signal_only and (market_evaluations or not eligible_assets):
        db_manager.record_training_scan_metrics(slot_ts, detected, len(passing), dict(rejections))

    if not passing:
        if signal_only and strategy_errors:
            raise RuntimeError("A strategy evaluation was interrupted.")
        if signal_only and not market_evaluations:
            raise SignalMarketUnavailable("No asset had usable closed candles for strategy evaluation.")
        if raise_on_broker_failure and eligible_assets and not market_evaluations:
            raise RuntimeError("No asset had usable candle data for the strategy.")
        if not signal_only:
            _publish_no_signal(slot_ts, "No pair passed strategy, verification, and quality checks.")
        return None

    passing.sort(
        key=lambda item: (
            item["score"],
            item["agree"] - item["against"],
            item["agree"],
            item["move_atr"],
        ),
        reverse=True,
    )
    winner = passing[0]

    for candidate in (() if signal_only else passing):
        db_manager.record_conf_candidate(
            day,
            hm,
            candidate["pair"],
            candidate["direction"],
            candidate["votes"],
            taken=int(candidate is winner),
        )

    if not signal_only:
        db_manager.record_gen_slot(
            day, hm, winner["pair"], winner["direction"], score=winner["score"], move_atr=winner["move_atr"],
        )

    pair_id = "".join(character for character in winner["pair"] if character.isalnum())
    signal_id = f"{slot_wat.strftime('%Y-%m-%dT%H:%M')}-{pair_id}"
    if signal_only:
        signal_id = f"analysis-{signal_id}"
    expiry_seconds = winner["expiry_min"] * 60
    event: Dict[str, Any] = {
        "type": "signal",
        "id": signal_id,
        "pair": winner["pair"],
        "asset_id": winner["asset"]["asset_id"],
        "direction": winner["direction"],
        "expiry_min": winner["expiry_min"],
        "slot_ts": slot_ts,
        "entry_ts": entry_ts,
        "martingale_ts": [entry_ts + expiry_seconds, entry_ts + 2 * expiry_seconds],
        "score": winner["score"],
        "checks": winner["checks"],
        "ema_confirmation": winner["ema_confirmation"],
        "candles_1m": winner["candles_1m"],
        "quality": {
            "agree": winner["agree"],
            "against": winner["against"],
            "votes": winner["votes"],
            "reasons": winner["reasons"],
        },
        "paper": os.getenv("PAPER", "1").strip() != "0",
    }
    if signal_only:
        event.update(
            paper=True, signal_only=True, generated_ts=int(time.time()), timeframes=[1, 5, 15],
            asset_name=winner["asset"].get("name") or winner["pair"],
        )
        if diagnostic:
            event["diagnostic"] = True
            return event
        db_manager.record_signal_event(event, signal_only_slot=slot_ts)
        SIGNAL_BUS.publish(event)
        return event
    if stake_plan is not None:
        event["stake_plan"] = list(stake_plan)
    if event["paper"]:
        db_manager.record_forward_test(day, signal_id, n=1)

    db_manager.record_signal_event(event)
    SIGNAL_BUS.publish(event)
    return event
