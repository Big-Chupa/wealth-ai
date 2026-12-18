from __future__ import annotations

import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

Candle = Tuple[int, float, float, float, float]
_RETRYABLE_READ_TOOLS = {
    "get_candles",
    "get_trade_history",
    "list_assets",
    "list_balances",
}


class TokenBucketRateLimiter:
    """Keep MCP traffic below the 60-calls/minute service limit."""

    def __init__(self, max_calls_per_minute: int = 58, burst_capacity: int = 2):
        if max_calls_per_minute <= 0 or max_calls_per_minute > 60:
            raise ValueError("max_calls_per_minute must be between 1 and 60.")
        if burst_capacity <= 0 or burst_capacity >= max_calls_per_minute:
            raise ValueError("burst_capacity must be positive and below the call limit.")

        self.capacity = float(burst_capacity)
        self.tokens = float(burst_capacity)
        self.refill_rate = float(max_calls_per_minute) / 60.0
        self.last_refill = time.monotonic()
        self._lock = threading.Lock()

    def acquire(self, timeout: float = 15.0) -> bool:
        deadline = time.monotonic() + timeout
        while True:
            with self._lock:
                now = time.monotonic()
                elapsed = now - self.last_refill
                self.tokens = min(self.capacity, self.tokens + elapsed * self.refill_rate)
                self.last_refill = now

                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return True

                wait_seconds = (1.0 - self.tokens) / self.refill_rate

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(wait_seconds, remaining, 0.1))


class CandleCache:
    """Thread-safe cache of up to 300 closed UTC candles per asset/timeframe."""

    def __init__(self, max_candles: int = 300):
        if max_candles <= 0:
            raise ValueError("max_candles must be positive.")
        self.max_candles = max_candles
        self._store: Dict[Tuple[str, int], List[Candle]] = {}
        self._lock = threading.Lock()

    @staticmethod
    def _to_epoch(value: Any) -> int:
        if isinstance(value, (int, float)):
            timestamp = float(value)
        elif isinstance(value, str):
            try:
                timestamp = float(value)
            except ValueError:
                normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
                parsed = datetime.fromisoformat(normalized)
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                timestamp = parsed.timestamp()
        else:
            raise ValueError("Candle timestamp has an unsupported type.")

        if timestamp > 1_000_000_000_000:
            timestamp /= 1000.0
        return int(timestamp)

    @classmethod
    def sanitize_closed(
        cls, raw_candles: List[Any], size_seconds: int, now_ts: Optional[float] = None,
        *, verify_integrity: bool = False,
    ) -> List[Candle]:
        if size_seconds <= 0:
            raise ValueError("size_seconds must be positive.")
        now = time.time() if now_ts is None else float(now_ts)
        cleaned: Dict[int, Candle] = {}

        for row in raw_candles:
            try:
                if isinstance(row, dict):
                    raw_time = row.get("from", row.get("t", row.get("timestamp")))
                    candle = (
                        cls._to_epoch(raw_time),
                        float(row["open"]),
                        float(row.get("high", row.get("max"))),
                        float(row.get("low", row.get("min"))),
                        float(row["close"]),
                    )
                elif isinstance(row, (list, tuple)) and len(row) >= 5:
                    candle = (
                        cls._to_epoch(row[0]),
                        float(row[1]),
                        float(row[2]),
                        float(row[3]),
                        float(row[4]),
                    )
                else:
                    continue
            except (KeyError, TypeError, ValueError, OverflowError):
                continue

            if candle[0] <= 0 or candle[0] + size_seconds > now:
                continue
            if verify_integrity and isinstance(row, dict) and "to" in row:
                if cls._to_epoch(row["to"]) != candle[0] + size_seconds:
                    raise ValueError("A closed candle has an inconsistent close timestamp.")
            if verify_integrity and candle[0] in cleaned and cleaned[candle[0]] != candle:
                raise ValueError("Conflicting candles share the same open timestamp.")
            cleaned[candle[0]] = candle

        return [cleaned[key] for key in sorted(cleaned)]

    @staticmethod
    def _key(asset_id: Any, size_seconds: int) -> Tuple[str, int]:
        return str(asset_id), int(size_seconds)

    def merge_and_get(
        self, asset_id: Any, size_seconds: int, new_candles: List[Candle]
    ) -> List[Candle]:
        key = self._key(asset_id, size_seconds)
        with self._lock:
            merged = {candle[0]: candle for candle in self._store.get(key, [])}
            merged.update({candle[0]: candle for candle in new_candles})
            result = [merged[timestamp] for timestamp in sorted(merged)][-self.max_candles :]
            self._store[key] = result
            return list(result)

    def get(self, asset_id: Any, size_seconds: int) -> List[Candle]:
        with self._lock:
            return list(self._store.get(self._key(asset_id, size_seconds), []))

    def clear(self) -> None:
        with self._lock:
            self._store.clear()


SHARED_RATE_LIMITER = TokenBucketRateLimiter(max_calls_per_minute=58, burst_capacity=2)
SHARED_CANDLE_CACHE = CandleCache(max_candles=300)


def safe_mcp_call(
    mcp_client: Any,
    tool_name: str,
    args: Optional[Dict[str, Any]] = None,
    retry_delay: float = 2.0,
    *,
    before_order: Optional[Callable[[], None]] = None,
) -> Any:
    """Rate-limit MCP requests; retry reads once, never replay a trade submission."""
    attempts = 2 if tool_name in _RETRYABLE_READ_TOOLS else 1
    for attempt in range(attempts):
        if not SHARED_RATE_LIMITER.acquire(timeout=15.0):
            raise TimeoutError("MCP rate-limit budget was not available within 15 seconds.")
        try:
            if tool_name == "place_trade":
                call_once = getattr(mcp_client, "call_once", None)
                if not callable(call_once):
                    raise RuntimeError(
                        "MCP client lacks a non-retryable order method; "
                        "refusing trade submission."
                    )
                if before_order is not None:
                    before_order()
                return call_once(tool_name, args or {})
            return mcp_client.call(tool_name, args or {})
        except Exception:
            if attempt + 1 == attempts:
                raise
            time.sleep(retry_delay)
    raise RuntimeError("MCP call completed without a result.")


class RateLimitedMCPClient:
    """MCP proxy that shares rate limiting and closed-candle caching across callers."""

    _wealth_ai_rate_limited = True

    def __init__(self, client: Any):
        self._client = client

    @staticmethod
    def _cached_response(asset_id: Any, size_seconds: int, count: int) -> Optional[Dict[str, Any]]:
        candles = SHARED_CANDLE_CACHE.get(asset_id, size_seconds)
        required = min(count, 260) if size_seconds == 60 and count >= 260 else count
        if len(candles) < required:
            return None
        latest_close_ts = candles[-1][0] + size_seconds
        now = time.time()
        if latest_close_ts > now or now - latest_close_ts > size_seconds:
            return None

        def iso_utc(timestamp: int) -> str:
            return datetime.fromtimestamp(timestamp, timezone.utc).isoformat().replace("+00:00", "Z")

        return {
            "candles": [
                {
                    "from": iso_utc(open_ts),
                    "to": iso_utc(open_ts + size_seconds),
                    "open": open_price,
                    "max": high,
                    "min": low,
                    "close": close,
                }
                for open_ts, open_price, high, low, close in candles[-count:]
            ]
        }

    def call(self, tool_name: str, args: Optional[Dict[str, Any]] = None) -> Any:
        call_args = args or {}
        if tool_name == "get_candles":
            asset_id = call_args.get("asset_id")
            size_seconds = int(call_args.get("size", 0))
            count = int(call_args.get("count", 0))
            if asset_id is not None and size_seconds > 0 and count > 0:
                cached = self._cached_response(asset_id, size_seconds, count)
                if cached is not None:
                    return cached

        result = safe_mcp_call(self._client, tool_name, call_args)
        if tool_name == "get_candles":
            asset_id = call_args.get("asset_id")
            size_seconds = int(call_args.get("size", 0))
            rows = result.get("candles", []) if isinstance(result, dict) else result
            if asset_id is not None and size_seconds > 0 and isinstance(rows, list):
                cleaned = SHARED_CANDLE_CACHE.sanitize_closed(rows, size_seconds)
                SHARED_CANDLE_CACHE.merge_and_get(asset_id, size_seconds, cleaned)
        return result


def rate_limited_client(mcp_client: Any) -> RateLimitedMCPClient:
    if getattr(mcp_client, "_wealth_ai_rate_limited", False):
        return mcp_client
    return RateLimitedMCPClient(mcp_client)
