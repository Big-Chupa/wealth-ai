from __future__ import annotations

import logging
import math
import os
import re
import socket
import threading
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Sequence, Tuple

import ntplib

WAT_TZ = timezone(timedelta(hours=1), name="WAT")
LEAD_SEC = 75
DEFAULT_NTP_SERVER = "time.windows.com"
DEFAULT_NTP_FALLBACK_SERVERS = ("pool.ntp.org",)
DEFAULT_NTP_TIMEOUT_SEC = 3.0
DEFAULT_NTP_RETRIES = 1
MAX_NTP_RETRIES = 2
MAX_NTP_TIMEOUT_SEC = 10.0

logger = logging.getLogger(__name__)
_diagnostics_lock = threading.Lock()
_last_check: Dict[str, object] = {
    "ok": False,
    "source": None,
    "offset_sec": None,
    "stratum": None,
    "error": "NTP check has not run.",
    "attempts": [],
}
_HOST_PATTERN = re.compile(r"^[A-Za-z0-9._:-]+$")


def get_last_ntp_check() -> Dict[str, object]:
    """Return sanitized diagnostics for the most recent check."""
    with _diagnostics_lock:
        return {
            **_last_check,
            "attempts": [dict(item) for item in _last_check["attempts"]],
        }


def _configured_sources(
    ntp_server: Optional[str], fallback_servers: Optional[Sequence[str]]
) -> List[str]:
    primary = ntp_server if ntp_server is not None else os.getenv(
        "NTP_SERVER", DEFAULT_NTP_SERVER
    )
    fallback = (
        list(fallback_servers)
        if fallback_servers is not None
        else os.getenv(
            "NTP_FALLBACK_SERVERS",
            ",".join(DEFAULT_NTP_FALLBACK_SERVERS),
        ).split(",")
    )
    sources: List[str] = []
    for candidate in [primary, *fallback]:
        host = str(candidate).strip().rstrip(".").lower()
        if not host or not _HOST_PATTERN.fullmatch(host):
            raise ValueError("NTP server configuration contains an invalid hostname.")
        if host not in sources:
            sources.append(host)
    if not sources:
        raise ValueError("No NTP servers are configured.")
    return sources


def _positive_float_env(name: str, default: float, maximum: float) -> float:
    raw = os.getenv(name)
    try:
        value = default if raw is None else float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number.") from exc
    if not math.isfinite(value) or value <= 0 or value > maximum:
        raise ValueError(f"{name} must be greater than 0 and at most {maximum:g}.")
    return value


def _retry_count(value: Optional[int]) -> int:
    raw = os.getenv("NTP_RETRIES") if value is None else str(value)
    try:
        retries = DEFAULT_NTP_RETRIES if raw is None else int(raw)
    except ValueError as exc:
        raise ValueError("NTP_RETRIES must be 1 or 2.") from exc
    if retries < 1 or retries > MAX_NTP_RETRIES:
        raise ValueError("NTP_RETRIES must be 1 or 2.")
    return retries


def _validate_response(response: object, max_drift_sec: float) -> Tuple[float, int]:
    try:
        leap = int(getattr(response, "leap"))
        version = int(getattr(response, "version"))
        mode = int(getattr(response, "mode"))
        stratum = int(getattr(response, "stratum"))
        timestamps = [
            float(getattr(response, field))
            for field in (
                "orig_timestamp",
                "recv_timestamp",
                "tx_timestamp",
                "dest_timestamp",
            )
        ]
        offset = float(getattr(response, "offset"))
    except (AttributeError, TypeError, ValueError, OverflowError) as exc:
        raise ValueError("NTP response is missing or has malformed fields.") from exc

    if leap == 3:
        raise ValueError("NTP server reports an unsynchronized clock.")
    if leap not in (0, 1, 2):
        raise ValueError("NTP response has an invalid leap indicator.")
    if version not in (3, 4):
        raise ValueError("NTP response has an unsupported protocol version.")
    if mode != 4:
        raise ValueError("NTP response is not from a server.")
    if stratum < 1 or stratum > 15:
        raise ValueError(f"NTP response has invalid or unsynchronized stratum {stratum}.")
    if any(not math.isfinite(timestamp) or timestamp <= 0 for timestamp in timestamps):
        raise ValueError("NTP response contains missing or invalid timestamps.")
    if not math.isfinite(offset):
        raise ValueError("NTP response contains an invalid clock offset.")
    if abs(offset) > max_drift_sec:
        raise ValueError(
            f"NTP clock offset exceeds the {max_drift_sec:g}-second limit."
        )
    return abs(offset), stratum


def _set_last_check(diagnostics: Dict[str, object]) -> None:
    with _diagnostics_lock:
        _last_check.clear()
        _last_check.update(diagnostics)


def check_ntp_drift(
    ntp_server: Optional[str] = None,
    max_drift_sec: float = 1.0,
    *,
    fallback_servers: Optional[Sequence[str]] = None,
    retries: Optional[int] = None,
    timeout: Optional[float] = None,
) -> Tuple[bool, float]:
    """Check trusted NTP sources, preserving the legacy (ok, absolute_offset) return."""
    attempts: List[Dict[str, object]] = []
    try:
        if (
            not isinstance(max_drift_sec, (int, float))
            or not math.isfinite(float(max_drift_sec))
            or max_drift_sec <= 0
            or max_drift_sec > 1.0
        ):
            raise ValueError("NTP drift tolerance must be greater than 0 and at most 1 second.")
        sources = _configured_sources(ntp_server, fallback_servers)
        retry_count = _retry_count(retries)
        timeout_sec = (
            _positive_float_env("NTP_TIMEOUT_SEC", DEFAULT_NTP_TIMEOUT_SEC, MAX_NTP_TIMEOUT_SEC)
            if timeout is None
            else float(timeout)
        )
        if not math.isfinite(timeout_sec) or timeout_sec <= 0 or timeout_sec > MAX_NTP_TIMEOUT_SEC:
            raise ValueError("NTP timeout must be greater than 0 and at most 10 seconds.")
    except (TypeError, ValueError) as exc:
        message = str(exc)
        _set_last_check(
            {
                "ok": False,
                "source": None,
                "offset_sec": None,
                "stratum": None,
                "error": message,
                "attempts": attempts,
            }
        )
        return False, -1.0

    for source in sources:
        for attempt_number in range(1, retry_count + 1):
            try:
                socket.getaddrinfo(source, 123, type=socket.SOCK_DGRAM)
            except socket.gaierror as exc:
                error = f"DNS lookup failed for {source} ({exc.__class__.__name__})."
                attempts.append(
                    {"source": source, "attempt": attempt_number, "error": error}
                )
                break
            except OSError as exc:
                error = f"NTP network error for {source} ({exc.__class__.__name__})."
                attempts.append(
                    {"source": source, "attempt": attempt_number, "error": error}
                )
                continue

            try:
                response = ntplib.NTPClient().request(
                    source, version=3, timeout=timeout_sec
                )
                offset, stratum = _validate_response(response, float(max_drift_sec))
            except (ntplib.NTPException, OSError, TypeError, ValueError, OverflowError) as exc:
                if isinstance(exc, socket.gaierror):
                    error = f"DNS lookup failed for {source} ({exc.__class__.__name__})."
                elif isinstance(exc, (socket.timeout, TimeoutError)):
                    error = f"NTP request timed out for {source}."
                elif isinstance(exc, ntplib.NTPException) and any(
                    marker in str(exc).lower()
                    for marker in ("no response", "timed out", "timeout")
                ):
                    error = f"NTP request timed out for {source}."
                else:
                    error = f"NTP response rejected for {source}: {exc}"
                attempts.append(
                    {"source": source, "attempt": attempt_number, "error": error}
                )
                continue

            diagnostics: Dict[str, object] = {
                "ok": True,
                "source": source,
                "offset_sec": offset,
                "stratum": stratum,
                "error": None,
                "attempts": attempts
                + [{"source": source, "attempt": attempt_number, "error": None}],
            }
            _set_last_check(diagnostics)
            logger.info(
                "NTP synchronized using %s (absolute offset %.6fs, stratum %d).",
                source,
                offset,
                stratum,
            )
            return True, offset

    errors = [str(item["error"]) for item in attempts]
    error_summary = errors[-1] if errors else "No NTP sources were attempted."
    _set_last_check(
        {
            "ok": False,
            "source": None,
            "offset_sec": None,
            "stratum": None,
            "error": error_summary,
            "attempts": attempts,
        }
    )
    logger.warning("NTP verification failed: %s", error_summary)
    return False, -1.0


def get_wat_now(utc_ts: Optional[float] = None) -> datetime:
    current = datetime.now(timezone.utc) if utc_ts is None else datetime.fromtimestamp(
        utc_ts, tz=timezone.utc
    )
    return current.astimezone(WAT_TZ)


def get_session_name(utc_ts: Optional[float] = None) -> Optional[str]:
    hour = get_wat_now(utc_ts).hour
    if 9 <= hour < 12:
        return "Morning"
    if 14 <= hour < 18:
        return "Afternoon"
    if hour >= 21 or hour < 2:
        return "Night"
    return None


def is_night_session(utc_ts: Optional[float] = None) -> bool:
    return get_session_name(utc_ts) == "Night"


def is_valid_slot(slot_utc_ts: int) -> bool:
    wat = get_wat_now(slot_utc_ts)
    return wat.minute % 8 == 2 and get_session_name(slot_utc_ts) is not None


def next_slot_info(utc_ts: Optional[float] = None) -> Dict[str, object]:
    """Find the next 8-minute slot in a configured WAT session."""
    base_ts = int(datetime.now(timezone.utc).timestamp() if utc_ts is None else utc_ts)
    current_minute = base_ts - base_ts % 60

    for offset_min in range(24 * 60):
        slot_ts = current_minute + offset_min * 60
        slot_wat = get_wat_now(slot_ts)
        if slot_wat.minute % 8 != 2 or get_session_name(slot_ts) is None:
            continue

        entry_ts = slot_ts + 60
        if entry_ts <= base_ts:
            continue

        return {
            "session": get_session_name(slot_ts),
            "slot_ts": slot_ts,
            "entry_ts": entry_ts,
            "scan_start_ts": slot_ts - LEAD_SEC,
            "slot_wat": slot_wat.strftime("%H:%M"),
            "entry_wat": get_wat_now(entry_ts).strftime("%H:%M"),
        }

    return {
        "session": None,
        "slot_ts": None,
        "entry_ts": None,
        "scan_start_ts": None,
        "slot_wat": "--:--",
        "entry_wat": "--:--",
    }
