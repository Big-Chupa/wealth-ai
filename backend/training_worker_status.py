"""Thread-safe liveness and error status for the automatic TRAINING worker."""
from __future__ import annotations

import threading
import time
from typing import Callable


class TrainingWorkerHeartbeat:
    IDLE_TIMEOUT_SEC = 15
    BUSY_TIMEOUT_SEC = 300

    def __init__(
        self,
        wall_clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._clock = wall_clock
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._running = False
        self._phase = "stopped"
        self._progress_at = 0.0
        self._started_ts: int | None = None
        self._attempted_ts: int | None = None
        self._successful_ts: int | None = None
        self._error_ts: int | None = None
        self._error: str | None = None
        self._latest_tick_ok: bool | None = None

    def start(self) -> None:
        with self._lock:
            self._running = True
            self._phase = "idle"
            self._progress_at = self._monotonic()
            self._started_ts = int(self._clock())
            self._attempted_ts = self._successful_ts = self._error_ts = None
            self._error = None
            self._latest_tick_ok = None

    def attempt(self) -> None:
        with self._lock:
            self._phase = "idle"
            self._attempted_ts = int(self._clock())
            self._progress_at = self._monotonic()

    def phase(self, phase: str) -> None:
        with self._lock:
            self._phase = phase
            self._progress_at = self._monotonic()

    def succeeded(self) -> None:
        with self._lock:
            self._successful_ts = int(self._clock())
            self._latest_tick_ok = True
            self._phase = "idle"
            self._progress_at = self._monotonic()

    def failed(self, error_code: str) -> None:
        with self._lock:
            # Only internal reason codes belong here. Never store exception messages.
            self._error = error_code
            self._error_ts = int(self._clock())
            self._latest_tick_ok = False
            self._phase = "idle"
            self._progress_at = self._monotonic()

    def stop(self) -> None:
        with self._lock:
            self._running = False
            self._phase = "stopped"

    def snapshot(self, *, enabled: bool) -> dict:
        with self._lock:
            timeout = self.IDLE_TIMEOUT_SEC if self._phase == "idle" else self.BUSY_TIMEOUT_SEC
            age = max(0, int(self._monotonic() - self._progress_at)) if self._running else None
            if not self._running:
                status = "stopped" if enabled else "disabled"
            elif age is not None and age >= timeout:
                status = "stale"
            elif self._successful_ts is None and self._latest_tick_ok is None:
                status = "starting"
            else:
                status = "running"
            return {
                "status": status,
                "healthy": status == "running" and self._latest_tick_ok is True,
                "phase": self._phase,
                "started_ts": self._started_ts,
                "last_attempted_tick_ts": self._attempted_ts,
                "last_successful_tick_ts": self._successful_ts,
                "last_error": self._error,
                "last_error_ts": self._error_ts,
                "progress_age_seconds": age,
                "stale_after_seconds": timeout,
            }


TRAINING_WORKER_HEARTBEAT = TrainingWorkerHeartbeat()
