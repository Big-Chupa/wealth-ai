from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
import uuid
from typing import Any, Callable, Dict, List, Optional, Set

logger = logging.getLogger(__name__)


class SignalEventBus:
    """Thread-safe event fan-out for asynchronous dashboard and Telegram consumers."""

    def __init__(self, history_limit: int = 250):
        if history_limit <= 0:
            raise ValueError("history_limit must be positive.")
        self._subscribers: Set[asyncio.Queue[str]] = set()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._telegram_callbacks: List[Callable[[Dict[str, Any]], None]] = []
        self._recent_events: List[Dict[str, Any]] = []
        self._history_limit = history_limit
        self._lock = threading.Lock()

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        with self._lock:
            self._loop = loop

    def register_telegram_listener(
        self, callback: Callable[[Dict[str, Any]], None]
    ) -> None:
        with self._lock:
            self._telegram_callbacks.append(callback)

    def subscribe(self) -> asyncio.Queue[str]:
        queue: asyncio.Queue[str] = asyncio.Queue(maxsize=200)
        with self._lock:
            self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[str]) -> None:
        with self._lock:
            self._subscribers.discard(queue)

    def publish(self, msg: Dict[str, Any]) -> Dict[str, Any]:
        event = dict(msg)
        event.setdefault("event_id", str(uuid.uuid4()))
        event.setdefault("server_ts", int(time.time()))

        with self._lock:
            if event.get("type") != "heartbeat":
                self._recent_events.append(event)
                self._recent_events = self._recent_events[-self._history_limit :]
            subscribers = list(self._subscribers)
            callbacks = list(self._telegram_callbacks)
            loop = self._loop

        payload = json.dumps(event, default=str)
        if loop is not None and loop.is_running():
            for queue in subscribers:
                loop.call_soon_threadsafe(self._safe_put, queue, payload)

        if event.get("type") != "heartbeat":
            for callback in callbacks:
                threading.Thread(
                    target=self._run_callback,
                    args=(callback, event),
                    daemon=True,
                ).start()

        return event

    @staticmethod
    def _safe_put(queue: asyncio.Queue[str], payload: str) -> None:
        try:
            queue.put_nowait(payload)
        except asyncio.QueueFull:
            logger.warning("Dropping an event for a full SSE subscriber queue.")

    @staticmethod
    def _run_callback(
        callback: Callable[[Dict[str, Any]], None], event: Dict[str, Any]
    ) -> None:
        try:
            callback(event)
        except Exception:
            logger.exception("Event listener failed for event type %s.", event.get("type"))

    def get_recent_events(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(event) for event in self._recent_events]


SIGNAL_BUS = SignalEventBus()
