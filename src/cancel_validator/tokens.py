"""Cancellation tokens and fencing primitives."""
from __future__ import annotations

import threading
import time
from typing import Callable, List, Optional


class CancelledError(Exception):
    """Raised when work observes its token has been cancelled."""


class StaleGenerationError(Exception):
    """Raised when a stale execution generation tries to commit or side-effect."""


class OverCapacityError(Exception):
    """Raised when a bounded structure is full and would exceed its memory cap."""


class CancelToken:
    """Idempotent, bounded-callback cancellation token.

    cancel() is non-blocking and safe to call any number of times from any
    thread.  Callbacks must be lightweight flag-flips; heavy cleanup is
    scheduled on a dedicated executor by the supervisor.
    """

    MAX_CALLBACKS = 64

    __slots__ = ("_event", "_lock", "_callbacks", "reason", "cancelled_at")

    def __init__(self) -> None:
        self._event = threading.Event()
        self._lock = threading.Lock()
        self._callbacks: List[Callable[["CancelToken"], None]] = []
        self.reason: Optional[str] = None
        self.cancelled_at: Optional[float] = None

    @property
    def cancelled(self) -> bool:
        return self._event.is_set()

    def cancel(self, reason: str = "cancelled") -> bool:
        """Flip the token.  Returns True only for the first (effective) cancel."""
        with self._lock:
            if self._event.is_set():
                return False
            self.reason = reason
            self.cancelled_at = time.monotonic()
            self._event.set()
            callbacks = list(self._callbacks)
            self._callbacks.clear()
        for cb in callbacks:
            try:
                cb(self)
            except Exception:
                pass
        return True

    def add_callback(self, cb: Callable[["CancelToken"], None]) -> None:
        """Register a cancellation callback (bounded).

        If the token is already cancelled the callback runs inline so late
        registrants cannot leak.
        """
        with self._lock:
            if not self._event.is_set():
                if len(self._callbacks) >= self.MAX_CALLBACKS:
                    raise OverCapacityError("cancel token callback bound exceeded")
                self._callbacks.append(cb)
                return
        cb(self)

    def throw_if_cancelled(self) -> None:
        if self._event.is_set():
            raise CancelledError(self.reason or "cancelled")

    def wait(self, timeout: Optional[float] = None) -> bool:
        return self._event.wait(timeout)
