"""Late-callback dispatcher with generation fencing and a bounded queue."""
from __future__ import annotations

import threading
from collections import deque
from typing import Callable, Deque, Optional, Tuple

from .registry import CancellationRegistry


class CallbackDispatcher:
    """Delivers callbacks only if their (request, generation) is still valid.

    Late callbacks from a crashed-and-restarted worker, duplicate cancels and
    recovery replays all arrive here tagged with a stale generation and are
    dropped, so they can never cause double-writes or new side effects.
    """

    def __init__(self, registry: CancellationRegistry, max_queue: int = 2048) -> None:
        self._registry = registry
        self._queue: Deque[Tuple[str, int, Callable[[], None]]] = deque()
        self._lock = threading.Lock()
        self._max_queue = max_queue
        self.delivered = 0
        self.dropped_stale = 0
        self.dropped_overflow = 0

    def submit(self, request_id: str, generation: int, fn: Callable[[], None]) -> bool:
        with self._lock:
            if len(self._queue) >= self._max_queue:
                self.dropped_overflow += 1
                return False
            self._queue.append((request_id, generation, fn))
            return True

    def drain(self, limit: Optional[int] = None) -> Tuple[int, int]:
        """Deliver queued callbacks.  Returns (delivered, dropped_stale)."""
        delivered = dropped = 0
        while limit is None or delivered + dropped < limit:
            with self._lock:
                if not self._queue:
                    break
                request_id, generation, fn = self._queue.popleft()
            if not self._registry.is_current(request_id, generation):
                with self._lock:
                    self.dropped_stale += 1
                dropped += 1
                continue
            fn()
            with self._lock:
                self.delivered += 1
            delivered += 1
        return delivered, dropped

    @property
    def queued(self) -> int:
        with self._lock:
            return len(self._queue)
