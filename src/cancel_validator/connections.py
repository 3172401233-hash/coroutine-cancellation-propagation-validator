"""Shared connection pool with generation-fenced writes and leak-proof release.

The owner index is striped by request id so per-cancel cleanup checks never
contend with other tenants' acquire/release traffic.
"""
from __future__ import annotations

import itertools
import threading
from typing import Dict, List, Optional, Tuple

from .registry import CancellationRegistry
from .tokens import CancelToken, OverCapacityError, StaleGenerationError


class SharedConnection:
    """A shared connection.  Every write is fenced by (request, generation)."""

    __slots__ = ("conn_id", "_registry", "_lock", "_owner", "writes")

    def __init__(self, conn_id: int, registry: CancellationRegistry) -> None:
        self.conn_id = conn_id
        self._registry = registry
        self._lock = threading.Lock()
        self._owner: Optional[Tuple[str, int]] = None
        self.writes = 0  # observable side-effect counter for tests

    def write(self, request_id: str, generation: int, token: CancelToken,
              chunk: bytes) -> None:
        token.throw_if_cancelled()
        with self._lock:
            if self._owner != (request_id, generation):
                raise StaleGenerationError("connection not owned by this generation")
            if not self._registry.is_current(request_id, generation):
                raise StaleGenerationError("stale generation cannot write")
            self.writes += 1

    def _attach(self, request_id: str, generation: int) -> None:
        with self._lock:
            self._owner = (request_id, generation)

    def _detach(self) -> None:
        with self._lock:
            self._owner = None

    @property
    def owner(self) -> Optional[Tuple[str, int]]:
        with self._lock:
            return self._owner


class _OwnerStripe:
    __slots__ = ("lock", "index")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.index: Dict[Tuple[str, int], set] = {}


class ConnectionPool:
    """Bounded pool whose references are owned by (request, generation).

    Cleanup can force-release everything a cancelled generation held,
    idempotently, so late callbacks and crash recovery cannot leak.
    """

    def __init__(self, registry: CancellationRegistry, max_size: int = 32,
                 stripes: int = 32) -> None:
        self._registry = registry
        self._max_size = max_size
        self._lock = threading.Lock()  # guards _idle and _busy
        self._ids = itertools.count(1)
        self._idle: Dict[int, SharedConnection] = {}
        self._busy: Dict[int, SharedConnection] = {}
        self._owner_stripes: List[_OwnerStripe] = [
            _OwnerStripe() for _ in range(stripes)
        ]
        self.total_acquired = 0
        self.total_released = 0

    def _owner_stripe(self, request_id: str) -> _OwnerStripe:
        return self._owner_stripes[hash(request_id) % len(self._owner_stripes)]

    def acquire(self, request_id: str, generation: int) -> SharedConnection:
        if not self._registry.is_current(request_id, generation):
            raise StaleGenerationError("stale generation cannot acquire connections")
        with self._lock:
            if self._idle:
                conn = self._idle.pop(next(iter(self._idle)))
            elif len(self._busy) < self._max_size:
                conn = SharedConnection(next(self._ids), self._registry)
            else:
                raise OverCapacityError("connection pool exhausted")
            self._busy[conn.conn_id] = conn
            self.total_acquired += 1
        stripe = self._owner_stripe(request_id)
        with stripe.lock:
            stripe.index.setdefault((request_id, generation), set()).add(conn.conn_id)
        conn._attach(request_id, generation)
        return conn

    def release(self, conn: SharedConnection) -> None:
        with self._lock:
            self._release_locked(conn)

    def _release_locked(self, conn: SharedConnection) -> None:
        if conn.conn_id not in self._busy:
            return  # idempotent: double release is a no-op
        del self._busy[conn.conn_id]
        owner = conn.owner
        if owner is not None:
            stripe = self._owner_stripe(owner[0])
            with stripe.lock:  # lock order: pool -> stripe, always
                ids = stripe.index.get(owner)
                if ids is not None:
                    ids.discard(conn.conn_id)
                    if not ids:
                        stripe.index.pop(owner, None)
        conn._detach()
        self._idle[conn.conn_id] = conn
        self.total_released += 1

    def force_release_owner(self, request_id: str, generation: int) -> int:
        """Release every connection owned by a (request, generation)."""
        owner = (request_id, generation)
        count = 0
        with self._lock:
            for conn in list(self._busy.values()):
                if conn.owner == owner:
                    self._release_locked(conn)
                    count += 1
        return count

    def has_owner(self, request_id: str, generation: int) -> bool:
        stripe = self._owner_stripe(request_id)
        with stripe.lock:
            return (request_id, generation) in stripe.index

    @property
    def busy_count(self) -> int:
        with self._lock:
            return len(self._busy)

    @property
    def leaked(self) -> int:
        with self._lock:
            return len(self._busy)
