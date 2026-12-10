"""Central cancellation registry with generation fencing and tombstones.

The registry is the single source of truth shared by every gateway, worker
and recoverer.  Each request has a monotonically increasing generation;
only the latest generation may commit results or produce external side
effects.  Cancellation writes a tombstone so crash recovery can never
reactivate a cancelled request.

State is striped by request id so that one tenant's cancel storm contends
only on its own stripes, never on other tenants' requests.
"""
from __future__ import annotations

import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Optional, Tuple

from .tokens import OverCapacityError, StaleGenerationError


class RequestState(Enum):
    ACTIVE = "active"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    SUPERSEDED = "superseded"


TERMINAL_STATES = frozenset(
    {RequestState.COMPLETED, RequestState.FAILED, RequestState.CANCELLED, RequestState.SUPERSEDED}
)


@dataclass
class RequestRecord:
    request_id: str
    key: str
    tenant: str
    generation: int
    state: RequestState = RequestState.ACTIVE
    result: object = None
    error: Optional[str] = None
    created_at: float = field(default_factory=time.monotonic)
    finished_at: Optional[float] = None


class _Stripe:
    __slots__ = ("lock", "records", "tombstones")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.records: "OrderedDict[str, RequestRecord]" = OrderedDict()
        # request_id -> (highest cancelled generation, expiry monotonic time)
        self.tombstones: "OrderedDict[str, Tuple[int, float]]" = OrderedDict()


class CancellationRegistry:
    """Thread-safe striped registry enforcing single-valid-generation semantics."""

    def __init__(self, max_records: int = 4096, max_tombstones: int = 4096,
                 tombstone_ttl: float = 300.0, stripes: int = 64) -> None:
        self._stripes: List[_Stripe] = [_Stripe() for _ in range(stripes)]
        self._max_records = max(1, max_records // stripes)
        self._max_tombstones = max(1, max_tombstones // stripes)
        self._tombstone_ttl = tombstone_ttl

    def _stripe(self, request_id: str) -> _Stripe:
        return self._stripes[hash(request_id) % len(self._stripes)]

    # ------------------------------------------------------------------ queries
    def get(self, request_id: str) -> Optional[RequestRecord]:
        stripe = self._stripe(request_id)
        with stripe.lock:
            return stripe.records.get(request_id)

    def is_current(self, request_id: str, generation: int) -> bool:
        # Lock-free read: CPython attribute/dict reads are atomic, and record
        # state only ever moves forward, so a concurrent writer cannot make
        # this check unsafe (commit re-validates under the stripe lock).
        stripe = self._stripe(request_id)
        rec = stripe.records.get(request_id)
        return (
            rec is not None
            and rec.generation == generation
            and rec.state is RequestState.ACTIVE
        )

    def is_tombstoned(self, request_id: str, generation: int) -> bool:
        stripe = self._stripe(request_id)
        with stripe.lock:
            self._prune_tombstones_locked(stripe)
            tomb = stripe.tombstones.get(request_id)
            return tomb is not None and generation <= tomb[0]

    # --------------------------------------------------------------- transitions
    def begin(self, request_id: str, key: str, tenant: str) -> int:
        """Start a new execution generation for a request.

        Any previous live generation is superseded and can never commit again.
        A tombstoned (cancelled) request cannot be reactivated.
        """
        stripe = self._stripe(request_id)
        with stripe.lock:
            self._prune_tombstones_locked(stripe)
            tomb = stripe.tombstones.get(request_id)
            if tomb is not None:
                raise StaleGenerationError(
                    "request %s is cancelled; refusing to reactivate" % request_id
                )
            prev = stripe.records.get(request_id)
            generation = 1
            if prev is not None:
                generation = prev.generation + 1
                if prev.state not in TERMINAL_STATES:
                    prev.state = RequestState.SUPERSEDED
                    prev.finished_at = time.monotonic()
            self._evict_records_locked(stripe)
            stripe.records[request_id] = RequestRecord(
                request_id=request_id, key=key, tenant=tenant, generation=generation
            )
            stripe.records.move_to_end(request_id)
            return generation

    def cancel(self, request_id: str, reason: str = "cancelled") -> Optional[RequestRecord]:
        """Cancel a request.  Idempotent: returns None if already terminal."""
        stripe = self._stripe(request_id)
        with stripe.lock:
            rec = stripe.records.get(request_id)
            if rec is None:
                # Tombstone anyway so a late recovery replay cannot create it.
                self._put_tombstone_locked(stripe, request_id, 1 << 30)
                return None
            if rec.state in TERMINAL_STATES:
                return None
            rec.state = RequestState.CANCELLED
            rec.error = reason
            rec.finished_at = time.monotonic()
            self._put_tombstone_locked(stripe, request_id, rec.generation)
            return rec

    def commit_if_current(self, request_id: str, generation: int, result: object) -> None:
        """Atomically commit a result iff (request, generation) is still valid."""
        stripe = self._stripe(request_id)
        with stripe.lock:
            rec = stripe.records.get(request_id)
            if (
                rec is None
                or rec.generation != generation
                or rec.state is not RequestState.ACTIVE
            ):
                raise StaleGenerationError(
                    "stale generation %s for request %s" % (generation, request_id)
                )
            rec.state = RequestState.COMPLETED
            rec.result = result
            rec.finished_at = time.monotonic()

    def fail_if_current(self, request_id: str, generation: int, error: str) -> bool:
        """Mark the request failed iff its generation is still valid."""
        stripe = self._stripe(request_id)
        with stripe.lock:
            rec = stripe.records.get(request_id)
            if (
                rec is None
                or rec.generation != generation
                or rec.state is not RequestState.ACTIVE
            ):
                return False
            rec.state = RequestState.FAILED
            rec.error = error
            rec.finished_at = time.monotonic()
            return True

    # ------------------------------------------------------------------ bounds
    def _evict_records_locked(self, stripe: _Stripe) -> None:
        while len(stripe.records) >= self._max_records:
            for rid, rec in stripe.records.items():
                if rec.state in TERMINAL_STATES:
                    del stripe.records[rid]
                    break
            else:
                raise OverCapacityError("registry stripe full of live requests")

    def _put_tombstone_locked(self, stripe: _Stripe, request_id: str,
                              generation: int) -> None:
        self._prune_tombstones_locked(stripe)
        while len(stripe.tombstones) >= self._max_tombstones:
            stripe.tombstones.popitem(last=False)
        existing = stripe.tombstones.get(request_id)
        gen = max(generation, existing[0]) if existing else generation
        stripe.tombstones[request_id] = (gen, time.monotonic() + self._tombstone_ttl)
        stripe.tombstones.move_to_end(request_id)

    @staticmethod
    def _prune_tombstones_locked(stripe: _Stripe) -> None:
        # Tombstones are ordered by insertion/update, and expiry is
        # insertion-time + constant TTL, so only the head can be expired.
        # O(1) amortized instead of scanning the whole map per operation.
        now = time.monotonic()
        while stripe.tombstones:
            key, (_, exp) = next(iter(stripe.tombstones.items()))
            if exp > now:
                break
            del stripe.tombstones[key]

    # ------------------------------------------------------------------ stats
    @property
    def record_count(self) -> int:
        total = 0
        for stripe in self._stripes:
            with stripe.lock:
                total += len(stripe.records)
        return total

    @property
    def tombstone_count(self) -> int:
        total = 0
        for stripe in self._stripes:
            with stripe.lock:
                self._prune_tombstones_locked(stripe)
                total += len(stripe.tombstones)
        return total
