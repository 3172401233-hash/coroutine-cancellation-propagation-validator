"""Bounded recovery journal and crash recoverer.

The journal survives worker crashes (it lives outside the worker).  Every
dispatch, terminal transition and cancellation is recorded.  On recovery,
only entries that are still ACTIVE *and* not tombstoned are re-dispatched,
exactly once, so cancelled work is never reactivated and replays never
duplicate dispatches.  The journal is striped by request id so a cancel
storm does not contend with other tenants' bookkeeping.
"""
from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import dataclass
from enum import Enum
from typing import List, Tuple


class JournalState(Enum):
    ACTIVE = "active"
    TERMINAL = "terminal"
    CANCELLED = "cancelled"
    RECOVERED = "recovered"


@dataclass
class JournalEntry:
    request_id: str
    key: str
    tenant: str
    generation: int
    payload: object = None
    state: JournalState = JournalState.ACTIVE


class _Stripe:
    __slots__ = ("lock", "entries")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.entries: "OrderedDict[Tuple[str, int], JournalEntry]" = OrderedDict()


class RecoveryJournal:
    """Bounded striped journal; oldest non-active entries are evicted first."""

    def __init__(self, max_entries: int = 4096, stripes: int = 64) -> None:
        self._stripes: List[_Stripe] = [_Stripe() for _ in range(stripes)]
        self._max_entries = max(1, max_entries // stripes)

    def _stripe(self, request_id: str) -> _Stripe:
        return self._stripes[hash(request_id) % len(self._stripes)]

    def record_dispatched(self, request_id: str, key: str, tenant: str,
                          generation: int, payload: object = None) -> None:
        stripe = self._stripe(request_id)
        with stripe.lock:
            self._evict_locked(stripe)
            entry = JournalEntry(request_id, key, tenant, generation, payload)
            stripe.entries[(request_id, generation)] = entry
            stripe.entries.move_to_end((request_id, generation))

    def _transition(self, request_id: str, generation: int,
                    target: JournalState) -> None:
        stripe = self._stripe(request_id)
        with stripe.lock:
            entry = stripe.entries.get((request_id, generation))
            if entry is not None and entry.state is JournalState.ACTIVE:
                entry.state = target

    def record_terminal(self, request_id: str, generation: int) -> None:
        self._transition(request_id, generation, JournalState.TERMINAL)

    def record_cancelled(self, request_id: str, generation: int) -> None:
        self._transition(request_id, generation, JournalState.CANCELLED)

    def mark_recovered(self, request_id: str, generation: int) -> None:
        self._transition(request_id, generation, JournalState.RECOVERED)

    def recoverable(self) -> List[JournalEntry]:
        out: List[JournalEntry] = []
        for stripe in self._stripes:
            with stripe.lock:
                out.extend(e for e in stripe.entries.values()
                           if e.state is JournalState.ACTIVE)
        return out

    def _evict_locked(self, stripe: _Stripe) -> None:
        while len(stripe.entries) >= self._max_entries:
            for ident, entry in stripe.entries.items():
                if entry.state is not JournalState.ACTIVE:
                    del stripe.entries[ident]
                    break
            else:
                stripe.entries.popitem(last=False)

    @property
    def size(self) -> int:
        total = 0
        for stripe in self._stripes:
            with stripe.lock:
                total += len(stripe.entries)
        return total


class Recoverer:
    """Re-dispatches lost work after a worker crash.  Idempotent."""

    def __init__(self, journal: RecoveryJournal, registry, gateway) -> None:
        self._journal = journal
        self._registry = registry
        self._gateway = gateway
        self.recovered = 0
        self.skipped_cancelled = 0

    def recover(self) -> Tuple[int, int]:
        """Returns (re_dispatched, skipped_cancelled)."""
        for entry in self._journal.recoverable():
            if self._registry.is_tombstoned(entry.request_id, entry.generation):
                self._journal.record_cancelled(entry.request_id, entry.generation)
                self.skipped_cancelled += 1
                continue
            # Mark first so a crash/replay here cannot double-dispatch.
            self._journal.mark_recovered(entry.request_id, entry.generation)
            self._gateway.redispatch(entry.request_id, entry.key, entry.tenant,
                                     entry.payload)
            self.recovered += 1
        return self.recovered, self.skipped_cancelled
