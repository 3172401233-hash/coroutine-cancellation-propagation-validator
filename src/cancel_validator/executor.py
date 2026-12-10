"""Fair, bounded executors.

A single tenant's cancellation storm must not starve other tenants, so
request work runs on a bounded pool with per-tenant in-flight caps, while
cleanup work runs on a small dedicated pool that storms cannot clog.
"""
from __future__ import annotations

import threading
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Callable, Dict, Optional

from .tokens import OverCapacityError


class RejectedError(OverCapacityError):
    """Raised when an executor cannot accept more work (bounded queues)."""


class FairExecutor:
    """Bounded thread pool with per-tenant in-flight caps and bounded backlog."""

    def __init__(self, max_workers: int = 8, tenant_cap: int = 3,
                 max_queue: int = 512, tenant_queue_cap: Optional[int] = None,
                 name: str = "fair") -> None:
        self._pool = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix=name)
        self._tenant_cap = tenant_cap
        self._sems: Dict[str, threading.BoundedSemaphore] = {}
        self._sems_lock = threading.Lock()
        self._queued = 0
        self._tenant_queued: Dict[str, int] = {}
        self._queued_lock = threading.Lock()
        self._max_queue = max_queue
        self._tenant_queue_cap = (
            tenant_queue_cap if tenant_queue_cap is not None
            else max(8, max_queue // 4)
        )
        self._shutdown = False

    def _sem_for(self, tenant: str) -> threading.BoundedSemaphore:
        with self._sems_lock:
            sem = self._sems.get(tenant)
            if sem is None:
                sem = threading.BoundedSemaphore(self._tenant_cap)
                self._sems[tenant] = sem
            return sem

    def submit(self, tenant: str, fn: Callable, *args,
               aborted: Optional[Callable[[], bool]] = None,
               on_abort: Optional[Callable[[], None]] = None, **kwargs) -> Future:
        sem = self._sem_for(tenant)
        if not sem.acquire(blocking=False):
            raise RejectedError("tenant %s in-flight cap reached" % tenant)
        with self._queued_lock:
            if self._shutdown:
                sem.release()
                raise RejectedError("executor shut down")
            if self._queued >= self._max_queue:
                sem.release()
                raise RejectedError("executor queue full")
            if self._tenant_queued.get(tenant, 0) >= self._tenant_queue_cap:
                sem.release()
                raise RejectedError("tenant %s queue cap reached" % tenant)
            self._queued += 1
            self._tenant_queued[tenant] = self._tenant_queued.get(tenant, 0) + 1

        def run():
            try:
                if aborted is not None and aborted():
                    # Cheap skip for work cancelled while queued: never
                    # touches the real payload, keeps storms off the pool.
                    if on_abort is not None:
                        on_abort()
                    return None
                return fn(*args, **kwargs)
            finally:
                sem.release()
                with self._queued_lock:
                    self._queued -= 1
                    self._tenant_queued[tenant] -= 1

        try:
            return self._pool.submit(run)
        except Exception:
            sem.release()
            with self._queued_lock:
                self._queued -= 1
                self._tenant_queued[tenant] -= 1
            raise

    @property
    def queued(self) -> int:
        with self._queued_lock:
            return self._queued

    def shutdown(self, wait: bool = True) -> None:
        with self._queued_lock:
            self._shutdown = True
        self._pool.shutdown(wait=wait)


class CleanupExecutor:
    """Dedicated bounded executor for cleanup so storms never block requests."""

    def __init__(self, workers: int = 2, max_queue: int = 1024) -> None:
        self._pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="cleanup")
        self._sem = threading.BoundedSemaphore(max_queue)

    def submit(self, fn: Callable, *args, **kwargs) -> Future:
        if not self._sem.acquire(blocking=False):
            raise RejectedError("cleanup queue full")

        def run():
            try:
                return fn(*args, **kwargs)
            finally:
                self._sem.release()

        try:
            return self._pool.submit(run)
        except Exception:
            self._sem.release()
            raise

    def shutdown(self, wait: bool = True) -> None:
        self._pool.shutdown(wait=wait)
