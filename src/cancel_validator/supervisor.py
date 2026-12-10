"""Task supervision: registration, cancellation propagation, terminal tracking.

The task table is striped by request id so a cancel storm in one tenant
contends only on its own stripes.  Propagation is a pure in-memory flag
flip per task (no joins, no waits), keeping cancel P99 in the low
millisecond range.  Terminal tasks are reaped so memory stays bounded.
"""
from __future__ import annotations

import itertools
import threading
import time
from enum import Enum
from typing import Dict, List, Optional, Set

from .tokens import CancelToken, OverCapacityError


class TaskState(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    LOST = "lost"  # worker crashed; recovery may re-dispatch


TERMINAL_TASK_STATES = frozenset(
    {TaskState.SUCCEEDED, TaskState.FAILED, TaskState.CANCELLED, TaskState.LOST}
)


class TaskHandle:
    __slots__ = ("task_id", "request_id", "generation", "name", "state", "token",
                 "created_at", "finished_at")

    def __init__(self, task_id: int, request_id: str, generation: int, name: str) -> None:
        self.task_id = task_id
        self.request_id = request_id
        self.generation = generation
        self.name = name
        self.state = TaskState.PENDING
        self.token = CancelToken()
        self.created_at = time.monotonic()
        self.finished_at: Optional[float] = None


class _Stripe:
    __slots__ = ("lock", "tasks", "by_request", "pending", "conds")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.tasks: Dict[int, TaskHandle] = {}
        self.by_request: Dict[str, Set[int]] = {}
        self.pending: Dict[str, int] = {}
        self.conds: Dict[str, threading.Condition] = {}


class TaskSupervisor:
    """Owns the task table and propagates cancellation to live tasks."""

    def __init__(self, max_tasks: int = 8192, stripes: int = 64) -> None:
        self._stripes: List[_Stripe] = [_Stripe() for _ in range(stripes)]
        self._ids = itertools.count(1)
        self._max_tasks = max(1, max_tasks // stripes)
        self._stats_lock = threading.Lock()
        self.propagation_latencies: List[float] = []
        self.total_cancelled = 0

    def _stripe(self, request_id: str) -> _Stripe:
        return self._stripes[hash(request_id) % len(self._stripes)]

    def register(self, request_id: str, generation: int, name: str) -> TaskHandle:
        stripe = self._stripe(request_id)
        with stripe.lock:
            if len(stripe.tasks) >= self._max_tasks:
                raise OverCapacityError("task table stripe full")
            handle = TaskHandle(next(self._ids), request_id, generation, name)
            stripe.tasks[handle.task_id] = handle
            stripe.by_request.setdefault(request_id, set()).add(handle.task_id)
            stripe.pending[request_id] = stripe.pending.get(request_id, 0) + 1
            return handle

    def mark_running(self, handle: TaskHandle) -> None:
        stripe = self._stripe(handle.request_id)
        with stripe.lock:
            if handle.state is TaskState.PENDING:
                handle.state = TaskState.RUNNING

    def mark_terminal(self, handle: TaskHandle, state: TaskState) -> None:
        assert state in TERMINAL_TASK_STATES
        stripe = self._stripe(handle.request_id)
        with stripe.lock:
            if handle.state in TERMINAL_TASK_STATES:
                return  # idempotent: double transitions are no-ops
            handle.state = state
            handle.finished_at = time.monotonic()
            stripe.tasks.pop(handle.task_id, None)
            ids = stripe.by_request.get(handle.request_id)
            if ids is not None:
                ids.discard(handle.task_id)
                if not ids:
                    stripe.by_request.pop(handle.request_id, None)
            remaining = stripe.pending.get(handle.request_id, 0) - 1
            if remaining <= 0:
                stripe.pending.pop(handle.request_id, None)
                cond = stripe.conds.get(handle.request_id)
                if cond is not None:
                    # cond shares stripe.lock, which we already hold.
                    cond.notify_all()
            else:
                stripe.pending[handle.request_id] = remaining

    def cancel_request(self, request_id: str, reason: str = "cancelled") -> int:
        """Flip every live task token for the request.  Returns task count."""
        started = time.monotonic()
        stripe = self._stripe(request_id)
        with stripe.lock:
            ids = list(stripe.by_request.get(request_id, ()))
            handles = [stripe.tasks[i] for i in ids if i in stripe.tasks]
        count = 0
        for handle in handles:
            if handle.token.cancel(reason):
                count += 1
        elapsed = time.monotonic() - started
        with self._stats_lock:
            self.propagation_latencies.append(elapsed)
            if len(self.propagation_latencies) > 10000:
                del self.propagation_latencies[:5000]
            self.total_cancelled += count
        return count

    def await_terminal(self, request_id: str, timeout: float) -> bool:
        """Wait until every task of the request reached a terminal state."""
        stripe = self._stripe(request_id)
        with stripe.lock:
            cond = stripe.conds.setdefault(request_id, threading.Condition(stripe.lock))
            deadline = time.monotonic() + timeout
            while stripe.pending.get(request_id, 0) > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                cond.wait(remaining)
            stripe.conds.pop(request_id, None)
            return True

    def pending_count(self, request_id: str) -> int:
        stripe = self._stripe(request_id)
        with stripe.lock:
            return stripe.pending.get(request_id, 0)

    @property
    def task_count(self) -> int:
        total = 0
        for stripe in self._stripes:
            with stripe.lock:
                total += len(stripe.tasks)
        return total
