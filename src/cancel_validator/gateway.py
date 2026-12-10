"""Entry gateway: dispatch, retry orchestration, cancellation and cleanup.

Multiple gateway instances may share one registry/executor (the "second
gateway starts another round of retries" scenario); generation fencing in
the registry guarantees that across all gateways and retries only a single
generation of a request can commit or side-effect.
"""
from __future__ import annotations

import threading
import time
from typing import Callable, Dict

from .callbacks import CallbackDispatcher
from .connections import ConnectionPool
from .executor import CleanupExecutor, FairExecutor, RejectedError
from .recovery import RecoveryJournal
from .registry import CancellationRegistry
from .supervisor import TaskState, TaskSupervisor
from .tokens import CancelledError, OverCapacityError, StaleGenerationError


class WorkerCrashedError(Exception):
    """Raised by handlers to simulate a worker crash (task becomes LOST)."""


class _TokenBucket:
    """Per-tenant dispatch rate limiter (admission control)."""

    __slots__ = ("rate", "capacity", "tokens", "ts")

    def __init__(self, rate: float, burst: int) -> None:
        self.rate = rate
        self.capacity = float(burst)
        self.tokens = float(burst)
        self.ts = time.monotonic()

    def allow(self) -> bool:
        now = time.monotonic()
        self.tokens = min(self.capacity, self.tokens + (now - self.ts) * self.rate)
        self.ts = now
        if self.tokens >= 1.0:
            self.tokens -= 1.0
            return True
        return False


class ExecutionContext:
    """Fenced view of one execution generation handed to task logic."""

    __slots__ = ("request_id", "key", "tenant", "generation", "token",
                 "_registry", "_pool", "_dispatcher", "_used_pool")

    def __init__(self, request_id, key, tenant, generation, token,
                 registry, pool, dispatcher):
        self.request_id = request_id
        self.key = key
        self.tenant = tenant
        self.generation = generation
        self.token = token
        self._registry = registry
        self._pool = pool
        self._dispatcher = dispatcher
        self._used_pool = False

    def guard(self) -> None:
        """Fence check: raises if cancelled or superseded."""
        self.token.throw_if_cancelled()
        if not self._registry.is_current(self.request_id, self.generation):
            raise StaleGenerationError("stale generation")

    def acquire_connection(self):
        self.token.throw_if_cancelled()
        conn = self._pool.acquire(self.request_id, self.generation)
        self._used_pool = True
        return conn

    def write(self, conn, chunk: bytes) -> None:
        conn.write(self.request_id, self.generation, self.token, chunk)

    def emit_callback(self, fn) -> bool:
        return self._dispatcher.submit(self.request_id, self.generation, fn)


class EntryGateway:
    def __init__(self, registry: CancellationRegistry, supervisor: TaskSupervisor,
                 executor: FairExecutor, cleanup: CleanupExecutor,
                 dispatcher: CallbackDispatcher, pool: ConnectionPool,
                 journal: RecoveryJournal, max_retries: int = 3,
                 dispatch_rate: float = 1000.0, dispatch_burst: int = 200) -> None:
        self._registry = registry
        self._supervisor = supervisor
        self._executor = executor
        self._cleanup = cleanup
        self._dispatcher = dispatcher
        self._pool = pool
        self._journal = journal
        self._max_retries = max_retries
        self._dispatch_rate = dispatch_rate
        self._dispatch_burst = dispatch_burst
        self._buckets: Dict[str, _TokenBucket] = {}
        self._buckets_lock = threading.Lock()
        self._handlers: Dict[str, Callable[[ExecutionContext], object]] = {}
        self._attempts: Dict[str, int] = {}
        self._attempts_lock = threading.Lock()
        self.rejected = 0

    def submit(self, request_id: str, key: str, tenant: str,
               handler: Callable[[ExecutionContext], object],
               payload: object = None) -> bool:
        self._handlers[request_id] = handler
        with self._attempts_lock:
            self._attempts[request_id] = 0
        return self._dispatch(request_id, key, tenant, payload)

    def redispatch(self, request_id: str, key: str, tenant: str,
                   payload: object = None) -> bool:
        """Recovery path: re-dispatch lost work with a fresh generation."""
        return self._dispatch(request_id, key, tenant, payload)

    def _dispatch(self, request_id: str, key: str, tenant: str,
                  payload: object) -> bool:
        if not self._admit(tenant):
            self.rejected += 1
            return False
        try:
            # begin() refuses tombstoned (cancelled) requests: they are
            # never reactivated, even by recovery or another gateway.
            generation = self._registry.begin(request_id, key, tenant)
        except (StaleGenerationError, OverCapacityError):
            return False
        self._journal.record_dispatched(request_id, key, tenant, generation, payload)
        try:
            handle = self._supervisor.register(request_id, generation, "exec")
        except OverCapacityError:
            self.rejected += 1
            self._registry.fail_if_current(request_id, generation, "task table full")
            self._journal.record_terminal(request_id, generation)
            return False
        ctx = ExecutionContext(request_id, key, tenant, generation, handle.token,
                               self._registry, self._pool, self._dispatcher)

        def on_abort() -> None:
            # Cancelled while queued: terminal bookkeeping only, no payload run.
            self._journal.record_cancelled(request_id, generation)
            self._supervisor.mark_terminal(handle, TaskState.CANCELLED)

        try:
            self._executor.submit(tenant, self._run, ctx, handle, payload,
                                  aborted=lambda: handle.token.cancelled,
                                  on_abort=on_abort)
        except RejectedError:
            self.rejected += 1
            self._registry.fail_if_current(request_id, generation, "rejected")
            self._journal.record_terminal(request_id, generation)
            self._supervisor.mark_terminal(handle, TaskState.FAILED)
            return False
        return True

    def _admit(self, tenant: str) -> bool:
        with self._buckets_lock:
            bucket = self._buckets.get(tenant)
            if bucket is None:
                bucket = _TokenBucket(self._dispatch_rate, self._dispatch_burst)
                self._buckets[tenant] = bucket
        return bucket.allow()

    def _run(self, ctx: ExecutionContext, handle, payload: object) -> None:
        self._supervisor.mark_running(handle)
        try:
            ctx.guard()
            handler = self._handlers.get(ctx.request_id)
            result = handler(ctx) if handler is not None else None
            self._registry.commit_if_current(ctx.request_id, ctx.generation, result)
            self._journal.record_terminal(ctx.request_id, ctx.generation)
            self._supervisor.mark_terminal(handle, TaskState.SUCCEEDED)
        except CancelledError:
            self._journal.record_cancelled(ctx.request_id, ctx.generation)
            self._supervisor.mark_terminal(handle, TaskState.CANCELLED)
        except StaleGenerationError:
            self._journal.record_terminal(ctx.request_id, ctx.generation)
            self._supervisor.mark_terminal(handle, TaskState.CANCELLED)
        except WorkerCrashedError:
            # Worker died: leave the journal entry ACTIVE for the recoverer.
            self._supervisor.mark_terminal(handle, TaskState.LOST)
        except Exception as exc:  # transient failure -> retry with new generation
            self._supervisor.mark_terminal(handle, TaskState.FAILED)
            self._maybe_retry(ctx, str(exc))
        finally:
            if ctx._used_pool:
                self._pool.force_release_owner(ctx.request_id, ctx.generation)

    def _maybe_retry(self, ctx: ExecutionContext, error: str) -> None:
        with self._attempts_lock:
            attempt = self._attempts.get(ctx.request_id, 0) + 1
            self._attempts[ctx.request_id] = attempt
        if attempt > self._max_retries:
            self._registry.fail_if_current(ctx.request_id, ctx.generation, error)
            self._journal.record_terminal(ctx.request_id, ctx.generation)
            return
        if self._registry.is_tombstoned(ctx.request_id, 1 << 30):
            return  # cancelled between failure and retry: do not reactivate
        self._journal.record_terminal(ctx.request_id, ctx.generation)
        self._dispatch(ctx.request_id, ctx.key, ctx.tenant, None)

    def cancel(self, request_id: str, reason: str = "cancelled") -> bool:
        """Cancel a request.  Idempotent; propagation is non-blocking."""
        rec = self._registry.cancel(request_id, reason)
        if rec is None:
            return False  # duplicate cancel: nothing to do
        self._journal.record_cancelled(request_id, rec.generation)
        self._supervisor.cancel_request(request_id, reason)
        # Necessary cleanup still runs, but on the dedicated cleanup pool so
        # a cancel storm cannot occupy request threads.  Skip scheduling when
        # the generation holds no resources (the common storm case).
        if self._pool.has_owner(request_id, rec.generation):
            try:
                self._cleanup.submit(self._cleanup_request, request_id, rec.generation)
            except RejectedError:
                pass  # cleanup is idempotent; a queued duplicate will cover it
        return True

    def _cleanup_request(self, request_id: str, generation: int) -> None:
        self._pool.force_release_owner(request_id, generation)

    def await_terminal(self, request_id: str, timeout: float = 5.0) -> bool:
        return self._supervisor.await_terminal(request_id, timeout)
