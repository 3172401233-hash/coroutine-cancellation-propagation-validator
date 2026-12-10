"""Coroutine cancellation propagation validator.

Guarantees enforced by this package:

* one valid execution generation per request across retries and gateways
* cancelled work cannot commit results or produce new external side effects
* crash recovery never reactivates cancelled requests (tombstones)
* necessary cleanup always completes; late callbacks, duplicate cancels and
  recovery replays cause neither double-writes nor resource leaks
* tenant isolation: cancel storms cannot starve other tenants
* bounded memory for tasks, callbacks, connections, cancel events and the
  recovery journal
"""
from .callbacks import CallbackDispatcher
from .connections import ConnectionPool, SharedConnection
from .executor import CleanupExecutor, FairExecutor, RejectedError
from .gateway import EntryGateway, ExecutionContext, WorkerCrashedError
from .metrics import Metrics
from .recovery import Recoverer, RecoveryJournal
from .registry import CancellationRegistry, RequestState
from .runtime import tune_runtime
from .supervisor import TaskState, TaskSupervisor
from .tokens import (CancelledError, CancelToken, OverCapacityError,
                     StaleGenerationError)

__all__ = [
    "CallbackDispatcher",
    "CancelledError",
    "CancelToken",
    "CancellationRegistry",
    "CleanupExecutor",
    "ConnectionPool",
    "EntryGateway",
    "ExecutionContext",
    "FairExecutor",
    "Metrics",
    "OverCapacityError",
    "Recoverer",
    "RecoveryJournal",
    "RejectedError",
    "RequestState",
    "SharedConnection",
    "StaleGenerationError",
    "TaskState",
    "TaskSupervisor",
    "WorkerCrashedError",
    "tune_runtime",
]
