import os
import sys
import time
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from cancel_validator import (CallbackDispatcher, CancellationRegistry,
                              CleanupExecutor, ConnectionPool, EntryGateway,
                              FairExecutor, Metrics, Recoverer, RecoveryJournal,
                              TaskSupervisor)
from cancel_validator.runtime import tune_runtime

tune_runtime()


def wait_for(predicate, timeout=5.0, interval=0.005):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


@pytest.fixture
def system():
    registry = CancellationRegistry()
    supervisor = TaskSupervisor()
    executor = FairExecutor(max_workers=8, tenant_cap=3, max_queue=512)
    cleanup = CleanupExecutor(workers=2, max_queue=2048)
    dispatcher = CallbackDispatcher(registry)
    pool = ConnectionPool(registry, max_size=32)
    journal = RecoveryJournal()
    metrics = Metrics()
    gateway = EntryGateway(registry, supervisor, executor, cleanup, dispatcher,
                           pool, journal)
    ns = SimpleNamespace(
        registry=registry, supervisor=supervisor, executor=executor,
        cleanup=cleanup, dispatcher=dispatcher, pool=pool, journal=journal,
        metrics=metrics, gateway=gateway,
    )
    yield ns
    executor.shutdown(wait=True)
    cleanup.shutdown(wait=True)
