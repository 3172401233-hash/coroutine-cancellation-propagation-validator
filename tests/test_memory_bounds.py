"""Every structure has a real memory bound, even under a cancel flood."""
import time
from types import SimpleNamespace

import pytest

from cancel_validator import (CallbackDispatcher, CancellationRegistry,
                              CleanupExecutor, ConnectionPool, EntryGateway,
                              FairExecutor, OverCapacityError, RecoveryJournal,
                              TaskSupervisor)

from conftest import wait_for


@pytest.fixture
def bounded():
    registry = CancellationRegistry(max_records=128, max_tombstones=128,
                                    tombstone_ttl=60.0)
    supervisor = TaskSupervisor(max_tasks=512)
    executor = FairExecutor(max_workers=4, tenant_cap=2, max_queue=64)
    cleanup = CleanupExecutor(workers=1, max_queue=256)
    dispatcher = CallbackDispatcher(registry, max_queue=128)
    pool = ConnectionPool(registry, max_size=8)
    journal = RecoveryJournal(max_entries=128)
    gateway = EntryGateway(registry, supervisor, executor, cleanup, dispatcher,
                           pool, journal, max_retries=0)
    ns = SimpleNamespace(registry=registry, supervisor=supervisor,
                         executor=executor, cleanup=cleanup,
                         dispatcher=dispatcher, pool=pool, journal=journal,
                         gateway=gateway)
    yield ns
    executor.shutdown(wait=True)
    cleanup.shutdown(wait=True)


def test_bounds_hold_under_cancel_flood(bounded):
    gw = bounded.gateway

    def handler(ctx):
        conn = ctx.acquire_connection()
        ctx.write(conn, b"x")
        time.sleep(0.001)
        return "ok"

    for i in range(1500):
        rid = "flood-%d" % i
        gw.submit(rid, "k", "t", handler)
        if i % 2:
            gw.cancel(rid)
        bounded.dispatcher.submit(rid, 1, lambda: None)

    assert wait_for(lambda: bounded.supervisor.task_count == 0, timeout=15.0)
    assert wait_for(lambda: bounded.pool.leaked == 0, timeout=5.0)

    assert bounded.registry.record_count <= 128
    assert bounded.registry.tombstone_count <= 128
    assert bounded.journal.size <= 128
    assert bounded.dispatcher.queued <= 128
    assert bounded.supervisor.task_count == 0
    assert bounded.pool.leaked == 0
    assert bounded.pool.total_acquired == bounded.pool.total_released


def test_connection_pool_hard_cap(bounded):
    registry = bounded.registry
    pool = bounded.pool
    conns = []
    for i in range(8):
        rid = "cap-%d" % i
        registry.begin(rid, "k", "t")
        conns.append(pool.acquire(rid, 1))
    registry.begin("cap-overflow", "k", "t")
    with pytest.raises(OverCapacityError):
        pool.acquire("cap-overflow", 1)
    for conn in conns:
        pool.release(conn)
    assert pool.leaked == 0
