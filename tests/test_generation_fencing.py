"""Only one valid execution generation per request and its retries."""
import threading
import time

import pytest

from cancel_validator import EntryGateway, RequestState, StaleGenerationError

from conftest import wait_for


def test_retry_supersedes_previous_generation(system):
    gw = system.gateway
    attempts = []

    def handler(ctx):
        attempts.append(ctx.generation)
        if ctx.generation == 1:
            raise RuntimeError("transient")
        return "done"

    assert gw.submit("r1", "k1", "t1", handler)
    assert wait_for(lambda: system.registry.get("r1").state is RequestState.COMPLETED)
    assert attempts == [1, 2]
    assert system.registry.get("r1").result == "done"
    # generation 1 can never commit again
    with pytest.raises(StaleGenerationError):
        system.registry.commit_if_current("r1", 1, "stale")


def test_two_gateways_single_valid_generation(system):
    """A second gateway starting its own retries must not double-commit."""
    gw2 = EntryGateway(system.registry, system.supervisor, system.executor,
                       system.cleanup, system.dispatcher, system.pool,
                       system.journal)
    first_write = threading.Event()

    def old_handler(ctx):
        conn = ctx.acquire_connection()
        ctx.write(conn, b"chunk-1")
        first_write.set()
        time.sleep(0.2)  # superseded mid-stream by the second gateway
        ctx.write(conn, b"chunk-2")  # fenced: raises StaleGenerationError
        return "old"

    def new_handler(ctx):
        conn = ctx.acquire_connection()
        ctx.write(conn, b"chunk-A")
        return "new"

    assert system.gateway.submit("shared", "k", "t", old_handler)
    assert first_write.wait(2.0)
    assert gw2.submit("shared", "k", "t", new_handler)

    assert system.gateway.await_terminal("shared", 5.0)
    rec = system.registry.get("shared")
    assert rec.state is RequestState.COMPLETED
    assert rec.result == "new"
    assert rec.generation == 2
    # the old generation managed exactly one write before fencing kicked in
    total_writes = sum(c.writes for c in
                       list(system.pool._idle.values()) + list(system.pool._busy.values()))
    assert total_writes == 2  # chunk-1 + chunk-A, never chunk-2


def test_same_key_independent_requests_not_cancelled(system):
    gw = system.gateway
    done = threading.Event()

    def slow(ctx):
        for _ in range(100):
            ctx.guard()
            time.sleep(0.005)
        return "survived"

    assert gw.submit("req-a", "same-key", "t", slow)
    assert gw.submit("req-b", "same-key", "t", lambda ctx: "b")
    assert wait_for(lambda: system.registry.get("req-b").state is RequestState.COMPLETED)

    assert gw.cancel("req-a")
    assert gw.await_terminal("req-a", 5.0)
    assert system.registry.get("req-a").state is RequestState.CANCELLED
    # the independent same-key request was not affected
    assert system.registry.get("req-b").result == "b"


def test_cancelled_request_cannot_be_reactivated(system):
    gw = system.gateway
    assert gw.submit("z1", "k", "t", lambda ctx: (ctx.token.wait(5.0), ctx.guard()))
    assert gw.cancel("z1")
    assert not gw.submit("z1", "k", "t", lambda ctx: "x")
    assert not gw.redispatch("z1", "k", "t")
    assert system.registry.get("z1").state is RequestState.CANCELLED
