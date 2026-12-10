"""Cancellation semantics: idempotency, no side effects, fast propagation,
timely terminal state, and guaranteed cleanup."""
import statistics
import threading
import time

from cancel_validator import RequestState, TaskState

from conftest import wait_for


def streaming_handler(chunks=100, chunk_delay=0.01):
    def handler(ctx):
        conn = ctx.acquire_connection()
        for i in range(chunks):
            ctx.write(conn, b"chunk-%d" % i)  # fenced per chunk
            time.sleep(chunk_delay)
        return "streamed"
    return handler


def test_double_cancel_is_idempotent(system):
    gw = system.gateway
    assert gw.submit("d1", "k", "t", streaming_handler())
    assert wait_for(lambda: system.supervisor.pending_count("d1") > 0)
    assert gw.cancel("d1") is True
    assert gw.cancel("d1") is False
    assert gw.cancel("d1") is False
    assert gw.await_terminal("d1", 5.0)
    assert system.registry.get("d1").state is RequestState.CANCELLED


def test_cancel_stops_external_side_effects(system):
    gw = system.gateway
    started = threading.Event()

    def handler(ctx):
        conn = ctx.acquire_connection()
        started.set()
        for i in range(200):
            ctx.write(conn, b"x")
            time.sleep(0.005)
        return "done"

    assert gw.submit("s1", "k", "t", handler)
    assert started.wait(2.0)
    time.sleep(0.05)  # a few chunks stream out
    assert gw.cancel("s1")
    assert gw.await_terminal("s1", 5.0)

    writes_at_cancel = sum(c.writes for c in system.pool._idle.values())
    time.sleep(0.2)  # no further writes may appear after terminal state
    writes_later = sum(c.writes for c in system.pool._idle.values())
    assert writes_at_cancel == writes_later
    assert writes_later < 200
    rec = system.registry.get("s1")
    assert rec.state is RequestState.CANCELLED
    assert rec.result is None  # cancelled work never commits


def test_cleanup_completes_after_cancel(system):
    gw = system.gateway
    assert gw.submit("c1", "k", "t", streaming_handler())
    assert wait_for(lambda: system.pool.busy_count > 0)
    assert gw.cancel("c1")
    assert gw.await_terminal("c1", 5.0)
    # necessary cleanup still ran: no connection references remain
    assert wait_for(lambda: system.pool.leaked == 0)


def test_cancel_propagation_p99_under_20ms(system):
    gw = system.gateway
    n = 300

    def sleepy(ctx):
        ctx.token.wait(5.0)
        ctx.guard()

    for i in range(n):
        rid = "p-%d" % i
        assert gw.submit(rid, "k", rid, sleepy)  # per-request tenant: no cap hit
        # extra supervised children per request, like a real task tree
        rec = system.registry.get(rid)
        for j in range(4):
            handle = system.supervisor.register(rid, rec.generation, "child-%d" % j)
            handle.token.add_callback(
                lambda t, h=handle: system.supervisor.mark_terminal(
                    h, TaskState.CANCELLED))

    assert wait_for(lambda: system.supervisor.task_count >= n, timeout=5.0)

    durations = []
    for i in range(n):
        start = time.monotonic()
        gw.cancel("p-%d" % i)
        durations.append(time.monotonic() - start)

    p99 = statistics.quantiles(durations, n=100)[98]
    assert p99 <= 0.020, "cancel propagation P99 %.4fs exceeds 20ms" % p99

    deadline = time.monotonic() + 5.0
    for i in range(n):
        assert gw.await_terminal("p-%d" % i, max(0.1, deadline - time.monotonic()))


def test_associated_tasks_terminal_within_5s(system):
    gw = system.gateway
    assert gw.submit("t5", "k", "t", streaming_handler(chunks=500, chunk_delay=0.01))
    assert wait_for(lambda: system.pool.busy_count > 0)
    start = time.monotonic()
    assert gw.cancel("t5")
    assert gw.await_terminal("t5", 5.0)
    assert time.monotonic() - start < 5.0
