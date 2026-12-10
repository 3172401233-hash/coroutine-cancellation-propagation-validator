"""Crash recovery must not reactivate cancelled work and must be replay-safe."""
import threading
import time

from cancel_validator import Recoverer, RequestState, WorkerCrashedError

from conftest import wait_for


def test_cancelled_task_not_reactivated_by_recovery(system):
    gw = system.gateway
    ran = threading.Event()

    def crashing(ctx):
        ran.set()
        raise WorkerCrashedError("simulated worker crash")

    assert gw.submit("cr1", "k", "t", crashing)
    assert ran.wait(2.0)
    assert gw.await_terminal("cr1", 5.0)  # task LOST, journal entry still ACTIVE
    # Cancel reaches the shared registry, but the crashed worker never wrote
    # the cancel to the journal: the entry is still ACTIVE there.
    assert system.registry.cancel("cr1") is not None

    recoverer = Recoverer(system.journal, system.registry, gw)
    recovered, skipped = recoverer.recover()
    assert recovered == 0
    assert skipped == 1
    assert system.registry.get("cr1").state is RequestState.CANCELLED
    # replaying recovery changes nothing
    recoverer.recover()
    assert recoverer.recovered == 0
    assert system.registry.get("cr1").state is RequestState.CANCELLED


def test_lost_task_redispatched_exactly_once(system):
    gw = system.gateway
    attempts = []
    lock = threading.Lock()

    def flaky(ctx):
        with lock:
            attempts.append(ctx.generation)
        if ctx.generation == 1:
            raise WorkerCrashedError("crash")
        return "recovered"

    assert gw.submit("cr2", "k", "t", flaky)
    assert wait_for(lambda: len(attempts) == 1)
    assert gw.await_terminal("cr2", 5.0)

    recoverer = Recoverer(system.journal, system.registry, gw)
    recovered, skipped = recoverer.recover()
    assert recovered == 1
    assert wait_for(
        lambda: system.registry.get("cr2").state is RequestState.COMPLETED)
    assert system.registry.get("cr2").result == "recovered"
    assert attempts == [1, 2]

    # recovery replay does not dispatch again
    recoverer.recover()
    assert recoverer.recovered == 1
    time.sleep(0.1)
    assert attempts == [1, 2]


def test_recovery_of_active_generation_preserves_fence(system):
    """Old generation stays fenced even after the lost task is recovered."""
    gw = system.gateway
    ran = threading.Event()

    def crashing(ctx):
        ran.set()
        raise WorkerCrashedError("crash")

    assert gw.submit("cr3", "k", "t", crashing)
    assert ran.wait(2.0)
    assert gw.await_terminal("cr3", 5.0)

    recoverer = Recoverer(system.journal, system.registry, gw)
    gw._handlers["cr3"] = lambda ctx: "ok"
    recoverer.recover()
    assert wait_for(
        lambda: system.registry.get("cr3").state is RequestState.COMPLETED)
    rec = system.registry.get("cr3")
    assert rec.generation == 2
    assert not system.registry.is_current("cr3", 1)
