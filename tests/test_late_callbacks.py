"""Late callbacks, duplicate cancels and replays cause no double-writes."""
import threading

from cancel_validator import RequestState

from conftest import wait_for


def test_late_callback_from_old_generation_dropped(system):
    gw = system.gateway
    effects = []
    proceeded = threading.Event()

    def handler(ctx):
        ctx.emit_callback(lambda: effects.append("gen1-callback"))
        proceeded.wait(2.0)
        return "v1"

    assert gw.submit("lc1", "k", "t", handler)
    assert wait_for(lambda: system.dispatcher.queued == 1)

    # supersede generation 1 (e.g. a second gateway retried the request)
    gw._handlers["lc1"] = lambda ctx: "v2"
    assert gw.redispatch("lc1", "k", "t")
    proceeded.set()
    assert wait_for(lambda: system.registry.get("lc1").state is RequestState.COMPLETED)

    # the crashed worker restarts and its late callback finally arrives
    delivered, dropped = system.dispatcher.drain()
    assert delivered == 0
    assert dropped == 1
    assert effects == []  # no double-write from the stale generation
    assert system.registry.get("lc1").result == "v2"


def test_callback_after_cancel_dropped(system):
    gw = system.gateway
    effects = []
    proceeded = threading.Event()

    def handler(ctx):
        ctx.emit_callback(lambda: effects.append("cb"))
        proceeded.wait(2.0)
        ctx.guard()
        return "x"

    assert gw.submit("lc2", "k", "t", handler)
    assert wait_for(lambda: system.dispatcher.queued == 1)
    assert gw.cancel("lc2")
    proceeded.set()
    assert gw.await_terminal("lc2", 5.0)

    delivered, dropped = system.dispatcher.drain()
    assert delivered == 0
    assert dropped == 1
    assert effects == []


def test_current_generation_callback_delivered_once(system):
    gw = system.gateway
    effects = []
    proceeded = threading.Event()

    def handler(ctx):
        ctx.emit_callback(lambda: effects.append("live"))
        proceeded.wait(2.0)
        return "ok"

    assert gw.submit("lc3", "k", "t", handler)
    assert wait_for(lambda: system.dispatcher.queued == 1)
    delivered, dropped = system.dispatcher.drain()
    assert (delivered, dropped) == (1, 0)
    assert effects == ["live"]
    proceeded.set()
    assert gw.await_terminal("lc3", 5.0)

    # a duplicate replay of the same callback is fenced after completion
    system.dispatcher.submit("lc3", 1, lambda: effects.append("replay"))
    delivered, dropped = system.dispatcher.drain()
    assert delivered == 0
    assert effects == ["live"]
