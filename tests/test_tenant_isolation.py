"""A cancel storm in one tenant must not starve the others."""
import threading
import time


def test_cancel_storm_preserves_other_tenants(system):
    gw = system.gateway
    metrics = system.metrics
    stop = threading.Event()
    storm_phase = threading.Event()
    measure = threading.Event()  # set after the storm ramp-up transient

    def handler(ctx):
        ctx.guard()
        time.sleep(0.01)
        ctx.guard()
        return "ok"

    def load(tenant):
        i = 0
        while not stop.is_set():
            i += 1
            rid = "%s-%d" % (tenant, i)
            start = time.monotonic()
            if gw.submit(rid, rid, tenant, handler):
                gw.await_terminal(rid, 5.0)
                elapsed = time.monotonic() - start
                if storm_phase.is_set() and not measure.is_set():
                    continue  # ramp-up transient: not part of either phase
                series = "lat.storm" if storm_phase.is_set() else "lat.base"
                counter = "thr.storm" if storm_phase.is_set() else "thr.base"
                metrics.observe(series, elapsed)
                metrics.incr(counter)

    workers = [threading.Thread(target=load, args=(t,), daemon=True)
               for t in ("B", "C") for _ in range(2)]
    for w in workers:
        w.start()

    baseline_seconds = 2.0
    storm_seconds = 2.0
    time.sleep(baseline_seconds)
    storm_phase.set()

    storm_stop = threading.Event()

    def storm():
        i = 0
        while not storm_stop.is_set():
            i += 1
            rid = "A-%d" % i
            gw.submit(rid, rid, "A", handler)
            gw.cancel(rid)
            # The storm models a remote client: any real client is bound by
            # network RTT and gateway backpressure (~10k cancels/s here,
            # still >10x the aggregate victim request rate).  The gateway's
            # own defenses - admission control, lock striping, dedicated
            # cleanup pool - are what keep the other tenants healthy.
            time.sleep(0.0001)

    storm_thread = threading.Thread(target=storm, daemon=True)
    storm_thread.start()
    time.sleep(0.15)  # let the storm reach steady state before measuring
    measure.set()
    time.sleep(storm_seconds)
    storm_stop.set()
    stop.set()
    storm_thread.join(2.0)
    for w in workers:
        w.join(2.0)

    thr_base = metrics.count("thr.base") / baseline_seconds
    thr_storm = metrics.count("thr.storm") / storm_seconds
    p99_base = metrics.percentile("lat.base", 99)
    p99_storm = metrics.percentile("lat.storm", 99)

    assert metrics.count("thr.base") > 50, "not enough baseline samples"
    assert metrics.count("thr.storm") > 50, "not enough storm samples"
    assert thr_storm >= 0.70 * thr_base, (
        "throughput under storm %.1f/s < 70%% of baseline %.1f/s"
        % (thr_storm, thr_base))
    assert p99_storm <= p99_base * 1.15, (
        "P99 under storm %.4fs > 115%% of baseline %.4fs" % (p99_storm, p99_base))


def test_other_tenant_requests_not_cancelled_by_storm(system):
    gw = system.gateway
    done = threading.Event()

    def slow(ctx):
        for _ in range(40):
            ctx.guard()
            time.sleep(0.005)
        done.set()
        return "survived"

    assert gw.submit("B-1", "k", "B", slow)
    for i in range(50):
        rid = "A-x-%d" % i
        gw.submit(rid, "k", "A", lambda ctx: None)
        gw.cancel(rid)
    assert done.wait(5.0)
    assert gw.await_terminal("B-1", 5.0)
    assert gw._registry.get("B-1").result == "survived"
