# coroutine-cancellation-propagation-validator

Generation-fenced cancellation propagation for a gateway/worker fleet:
one valid execution generation per request, cancel-safe crash recovery,
tenant isolation under cancel storms, and hard memory bounds throughout.

## Guarantees

- **Single valid generation** — every request and its retries (across any
  number of gateways sharing the registry) have exactly one generation that
  may commit results or produce external side effects
  (`CancellationRegistry.commit_if_current`, fenced connection writes).
- **No side effects after cancel** — cancelled generations cannot commit,
  write to shared connections, acquire connections, or be re-dispatched;
  tombstones make reactivation impossible even across crash recovery.
- **Cleanup always completes** — connection references are force-released
  per (request, generation), idempotently; late callbacks, duplicate
  cancels and recovery replays are fenced and dropped, never double-write.
- **Tenant isolation** — per-tenant admission control, in-flight caps,
  lock striping (registry / supervisor / journal / pool) and a dedicated
  cleanup executor keep one tenant's cancel storm from starving others.
- **Bounded memory** — task table, callback queue, connection pool,
  tombstones and recovery journal all have hard caps with eviction.

## SLOs validated by the test suite

- cancel propagation P99 ≤ 20 ms (`test_cancel_propagation_p99_under_20ms`)
- associated tasks reach terminal state ≤ 5 s after cancel
- unaffected tenants keep ≥ 70 % baseline throughput and ≤ 15 % P99
  latency increase during a cancel storm
  (`test_cancel_storm_preserves_other_tenants`; the storm models a
  network-bound client, since any in-process CPU spinner would hold the
  GIL regardless of gateway defenses)

## Layout

- `src/cancel_validator/registry.py` — striped generation/tombstone registry
- `src/cancel_validator/supervisor.py` — striped task table, propagation, terminal tracking
- `src/cancel_validator/gateway.py` — dispatch, retry, cancel, admission control
- `src/cancel_validator/executor.py` — fair bounded executors (request + cleanup)
- `src/cancel_validator/connections.py` — generation-fenced shared connection pool
- `src/cancel_validator/recovery.py` — bounded journal + replay-safe recoverer
- `src/cancel_validator/callbacks.py` — generation-fenced callback dispatcher
- `src/cancel_validator/runtime.py` — GIL switch-interval tuning for storm latency

## Run

```bash
pip install pytest
python3 -m pytest tests/ -q
```
