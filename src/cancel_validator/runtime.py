"""Runtime tuning for latency-sensitive gateway processes.

Under a cancel storm, the storming caller's thread executes pure Python at
maximum rate.  CPython's default GIL switch interval (5 ms) lets such a
thread hold the interpreter for milliseconds at a time, inflating unrelated
tenants' latencies.  Lowering the switch interval to 1 ms bounds how long
any thread can delay others, at a negligible context-switch cost.
"""
from __future__ import annotations

import sys

DEFAULT_SWITCH_INTERVAL = 0.0005  # 0.5 ms


def tune_runtime(switch_interval: float = DEFAULT_SWITCH_INTERVAL) -> float:
    """Apply GIL switch-interval tuning.  Returns the interval in effect."""
    sys.setswitchinterval(switch_interval)
    return switch_interval
