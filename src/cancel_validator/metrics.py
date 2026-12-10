"""Bounded in-memory metrics: latency percentiles and throughput counters."""
from __future__ import annotations

import threading
from collections import defaultdict, deque
from typing import Deque, Dict, List


class Metrics:
    def __init__(self, max_samples: int = 20000) -> None:
        self._lock = threading.Lock()
        self._series: Dict[str, Deque[float]] = defaultdict(
            lambda: deque(maxlen=max_samples)
        )
        self._counters: Dict[str, int] = defaultdict(int)

    def observe(self, series: str, value: float) -> None:
        with self._lock:
            self._series[series].append(value)

    def incr(self, counter: str, n: int = 1) -> None:
        with self._lock:
            self._counters[counter] += n

    def count(self, counter: str) -> int:
        with self._lock:
            return self._counters.get(counter, 0)

    def percentile(self, series: str, p: float) -> float:
        with self._lock:
            values: List[float] = sorted(self._series.get(series, ()))
        if not values:
            return 0.0
        rank = min(len(values) - 1, max(0, int(round(p / 100.0 * (len(values) - 1)))))
        return values[rank]

    def samples(self, series: str) -> int:
        with self._lock:
            return len(self._series.get(series, ()))
