# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation; either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# See LICENSE for more details.
#
# Copyright (c) 2026 ScyllaDB

"""Wait until a cluster under a constant load reaches a steady state, instead of a fixed sleep.

The cluster is steady when, over the last ``window`` seconds, every signal of the workload is
within its limit: the throughput, the reactor utilization and the P99 latencies are flat, the
cache hit rate stopped changing, and no tablet migration or resize ran. The wait ends after
``confirm`` such checks in a row. The signals come from the Prometheus of the monitor node, so
the wait works for every stress tool.

The wait has a minimum (the window must hold load only) and a maximum: on the maximum it logs
the signals that are still moving and returns, so it never blocks the test for longer than the
fixed sleep it replaces.
"""

from __future__ import annotations

import logging
import math
import statistics
import time
import urllib.parse
from dataclasses import dataclass, field
from typing import Callable

LOGGER = logging.getLogger(__name__)

# query(query, start, end) -> Prometheus range result: [{"metric": {...}, "values": [[ts, "value"], ...]}]
QueryFn = Callable[[str, float, float], list]


@dataclass(frozen=True)
class Signal:
    """One Prometheus series and the limit it must stay within over the window."""

    name: str
    query: str
    # "cv": stdev / mean <= limit (a relative band, for throughput and latency).
    # "trend": |median of the second half - median of the first half| <= limit (for percents that
    #   settle on a level with short periodic dips or spikes: the medians ignore them, while a
    #   warm-up or a drift still moves the level of one half against the other).
    # "zero": every sample == 0 (for counters of tablet operations).
    # "slope": (last - first) <= limit (the value must not keep growing).
    # "min": the last sample >= limit (a target the value must reach, like the dataset size).
    kind: str
    limit: float = 0.0

    def check(self, values: list[float]) -> tuple[bool, str]:
        if not values:
            return False, "no data"
        match self.kind:
            case "cv":
                mean = statistics.fmean(values)
                cv = statistics.pstdev(values) / mean if mean else math.inf
                ok, detail = cv <= self.limit, f"cv={cv:.3f} (limit {self.limit})"
            case "trend":
                half = len(values) // 2
                if half == 0:
                    return False, "not enough data"
                shift = statistics.median(values[-half:]) - statistics.median(values[:half])
                ok, detail = abs(shift) <= self.limit, f"half-window shift={shift:+.2f} (limit {self.limit})"
            case "zero":
                ok, detail = sum(values) == 0, f"sum={sum(values):g}"
            case "slope":
                growth = values[-1] - values[0]
                ok, detail = growth <= self.limit, f"growth={growth:.2f} (limit {self.limit})"
            case "min":
                ok, detail = values[-1] >= self.limit, f"last={values[-1]:.2f} (target {self.limit})"
            case _:
                raise ValueError(f"Unknown signal kind: {self.kind}")
        return ok, detail


_RATE = "[1m]"
THROUGHPUT_READ = Signal(
    "read ops", f"sum(rate(scylla_storage_proxy_coordinator_read_latency_count{_RATE}))", "cv", 0.03
)
THROUGHPUT_WRITE = Signal(
    "write ops", f"sum(rate(scylla_storage_proxy_coordinator_write_latency_count{_RATE}))", "cv", 0.03
)
P99_READ = Signal("read P99", "max(scylla_storage_proxy_coordinator_read_latency_summary{quantile='0.99'})", "cv", 0.20)
P99_WRITE = Signal(
    "write P99", "max(scylla_storage_proxy_coordinator_write_latency_summary{quantile='0.99'})", "cv", 0.20
)
REACTOR = Signal("reactor utilization %", "avg(scylla_reactor_utilization)", "trend", 4.0)
CACHE_HIT = Signal(
    "cache hit %",
    f"100*sum(rate(scylla_cache_row_hits{_RATE}))"
    f"/(sum(rate(scylla_cache_row_hits{_RATE}))+sum(rate(scylla_cache_row_misses{_RATE})))",
    "trend",
    2.0,
)
TABLET_OPS = Signal("tablet migrations", f"sum(increase(scylla_tablet_ops_succeeded{_RATE}))", "zero")
TABLET_RESIZES = Signal("tablet resizes", f"sum(increase(scylla_load_balancer_resizes_finalized{_RATE}))", "zero")
COMPACTION_BACKLOG = Signal(
    "normalized compaction backlog", "max(scylla_compaction_manager_normalized_backlog)", "slope", 0.10
)


def dataset_signal(target_gb: float) -> Signal:
    """The live data on disk of the whole cluster, in GB, must reach ``target_gb``."""
    return Signal("dataset GB", "sum(scylla_column_family_live_disk_space)/1e9", "min", target_gb)


_COMMON = [REACTOR, TABLET_OPS, TABLET_RESIZES]
WORKLOAD_SIGNALS: dict[str, list[Signal]] = {
    "read": [THROUGHPUT_READ, P99_READ, CACHE_HIT, *_COMMON],
    "read_disk_only": [THROUGHPUT_READ, P99_READ, CACHE_HIT, *_COMMON],
    # A write into an empty table grows the table, so its compaction backlog keeps growing and is
    # not a steady-state signal. Give the write a dataset target instead (see ``dataset_gb``).
    "write": [THROUGHPUT_WRITE, P99_WRITE, *_COMMON],
    "mixed": [THROUGHPUT_READ, THROUGHPUT_WRITE, P99_READ, P99_WRITE, CACHE_HIT, COMPACTION_BACKLOG, *_COMMON],
}


@dataclass
class SteadyStateResult:
    steady: bool
    waited: float
    checks: dict[str, tuple[bool, str]] = field(default_factory=dict)

    @property
    def moving(self) -> list[str]:
        return [f"{name}: {detail}" for name, (ok, detail) in self.checks.items() if not ok]


def prometheus_query(prometheus_db, step: int = 20) -> QueryFn:
    """Adapt ``PrometheusDBStats`` to ``QueryFn``.

    ``PrometheusDBStats.query`` puts the query in the URL as it is, so a ``+`` in it would reach
    Prometheus as a space. Encode it here.
    """

    def query(promql: str, start: float, end: float) -> list:
        return prometheus_db.query(urllib.parse.quote(promql, safe=""), start, end, scrap_metrics_step=step)

    return query


def evaluate(query: QueryFn, signals: list[Signal], end: float, window: float) -> dict[str, tuple[bool, str]]:
    """Check every signal over [end - window, end]."""
    checks = {}
    for signal in signals:
        result = query(signal.query, end - window, end)
        values = [float(v) for _, v in result[0]["values"]] if result else []
        values = [v for v in values if not math.isnan(v)]  # drop NaN (0/0 in the cache hit rate with no reads)
        checks[signal.name] = signal.check(values)
    return checks


def wait_for_steady_state(  # noqa: PLR0913
    query: QueryFn,
    workload: str,
    min_wait: float = 300,
    max_wait: float = 1800,
    window: float = 300,
    poll: float = 60,
    dataset_gb: float | None = None,
    confirm: int = 3,
    clock: Callable[[], float] = time.time,
    sleep: Callable[[float], None] = time.sleep,
) -> SteadyStateResult:
    """Return as soon as the workload's signals are steady over ``window``, or at ``max_wait``.

    Call it right after the load starts. With the defaults (``min_wait`` and ``window`` are both
    5 minutes, two separate settings)::

        0-5 min   sleep, no checks: the first window must hold load data only
        5 min     check the window of minutes 0-5
        6 min     check minutes 1-6, and so on: every ``poll`` seconds, over the last ``window``
        steady    return after ``confirm`` checks in a row where every signal is within its limit
        max_wait  not steady by then: log what is still moving and return anyway

    So the wait takes between ``max(min_wait, window) + (confirm - 1) * poll`` and ``max_wait`` seconds.

    ``confirm``: the number of steady checks in a row that end the wait. The ``trend`` check takes
    the median of each half of the window, so it ignores a short dip, but also a real change that
    starts in the last seconds of the window. The next checks see that change in more of the newer
    half and fail, while a short dip stays one sample in each of them.

    ``dataset_gb``: also wait until the live data of the cluster reaches this size, for a load that
    writes into an empty table and must build the dataset that the nemesis operations stream.
    ``clock`` and ``sleep`` are injectable so the same code replays a recorded run.
    """
    if confirm < 1:
        raise ValueError(f"confirm must be at least 1, got {confirm}")
    signals = WORKLOAD_SIGNALS[workload] + ([dataset_signal(dataset_gb)] if dataset_gb else [])
    start = clock()
    sleep(max(min_wait, window))
    steady_checks = 0
    while True:
        now = clock()
        checks = evaluate(query, signals, end=now, window=window)
        waited = now - start
        steady_checks = steady_checks + 1 if all(ok for ok, _ in checks.values()) else 0
        result = SteadyStateResult(steady=steady_checks >= confirm, waited=waited, checks=checks)
        if result.steady:
            LOGGER.info("Steady state of %s after %.0f s: %s", workload, waited, checks)
            return result
        if waited + poll > max_wait:
            LOGGER.warning(
                "No steady state of %s after %.0f s (%d of %d steady checks in a row), going on. Still moving: %s",
                workload,
                waited,
                steady_checks,
                confirm,
                result.moving,
            )
            return result
        LOGGER.debug("Not steady yet after %.0f s (%d of %d): %s", waited, steady_checks, confirm, result.moving)
        sleep(poll)
