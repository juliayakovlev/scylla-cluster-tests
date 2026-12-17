import math
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

import performance_regression_test as perf_module
from sdcm.utils.steady_state import (
    WORKLOAD_SIGNALS,
    Signal,
    dataset_signal,
    prometheus_query,
    wait_for_steady_state,
)


@pytest.mark.parametrize(
    "kind,limit,values,expected",
    [
        ("cv", 0.03, [100, 101, 99, 100], True),
        ("cv", 0.03, [100, 150, 60, 100], False),
        # a level with a periodic dip is steady, a warm-up is not
        ("trend", 2.0, [93, 94, 71, 93, 92, 93, 94, 70, 93, 93], True),
        ("trend", 2.0, [60, 65, 70, 75, 80, 84, 86, 88, 90, 91], False),
        ("trend", 2.0, [80, 81, 80, 80, 81, 92, 93, 92, 93, 92], False),
        ("trend", 2.0, [93], False),
        ("zero", 0, [0, 0, 0], True),
        ("zero", 0, [0, 3, 0], False),
        ("slope", 0.1, [1.0, 1.3, 1.05], True),
        ("slope", 0.1, [1.0, 1.1, 1.5], False),
        ("cv", 0.03, [], False),
    ],
)
def test_signal_check(kind, limit, values, expected):
    """Each kind of check accepts the steady series and rejects the moving one."""
    ok, _ = Signal("s", "q", kind, limit).check(values)
    assert ok is expected


class FakeRun:
    """A recorded run: every signal is flat from ``steady_at`` on, and moving before it."""

    def __init__(self, steady_at):
        """Start the fake clock at 0."""
        self.steady_at = steady_at
        self.now = 0.0

    def clock(self):
        """Return the fake time."""
        return self.now

    def sleep(self, seconds):
        """Move the fake time forward."""
        self.now += seconds

    def query(self, promql, start, end):
        """Return flat series for a window that starts at ``steady_at`` or later, moving ones before."""
        moving = start < self.steady_at
        if "increase" in promql:  # tablet operation counters
            values = [1, 0] if moving else [0, 0]
        else:
            values = [10, 50, 100] if moving else [100, 100, 100]
        return [{"metric": {}, "values": [[start, str(v)] for v in values]}]


class BlipRun(FakeRun):
    """A run where only the checks that end at ``steady_ends`` see a steady window."""

    def __init__(self, steady_ends):
        super().__init__(steady_at=math.inf)
        self.steady_ends = steady_ends

    def query(self, promql, start, end):
        """Return a steady window only for the checks that end at ``steady_ends``."""
        self.steady_at = start if end in self.steady_ends else math.inf
        return super().query(promql, start, end)


def run_wait(steady_at, **kwargs):
    """Run the mixed wait on a FakeRun that becomes steady at ``steady_at``."""
    run = FakeRun(steady_at)
    return wait_for_steady_state(run.query, "mixed", clock=run.clock, sleep=run.sleep, **kwargs)


def test_returns_after_three_steady_checks_in_a_row():
    """The first steady window starts at 600, so it ends at 900, and two more checks confirm it."""
    result = run_wait(steady_at=600, min_wait=300, window=300, poll=60, max_wait=1800)
    assert result.steady
    assert result.waited == 1020


def test_confirm_one_returns_at_the_first_steady_check():
    """With confirm=1 the wait ends at the first steady window."""
    result = run_wait(steady_at=600, min_wait=300, window=300, poll=60, max_wait=1800, confirm=1)
    assert result.steady
    assert result.waited == 900


def test_a_moving_check_restarts_the_count():
    """One steady check between moving ones does not count: the three must be in a row."""
    run = BlipRun(steady_ends={360, 480, 540, 600, 660})
    result = wait_for_steady_state(
        run.query, "mixed", min_wait=300, window=300, poll=60, clock=run.clock, sleep=run.sleep
    )
    assert result.steady
    assert result.waited == 600


def test_waits_at_least_the_minimum():
    """Even a cluster steady from the start waits the minimum, then confirms."""
    result = run_wait(steady_at=0, min_wait=600, window=300, poll=60)
    assert result.steady
    assert result.waited == 720


def test_gives_up_at_the_maximum():
    """A load that never settles returns at the maximum, with the moving signals."""
    result = run_wait(steady_at=10_000, min_wait=300, window=300, poll=60, max_wait=900)
    assert not result.steady
    assert result.waited <= 900
    assert result.moving


def test_gives_up_before_the_steady_checks_are_confirmed():
    """Two steady checks at the maximum are not enough: not steady, but nothing is moving."""
    result = run_wait(steady_at=540, min_wait=300, window=300, poll=60, max_wait=900)
    assert not result.steady
    assert result.waited == 900
    assert result.moving == []


def test_confirm_must_be_positive():
    """A wait that needs no steady check is a configuration error."""
    with pytest.raises(ValueError, match="confirm"):
        run_wait(steady_at=0, confirm=0)


@pytest.mark.parametrize("workload", ["read", "read_disk_only", "write", "mixed"])
def test_every_workload_checks_tablets(workload):
    """No workload counts as steady while tablets move or resize."""
    names = {signal.name for signal in WORKLOAD_SIGNALS[workload]}
    assert {"tablet migrations", "tablet resizes", "reactor utilization %"} <= names


def test_prometheus_query_encodes_promql():
    """The query reaches Prometheus URL-encoded, so a + is not read as a space."""
    prometheus_db = MagicMock()
    prometheus_query(prometheus_db, step=20)("sum(a)+sum(b{q='0.99'})", 1, 2)
    sent = prometheus_db.query.call_args.args[0]
    assert "+" not in sent and " " not in sent and "%2B" in sent
    assert prometheus_db.query.call_args.kwargs == {"scrap_metrics_step": 20}


@pytest.mark.parametrize("values,expected", [([100, 400, 700], True), ([100, 400, 699], False)])
def test_dataset_target(values, expected):
    """The dataset check passes once the last sample reaches the target."""
    ok, _ = dataset_signal(700).check(values)
    assert ok is expected


def test_write_waits_for_the_dataset_only_when_asked():
    """The write wait checks the dataset size only when dataset_gb is set."""
    assert "dataset GB" not in {s.name for s in WORKLOAD_SIGNALS["write"]}
    queried = []

    def query(promql, start, end):
        queried.append(promql)
        return [{"metric": {}, "values": [[start, "0"], [end, "0"]]}]

    run = FakeRun(steady_at=0)
    wait_for_steady_state(query, "write", dataset_gb=10, max_wait=300, clock=run.clock, sleep=run.sleep)
    assert any("live_disk_space" in q for q in queried)


@pytest.mark.parametrize("sub_type,dataset_gb", [("write", 700), ("mixed", None)])
def test_wait_before_nemesis_uses_the_steady_state_wait(monkeypatch, sub_type, dataset_gb):
    """With perf_nemesis_steady_state_wait, the wait gets the workload, the maximum and, for write, the dataset."""
    calls = []
    monkeypatch.setattr(
        perf_module,
        "wait_for_steady_state",
        lambda query, **kwargs: calls.append(kwargs) or SimpleNamespace(steady=True, waited=60.0, moving=[]),
    )
    monkeypatch.setattr(perf_module, "InfoEvent", MagicMock())
    tester = MagicMock()
    tester.params = {"perf_nemesis_steady_state_wait": True, "perf_nemesis_write_dataset_gb": 700}
    perf_module.PerformanceRegressionTest._wait_before_nemesis(tester, sub_type=sub_type, max_wait=1800)
    assert calls == [{"workload": sub_type, "max_wait": 1800, "dataset_gb": dataset_gb}]


def test_wait_before_nemesis_sleeps_by_default(monkeypatch):
    """Without perf_nemesis_steady_state_wait, the test sleeps the whole interval, as before."""
    sleeps = []
    monkeypatch.setattr(perf_module.time, "sleep", sleeps.append)
    tester = MagicMock()
    tester.params = {"perf_nemesis_steady_state_wait": False}
    perf_module.PerformanceRegressionTest._wait_before_nemesis(tester, sub_type="read", max_wait=1800)
    assert sleeps == [1800]
