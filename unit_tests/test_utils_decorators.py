from unittest.mock import MagicMock, patch

import pytest

from argus.client.generic_result import ColumnMetadata, ResultType
from sdcm.utils.decorators import _find_hdr_tags, latency_calculator_decorator


HDR_TAGS1 = ["foohdr1", "foohdr2"]
HDR_TAGS2 = ["barhdr1", "barhdr2"]


def test__find_hdr_tags_in_dict():
    assert _find_hdr_tags({"foo": HDR_TAGS1, "hdr_tags": HDR_TAGS2}) == HDR_TAGS2


def test__find_hdr_tags_in_object_attr():
    obj_with_hdr_tags = type("FakeStressQueue", (), {"fake_hdr_tags": HDR_TAGS1, "hdr_tags": HDR_TAGS2})
    res = _find_hdr_tags(obj_with_hdr_tags)
    assert res == HDR_TAGS2


def test__find_hdr_tags_in_tuple():
    obj_with_hdr_tags = type("FakeStressQueue", (), {"hdr_tags": HDR_TAGS1})
    params = ("foo", 5, obj_with_hdr_tags)
    res = _find_hdr_tags(params)
    assert res == HDR_TAGS1


def test__find_hdr_tags_in_tuple_of_lists():
    obj_with_hdr_tags1 = type("FakeStressQueue", (), {"hdr_tags": HDR_TAGS1})
    obj_with_hdr_tags2 = type("FakeStressQueue", (), {"hdr_tags": HDR_TAGS2})
    params = ("foo", 5, (["a", "b"], [obj_with_hdr_tags1, obj_with_hdr_tags2]))
    res = _find_hdr_tags(params)
    assert res == HDR_TAGS1


def test__find_hdr_tags_error():
    try:
        _find_hdr_tags({"no_hdr_tags": ["foo"]})
    except ValueError:
        pass
    else:
        assert False, "Expected 'ValueError'"


def test__find_hdr_tags_falls_back_when_the_kwarg_is_none():
    """A caller with an optional 'hdr_tags' argument always forwards it, so an unset one arrives
    as an explicit None. That must not shadow the tags the stress threads set on themselves.
    """
    stress_queue = type("FakeStressQueue", (), {"hdr_tags": HDR_TAGS1})
    res = _find_hdr_tags({"stress_cmds": ["cassandra-stress write"], "hdr_tags": None}, (["result"], [stress_queue]))
    assert res == HDR_TAGS1


def test__find_hdr_tags_falls_back_when_an_object_attr_is_none():
    obj_with_none = type("FakeStressQueue", (), {"hdr_tags": None})
    obj_with_hdr_tags = type("FakeStressQueue", (), {"hdr_tags": HDR_TAGS2})
    assert _find_hdr_tags(obj_with_none, obj_with_hdr_tags) == HDR_TAGS2


def test__find_hdr_tags_keeps_returning_an_empty_list():
    """A nemesis carries an empty 'hdr_tags' until a test populates it, and a cycle reported
    without HDR histograms is a valid outcome - only None is unusable to the caller.
    """
    nemesis = type("FakeNemesis", (), {"hdr_tags": []})
    assert _find_hdr_tags(nemesis) == []


def test__find_hdr_tags_error_on_a_none_kwarg_with_nothing_to_fall_back_to():
    """Never return the None itself: the caller iterates over what it gets back."""
    with pytest.raises(ValueError, match="Failed to find 'hdr_tags'"):
        _find_hdr_tags({"hdr_tags": None}, ([], []))


# latency_calculator_decorator: 'extra_columns' and 'extra_results'

HDR_SUMMARY = {"WRITE--WRITE-rt": {"percentile_50": 0.24, "percentile_99": 0.47, "throughput": 6414}}


class FakeDbCluster:
    """DB cluster stand-in with no nodes."""

    nodes = []


class FakeMonitorNode:
    """Monitor node stand-in with a fixed name and address."""

    name = "monitor-node-1"
    external_address = "127.0.0.1"


class FakeMonitorSetWithNode:
    """Monitoring set with one monitor node: the decorator reports nothing without one."""

    nodes = [FakeMonitorNode()]

    @staticmethod
    def get_grafana_screenshots(node, test_start_time):
        """Return a single fake screenshot URL."""
        return ["https://cloudius-jenkins-test.s3.amazonaws.com/fake-screenshot.png"]


class FakeEventCounter:
    """Stands in for 'EventCounterContextManager' which needs the default events registry."""

    def __init__(self, *_, **__):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    @staticmethod
    def get_stats():
        """Return no reactor stalls."""
        return {}


class FakeLatencyTester:
    """Provides the 'latency_calculator_decorator' dependencies only, without the ClusterTester machinery."""

    def __init__(self, latency_results_file, monitors):
        self.db_cluster = FakeDbCluster()
        self.monitors = monitors
        self.params = {"use_hdrhistogram": True}
        self.latency_results_file = str(latency_results_file)
        self.test_config = MagicMock()

    def get_hdrhistogram_by_interval(self, **_):
        """Return a single interval holding the fixed HDR summary."""
        return [HDR_SUMMARY]

    def get_hdrhistogram(self, **_):
        """Return the fixed HDR summary."""
        return HDR_SUMMARY


def _run_step_with_extra_results(tester, step, extra_values=lambda: {"DB CPU max": 97.0}):
    extra_columns = [ColumnMetadata(name="DB CPU max", unit="%", type=ResultType.FLOAT)]
    calls = []

    def extra_results():
        calls.append("extra_results")
        return extra_values()

    @latency_calculator_decorator(
        workload_type="write", cycle_name="350000", extra_columns=extra_columns, extra_results=extra_results
    )
    def _do_step(_self):
        calls.append("step")
        return step()

    with (
        patch("sdcm.tester.ClusterTester", FakeLatencyTester),
        patch("sdcm.utils.decorators.EventCounterContextManager", FakeEventCounter),
        patch("sdcm.utils.latency.collect_latency", return_value={}),
        patch("sdcm.utils.decorators.TestFrameworkEvent"),
        patch("sdcm.utils.decorators.send_result_to_argus") as send_to_argus_mock,
    ):
        try:
            _do_step(tester)
        except RuntimeError:
            pass
    return calls, extra_columns, send_to_argus_mock


def test_latency_calculator_decorator_sends_the_extra_columns_and_results(tmp_path):
    """The extra columns and results are collected after the step and sent with the latencies."""
    tester = FakeLatencyTester(
        latency_results_file=tmp_path / "latency_results.json", monitors=FakeMonitorSetWithNode()
    )

    calls, extra_columns, send_to_argus_mock = _run_step_with_extra_results(
        tester, step=lambda: {"hdr_tags": ["WRITE-rt"]}
    )

    assert calls == ["step", "extra_results"]
    assert send_to_argus_mock.call_args.kwargs["extra_columns"] == extra_columns
    assert send_to_argus_mock.call_args.kwargs["extra_results"] == {"DB CPU max": 97.0}


def test_latency_calculator_decorator_calls_extra_results_after_a_method_that_raised(tmp_path):
    """The extra results are collected after a step that raised, and no table is sent."""
    tester = FakeLatencyTester(
        latency_results_file=tmp_path / "latency_results.json", monitors=FakeMonitorSetWithNode()
    )

    def failed_step():
        raise RuntimeError("stress failed")

    calls, _, send_to_argus_mock = _run_step_with_extra_results(tester, step=failed_step)

    # No HDR tags of a failed step, so no latency table: the values are still collected and logged
    assert calls == ["step", "extra_results"]
    send_to_argus_mock.assert_not_called()


def test_latency_calculator_decorator_sends_the_latencies_when_extra_results_fail(tmp_path):
    """The latency table is sent when the extra results fail, without their values."""
    tester = FakeLatencyTester(
        latency_results_file=tmp_path / "latency_results.json", monitors=FakeMonitorSetWithNode()
    )

    def broken_extra_results():
        raise RuntimeError("monitor is down")

    _, extra_columns, send_to_argus_mock = _run_step_with_extra_results(
        tester, step=lambda: {"hdr_tags": ["WRITE-rt"]}, extra_values=broken_extra_results
    )

    # The latency table is still sent, with the extra columns and no values of them
    assert send_to_argus_mock.call_args.kwargs["extra_columns"] == extra_columns
    assert send_to_argus_mock.call_args.kwargs["extra_results"] is None
