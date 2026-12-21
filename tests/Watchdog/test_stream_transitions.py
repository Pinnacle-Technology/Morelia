"""Drive the real watcher, lifecycle guards and HealthSink one poll at a time."""

from contextlib import nullcontext
from itertools import count
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from Morelia.Stream.data_flow import DataFlow
from Morelia.Watchdog.dataflowMonitor import DataFlowMonitor
from Morelia.Watchdog.watchdog import StreamWatcher
from tests.mocks.device.pod_8206HR.MockPodDevice_8206HR import MockPod8206HR


class Worker:
    """Process boundary only. A normal join completes a requested stop."""

    def __init__(self, pid):
        self.pid = pid
        self.exitcode = None

    def is_alive(self):
        return self.exitcode is None

    def join(self, timeout):
        if self.is_alive():
            self.exitcode = 0

    def close(self):
        pass


@pytest.fixture
def stream(monkeypatch):
    clock = SimpleNamespace(now=100.0)
    clock.time = clock.monotonic = lambda: clock.now
    for module in ("watchdog", "dataflowMonitor", "healthSink"):
        monkeypatch.setattr(f"Morelia.Watchdog.{module}.time", clock)

    pod = MockPod8206HR(preamp_gain=10, sample_rate=1000)
    flow = DataFlow([(pod, [])])
    # Keep the normal sink injection and reconstruction, with in-process status.
    with patch("Morelia.Watchdog.dataflowMonitor.mp.Manager") as manager:
        manager.return_value.dict.return_value = {}
        monitor = DataFlowMonitor(flow)
    pod.close_port()
    pids = count(1)
    flow._workers = [Worker(next(pids))]
    monitor.is_stream_port_present = Mock(return_value=True)
    monitor.is_stream_port_openable = Mock(return_value=True)
    monitor._hw.reset_streaming_device = Mock(return_value={"ok": True})
    monitor._start_worker = Mock(side_effect=lambda **kwargs: Worker(next(pids)))
    monitor.stop_stream = Mock(wraps=monitor.stop_stream)
    monitor.poll_stream_queue_roundtrip = Mock()

    def watch(*, policy="automate", native=False, threshold=3, startup=None, budget=3):
        watcher = StreamWatcher(
            0, monitor, failure_threshold=threshold, max_heartbeat_age_sec=2,
            first_packet_timeout_sec=startup, interval_sec=1, timeout_sec=1,
            recovery_policy=policy, native_transport=native,
            max_auto_restart_attempts=budget, publish=Mock(),
        )
        return watcher._watch_stream

    def sample():
        # Always write through the current worker's sink, including after rebuild.
        monitor._find_health_sink(0).flush(int(clock.now * 1e9), object())

    yield SimpleNamespace(clock=clock, monitor=monitor, flow=flow, watch=watch, sample=sample)
    monitor.poll_stream_queue_roundtrip.assert_not_called()


def test_stale_heartbeat_requires_consecutive_failures(stream):
    tick = stream.watch()
    stream.sample()
    for now in (101.999, 102):
        stream.clock.now = now
        assert tick()["ok"]
    stream.clock.now = 102.001
    assert tick()["failure_count"] == 1
    stream.clock.now = 103
    assert tick()["failure_count"] == 2
    stream.sample()
    assert tick()["failure_count"] == 0
    for now, count in [(106, 1), (107, 2)]:
        stream.clock.now = now
        assert tick()["failure_count"] == count
    stream.monitor.stop_stream.assert_not_called()
    stream.clock.now = 108
    result = tick()
    assert result["failure_reason"] == "heartbeat_stale"
    assert result["action"] == "stopped_stream_waiting_for_reconnect"
    stream.monitor.stop_stream.assert_called_once_with(0)


def test_startup_grace_does_not_spend_the_failure_threshold(stream):
    tick = stream.watch(startup=5, threshold=2)
    stream.clock.now = 104.999
    assert tick()["failure_reason"] == "first_packet_pending"
    stream.clock.now = 105
    first = tick()
    assert first["failure_reason"] == "data_never_started"
    assert first["failure_count"] == 1
    stream.monitor.stop_stream.assert_not_called()
    stream.clock.now = 106
    assert tick()["action"] == "stopped_stream_waiting_for_reconnect"


@pytest.mark.parametrize("signal", ["worker", "heartbeat"])
def test_unavailable_status_alone_does_not_stop_a_healthy_worker(stream, signal):
    tick = stream.watch(threshold=1)
    stream.sample()
    if signal == "worker":
        unavailable = patch.object(stream.monitor, "get_stream_status",
                                   return_value={"worker_status": "unknown"})
        reason = "worker_unknown"
    else:
        unavailable = patch.object(stream.monitor, "get_stream_heartbeat",
                                   side_effect=OSError("status unavailable"))
        reason = "heartbeat_missing"
    with unavailable:
        for _ in range(2):
            result = tick()
            assert not result["ok"]
            assert result["action"] == "none"
            assert result["failure_reason"] == reason
    assert tick()["failure_count"] == 0
    stream.monitor.stop_stream.assert_not_called()


@pytest.mark.parametrize("status", ["dead", "missing"])
def test_worker_loss_escalates_immediately_despite_fresh_data(stream, status):
    tick = stream.watch()
    stream.sample()
    assert tick()["ok"]
    if status == "dead":
        stream.flow._workers[0].exitcode = 0
    else:
        stream.flow._workers[0] = None
    result = tick()
    assert not result["ok"]
    if status == "dead":
        assert result["failure_reason"] == "worker_dead"
        assert result["action"] == "stopped_stream_waiting_for_reconnect"
    else:
        # A missing process handle cannot confirm teardown.
        assert result["action"] == "needs_action"
        assert result["initiating_failure_reason"] == "cleanup_failed"
    stream.monitor.stop_stream.assert_called_once_with(0)


def test_manual_stop_prevents_recovery_even_after_replug(stream):
    tick = stream.watch()
    stream.monitor.set_lifecycle_state(0, "stopped", requested_by="operator")
    stream.flow._workers[0] = None
    for present in (False, True):
        stream.monitor.is_stream_port_present.return_value = present
        assert tick()["action"] == "manual_stop"
    stream.monitor.stop_stream.assert_not_called()
    stream.monitor._start_worker.assert_not_called()


def test_recommend_requires_operator_restart_after_worker_exit(stream):
    tick = stream.watch(policy="recommend")
    stream.flow._workers[0].exitcode = 0
    result = tick()
    assert result["action"] == "needs_action"
    assert result["initiating_failure_reason"] == "worker_dead"
    assert result["recommended_commands"] == ["restart_stream"]
    assert tick()["action"] == "needs_action"
    stream.monitor.stop_stream.assert_called_once_with(0)
    stream.monitor._start_worker.assert_not_called()


def test_busy_lifecycle_defers_both_stop_and_restart(stream):
    tick = stream.watch(budget=1)
    stream.flow._workers[0].exitcode = 0
    busy = nullcontext({"status": "busy"})
    with patch.object(stream.monitor, "stream_lifecycle_guard", return_value=busy):
        assert tick()["action"] == "lifecycle_busy"
        stream.monitor.stop_stream.assert_not_called()
    assert tick()["action"] == "stopped_stream_waiting_for_reconnect"
    with patch.object(stream.monitor, "stream_lifecycle_guard", return_value=busy):
        assert tick()["action"] == "lifecycle_busy"
        stream.monitor._start_worker.assert_not_called()
    assert tick()["action"] == "waiting_for_heartbeat"
    stream.sample()
    assert tick()["action"] == "connection_restored"


def test_brief_unplug_requires_new_data_before_continuing_same_worker(stream):
    tick = stream.watch()
    stream.sample()
    worker = stream.flow._workers[0]
    stream.monitor.is_stream_port_present.return_value = False
    stream.clock.now = 100.5
    unplug = tick()
    assert unplug["action"] == "unplug_detected"
    stream.monitor.is_stream_port_present.return_value = True
    stream.clock.now = 101
    assert tick()["action"] == "filling_missing_samples"
    stream.sample()
    restored = tick()
    assert restored["action"] == "connection_restored"
    assert restored["disconnect"]["episode_id"] == unplug["disconnect"]["episode_id"]
    assert restored["disconnect"]["recording_continued"] is True
    assert stream.flow._workers[0] is worker
    stream.monitor.stop_stream.assert_not_called()
    assert tick()["failure_count"] == 0


@pytest.mark.parametrize("policy", ["recommend", "automate"])
@pytest.mark.parametrize("port_returns", [False, True])
def test_unplug_without_new_data_expires_at_last_sample_deadline(stream, policy, port_returns):
    tick = stream.watch(policy=policy)
    stream.sample()
    stream.monitor.is_stream_port_present.return_value = False
    stream.clock.now = 101
    assert tick()["action"] == "unplug_detected"
    stream.monitor.is_stream_port_present.return_value = port_returns
    stream.clock.now = 101.999
    assert tick()["action"] == "filling_missing_samples"
    stream.clock.now = 102
    expired = tick()
    assert expired["disconnect"]["recording_continued"] is False
    stream.monitor.stop_stream.assert_called_once_with(0)
    if policy == "recommend":
        assert expired["action"] == "needs_action"
        for present in (False, True):
            stream.monitor.is_stream_port_present.return_value = present
            assert tick()["action"] == "needs_action"
        stream.monitor._start_worker.assert_not_called()
    else:
        assert expired["action"] == "heartbeat_age_exceeded"
        if not port_returns:
            assert tick()["action"] == "waiting_for_port"
            stream.monitor._start_worker.assert_not_called()
            stream.monitor.is_stream_port_present.return_value = True
        assert tick()["action"] == "waiting_for_heartbeat"
        stream.sample()
        result = tick()
        assert result["action"] == "connection_restored"
        assert result["disconnect"]["recording_continued"] is False
        assert result["disconnect"]["episode_id"] == expired["disconnect"]["episode_id"]
        stream.monitor._start_worker.assert_called_once()


def test_unconfirmed_cleanup_blocks_restart_even_after_replug(stream):
    tick = stream.watch()
    stream.flow._workers[0].exitcode = 1
    stream.monitor.stop_stream.return_value = {"ok": False, "teardown_confirmed": False}
    result = tick()
    assert result["action"] == "needs_action"
    assert result["initiating_failure_reason"] == "cleanup_failed"
    for present in (False, True):
        stream.monitor.is_stream_port_present.return_value = present
        assert tick()["action"] == "needs_action"
    stream.monitor._start_worker.assert_not_called()
