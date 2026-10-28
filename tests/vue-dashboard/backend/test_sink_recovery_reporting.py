"""Recovery must not prevent current observations from reaching the reporter."""

import threading
from queue import Empty, Queue
from types import SimpleNamespace

import pytest
from app.domain.enums import SinkType, StreamStatus
from app.runtime_child.acknowledged_monitor import AcknowledgedDataFlowMonitor
from app.runtime_child.driver import RuntimePhase, SinkHealth
from app.runtime_child.morelia import MoreliaRuntime
from app.runtime_child.sink_recovery import SinkRecoveryWorker


class BlockedRecovery:
    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.finished = threading.Event()
        self.calls = []

    def stream_command(self, stream_index, **kwargs):
        self.calls.append((stream_index, kwargs))
        self.entered.set()
        try:
            if not self.release.wait(5):
                raise TimeoutError("test recovery was not released")
            return {"ok": True}
        finally:
            self.finished.set()


def make_runtime():
    reports = Queue()
    flows = [
        SimpleNamespace(
            device_id=device,
            port=f"COM{index + 1}",
            connection=None,
            sinks=[SimpleNamespace(sink_id="pvfs", type=SinkType.PVFS)],
        )
        for index, device in enumerate(("recovering-device", "healthy-device"))
    ]
    manifest = SimpleNamespace(
        dataflow_id="reporting-oracle", policy="automate", device_flows=flows,
        duration_seconds=None,
    )
    runtime = MoreliaRuntime(manifest=manifest, on_report=reports.put)
    runtime._phase = RuntimePhase.RUNNING
    runtime._sink_error_queue = Queue()
    runtime._watchdog = BlockedRecovery()
    return runtime, reports


def terminal_event(device="recovering-device", output="failed-writer"):
    return {
        "source_id": device,
        "sink_id": "pvfs",
        "sink_class": "ManagedPvfsSink",
        "state": "terminal",
        "output_id": output,
        "segment_index": 0,
        "message": "writer receive failed",
    }


def observations(packet_count):
    return {
        "watchdog_status": "ok",
        "streams": [
            {
                "stream_health": "healthy",
                "signals": {
                    "heartbeat": {
                        "status": "fresh",
                        "age_sec": 0.01,
                        "packet_count": packet_count,
                    },
                    "worker": {"status": "alive"},
                },
            }
            for _ in range(2)
        ],
    }


def start_reporter(runtime):
    stop = threading.Event()
    errors = Queue()

    def report():
        count = 0
        try:
            while not stop.is_set():
                count += 1
                runtime._emit_from_watchdog_report(observations(count))
                stop.wait(0.02)
        except Exception as exc:
            errors.put(exc)

    thread = threading.Thread(target=report, daemon=True)
    thread.start()
    return stop, thread, errors


def finish(runtime, stop, thread):
    stop.set()
    runtime.request_cancel()
    runtime._watchdog.release.set()
    thread.join(2)
    assert not thread.is_alive(), "reporter did not exit after cancellation"
    if runtime._watchdog.entered.is_set():
        assert runtime._watchdog.finished.wait(2)
    recovery = getattr(runtime, "_sink_recovery_worker", None)
    if recovery is not None:
        recovery.close(2)


def test_healthy_observations_continue_while_sink_restart_is_blocked():
    runtime, reports = make_runtime()
    runtime._sink_error_queue.put(terminal_event())
    stop, thread, errors = start_reporter(runtime)
    try:
        assert runtime._watchdog.entered.wait(2), "sink recovery never began"
        received = []
        try:
            for _ in range(3):
                received.append(reports.get(timeout=0.5))
        except Empty:
            if not errors.empty():
                raise errors.get_nowait()
            pytest.fail("combined reporting waited for the blocked device recovery")
        assert not runtime._watchdog.finished.is_set()
        assert errors.empty()
        assert [report.sequence for report in received] == sorted(
            {report.sequence for report in received}
        )
        healthy = [
            next(stream for stream in report.diagnostics["streams"]
                 if stream["device_id"] == "healthy-device")
            for report in received
        ]
        assert all(stream["health"] == StreamStatus.HEALTHY.value for stream in healthy)
        counts = [stream["heartbeat"]["packet_count"] for stream in healthy]
        assert counts[0] < counts[1] < counts[2]
        recovering = next(
            stream for stream in received[-1].diagnostics["streams"]
            if stream["device_id"] == "recovering-device"
        )
        assert recovering["recovery"]["progress"]["stage"] == "restarting_stream"
        assert recovering["heartbeat"]["packet_count"] == counts[-1]
        assert recovering["heartbeat"]["age_sec"] == 0.01
        assert healthy[-1]["recovery"]["progress"] is None
    finally:
        finish(runtime, stop, thread)


def test_repeated_terminal_events_do_not_start_overlapping_recovery():
    runtime, reports = make_runtime()
    event = terminal_event()
    runtime._sink_error_queue.put(event)
    stop, thread, errors = start_reporter(runtime)
    try:
        assert runtime._watchdog.entered.wait(2)
        for _ in range(5):
            runtime._sink_error_queue.put(dict(event))
        for _ in range(4):
            reports.get(timeout=0.5)
        assert errors.empty()
        assert len(runtime._watchdog.calls) == 1
        assert runtime._watchdog.calls[0][0] == 0
        assert runtime._watchdog.calls[0][1]["command"] == "restart_stream"
    finally:
        finish(runtime, stop, thread)
    assert len(runtime._watchdog.calls) == 1


def test_cancellation_prevents_waiting_device_recovery_from_starting():
    runtime, reports = make_runtime()
    runtime._sink_error_queue.put(terminal_event())
    stop, thread, errors = start_reporter(runtime)
    try:
        assert runtime._watchdog.entered.wait(2)
        runtime._sink_error_queue.put(terminal_event("healthy-device", "other-writer"))
        for _ in range(3):
            reports.get(timeout=0.5)
        runtime.request_cancel()
        runtime._watchdog.release.set()
        assert runtime._watchdog.finished.wait(2)
        for _ in range(3):
            reports.get(timeout=0.5)
        assert errors.empty()
        assert [index for index, _ in runtime._watchdog.calls] == [0]
    finally:
        finish(runtime, stop, thread)


def test_cancelled_runtime_does_not_begin_a_new_sink_recovery():
    runtime, reports = make_runtime()
    runtime.request_cancel()
    runtime._sink_error_queue.put(terminal_event())
    runtime._emit_from_watchdog_report(observations(1))
    assert reports.get(timeout=0.5).diagnostics["streams"][1]["health"] == "healthy"
    assert runtime._watchdog.calls == []


def test_stop_does_not_claim_teardown_while_recovery_still_owns_hardware():
    runtime, reports = make_runtime()
    runtime._shutdown_timeout_sec = 0.02
    runtime._sink_error_queue.put(terminal_event())
    stop, thread, errors = start_reporter(runtime)
    try:
        assert runtime._watchdog.entered.wait(2)
        reports.get(timeout=0.5)
        with pytest.raises(RuntimeError, match="Sink recovery worker has not exited"):
            runtime.stop()
        assert not runtime._teardown_confirmed()
        assert not runtime._watchdog.finished.is_set()
        assert errors.empty()
    finally:
        finish(runtime, stop, thread)


def make_monitor(monkeypatch):
    monitor = AcknowledgedDataFlowMonitor(flowgraph=None)
    monitor.flowgraph = SimpleNamespace(_workers=[None], _network=[(None, [])])
    monitor.snapshot_config = [{}]
    calls = []

    def stop(index, timeout):
        calls.append("stop")
        return {"worker_exited": True}

    def reset(index):
        calls.append("reset")
        return {"ok": True}

    def start(index):
        calls.append("start")
        return {"ok": True}

    monkeypatch.setattr(monitor, "_stop_stream_unlocked", stop)
    monkeypatch.setattr(monitor, "reset_stream_device", reset)
    monkeypatch.setattr(monitor, "_start_stream_unlocked", start)
    return monitor, calls


@pytest.mark.parametrize("cancel_during_stop", [False, True])
def test_monitor_publishes_stage_before_blocking_hardware_and_honors_stop(
    monkeypatch, cancel_during_stop
):
    monitor, calls = make_monitor(monkeypatch)
    entered, release = threading.Event(), threading.Event()
    cancelled = threading.Event()
    stages, result = [], Queue()

    def stop(index, timeout):
        calls.append("stop")
        entered.set()
        if not release.wait(2):
            raise TimeoutError("test stop was not released")
        return {"worker_exited": True}

    monkeypatch.setattr(monitor, "_stop_stream_unlocked", stop)
    thread = threading.Thread(target=lambda: result.put(monitor.recover_sink_stream(
        0, expected_worker=None, on_progress=stages.append, cancelled=cancelled
    )), daemon=True)
    thread.start()
    try:
        assert entered.wait(1)
        assert stages == ["stopping_stream"]
        assert result.empty()
        if cancel_during_stop:
            cancelled.set()
        release.set()
        outcome = result.get(timeout=1)
        if cancel_during_stop:
            assert outcome["ok"] is False
            assert "cancelled" in outcome["error"].lower()
            assert calls == ["stop"]
            assert stages == ["stopping_stream"]
        else:
            assert outcome["ok"] is True
            assert calls == ["stop", "reset", "start"]
            assert stages == [
                "stopping_stream", "resetting_device", "restarting_stream"
            ]
        assert monitor._lifecycle_busy[0] is None
    finally:
        release.set()
        cancelled.set()
        thread.join(2)
        assert not thread.is_alive()


def test_monitor_rejects_recovery_for_a_replaced_worker(monkeypatch):
    monitor, calls = make_monitor(monkeypatch)
    stages = []
    outcome = monitor.recover_sink_stream(
        0, expected_worker=object(), on_progress=stages.append,
        cancelled=threading.Event(),
    )
    assert outcome["superseded"] is True
    assert calls == []
    assert stages == []
    assert monitor._lifecycle_busy[0] is None


def test_monitor_cancellation_interrupts_wait_for_lifecycle_command(monkeypatch):
    monitor, calls = make_monitor(monkeypatch)
    cancelled, entered = threading.Event(), threading.Event()
    stages, result = [], Queue()

    def recover():
        entered.set()
        result.put(monitor.recover_sink_stream(
            0, expected_worker=None, on_progress=stages.append, cancelled=cancelled
        ))

    with monitor.stream_lifecycle_guard(
        0, command="stop", requested_by="operator", blocking=True
    ) as busy:
        assert busy is None
        thread = threading.Thread(target=recover, daemon=True)
        thread.start()
        try:
            assert entered.wait(1)
            cancelled.set()
            outcome = result.get(timeout=1)
            assert outcome["ok"] is False
            assert calls == []
            assert stages == []
        finally:
            cancelled.set()
            thread.join(2)
            assert not thread.is_alive()


def test_completed_sink_episode_does_not_mask_later_source_recovery():
    cancelled = threading.Event()
    barrier_entered, release = threading.Event(), threading.Event()
    worker = SinkRecoveryWorker(cancelled, capacity=2)

    def barrier(progress):
        barrier_entered.set()
        assert release.wait(2)
        return {"ok": True}

    try:
        worker.request("device", {"pvfs": "failed"}, lambda progress: {"ok": True})
        worker.request("barrier", {"pvfs": "other"}, barrier)
        assert barrier_entered.wait(1)
        completed = worker.snapshot("device", healthy=True)
        assert completed["stage"] == "streaming"
        assert completed["verification"] == "data"
        runtime, _ = make_runtime()
        runtime._sink_recovery_worker = worker
        source_recovery = {
            "streams": [{
                "device_id": "device",
                "action": "recovery_resetting_device",
                "recovery": {"progress": {"stage": "resetting_device"}},
            }]
        }
        assert runtime._sink_recovery_diagnostics(source_recovery) == source_recovery
    finally:
        cancelled.set()
        release.set()
        worker.close(2)


def test_healthy_sibling_sink_does_not_cancel_queued_failed_sink_recovery():
    cancelled = threading.Event()
    blocker_entered, release = threading.Event(), threading.Event()
    recovered = threading.Event()
    worker = SinkRecoveryWorker(cancelled, capacity=2)

    def blocker(progress):
        blocker_entered.set()
        assert release.wait(2)
        return {"ok": True}

    def recover(progress):
        recovered.set()
        return {"ok": True}

    try:
        worker.request("blocker", {"pvfs": "blocked-output"}, blocker)
        assert blocker_entered.wait(1)
        worker.request("device", {"failed-sink": "failed-output"}, recover)
        worker.supersede("device", "healthy-sibling", "healthy-output")
        assert worker.snapshot("device")["stage"] == "detected"
        release.set()
        assert recovered.wait(1), "healthy sibling cancelled the failed sink recovery"
    finally:
        cancelled.set()
        release.set()
        worker.close(2)


@pytest.mark.parametrize("recovery_ok", [False, True])
def test_completed_sink_episode_yields_to_active_source_recovery(recovery_ok):
    cancelled = threading.Event()
    barrier_entered, release = threading.Event(), threading.Event()
    worker = SinkRecoveryWorker(cancelled, capacity=2)

    def barrier(progress):
        barrier_entered.set()
        assert release.wait(2)
        return {"ok": True}

    try:
        worker.request("device", {"pvfs": "failed"}, lambda progress: {
            "ok": recovery_ok, "error": None if recovery_ok else "reset failed"
        })
        worker.request("barrier", {"pvfs": "other"}, barrier)
        assert barrier_entered.wait(1)
        expected = "waiting_for_data" if recovery_ok else "restart_failed"
        assert worker.snapshot("device")["stage"] == expected
        runtime, _ = make_runtime()
        runtime._sink_recovery_worker = worker
        source_recovery = {
            "streams": [{
                "device_id": "device",
                "action": "recovery_resetting_device",
                "recovery": {"progress": {"stage": "resetting_device"}},
                "failure": {"last_error": "source disconnected"},
            }]
        }
        assert runtime._sink_recovery_diagnostics(source_recovery) == source_recovery
        assert worker.snapshot("device") is None
    finally:
        cancelled.set()
        release.set()
        worker.close(2)


@pytest.mark.parametrize("health,heartbeat_status,expected", [
    ("healthy", "stale", "waiting_for_data"),
    ("degraded", "fresh", "waiting_for_data"),
    ("healthy", "fresh", "streaming"),
])
def test_sink_success_requires_current_healthy_source_evidence(
    health, heartbeat_status, expected
):
    cancelled = threading.Event()
    barrier_entered, release = threading.Event(), threading.Event()
    worker = SinkRecoveryWorker(cancelled, capacity=2)

    def barrier(progress):
        barrier_entered.set()
        assert release.wait(2)
        return {"ok": True}

    try:
        worker.request("device", {"pvfs": "failed"}, lambda progress: {"ok": True})
        worker.request("barrier", {"pvfs": "other"}, barrier)
        assert barrier_entered.wait(1)
        runtime, _ = make_runtime()
        runtime._sink_recovery_worker = worker
        runtime._sink_reports = {("device", "pvfs"): SimpleNamespace(
            source_id="device", health=SinkHealth.HEALTHY,
        )}
        source = {"streams": [{
            "device_id": "device", "health": health, "action": "none",
            "heartbeat": {"status": heartbeat_status, "packet_count": 42},
        }]}
        actual = runtime._sink_recovery_diagnostics(source)["streams"][0]
        assert actual["recovery"]["progress"]["stage"] == expected
        assert actual["heartbeat"] == source["streams"][0]["heartbeat"]
        assert actual["health"] == health
    finally:
        cancelled.set()
        release.set()
        worker.close(2)
