import os
import queue
import threading
import time
from types import SimpleNamespace

import pytest
from app.domain.enums import SinkType
from app.runtime_child.acknowledged_dataflow import AcknowledgedDataFlow
from app.runtime_child.acknowledged_monitor import AcknowledgedDataFlowMonitor
from app.runtime_child.driver import RuntimePhase
from app.runtime_child.morelia import MoreliaRuntime

from Morelia.Watchdog.watchdog import Watchdog


class PhysicalSource:
    def __init__(self, port):
        self.port = port

    def get_dict(self):
        return {"port": self.port}

    def write_read(self, **kwargs):
        return SimpleNamespace(command_number=1)


class ProcessBoundary:
    def __init__(self, starts, index):
        self.pid = 100 + index
        self.exitcode = None
        self.alive = True
        self.starts = starts
        self.index = index

    def is_alive(self):
        return self.alive

    def start(self):
        self.starts.append(self.index)

    def close(self):
        pass


def eventually(predicate, message, timeout=3):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    assert predicate(), message


@pytest.fixture
def rig(monkeypatch):
    import multiprocessing as mp

    monkeypatch.setattr(
        mp, "Manager", lambda: SimpleNamespace(dict=dict, shutdown=lambda: None)
    )
    reports, starts, resets = [], [], []
    entered, release = threading.Event(), threading.Event()
    flows = tuple(
        SimpleNamespace(
            device_id=f"device-{i}",
            port=f"COM{i + 1}",
            sinks=(SimpleNamespace(sink_id=f"sink-{i}", type=SinkType.PVFS),),
        )
        for i in range(3)
    )
    runtime = MoreliaRuntime(
        manifest=SimpleNamespace(
            dataflow_id="oracle",
            device_flows=flows,
            policy="automate",
            duration_seconds=None,
        ),
        on_report=reports.append,
        report_interval_sec=0.025,
        stream_interval_sec=0.02,
        shutdown_timeout_sec=0.1,
    )
    flow = AcknowledgedDataFlow([(PhysicalSource(f"COM{i + 1}"), []) for i in range(3)])
    flow._workers = [ProcessBoundary(starts, i) for i in range(3)]
    flow._manual_stop_events = [threading.Event() for _ in range(3)]
    flow._acquisition_guard = runtime._check_cancelled
    watchdog = Watchdog(
        flow,
        failure_threshold=10000,
        max_heartbeat_age_sec=20,
        recovery_policy="recommend",
        dataflow_monitor_factory=AcknowledgedDataFlowMonitor,
        port_presence_checker=lambda *args, **kwargs: True,
    )
    monitor = watchdog.dataflow_monitor

    def stop_process(worker, stop_event, stream_index, join_timeout_sec, **kwargs):
        if worker is not None:
            worker.alive = False
            worker.exitcode = 0
        return {"ok": True, "worker_exited": True, "teardown_confirmed": True}

    def reset(index):
        resets.append(index)
        entered.set()
        assert release.wait(5), "test did not release physical reset boundary"
        return {"ok": True}

    monkeypatch.setattr(monitor, "_stop_worker", stop_process)
    monkeypatch.setattr(monitor, "reset_stream_device", reset)
    monkeypatch.setattr(
        monitor,
        "_make_worker",
        lambda **kw: ProcessBoundary(starts, kw["stream_index"]),
    )
    monitor._reconstruction_hook = lambda index, *args, **kwargs: flow._network[index]
    runtime._watchdog = watchdog
    runtime._flowgraph = flow
    runtime._phase = RuntimePhase.RUNNING
    runtime._sink_error_queue = queue.Queue()
    runtime._startup_event.set()

    def packet(index, count, when=None):
        health = monitor._find_health_sink(index)
        health._shared_status[f"{health._stream_name}.last_data_time"] = (
            when or time.time()
        )
        health._shared_status[f"{health._stream_name}.packet_count"] = count

    for i in range(3):
        packet(i, 10)
    if os.environ.get("ORACLE_NEGATIVE_CONTROL"):
        original = runtime._request_sink_recovery

        def synchronous(*args):
            original(*args)
            runtime._sink_recovery_worker._thread.join(2)

        monkeypatch.setattr(runtime, "_request_sink_recovery", synchronous)
    reporter = threading.Thread(target=runtime._run_watchdog_loop, daemon=True)
    reporter.start()

    def fail(index):
        runtime._sink_error_queue.put(
            {
                "source_id": f"device-{index}",
                "sink_id": f"sink-{index}",
                "state": "terminal",
                "output_id": f"output-{index}",
                "segment_index": 0,
                "message": "independent writer failure",
            }
        )

    obj = SimpleNamespace(
        runtime=runtime,
        monitor=monitor,
        watchdog=watchdog,
        reports=reports,
        starts=starts,
        resets=resets,
        entered=entered,
        release=release,
        fail=fail,
        packet=packet,
        reporter=reporter,
    )
    try:
        eventually(
            lambda: any(
                r.diagnostics["streams"][1]["health"] == "healthy" for r in reports
            ),
            "real healthy watcher did not observe initial packets",
        )
        yield obj
    finally:
        runtime.request_cancel()
        release.set()
        recovery = runtime._sink_recovery_worker
        if recovery is not None:
            recovery.close(4)
        watchdog.stop()
        reporter.join(4)
        monitor.close()


def test_live_reports_continue_during_real_monitor_reset(rig):
    rig.fail(0)
    assert rig.entered.wait(3), "real monitor never reached reset boundary"
    before = len(rig.reports)
    rig.packet(1, 27)
    for _ in range(4):
        rig.fail(0)

    def continued():
        later = rig.reports[before:]
        return len(later) >= 3 and any(
            r.diagnostics["streams"][1]["heartbeat"]["packet_count"] == 27
            for r in later
        )

    eventually(
        continued,
        "combined reports stopped while device reset was blocked",
        timeout=0.8,
    )
    during = rig.reports[before:]
    assert any(
        r.diagnostics["streams"][0]["recovery"]["progress"]["stage"]
        == "resetting_device"
        for r in during
    )
    assert all(
        r.diagnostics["streams"][0]["heartbeat"]["packet_count"] == 10 for r in during
    )
    assert rig.resets == [0]
    assert rig.starts == []
    rig.release.set()
    eventually(lambda: rig.starts == [0], "replacement process did not start")
    eventually(
        lambda: any(
            r.diagnostics["streams"][0]["heartbeat"]["status"] == "missing"
            for r in rig.reports
        ),
        "replacement inherited fabricated heartbeat",
    )
    assert rig.resets == [0]


def test_stop_cancels_active_reset_and_queued_device(rig):
    rig.fail(0)
    assert rig.entered.wait(3)
    rig.fail(2)
    eventually(
        lambda: "device-2" in rig.runtime._sink_recovery_attempted,
        "second failed device was not queued",
    )
    with pytest.raises(RuntimeError, match="Sink recovery worker has not exited"):
        rig.runtime.stop()
    assert rig.runtime._local_cancel.is_set()
    rig.fail(1)
    rig.release.set()
    rig.runtime._sink_recovery_worker.close(3)
    assert rig.starts == []
    assert rig.resets == [0]
    assert all(event.is_set() for event in rig.runtime._flowgraph._manual_stop_events)


def test_worker_preserves_latest_queued_generation_without_queue_overflow():
    from app.runtime_child.sink_recovery import SinkRecoveryWorker

    cancel, entered, release = threading.Event(), threading.Event(), threading.Event()
    worker = SinkRecoveryWorker(cancel, capacity=2)
    called = []

    def blocked(progress):
        entered.set()
        assert release.wait(3)
        return {"ok": True}

    def latest(progress):
        called.append("latest")
        return {"ok": True}

    try:
        worker.request("a", {"sink": "a1"}, blocked)
        assert entered.wait(1)
        for generation in range(20):
            output = str(generation)
            worker.supersede("b", "sink", output)
            worker.request("b", {"sink": output}, latest)
        release.set()
        eventually(
            lambda: called == ["latest"],
            "latest queued generation was lost or duplicated",
        )
    finally:
        cancel.set()
        release.set()
        worker.close(3)


def test_worker_serializes_new_generation_while_prior_generation_finishes():
    from app.runtime_child.sink_recovery import SinkRecoveryWorker

    cancel, entered, release = threading.Event(), threading.Event(), threading.Event()
    worker = SinkRecoveryWorker(cancel, capacity=1)
    called = []

    def first(progress):
        called.append("first started")
        entered.set()
        assert release.wait(3)
        called.append("first finished")
        return {"ok": True}

    def successor(progress):
        called.append("successor")
        return {"ok": True}

    try:
        worker.request("a", {"sink": "first"}, first)
        assert entered.wait(1)
        worker.request("a", {"sink": "second"}, successor)
        worker.request("a", {"sink": "second"}, successor)
        assert called == ["first started"]
        release.set()
        eventually(
            lambda: called == ["first started", "first finished", "successor"],
            "new generation failure disappeared while prior recovery was finishing",
        )
    finally:
        cancel.set()
        release.set()
        worker.close(3)
