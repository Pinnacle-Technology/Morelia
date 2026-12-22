"""Public Watchdog lifecycle with real DataFlow processes and watcher threads."""

import multiprocessing as mp
import threading
import time
from queue import Empty, Queue
from types import SimpleNamespace

import pytest

from Morelia.Stream.data_flow import DataFlow
from Morelia.Watchdog.watchdog import DeviceWatcher, StreamWatcher, Watchdog


TIMEOUT = 15


class SimulatedPod:
    """A reconstructible device whose reads can time out across worker restarts."""

    sample_rate = 50

    def __init__(self, port, stalled=None, use_d2xx=True):
        self.port = port
        self.stalled = stalled
        self._port = None
        self._use_d2xx = use_d2xx
        self.cleaned = False

    def get_dict(self):
        return dict(port=self.port, stalled=self.stalled, use_d2xx=self._use_d2xx)

    def open_port(self):
        self._port = object()

    open_port_for_reset = open_port

    def close_port(self):
        self._port = None

    def cleanup(self):
        self.close_port()
        self.cleaned = True

    def write_packet(self, cmd, payload):
        assert (cmd, payload) == ("STREAM", 0)

    def read_pod_packet(self, **kwargs):
        raise TimeoutError("reset buffer empty")

    def write_read(self, cmd, timeout_sec):
        if cmd == "PING":
            return
        assert cmd == "GET SAMPLE RATE"
        return SimpleNamespace(payload=(self.sample_rate,))

    def obtain_read_queue(self):
        return Queue()

    def check_write_queue(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close_port()

    def read_pod_packet_streaming(self, **kwargs):
        time.sleep(1 / self.sample_rate)  # Pace the simulated source.
        if self.stalled is not None and self.stalled.is_set():
            raise TimeoutError("no samples")
        return object()


def wait_for(reports, description, predicate):
    """Consume reports in order so a one-poll transition cannot be missed."""
    deadline = time.monotonic() + TIMEOUT
    last = None
    while time.monotonic() < deadline:
        try:
            last = reports.get(timeout=max(0, deadline - time.monotonic()))
        except Empty:
            break
        if predicate(last):
            return last
    pytest.fail(f"Timed out waiting for {description}. Last report was {last}")


def watcher_threads():
    return {t for t in threading.enumerate() if isinstance(t, (StreamWatcher, DeviceWatcher))}


@pytest.fixture(autouse=True)
def check_cleanup():
    children = set(mp.active_children())
    threads = watcher_threads()
    yield
    assert not watcher_threads() - threads
    assert not set(mp.active_children()) - children


@pytest.fixture
def session(request):
    threads = watcher_threads()
    stalled = mp.Event()
    unplugged = threading.Event()
    flow = DataFlow([(SimulatedPod("primary", stalled), []), (SimulatedPod("sibling"), [])])
    watchdog = Watchdog(
        flow, devices=[SimulatedPod("standalone")],
        port_presence_checker=lambda index: index != 0 or not unplugged.is_set(),
        recovery_policy=request.param, failure_threshold=2,
        max_heartbeat_age_sec=1, first_packet_timeout_sec=TIMEOUT,
    )
    allow_restart = threading.Event()
    allow_restart.set()
    streams = [Queue(), Queue()]
    devices = Queue()

    def publish(index, report):
        streams[index].put(report)
        # Hold the automatic command reservation while the operator tries it.
        if index == 0 and report["action"]["taken"] == "recovery_restarting_stream":
            allow_restart.wait(TIMEOUT)

    try:
        ready = watchdog.preflight(attempts=1)
        assert ready["ok"]
        assert set(ready["devices"]) == {"primary", "sibling", "standalone"}
        flow.collect()
        with pytest.raises(RuntimeError, match="workers already own the ports"):
            watchdog.preflight()
        watchdog.spawn_threads(
            stream_interval=0.05, device_interval=0.05, timeout_sec=0.2,
            on_stream_result=publish, on_device_result=lambda key, report: devices.put(report),
        )
        wait_for(devices, "standalone ping", lambda r: r["status"] == "connected")
        for reports in streams:
            wait_for(reports, "initial samples", lambda r: r["stream_health"] == "healthy")
        initial = watchdog.get_report(verbose=True)
        assert initial["watchdog_status"] == "ok"
        assert initial["devices"]["standalone"]["status"] == "connected"
        watchers = watcher_threads() - threads
        assert len(watchers) == 3
        yield SimpleNamespace(
            watchdog=watchdog, watchers=watchers, stalled=stalled, unplugged=unplugged,
            allow_restart=allow_restart,
            primary=streams[0], sibling=streams[1], initial=initial["streams"],
        )
    finally:
        allow_restart.set()
        watchdog.close()
        assert all(source.cleaned for source, _ in flow._network)


@pytest.mark.parametrize("session", ["automate"], indirect=True)
def test_auto_recovery_excludes_manual_restart_and_keeps_sibling_live(session):
    watchdog = session.watchdog
    primary, sibling = session.initial
    session.allow_restart.clear()
    session.stalled.set()
    fault = wait_for(session.primary, "stall shutdown",
                     lambda r: r["action"]["taken"] == "stopped_stream_waiting_for_reconnect")
    assert fault["failure_reason"] == "heartbeat_stale"
    wait_for(session.primary, "automatic restart",
             lambda r: r["action"]["taken"] == "recovery_restarting_stream")
    during = watchdog.get_report(verbose=True)
    assert during["watchdog_status"] == "degraded"
    command = watchdog.stream_command(0, "restart_stream", requested_by="operator", blocking=False)
    assert not command["ok"]
    assert command["status"] == "busy"
    assert command["busy"]["command"] == "auto_recovery"

    count = during["streams"][1]["signals"]["heartbeat"]["packet_count"]
    live = wait_for(session.sibling, "more sibling samples during recovery",
                    lambda r: r["signals"]["heartbeat"]["packet_count"] > count)
    assert live["stream_health"] == "healthy"
    assert live["signals"]["worker"]["pid"] == sibling["signals"]["worker"]["pid"]
    session.allow_restart.set()
    waiting = wait_for(session.primary, "replacement worker",
                       lambda r: r["action"]["taken"] == "waiting_for_heartbeat")
    assert waiting["signals"]["heartbeat"]["status"] == "missing"
    replacement = waiting["signals"]["worker"]["pid"]
    assert replacement != primary["signals"]["worker"]["pid"]

    session.stalled.clear()
    restored = wait_for(session.primary, "verified recovery",
                        lambda r: r["action"]["taken"] == "connection_restored")
    assert restored["signals"]["worker"]["pid"] == replacement
    assert restored["signals"]["heartbeat"]["status"] == "fresh"
    assert restored["recovery_progress"]["verification"] == "data"
    assert restored["action"]["detail"]["recovery_attempt"]["current"] == 1
    assert watchdog.get_report()["watchdog_status"] == "ok"
    watchdog.stop()
    # stop() joins watchers. Only close() should stop the acquisition processes.
    assert all(not watcher.is_alive() for watcher in session.watchers)
    workers = watchdog.dataflow_monitor.get_all_stream_status()
    assert [w["worker_status"] for w in workers] == ["alive", "alive"]
    assert [w["worker_pid"] for w in workers] == [replacement, sibling["signals"]["worker"]["pid"]]


@pytest.mark.parametrize("session", ["automate"], indirect=True)
def test_unplug_and_replug_waits_for_data_from_replacement(session):
    session.stalled.set()
    session.unplugged.set()
    unplug = wait_for(session.primary, "unplug detection",
                      lambda r: r["action"]["taken"] == "unplug_detected")
    episode = unplug["action"]["detail"]["disconnect"]["episode_id"]
    assert unplug["failure_reason"] == "port_absent_heartbeat_window"
    expired = wait_for(session.primary, "heartbeat deadline",
                       lambda r: r["action"]["taken"] == "heartbeat_age_exceeded")
    assert expired["action"]["detail"]["disconnect"]["episode_id"] == episode
    absent = wait_for(session.primary, "waiting for the absent port",
                      lambda r: r["action"]["taken"] == "waiting_for_port")
    assert absent["signals"]["worker"]["status"] == "missing"
    assert absent["action"]["detail"]["hardware_present"] is False
    assert session.watchdog.get_report()["watchdog_status"] == "degraded"

    # Restore port visibility independently of sample delivery.
    session.unplugged.clear()
    pending = wait_for(
        session.primary, "first heartbeat check after replug",
        lambda r: r["action"]["taken"] == "waiting_for_heartbeat"
        and r["action"]["detail"]["heartbeat_verify"]["attempts_used"] > 0,
    )
    assert pending["recovery_event"]["status"] == "pending"
    assert pending["signals"]["heartbeat"]["status"] == "missing"
    replacement = pending["signals"]["worker"]["pid"]
    assert replacement != session.initial[0]["signals"]["worker"]["pid"]
    assert session.watchdog.get_report()["watchdog_status"] == "degraded"

    session.stalled.clear()
    restored = wait_for(session.primary, "recovery after replug",
                        lambda r: r["action"]["taken"] == "connection_restored")
    assert restored["signals"]["worker"]["pid"] == replacement
    assert restored["signals"]["heartbeat"]["status"] == "fresh"
    assert restored["recovery_event"]["status"] == "succeeded"
    disconnect = restored["action"]["detail"]["disconnect"]
    assert disconnect["episode_id"] == episode
    assert disconnect["recording_continued"] is False
    assert session.watchdog.get_report()["watchdog_status"] == "ok"


@pytest.mark.parametrize("session", ["recommend"], indirect=True)
def test_operator_restart_requires_fresh_samples(session):
    session.stalled.set()
    fault = wait_for(session.primary, "operator intervention",
                     lambda r: r["action"]["taken"] == "needs_action")
    assert fault["initiating_failure_reason"] == "heartbeat_stale"
    assert "restart_stream" in fault["action"]["detail"]["recommended_commands"]
    result = session.watchdog.stream_command(0, "restart_stream", requested_by="operator")
    assert result["ok"], result
    pid = result["result"]["worker_pid"]
    assert pid != session.initial[0]["signals"]["worker"]["pid"]
    pending = wait_for(session.primary, "replacement startup",
                       lambda r: r["failure_reason"] == "first_packet_pending")
    assert pending["signals"]["heartbeat"]["status"] == "missing"
    assert pending["stream_health"] != "healthy"
    session.stalled.clear()
    healthy = wait_for(session.primary, "operator recovery", lambda r: r["stream_health"] == "healthy")
    assert healthy["signals"]["worker"]["pid"] == pid
    assert healthy["signals"]["heartbeat"]["status"] == "fresh"
    assert session.watchdog.get_report()["watchdog_status"] == "ok"


def test_failed_preflight_reports_bad_source_and_raises_by_default():
    bad = SimulatedPod("bad")
    bad.sample_rate = 0
    flow = DataFlow([(bad, []), (SimulatedPod("good"), [])])
    watchdog = Watchdog(flow)
    try:
        result = watchdog.preflight(attempts=2, require_ready=False)
        assert not result["ok"]
        assert result["devices"]["good"]["ok"]
        failure = result["devices"]["bad"]
        assert not failure["ok"]
        assert failure["attempts_used"] == 2
        assert "GET SAMPLE RATE" in failure["error"]
        with pytest.raises(RuntimeError, match="preflight failed.*bad"):
            watchdog.preflight(attempts=1)
        assert flow.worker_exitcodes == ()
        assert watchdog.get_report()["streams"] == []
    finally:
        watchdog.close()


def test_close_releases_reconnected_standalone_device():
    handles = []

    class ReconnectingPod(SimulatedPod):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.open_port()
            handles.append(self)

        def write_read(self, cmd, timeout_sec):
            if self is handles[0]:
                raise TimeoutError("original handle stopped responding")
            return super().write_read(cmd, timeout_sec)

    original = ReconnectingPod("standalone")
    watchdog = Watchdog(devices=[original])
    reports = Queue()
    try:
        watchdog.spawn_threads(
            stream_interval=1, device_interval=1, timeout_sec=0.1,
            on_stream_result=None, on_device_result=lambda key, report: reports.put(report),
        )
        wait_for(reports, "successful reconnect", lambda r: r["status"] == "reconnected")
        _, replacement = handles
        assert original._port is None
        assert replacement._port is not None
    finally:
        watchdog.close()
        watchdog.close()

    assert replacement.cleaned
    assert replacement._port is None
    assert not original.cleaned  # The application still owns the original device.
    original.cleanup()
