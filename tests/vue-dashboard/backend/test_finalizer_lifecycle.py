"""Verify finalizer ownership across Windows launchers and descendants."""

import json
import os
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest
from app.finalizer_process.driver import FinalizerProcessDriver
from app.runtime_host.process_evidence import ProcessState, probe_process

_CHILD = r'''
import json, os, subprocess, sys, time
from pathlib import Path
from app.finalizer_process.driver import install_finalizer_guard
worker_id, marker, record, mode, parent_pid = sys.argv[1:]
guard = install_finalizer_guard(worker_id, marker, int(parent_pid))
child_record = record + '.child'
child = subprocess.Popen([sys.executable, '-c',
    'import os,sys,time;from pathlib import Path;Path(sys.argv[1]).write_text(str(os.getpid()));time.sleep(120)',
    child_record], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
deadline = time.monotonic() + 15
while not Path(child_record).exists():
    if time.monotonic() >= deadline:
        raise RuntimeError('descendant did not start')
    time.sleep(.01)
Path(record).write_text(json.dumps({'worker':os.getpid(), 'launcher':child.pid,
    'descendant':int(Path(child_record).read_text())}))
if mode != 'no_ready':
    print('READY', flush=True)
if mode == 'exit':
    os._exit(0)
time.sleep(120)
'''


def _driver(tmp_path, modes, *, ready_timeout=10):
    launches = []

    def popen(args, **kwargs):
        record = tmp_path / f"pids-{len(launches)}.json"
        worker_id = args[args.index("--worker-id") + 1]
        marker = args[args.index("--containment-marker") + 1]
        parent_pid = args[args.index("--parent-pid") + 1]
        mode = modes[min(len(launches), len(modes) - 1)]
        process = subprocess.Popen(
            [sys.executable, "-c", _CHILD, worker_id, marker, str(record), mode, parent_pid],
            **kwargs,
        )
        launches.append((process, record))
        return process

    return FinalizerProcessDriver(
        popen=popen, start_monitor=False, ready_timeout_seconds=ready_timeout
    ), launches


def _assert_exited(launch):
    process, record = launch
    assert process.poll() is not None
    pids = json.loads(record.read_text())
    assert all(probe_process(pid).state == ProcessState.DEAD for pid in pids.values()), pids


@pytest.mark.skipif(os.name != "posix", reason="POSIX process groups")
@pytest.mark.parametrize("crash", [False, True])
def test_posix_driver_releases_attempt_and_descendant(tmp_path, crash):
    script = tmp_path / "coordinator.py"
    script.write_text("""
import json, os, subprocess, sys, time
from pathlib import Path
from app.finalizer_process.attempt import start_attempt
from app.services.output_finalization import MergeRequest

def hang(request):
    child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)'])
    Path(request.base_path).write_text(json.dumps([os.getpid(), child.pid]))
    time.sleep(120)

if __name__ == '__main__':
    record = Path(sys.argv[1])
    request = MergeRequest('logical', 'attempt', 1, 'csv', str(record), str(record.parent), ())
    attempt = start_attempt(hang, request, timeout=60, heartbeat_interval=1,
                            heartbeat=lambda: None, progress=lambda *_: None)
    while not record.exists():
        time.sleep(.01)
    print('READY', flush=True)
    time.sleep(120)
""")
    records = []

    def spawn(args, **kwargs):
        record = tmp_path / f"generation-{len(records)}"
        records.append(record)
        return subprocess.Popen([sys.executable, str(script), str(record)], **kwargs)

    driver = FinalizerProcessDriver(popen=spawn, start_monitor=False)
    try:
        driver.start()
        if crash:
            driver.process.kill()
            driver.process.wait(timeout=5)
            deadline = time.monotonic() + 5
            pids = json.loads(records[0].read_text())
            while any(probe_process(pid).state != ProcessState.DEAD for pid in pids):
                assert time.monotonic() < deadline, pids
                time.sleep(.02)
            assert driver.check_and_restart()
        driver.stop()
        for record in records:
            assert all(probe_process(pid).state == ProcessState.DEAD
                       for pid in json.loads(record.read_text()))
    finally:
        driver.stop()


@pytest.mark.skipif(sys.platform != "win32", reason="Windows launcher and Job Object boundary")
def test_stop_releases_native_worker_and_descendants(tmp_path):
    driver, launches = _driver(tmp_path, ["ready"])
    try:
        driver.start()
        assert driver.process.poll() is None
        driver.stop()
        assert driver.process is None
        _assert_exited(launches[0])
        driver.stop()
    finally:
        driver.stop()


@pytest.mark.skipif(sys.platform != "win32", reason="Windows launcher and Job Object boundary")
def test_restart_releases_previous_generation_before_replacement(tmp_path):
    driver, launches = _driver(tmp_path, ["exit", "ready"])
    try:
        driver.start()
        launches[0][0].wait(timeout=10)
        assert driver.check_and_restart()
        assert len(launches) == 2
        _assert_exited(launches[0])
        driver.stop()
        _assert_exited(launches[1])
    finally:
        driver.stop()


@pytest.mark.skipif(sys.platform != "win32", reason="Windows launcher and Job Object boundary")
def test_readiness_timeout_releases_enrolled_tree(tmp_path):
    driver, launches = _driver(tmp_path, ["no_ready"], ready_timeout=3)
    with pytest.raises(RuntimeError, match="did not become ready"):
        driver.start()
    assert driver.process is None
    _assert_exited(launches[0])
    driver.stop()


def test_uncertain_release_does_not_replace_or_forget_worker(monkeypatch, tmp_path):
    import app.finalizer_process.driver as driver_module
    from app.watchdog_process import process_tree

    monkeypatch.setattr(driver_module.sys, "platform", "win32")
    monkeypatch.setattr(
        process_tree, "cleanup_owned_process_tree",
        lambda *a, **kw: SimpleNamespace(released=False, reason="unconfirmed"),
    )
    calls = []
    driver = FinalizerProcessDriver(popen=lambda *a, **kw: calls.append(a), start_monitor=False)
    previous = SimpleNamespace(poll=lambda: 1)
    driver._process = previous
    driver._worker_id = "previous"
    driver._marker = tmp_path / "missing"
    with pytest.raises(RuntimeError, match="release is unconfirmed"):
        driver.check_and_restart()
    assert driver.process is previous
    assert not calls


@pytest.mark.skipif(sys.platform != "win32", reason="Windows launcher and Job Object boundary")
def test_killing_only_launcher_leaves_native_worker_alive(tmp_path):
    driver, launches = _driver(tmp_path, ["ready"])
    try:
        driver.start()
        process, record = launches[0]
        pids = json.loads(record.read_text())
        assert process.pid != pids["worker"]
        process.kill()
        process.wait(timeout=5)
        assert probe_process(pids["worker"]).state == ProcessState.ALIVE
    finally:
        driver.stop()
    _assert_exited(launches[0])


@pytest.mark.skipif(sys.platform != "win32", reason="Windows parent handle and Job Object boundary")
def test_backend_crash_releases_finalizer_and_descendants(tmp_path):
    from app.watchdog_process.process_tree import cleanup_owned_process_tree

    child_script = tmp_path / "child.py"
    child_script.write_text(_CHILD)
    record = tmp_path / "children.json"
    parent_record = tmp_path / "parent.json"
    supervisor = r'''
import json, os, subprocess, sys, time
from pathlib import Path
from app.finalizer_process.driver import FinalizerProcessDriver
script, record, parent_record = sys.argv[1:]
def spawn(args, **kwargs):
    worker_id = args[args.index('--worker-id') + 1]
    marker = args[args.index('--containment-marker') + 1]
    return subprocess.Popen([sys.executable, script, worker_id, marker, record,
        'ready', str(os.getpid())], **kwargs)
driver = FinalizerProcessDriver(popen=spawn, start_monitor=False)
driver.start()
Path(parent_record).write_text(json.dumps({'parent':os.getpid(),
    'launcher':driver.process.pid, 'worker_id':driver._worker_id, 'marker':str(driver._marker)}))
time.sleep(120)
'''
    parent = subprocess.Popen(
        [sys.executable, "-c", supervisor, str(child_script), str(record), str(parent_record)],
        stdout=subprocess.DEVNULL,
    )
    metadata = None
    try:
        deadline = time.monotonic() + 15
        while not parent_record.exists():
            assert parent.poll() is None
            assert time.monotonic() < deadline
            time.sleep(.02)
        metadata = json.loads(parent_record.read_text())
        pids = [metadata["launcher"], *json.loads(record.read_text()).values()]
        os.kill(metadata["parent"], signal.SIGTERM)
        parent.wait(timeout=5)
        deadline = time.monotonic() + 5
        while any(probe_process(pid).state != ProcessState.DEAD for pid in pids):
            assert time.monotonic() < deadline, pids
            time.sleep(.02)
    finally:
        if metadata is not None:
            cleanup_owned_process_tree(
                metadata["marker"], watchdog_id=metadata["worker_id"],
                dataflow_id="output-finalizer", manifest_hash=metadata["worker_id"],
                deadline=time.monotonic() + 5,
            )
            if probe_process(metadata["parent"]).state == ProcessState.ALIVE:
                os.kill(metadata["parent"], signal.SIGTERM)
        if parent.poll() is None:
            parent.kill()
        parent.wait(timeout=5)


def test_restart_stops_background_workers_before_hard_exit(app, client, monkeypatch):
    import app.api.runtimes as api

    events = []
    app.extensions["host_supervisor"] = SimpleNamespace(
        quiesce=lambda: events.append("quiesce") or {"tracked_runtime_count": 2}
    )
    app.extensions["scheduled_run_coordinator"] = SimpleNamespace(
        stop=lambda: events.append("scheduler")
    )
    app.extensions["finalizer_process_driver"] = SimpleNamespace(
        stop=lambda: events.append("finalizer")
    )
    monkeypatch.setattr(api, "_schedule_process_shutdown", lambda: events.append("exit"))
    response = client.post("/api/v1/runtimes/control-plane-restart")
    assert response.status_code == 202
    assert events == ["quiesce", "scheduler", "finalizer", "exit"]


def test_unconfirmed_finalizer_prevents_backend_exit(app, client, monkeypatch):
    import app.api.runtimes as api

    exits = []
    app.extensions["host_supervisor"] = SimpleNamespace(
        quiesce=lambda: {"tracked_runtime_count": 0}
    )

    def refuse():
        raise RuntimeError("output finalizer release is unconfirmed")

    app.extensions["finalizer_process_driver"] = SimpleNamespace(stop=refuse)
    monkeypatch.setattr(api, "_schedule_process_shutdown", lambda: exits.append(True))
    with pytest.raises(RuntimeError, match="release is unconfirmed"):
        client.post("/api/v1/runtimes/control-plane-restart")
    assert not exits
