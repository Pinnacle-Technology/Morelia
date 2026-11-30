"""Exercise attempt concurrency and cleanup through real spawned processes."""

import os
import subprocess
import sys
import threading
import time
from contextlib import suppress
from dataclasses import replace
from pathlib import Path

import psutil
import pytest
from app.finalizer_process.attempt import (
    report_progress,
    report_work,
    run_attempt,
    start_attempt,
)
from app.services.output_finalization import MergeRequest, MergeResult


def _request(tmp_path, name):
    return MergeRequest(
        logical_sink_id=name, finalization_id=name, fence_token=1,
        sink_type="csv", base_path=str(tmp_path / name), temp_dir=str(tmp_path),
        components=(),
    )


def _barrier_merger(request):
    Path(request.base_path + ".started").write_text(str(os.getpid()))
    deadline = time.monotonic() + 3
    while len(list(Path(request.temp_dir).glob("*.started"))) != 2:
        if time.monotonic() >= deadline:
            return MergeResult(ok=False, reason="second attempt never overlapped")
        time.sleep(.01)
    report_progress("verifying", {"pid": os.getpid()})
    return MergeResult(ok=True)


def _healthy_merger(request):
    report_progress("verifying", {"pid": os.getpid()})
    time.sleep(.3)
    return MergeResult(ok=True)


def _crash_merger(request):
    os._exit(17)


def _many_progress_messages(request):
    for number in range(40):
        report_progress("verifying", {"number": number})
    return MergeResult(ok=True)


def _hang_with_descendant(request):
    child = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        creationflags=subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0,
    )
    report_progress("recovering", {"child_pid": child.pid})
    time.sleep(60)


def _report_work_then_fail(request):
    for _ in range(24):
        report_work(force=True)
        time.sleep(.1)
    return MergeResult(ok=False, reason="work finished")


def _start(merger, request, *, timeout=8, heartbeat=lambda: None, progress=lambda *_: None):
    return start_attempt(
        merger, request, timeout=timeout, heartbeat_interval=.05,
        heartbeat=heartbeat, progress=progress,
    )


def _drain(attempts):
    results = [None] * len(attempts)
    deadline = time.monotonic() + 15
    try:
        while not all(attempt.done for attempt in attempts):
            assert time.monotonic() < deadline, "attempt lifecycle did not terminate"
            for i, attempt in enumerate(attempts):
                if not attempt.done:
                    result = attempt.poll()
                    if result is not None:
                        results[i] = result
            time.sleep(.005)
    finally:
        for attempt in attempts:
            attempt.cancel()
        while any(not attempt.done for attempt in attempts) and time.monotonic() < deadline + 10:
            for attempt in attempts:
                if not attempt.done:
                    with suppress(Exception):
                        attempt.poll()
            time.sleep(.005)
    return results


def test_two_attempts_overlap_and_callbacks_stay_on_coordinator_thread(tmp_path):
    callback_threads = []
    events = []
    owner = threading.get_ident()

    def heartbeat():
        callback_threads.append(threading.get_ident())

    def progress(phase, details):
        callback_threads.append(threading.get_ident())
        events.append((phase, details))

    attempts = [
        _start(_barrier_merger, _request(tmp_path, name), heartbeat=heartbeat, progress=progress)
        for name in ("first", "second")
    ]
    results = _drain(attempts)
    assert all(result.ok for result in results), results
    assert len(events) == 2
    assert callback_threads and set(callback_threads) == {owner}
    assert all(attempt.released and not attempt.process.is_alive() for attempt in attempts)


def test_single_attempt_cannot_satisfy_overlap_control(tmp_path):
    result = run_attempt(
        _barrier_merger, _request(tmp_path, "alone"), timeout=8,
        heartbeat_interval=.1, heartbeat=lambda: None, progress=lambda *_: None,
    )
    assert not result.ok and result.reason == "second attempt never overlapped"


def test_crashed_attempt_does_not_cancel_healthy_sibling(tmp_path):
    attempts = [
        _start(_crash_merger, _request(tmp_path, "crashed")),
        _start(_healthy_merger, _request(tmp_path, "healthy")),
    ]
    failed, healthy = _drain(attempts)
    assert not failed.ok and "without a result" in failed.reason
    assert healthy.ok
    assert all(attempt.released for attempt in attempts)
    assert not list(tmp_path.glob("*.containment.json"))


@pytest.mark.skipif(sys.platform != "win32", reason="Windows job containment")
def test_unconfirmed_release_preserves_marker(tmp_path):
    request = _request(tmp_path, "unconfirmed")
    attempt = _start(_healthy_merger, request)
    attempt.process.join(timeout=8)
    assert not attempt.process.is_alive()
    marker = Path(f"{request.base_path}.finalization.{request.finalization_id}.containment.json")
    assert marker.is_file()
    marker.write_text("{}")

    result, = _drain([attempt])

    assert not attempt.released
    assert result.reason == "finalization process tree did not release"
    assert marker.read_text() == "{}"


def test_exited_child_result_survives_bounded_message_draining(tmp_path):
    events = []
    attempt = _start(
        _many_progress_messages, _request(tmp_path, "many-messages"),
        progress=lambda _, details: events.append(details["number"]),
    )
    attempt.process.join(timeout=4)
    assert not attempt.process.is_alive(), "control must exit with more than one poll of messages"
    result, = _drain([attempt])
    assert result.ok
    assert events == list(range(40))
    assert attempt.released


@pytest.mark.parametrize("cancel", [False, True])
def test_timeout_or_cancel_releases_descendants_and_preserves_sibling(tmp_path, cancel):
    descendants = []
    heartbeats = []
    hanging = _start(
        _hang_with_descendant, _request(tmp_path, "hanging"), timeout=3,
        progress=lambda _, details: descendants.append(details["child_pid"]),
    )
    healthy = _start(
        _healthy_merger, _request(tmp_path, "healthy"),
        heartbeat=lambda: heartbeats.append(time.monotonic()),
    )
    deadline = time.monotonic() + 8
    while cancel and not descendants:
        assert time.monotonic() < deadline
        hanging.poll()
        healthy.poll()
        time.sleep(.005)
    if cancel:
        hanging.cancel()
    results = _drain([hanging, healthy])
    # The healthy result may have arrived while waiting for the descendant announcement.
    healthy_result = results[1] or healthy.poll()
    assert healthy_result.ok
    assert not results[0].ok
    assert ("cancelled" if cancel else "timed out") in results[0].reason
    assert descendants and all(not psutil.pid_exists(pid) for pid in descendants)
    assert heartbeats
    assert hanging.released and healthy.released


def test_callback_failure_is_raised_only_after_child_cleanup(tmp_path):
    descendants = []

    def lost_claim(_, details):
        descendants.append(details["child_pid"])
        raise RuntimeError("claim no longer belongs to this coordinator")

    attempt = _start(_hang_with_descendant, _request(tmp_path, "lost-claim"), progress=lost_claim)
    deadline = time.monotonic() + 12
    with pytest.raises(RuntimeError, match="claim no longer"):
        while time.monotonic() < deadline:
            attempt.poll()
            time.sleep(.005)
        pytest.fail("callback failure was not returned")
    assert attempt.done and attempt.released
    assert descendants and all(not psutil.pid_exists(pid) for pid in descendants)


def test_pvfs_work_keeps_only_its_own_inactivity_deadline_alive(tmp_path):
    active = _start(
        _report_work_then_fail,
        replace(_request(tmp_path, "active"), sink_type="pvfs", finalization_required=True),
        timeout=1.5,
    )
    idle = _start(_hang_with_descendant, _request(tmp_path, "idle"), timeout=1.5)
    completed, expired = _drain([active, idle])
    assert completed.reason == "work finished"
    assert "timed out" in expired.reason
    assert active.released and idle.released
