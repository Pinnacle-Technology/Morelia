import errno
import subprocess
import sys
import tempfile
import time

import pytest
from app.domain.enums import PolicyMode, SinkType
from app.runtime_host.manifest import MANIFEST_SCHEMA_VERSION, DeviceFlow, Manifest
from app.runtime_host.watchdog_process_driver import WatchdogProcessDriver


@pytest.mark.parametrize("log_failures", [1, 3], ids=["transient", "budget-exhausted"])
def test_watchdog_log_failure_after_original_exits(tmp_path, monkeypatch, log_failures):
    manifest = Manifest(
        schema_version=MANIFEST_SCHEMA_VERSION,
        dataflow_id="retry",
        policy=PolicyMode.RECOMMEND,
        device_flows=(
            DeviceFlow(
                device_id="pod",
                name="pod",
                hardware_id="unused",
                port="unused",
                parameters={},
                sink_type=SinkType.CSV,
                sink_location=str(tmp_path / "pod.csv"),
            ),
        ),
    )
    children = []

    def launch_watchdog(args, **kwargs):
        child = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import sys; print('READY', flush=True); sys.stdin.read()",
            ],
            stdin=subprocess.PIPE,
            **kwargs,
        )
        children.append(child)
        return child

    driver = WatchdogProcessDriver(
        manifest=manifest,
        manifest_path=str(tmp_path / "manifest.json"),
        on_report=lambda _: None,
        runtime_id="retry",
        ingest_url="http://127.0.0.1:1",
        outbox_dir=str(tmp_path),
        popen=launch_watchdog,
        respawn_max_attempts=3,
        respawn_retry_seconds=0.01,
    )
    create_log = tempfile.mkstemp
    failures = 0

    def create_watchdog_log(**kwargs):
        nonlocal failures
        if children and failures < log_failures:
            failures += 1
            raise OSError(errno.ENOSPC, "test watchdog log unavailable")
        return create_log(dir=tmp_path, **kwargs)

    monkeypatch.setattr(tempfile, "mkstemp", create_watchdog_log)
    try:
        driver.preflight()
        driver.start()
        original_id = driver.watchdog_id
        children[0].stdin.close()

        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            state = driver.status_snapshot()
            if state["watchdog_respawn_exhausted"] or (
                state["watchdog_state"] == "running"
                and state["watchdog_id"] != original_id
            ):
                break
            time.sleep(0.01)

        assert state["watchdog_respawn_count"] == min(log_failures + 1, 3), state
        assert failures == log_failures
        if log_failures == 1:
            assert len(children) == 2
            assert state["watchdog_state"] == "running"
            assert state["watchdog_pid"] == children[1].pid
            assert state["watchdog_id"] != original_id
            assert not state["watchdog_respawn_exhausted"]
        else:
            assert len(children) == 1
            assert state["watchdog_id"] is None
            assert state["watchdog_pid"] is None
            assert state["watchdog_respawn_exhausted"]
    finally:
        driver.close()
        for child in children:
            child.stdin.close()
            child.wait(timeout=5)
            child.stdout.close()
