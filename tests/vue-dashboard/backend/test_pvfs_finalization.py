"""Exercise verified Stop publication on disposable native recordings."""

import hashlib
import json
import math
import subprocess
import sys
import time
from dataclasses import replace
from pathlib import Path

import pytest

from app.finalizer_process.attempt import report_progress, run_attempt
from app.output.pvfs_finalization import finalize_csv_output, finalize_edf_output, finalize_pvfs_output
from app.repositories.output_files import ComponentRef
from app.services.output_finalization import MergeRequest


CREATE = r'''
import os, sys
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
from pvfs_tools.Core.pvfs_binding import HighTime
f = PvfsDataFile()
assert f.create(sys.argv[1])
t = float(sys.argv[2])
assert f.set_experiment_info("Fixed recording", "Preserved gaps", HighTime(t))
c = f.create_channel("alpha", 4.0, unit="uV")
c._delta_time = HighTime(0, 0.25)
assert c.append_block(HighTime(t), [1.25, float('nan'), -2.5, 8]) == 0
assert c.append_block(HighTime(t + 2), [16, -4, 2, 0.5]) == 0
c.flush(True)
f.flush()
assert f.close()
os._exit(0)
'''

READ = r'''
import json, os, struct, sys
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
f=PvfsDataFile(read_only=True)
assert f.open(sys.argv[1])
c=f.open_channel('alpha')
values=[]
times=[]
for i, entry in enumerate(c._indices):
    offset=entry.data_location
    end=c._indices[i+1].data_location-4 if i+1<len(c._indices) else c._data_file.get_file_info().size
    c._data_file.seek(offset)
    marker, seconds, fraction, reserved=struct.unpack('<8sqdq', c._data_file.read(32))
    raw=c._data_file.read(end-offset-32)
    block=struct.unpack('<' + str(len(raw)//4) + 'f', raw)
    values.extend(block)
    times.extend(seconds+fraction+j/4 for j in range(len(block)))
print(json.dumps({'values':values,'times':times}), flush=True)
os._exit(0)
'''


def _ref(path, index=0, sink_type="pvfs"):
    return ComponentRef(output_id=f"component-{index}", segment_index=index,
        path=str(path), previous_output_id=f"component-{index-1}" if index else None,
        sink_type=sink_type, schema_hash=None, byte_offset=0, row_offset=0,
        acquisition_state="interrupted", termination_reason="writer_failure")


def _request(tmp_path, components):
    return MergeRequest(logical_sink_id="test-logical", finalization_id="attempt-1", fence_token=1,
        sink_type=components[0].sink_type, base_path=components[0].path,
        temp_dir=str(tmp_path), components=tuple(components), finalization_required=True)


def _run(merger, request, timeout=60):
    progress = []
    result = run_attempt(merger, request, timeout=timeout, heartbeat_interval=.2,
        heartbeat=lambda: None, progress=lambda phase, details: progress.append((phase, details)))
    return result, progress


@pytest.mark.parametrize("mode", ["separate", "merge"])
@pytest.mark.parametrize("count,internal_gap", [(1, True), (2, True), (2, False)])
def test_native_finalization_preserves_values_nan_gaps_and_sources(tmp_path, count, internal_gap, mode):
    refs = []
    for index in range(count):
        path = tmp_path / f"source-{index}.pvfs"
        script = CREATE if internal_gap else CREATE.replace("HighTime(t + 2)", "HighTime(t + 1)")
        subprocess.run([sys.executable, "-c", script, str(path), str(1700000000.25 + index * 5)],
            check=True, capture_output=True, timeout=30)
        refs.append(_ref(path, index))
    before = [hashlib.sha256(Path(c.path).read_bytes()).hexdigest() for c in refs]
    request = replace(_request(tmp_path, refs), pvfs_finalization_mode=mode)
    result, progress = _run(finalize_pvfs_output, request)
    assert result.ok, result
    assert len(result.files) == (1 if mode == "merge" else count)
    assert result.details["validation_scope"] == ("samples" if mode == "merge" and count > 1 else "catalog")
    assert len(result.details["components"]) == count
    assert "recovering" in {phase for phase, _ in progress}
    assert ("merging" in {phase for phase, _ in progress}) == (mode == "merge" and count > 1)
    actual = {"values": [], "times": []}
    for item in result.files:
        assert item.sha256 == hashlib.sha256(Path(item.temp_path).read_bytes()).hexdigest()
        readback = subprocess.run([sys.executable, "-c", READ, item.temp_path],
            check=True, capture_output=True, text=True, timeout=30)
        part = json.loads(readback.stdout.strip().splitlines()[-1])
        actual["values"].extend(part["values"])
        actual["times"].extend(part["times"])
    expected_values = [1.25, float("nan"), -2.5, 8, 16, -4, 2, .5] * count
    assert all(a == b or math.isnan(a) and math.isnan(b)
               for a, b in zip(actual["values"], expected_values))
    assert len(actual["values"]) == len(expected_values)
    assert actual["times"] == [1700000000.25 + i * 5 + offset + j / 4
        for i in range(count) for offset in (0, 2 if internal_gap else 1) for j in range(4)]
    assert [hashlib.sha256(Path(c.path).read_bytes()).hexdigest() for c in refs] == before


def test_missing_required_component_is_terminal(tmp_path):
    request = _request(tmp_path, [_ref(tmp_path / "missing.pvfs")])
    result, _ = _run(finalize_pvfs_output, request)
    assert not result.ok and not result.retryable
    assert result.published_path is None


@pytest.mark.parametrize("kind", ["csv", "pvfs"])
def test_real_single_output_publish_projects_session_ready(app, tmp_path, kind):
    from app.database import db, transaction
    from app.domain.enums import SessionStatus
    from app.models.session import Session
    from app.models.output_file import OutputFile
    from app.services import session_completion, sessions
    from app.services.output_finalization import FinalizationCoordinator, build_default_merger_registry
    from app.finalizer_process.__main__ import run_cycle

    path = tmp_path / f"recording.{kind}"
    if kind == "pvfs":
        subprocess.run([sys.executable, "-c", CREATE, str(path), "1700000000.25"],
            check=True, capture_output=True, timeout=30)
    else:
        path.write_text("time,value\n0,1\n1,2\n")
    original = hashlib.sha256(path.read_bytes()).hexdigest()
    with app.app_context():
        session = Session(name="verified stop", status=SessionStatus.ACTIVE,
            dataflow_id="flow", device_flows=[])
        db.session.add(session)
        db.session.flush()
        row = OutputFile(output_id="source", logical_sink_id="logical", session_id=session.id,
            dataflow_id="flow", device_id="device", sink_id="sink", sink_type=kind,
            path=str(path), status="open", acquisition_state="interrupted",
            termination_reason="writer_failure", sample_loss=2)
        db.session.add(row)
        db.session.commit()
        stop = sessions.accept_manual_stop(session)
        with transaction():
            sessions._complete_proven_stop(session, stop, {"teardown_confirmed": True,
                "output_integrity_confirmed": False, "stop_reason": "user_stop"})
        coordinator = FinalizationCoordinator(temp_dir=str(tmp_path), lease_ttl_seconds=30,
            retention_seconds=3600, heartbeat_interval_seconds=.1)
        outcomes = run_cycle(coordinator, worker_id="worker", registry=build_default_merger_registry())
        assert len(outcomes) == 1 and outcomes[0].action == "merged", outcomes
        projection = session_completion.describe(session.id)
        assert projection["phase"] == "ready", projection
        assert projection["outputs_ready"] == 1 and projection["components_verified"] == 1
        assert not projection["start_blocked"]
        assert projection["warnings"]
        assert row.path == str(path) and row.acquisition_state == "interrupted"
        assert hashlib.sha256(path.read_bytes()).hexdigest() == original
        assert session_completion.artifact_is_current(row)


@pytest.mark.parametrize("contents,ok", [("time,value\n0,1\n1,2\n", True),
    ("time,value\n0,1", False), ("time,value\n0,1,2\n", False)])
def test_csv_requires_complete_parseable_rows(tmp_path, contents, ok):
    source = tmp_path / "recording.csv"
    source.write_text(contents)
    result, _ = _run(finalize_csv_output, _request(tmp_path, [_ref(source, sink_type="csv")]))
    assert result.ok is ok, result
    assert source.read_text() == contents
    if ok:
        assert Path(result.temp_path).read_bytes() == source.read_bytes()
        assert result.details["components"][0]["status"] == "verified"


def _hang_with_descendant(request):
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"],
        creationflags=subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0)
    report_progress("recovering", {"child_pid": child.pid})
    time.sleep(60)


def _remove_receipt(request):
    result = finalize_csv_output(request)
    Path(result.details["components"][0]["receipt_path"]).unlink()
    return result


def _change_staged_bytes(request):
    result = finalize_csv_output(request)
    Path(result.temp_path).write_bytes(b"changed after verification")
    return result


@pytest.mark.parametrize("merger", [_remove_receipt, _change_staged_bytes])
def test_worker_rejects_missing_receipt_or_changed_staged_content(tmp_path, merger):
    source = tmp_path / "recording.csv"
    source.write_text("time,value\n0,1\n")
    result, _ = _run(merger, _request(tmp_path, [_ref(source, sink_type="csv")]))
    assert not result.ok and not result.retryable
    assert "verification failed" in result.reason


def test_timeout_terminates_native_descendants(tmp_path):
    import psutil

    result, progress = _run(_hang_with_descendant, _request(tmp_path, [_ref(tmp_path / "unused.pvfs")]), timeout=4)
    assert not result.ok and "timed out" in result.reason
    children = [details["child_pid"] for _, details in progress if "child_pid" in details]
    assert children, "negative control must start a real descendant"
    assert all(not psutil.pid_exists(pid) for pid in children)


def test_edf_regular_continuations_verify_and_gap_is_rejected(tmp_path):
    import numpy as np
    from datetime import datetime, timedelta
    from pyedflib import highlevel

    refs = []
    start = datetime(2025, 1, 1)
    for index in range(2):
        source = tmp_path / f"component-{index}.edf"
        highlevel.write_edf(str(source), np.array([[1, 2, 3, 4]], dtype=np.int32) + index * 10,
            [highlevel.make_signal_header("alpha", sample_frequency=4)],
            highlevel.make_header(startdate=start + timedelta(seconds=index)), digital=True)
        refs.append(_ref(source, index, "edf"))
    request = _request(tmp_path, refs)
    result, _ = _run(finalize_edf_output, request)
    assert result.ok, result
    values, _, _ = highlevel.read_edf(result.temp_path, digital=True)
    assert values[0].tolist() == [1, 2, 3, 4, 11, 12, 13, 14]
    highlevel.write_edf(refs[1].path, np.array([[11, 12, 13, 14]], dtype=np.int32),
        [highlevel.make_signal_header("alpha", sample_frequency=4)],
        highlevel.make_header(startdate=start + timedelta(seconds=3)), digital=True)
    rejected, _ = _run(finalize_edf_output, replace(request, finalization_id="attempt-2"))
    assert not rejected.ok and not rejected.retryable
    assert "gaps or overlaps" in rejected.reason
