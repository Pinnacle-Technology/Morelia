"""Check scheduling with observed child intervals and native output readback."""

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import psutil
import pytest
from app.database import db, transaction
from app.domain.enums import SessionStatus
from app.finalizer_process.__main__ import run_cycle
from app.models.output_file import OutputFile
from app.models.session import Session
from app.services import session_completion, sessions
from app.services.output_finalization import FinalizationCoordinator, MergeResult

BACKEND = Path(__file__).resolve().parents[3] / "vue-dashboard" / "backend"
EVIDENCE = Path(__file__).resolve().parents[3] / "output/stability-investigations/parallel-finalization/independent"
CREATE_NATIVE = r"""
import os, sys
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
from pvfs_tools.Core.pvfs_binding import HighTime
recording = PvfsDataFile()
assert recording.create(sys.argv[1])
start = int(sys.argv[3])
assert recording.set_experiment_info('Independent parallel oracle', 'Fixed values', HighTime(start))
channel = recording.create_channel('oracle_signal', 4.0, unit='uV')
channel._delta_time = HighTime(0, 0.25)
assert channel.append_block(HighTime(start), [1.25, -2.5, 8.0, 0.5]) == 0
channel.flush(True)
padding = int(sys.argv[2])
if padding:
    handle = recording._pvfs.fcreate('oracle_padding.bin')
    block = bytes(range(256)) * 4096
    for index in range(padding):
        assert handle.write(block, len(block)) == len(block)
    handle.close()
recording.flush()
assert recording.close()
os._exit(0)
"""
READ_NATIVE = r"""
import json, os, struct, sys
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
outputs = []
for path in json.loads(sys.argv[1]):
    recording = PvfsDataFile(read_only=True)
    assert recording.open(path)
    channel = recording.open_channel('oracle_signal')
    assert channel is not None
    assert recording.get_channel_names() == ['oracle_signal']
    assert channel.get_data_rate() == 4.0
    assert recording.get_channel_info('oracle_signal').unit == 'uV'
    values = []
    for index, entry in enumerate(channel._indices):
        start = entry.data_location
        end = (channel._indices[index + 1].data_location - 4
               if index + 1 < len(channel._indices) else channel._data_file.get_file_info().size)
        channel._data_file.seek(start + 32)
        raw = channel._data_file.read(end - start - 32)
        values.extend(struct.unpack('<' + str(len(raw) // 4) + 'f', raw))
    outputs.append(values)
    recording.close()
print(json.dumps(outputs), flush=True)
os._exit(0)
"""
DETACH_NATIVE = r"""
import os, sys
from pathlib import Path
from pvfs_tools.Core.pvfs_binding import PvfsFile
path = Path(sys.argv[1])
recording = PvfsFile.open(str(path))
assert recording.extract('experiment.db3', str(path.with_suffix('.db3'))) == 0
recording.delete_file('experiment.db3')
recording.delete_file('experiment_backup.db3')
recording.close()
os._exit(0)
"""


@pytest.fixture(scope="module", autouse=True)
def oracle_evidence_directory():
    EVIDENCE.mkdir(parents=True, exist_ok=True)


def _digest(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _create_native(path, padding=0, start=1700000000):
    subprocess.run([sys.executable, "-c", CREATE_NATIVE, str(path), str(padding), str(start)],
                   check=True, capture_output=True, text=True, timeout=90)


@pytest.fixture
def native_fixture(tmp_path):
    path = tmp_path / "fixed-native.pvfs"
    _create_native(path)
    return path


def _seed(app, root, fixture, specs, *, source_aliases=None):
    with app.app_context():
        session = Session(name="Independent parallel oracle", status=SessionStatus.ACTIVE,
                          dataflow_id="oracle-flow", device_flows=[], pvfs_finalization_mode="separate")
        db.session.add(session)
        db.session.flush()
        paths = []
        for name, kind, count, mode in specs:
            for segment in range(count):
                path = (source_aliases or {}).get(name, root / f"{name}-{segment}.{kind}")
                if name not in (source_aliases or {}):
                    shutil.copyfile(fixture, path)
                paths.append(path)
                db.session.add(OutputFile(
                    output_id=f"{name}-{segment}", logical_sink_id=name, session_id=session.id,
                    dataflow_id=session.dataflow_id, device_id="oracle-device", sink_id=name,
                    sink_type=kind, path=str(path), segment_index=segment,
                    previous_output_id=f"{name}-{segment - 1}" if segment else None,
                    status="closed", acquisition_state="complete", termination_reason="clean",
                ))
        db.session.commit()
        stop = sessions.accept_manual_stop(session)
        with transaction():
            sessions._complete_proven_stop(session, stop, {
                "teardown_confirmed": True, "output_integrity_confirmed": True,
                "stop_reason": "user_stop",
            })
        modes = {name: mode for name, _, _, mode in specs}
        session.recording_inventory = [
            {**item, "pvfs_finalization_mode": modes[item["logical_sink_id"]]}
            for item in session.recording_inventory
        ]
        db.session.commit()
        return session.id, paths


def _timed_worker(request):
    marker = Path(request.temp_dir) / f"{request.logical_sink_id}.interval.json"
    record = {"pid": os.getpid(), "start": time.monotonic(), "end": None,
              "kind": request.sink_type, "count": len(request.components),
              "mode": request.pvfs_finalization_mode}
    if request.logical_sink_id.startswith("cancel"):
        directory = Path(request.base_path).parent / f".final-{request.finalization_id}"
        directory.mkdir()
        partial = directory / "recording.partial.pvfs"
        partial.write_bytes(b"deliberately incomplete native output")
        descendant = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"],
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        record["descendant_pid"] = descendant.pid
        record["partial"] = str(partial)
    marker.write_text(json.dumps(record), encoding="utf-8")
    if request.logical_sink_id.startswith("crash"):
        time.sleep(1.3)
        record["end"] = time.monotonic()
        marker.write_text(json.dumps(record), encoding="utf-8")
        os._exit(23)
    if request.logical_sink_id.startswith("cancel"):
        time.sleep(30)
    time.sleep(1.3)
    if request.sink_type == "pvfs" and (
        request.pvfs_finalization_mode == "separate" or len(request.components) == 1
    ):
        from app.output.pvfs_finalization import finalize_pvfs_output
        result = finalize_pvfs_output(request)
    else:
        result = MergeResult(ok=False, reason="controlled heavy worker completed", retryable=False)
    record["end"] = time.monotonic()
    marker.write_text(json.dumps(record), encoding="utf-8")
    return result


def _coordinator(root):
    return FinalizationCoordinator(temp_dir=str(root), lease_ttl_seconds=30,
                                   heartbeat_interval_seconds=0.1, retention_seconds=3600,
                                   max_merge_attempts=1, attempt_timeout_seconds=45)


def _records(root):
    return {path.name.removesuffix(".interval.json"): json.loads(path.read_text())
            for path in root.glob("*.interval.json")}


def _peak(records):
    events = [(record["start"], 1) for record in records.values()]
    events += [(record["end"], -1) for record in records.values() if record["end"] is not None]
    active = peak = 0
    for _, delta in sorted(events):
        active += delta
        peak = max(peak, active)
    return peak


@pytest.mark.parametrize("slots", [1, 2])
def test_observed_parallelism_has_serial_negative_control(app, tmp_path, native_fixture, slots):
    session_id, paths = _seed(app, tmp_path, native_fixture,
        [(f"catalog-{i}", "pvfs", 1, "separate") for i in range(4)])
    before = {str(path): _digest(path) for path in paths}
    with app.app_context():
        outcomes = run_cycle(_coordinator(tmp_path), worker_id="independent-overlap",
                             registry={"pvfs": _timed_worker}, max_in_flight=slots)
        assert len(outcomes) == 4
        assert all(outcome.action == "merged" for outcome in outcomes), outcomes
        assert session_completion.describe(session_id)["phase"] == "ready"
    records = _records(tmp_path)
    assert len(records) == 4
    assert _peak(records) == slots
    if slots == 1:
        with pytest.raises(AssertionError):
            assert _peak(records) >= 2, "The overlap predicate must reject serial execution"
    assert all(_digest(path) == before[str(path)] for path in paths)
    (EVIDENCE / f"overlap-slots-{slots}.json").write_text(json.dumps(records, indent=2))


def test_heavy_jobs_are_exclusive(app, tmp_path, native_fixture):
    specs = [("light-a", "pvfs", 1, "merge"), ("heavy-csv", "csv", 1, "separate"),
             ("light-b", "pvfs", 1, "separate"), ("heavy-edf", "edf", 1, "separate"),
             ("heavy-pvfs", "pvfs", 2, "merge"), ("light-c", "pvfs", 1, "separate")]
    _seed(app, tmp_path, native_fixture, specs)
    with app.app_context():
        outcomes = run_cycle(_coordinator(tmp_path), worker_id="independent-exclusive",
                             registry={kind: _timed_worker for kind in ("pvfs", "csv", "edf")},
                             max_in_flight=2)
    records = _records(tmp_path)
    assert len(outcomes) == len(records) == len(specs)
    assert _peak(records) <= 2
    for name, record in records.items():
        if name.startswith("heavy"):
            for other, sibling in records.items():
                if other != name:
                    assert record["end"] <= sibling["start"] or sibling["end"] <= record["start"], records
    (EVIDENCE / "exclusive.json").write_text(json.dumps(records, indent=2))


def test_normalized_path_aliases_cannot_overlap(app, tmp_path, native_fixture):
    (tmp_path / "alias-directory").mkdir()
    _, paths = _seed(app, tmp_path, native_fixture,
        [(name, "pvfs", 1, "separate") for name in ("alias-a", "alias-b")],
        source_aliases={"alias-b": tmp_path / "alias-directory" / ".." / "alias-a-0.pvfs"})
    assert os.path.samefile(*paths)
    original_hash = _digest(paths[0])
    with app.app_context():
        outcomes = run_cycle(_coordinator(tmp_path), worker_id="independent-alias",
                             registry={"pvfs": _timed_worker}, max_in_flight=2)
        assert all(outcome.action == "merged" for outcome in outcomes), outcomes
    records = _records(tmp_path)
    assert len(records) == len(outcomes) == 2
    assert _peak(records) == 1
    assert all(_digest(path) == original_hash for path in paths)
    (EVIDENCE / "alias-exclusion.json").write_text(json.dumps(records, indent=2))


def test_neighboring_detached_catalogs_attach_to_matching_sources(app, tmp_path, native_fixture):
    session_id, paths = _seed(app, tmp_path, native_fixture,
        [(name, "pvfs", 1, "separate") for name in ("detached-a", "detached-b")])
    paths[1].unlink()
    _create_native(paths[1], start=1700000010)
    for path in paths:
        subprocess.run([sys.executable, "-c", DETACH_NATIVE, str(path)],
                       capture_output=True, text=True, check=True, timeout=30)
    before = {str(path): _digest(path) for path in paths}
    catalog_before = {str(path): _digest(path) for path in tmp_path.glob("*.db3")}
    with app.app_context():
        outcomes = run_cycle(_coordinator(tmp_path), worker_id="independent-detached",
                             registry={"pvfs": _timed_worker}, max_in_flight=2)
        assert len(outcomes) == 2
        assert all(outcome.action == "merged" for outcome in outcomes), outcomes
        assert session_completion.describe(session_id)["phase"] == "ready"
        rows = db.session.scalars(db.select(OutputFile).order_by(OutputFile.output_id)).all()
        for index, row in enumerate(rows):
            component = row.finalization_details["components"][0]
            assert component["status"] == "catalog_attached"
            with sqlite3.connect(component["selected_catalog"]) as selected:
                start = selected.execute("SELECT start_time_seconds FROM experiment_channel_information_table").fetchone()[0]
            assert start == 1700000000 + index * 10
        published = [row.canonical_path for row in rows]
    assert all(_digest(path) == before[str(path)] for path in paths)
    assert all(_digest(path) == digest for path, digest in catalog_before.items())
    readback = subprocess.run([sys.executable, "-c", READ_NATIVE, json.dumps(published)],
                              capture_output=True, text=True, timeout=30, check=True)
    assert json.loads(readback.stdout.strip().splitlines()[-1]) == [[1.25, -2.5, 8.0, 0.5]] * 2
    records = _records(tmp_path)
    assert _peak(records) == 2
    (EVIDENCE / "neighboring-catalogs.json").write_text(json.dumps(records, indent=2))


def test_shared_catalog_reads_still_exclude_writers_and_deletion(tmp_path):
    from app.output.pvfs_catalog import closed_file_read

    catalog = tmp_path / "sharing.db3"
    catalog.write_bytes(b"independent immutable catalog marker")
    before = _digest(catalog)
    with (
        catalog.open("rb") as existing_reader,
        closed_file_read(catalog, shared=True) as first_reader,
        closed_file_read(catalog, shared=True) as second_reader,
    ):
        assert first_reader.read() == second_reader.read() == existing_reader.read()
        if os.name == "nt":
            with pytest.raises(PermissionError):
                catalog.open("r+b")
            with pytest.raises(PermissionError):
                catalog.unlink()
    with catalog.open("r+b"), pytest.raises(PermissionError), closed_file_read(catalog, shared=True):
        pytest.fail("A preexisting writer must exclude the catalog snapshot")
    assert _digest(catalog) == before


def test_crashed_child_does_not_cancel_healthy_sibling(app, tmp_path, native_fixture):
    _seed(app, tmp_path, native_fixture, [(name, "pvfs", 1, "separate")
                                       for name in ("crash-a", "healthy-b")])
    with app.app_context():
        outcomes = run_cycle(_coordinator(tmp_path), worker_id="independent-crash",
                             registry={"pvfs": _timed_worker}, max_in_flight=2)
        actions = {outcome.logical_sink_id: outcome.action for outcome in outcomes}
        assert actions["healthy-b"] == "merged", outcomes
        assert actions["crash-a"] in {"blocked", "failed"}, outcomes
        broken = db.session.scalar(db.select(OutputFile).where(OutputFile.output_id == "crash-a-0"))
        assert broken.canonical_path is None
    records = _records(tmp_path)
    assert _peak(records) == 2
    (EVIDENCE / "crash-isolation.json").write_text(json.dumps(records, indent=2))


def test_cancelled_children_are_gone_and_cannot_publish(app, tmp_path, native_fixture):
    session_id, paths = _seed(app, tmp_path, native_fixture,
        [(f"cancel-{i}", "pvfs", 1, "separate") for i in range(2)])
    before = [_digest(path) for path in paths]
    cancel = threading.Event()
    entered = threading.Event()

    def observe():
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            if len(list(tmp_path.glob("*.interval.json"))) == 2:
                entered.set()
                cancel.set()
                return
            time.sleep(0.05)
        cancel.set()

    observer = threading.Thread(target=observe, daemon=True)
    observer.start()
    with app.app_context():
        outcomes = run_cycle(_coordinator(tmp_path), worker_id="independent-cancel",
                             registry={"pvfs": _timed_worker}, max_in_flight=2, cancel_event=cancel)
        assert entered.is_set(), "Both children must enter before cancellation"
        assert not any(outcome.action == "merged" for outcome in outcomes)
        assert session_completion.describe(session_id)["phase"] != "ready"
        rows = db.session.scalars(db.select(OutputFile)).all()
        assert all(row.canonical_path is None for row in rows)
    observer.join(timeout=2)
    assert [_digest(path) for path in paths] == before
    records = _records(tmp_path)
    assert len(records) == 2
    assert all(not psutil.pid_exists(record["pid"]) for record in records.values())
    assert all(not psutil.pid_exists(record["descendant_pid"]) for record in records.values())
    assert all(not Path(record["partial"]).exists() for record in records.values())
    (EVIDENCE / "cancellation.json").write_text(json.dumps(records, indent=2))


@pytest.mark.parametrize("slots", [1, 2])
def test_native_module_thirteen_file_benchmark(app, tmp_path, slots):
    fixture = EVIDENCE / "fixed-24mib.pvfs"
    if not fixture.exists():
        _create_native(fixture, padding=24)
    session_id, paths = _seed(app, tmp_path, fixture,
        [(f"native-{i:02d}", "pvfs", 1, "separate") for i in range(13)])
    original_hash = _digest(fixture)
    assert all(_digest(path) == original_hash for path in paths)
    with app.app_context():
        database_url = str(db.engine.url)
        db.session.remove()
    env = {**os.environ, "DATABASE_URL": database_url, "FLASK_CONFIG": "development",
           "FINALIZER_TEMP_DIR": str(tmp_path), "FINALIZER_MAX_MERGE_ATTEMPTS": "1",
           "FINALIZER_MAX_IN_FLIGHT": str(slots), "DIAGNOSTIC_LOG_DIR": str(tmp_path / "diagnostics")}
    command = [sys.executable, "-m", "app.finalizer_process", "--once", "--worker-id",
               f"independent-native-{slots}", "--config", "development", "--max-in-flight", str(slots)]
    started = time.perf_counter()
    peak_rss = 0
    peak_children = 0
    with (tmp_path / "stdout.txt").open("w") as stdout, (tmp_path / "stderr.txt").open("w") as stderr:
        process = subprocess.Popen(command, cwd=BACKEND, env=env, stdout=stdout, stderr=stderr)
        monitored = psutil.Process(process.pid)
        while process.poll() is None:
            assert time.perf_counter() - started < 180, "Native benchmark exceeded three minutes"
            try:
                members = [monitored, *monitored.children(recursive=True)]
                peak_children = max(peak_children, len(members) - 1)
                peak_rss = max(peak_rss, sum(member.memory_info().rss for member in members))
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
            time.sleep(0.02)
    elapsed = time.perf_counter() - started
    assert process.returncode == 0, (tmp_path / "stderr.txt").read_text()
    assert "READY" in (tmp_path / "stdout.txt").read_text().splitlines()
    with app.app_context():
        projection = session_completion.describe(session_id)
        assert projection["phase"] == "ready", projection
        assert projection["outputs_ready"] == projection["components_verified"] == 13
        rows = db.session.scalars(db.select(OutputFile).order_by(OutputFile.output_id)).all()
        published = [row.canonical_path for row in rows]
        assert len(set(published)) == 13
        assert all(row.verification_sha256 == _digest(row.canonical_path) == original_hash for row in rows)
    assert all(_digest(path) == original_hash for path in paths)
    readback = subprocess.run([sys.executable, "-c", READ_NATIVE, json.dumps(published)],
                              capture_output=True, text=True, timeout=90, check=True)
    assert json.loads(readback.stdout.strip().splitlines()[-1]) == [[1.25, -2.5, 8.0, 0.5]] * 13
    evidence = {"slots": slots, "files": 13, "source_bytes_each": fixture.stat().st_size,
                "source_sha256": original_hash, "wall_seconds": elapsed,
                "peak_tree_rss_bytes": peak_rss, "peak_descendants": peak_children,
                "command": command, "database_url": database_url,
                "readback": "All thirteen canonical files contain oracle_signal at 4 Hz in uV and the fixed four samples.",
                "preservation": "All original and canonical file hashes equal the fixture hash."}
    (EVIDENCE / f"native-benchmark-slots-{slots}.json").write_text(json.dumps(evidence, indent=2))
    shutil.copyfile(tmp_path / "stderr.txt", EVIDENCE / f"native-benchmark-slots-{slots}.stderr.txt")
