"""Exercise the approved catalog-only flow using real native files."""

import importlib.util
import hashlib
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import pytest
from app.finalizer_process.attempt import report_progress, report_work, run_attempt
from app.output.pvfs_finalization import finalize_pvfs_output
from app.repositories.output_files import ComponentRef
from app.services.output_finalization import MergeRequest, MergeResult

CREATE = r"""
import os, sqlite3, struct, sys
from pathlib import Path
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
from pvfs_tools.Core.pvfs_binding import HighTime
path = Path(sys.argv[1])
count, padding = int(sys.argv[2]), int(sys.argv[3])
f = PvfsDataFile()
assert f.create(str(path))
start = 1700000000.25
assert f.set_experiment_info("Catalog attachment fixture", "Known payload", HighTime(start))
c = f.create_channel("alpha", 1000.0, unit="uV")
c._header.data_type = int(sys.argv[4])
c._header.start_time = HighTime(start)
c._header.end_time = HighTime(start + (count - 1) / 1000)
assert c.write_header()
assert c._write_timestamp(HighTime(start)) >= 0
header = struct.pack('<8sqdq', b'\xa5' * 8, 1700000000, .25, 0)
assert c._data_file.write(header, len(header)) == len(header)
remaining = count
while remaining:
    size = min(65536, remaining)
    payload = struct.pack('<f', 1.25) * size
    assert c._data_file.write(payload, len(payload)) == len(payload)
    remaining -= size
if padding:
    h = f._pvfs.fcreate('padding.bin')
    block = b'P' * (1024 * 1024)
    for _ in range(padding):
        assert h.write(block, len(block)) == len(block)
    h.close()
f.flush()
with sqlite3.connect(f._temp_db_path) as source, sqlite3.connect(path.with_suffix('.db3')) as target:
    source.backup(target)
assert f.close()
os._exit(0)
"""

DETACH = r"""
import sys
from pvfs_tools.Core.pvfs_binding import PvfsFile
f = PvfsFile.open(sys.argv[1])
for name in ('experiment.db3', 'experiment_backup.db3'):
    f.delete_file(name)
f.close()
"""


def make_file(path, count=8, padding=0, stream_type=0):
    subprocess.run(
        [sys.executable, "-c", CREATE, str(path), str(count), str(padding), str(stream_type)],
        check=True,
        capture_output=True,
        timeout=90,
    )


def request(path, mode="separate"):
    component = ComponentRef(
        "component", 0, str(path), None, "pvfs", None, 0, 0, "complete", "clean"
    )
    return MergeRequest(
        "logical",
        "attempt",
        1,
        "pvfs",
        str(path),
        str(path.parent),
        (component,),
        True,
        mode,
    )


def _without_sample_auditing(req):
    from pvfs_tools.Core.indexed_data_file import IndexedDataFile

    reads = []

    def forbidden(*args, **kwargs):
        reads.append(True)
        raise AssertionError("Catalog attachment must not decode samples")

    IndexedDataFile.get_data = forbidden
    IndexedDataFile._read_all_indices = forbidden
    result = finalize_pvfs_output(req)
    assert not reads, "Catalog attachment attempted to read channel indexes or samples"
    return result


def run(req, merger=_without_sample_auditing):
    return run_attempt(
        merger,
        req,
        timeout=90,
        heartbeat_interval=0.2,
        heartbeat=lambda: None,
        progress=lambda *_: None,
    )


def _progressing_worker(req):
    for _ in range(45):
        time.sleep(0.1)
        report_work(force=True)
    return MergeResult(ok=False, reason="completed progressing work")


def _heartbeat_only_worker(req):
    for _ in range(100):
        time.sleep(0.1)
        report_progress("recovering", {})


def _change_staged_file(req):
    result = finalize_pvfs_output(req)
    assert result.ok, result.reason
    with open(result.files[0].temp_path, "ab") as out:
        out.write(b"changed after checking")
    return result


def test_changed_staged_file_cannot_pass_publication_validation(tmp_path):
    source = tmp_path / "source.pvfs"
    make_file(source)
    result = run(request(source), _change_staged_file)
    assert not result.ok
    assert "changed after checking" in result.reason


@pytest.mark.parametrize(
    "worker,expected",
    [
        (_progressing_worker, "completed progressing work"),
        (_heartbeat_only_worker, "timed out"),
    ],
)
def test_only_actual_work_extends_pvfs_inactivity_budget(tmp_path, worker, expected):
    result = run_attempt(
        worker,
        request(tmp_path / "unused.pvfs"),
        timeout=3,
        heartbeat_interval=0.2,
        heartbeat=lambda: None,
        progress=lambda *_: None,
    )
    assert expected in result.reason


@pytest.mark.parametrize("mode", ["separate", "merge"])
def test_preference_schema_and_repository_roundtrip(app, mode):
    from app.api.schemas import SessionRunTemplateInputSchema, SessionSchema
    from app.database import db
    from app.repositories.sessions import SessionRepository

    data = SessionRunTemplateInputSchema().load(
        {
            "source_template_id": "template",
            "expected_template_hash": "a" * 64,
            "assignments": [{"flow_index": 0, "device_config_id": 1}],
            "pvfs_finalization_mode": mode,
        }
    )
    with app.app_context():
        session = SessionRepository().create(
            {
                "name": "Preference",
                "pvfs_finalization_mode": data["pvfs_finalization_mode"],
            }
        )
        db.session.expire_all()
        assert SessionSchema().dump(session)["pvfs_finalization_mode"] == mode


def digest(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def test_real_file_beyond_both_old_limits(tmp_path):
    source = tmp_path / "large.pvfs"
    make_file(source, count=2_000_001, padding=129)
    assert source.stat().st_size > 128 * 1024 * 1024
    before = digest(source)
    result = run(request(source))
    assert result.ok, result.reason
    assert result.details["validation_scope"] == "catalog"
    assert len(result.files) == 1
    assert digest(source) == before
    assert digest(result.files[0].temp_path) == before


def test_eeg_header_with_different_embedded_backup_preserves_source(tmp_path):
    from pvfs_tools.Core.pvfs_binding import PvfsFile

    source = tmp_path / "eeg.pvfs"
    make_file(source, stream_type=1)
    backup = tmp_path / "backup.sqlite"
    vfs = PvfsFile.open(str(source))
    try:
        assert vfs.extract("experiment_backup.db3", str(backup)) == 0
        db = sqlite3.connect(backup)
        try:
            with db:
                db.execute("UPDATE experiment_channel_information_table SET unit='old unit'")
        finally:
            db.close()
        vfs.delete_file("experiment_backup.db3")
        handle = vfs.fcreate("experiment_backup.db3")
        try:
            payload = backup.read_bytes()
            assert handle.write(payload, len(payload)) == len(payload)
            handle.flush(commit=True)
        finally:
            handle.close()
    finally:
        vfs.close()

    before = digest(source)
    result = run(request(source))
    assert result.ok, result.reason
    component = result.details["components"][0]
    assert component["status"] == "catalog_present"
    assert Path(component["selected_catalog"]).name == "experiment.db3"
    assert any("backup differs" in warning for warning in result.details["warnings"])
    assert before == digest(source) == digest(result.files[0].temp_path)


@pytest.mark.parametrize("wrong", [False, True])
def test_detached_catalog_attaches_only_to_matching_recording(tmp_path, wrong):
    source = tmp_path / "detached.pvfs"
    make_file(source)
    subprocess.run(
        [sys.executable, "-c", DETACH, str(source)], check=True, capture_output=True
    )
    if wrong:
        for candidate in tmp_path.glob("*.db3"):
            with sqlite3.connect(candidate) as db:
                db.execute(
                    "UPDATE experiment_channel_information_table SET start_time_seconds=start_time_seconds+1"
                )
            db.close()
    before = digest(source)
    result = run(request(source))
    assert result.ok is not wrong, result.reason
    assert digest(source) == before
    if wrong:
        assert "No readable catalog matches" in result.reason
    else:
        assert result.details["components"][0]["status"] == "catalog_attached"


def test_active_file_owner_prevents_finalization(tmp_path):
    source = tmp_path / "active.pvfs"
    make_file(source)
    before = digest(source)
    with source.open("rb"):
        result = run(request(source))
    assert not result.ok and "PermissionError" in result.reason
    assert digest(source) == before


@pytest.mark.parametrize("damage", ["corrupt", "conflicting"])
def test_unusable_detached_catalogs_cannot_be_published(tmp_path, damage):
    source = tmp_path / "detached.pvfs"
    make_file(source)
    subprocess.run([sys.executable, "-c", DETACH, str(source)], check=True, capture_output=True)
    if damage == "corrupt":
        for candidate in tmp_path.glob("*.db3"):
            candidate.write_bytes(b"not a SQLite catalog")
    else:
        conflict = tmp_path / "conflict.db3"
        shutil.copyfile(source.with_suffix(".db3"), conflict)
        with sqlite3.connect(conflict) as db:
            db.execute("UPDATE experiment_channel_information_table SET unit='conflicting'")
        db.close()
    before = digest(source)
    result = run(request(source))
    assert not result.ok and not result.files
    expected = "No readable catalog matches" if damage == "corrupt" else "Matching catalogs disagree"
    assert expected in result.reason
    assert digest(source) == before


@pytest.mark.parametrize(
    "mode,fail_publish", [("separate", False), ("merge", False), ("separate", True)]
)
def test_preference_freezes_and_all_published_files_are_checked(
    app, tmp_path, monkeypatch, mode, fail_publish
):
    from app.database import db, transaction
    from app.domain.enums import SessionStatus
    from app.models.output_file import OutputFile
    from app.models.session import Session
    from app.services import session_completion, session_status, sessions
    from app.services.output_finalization import FinalizationCoordinator

    paths = [tmp_path / f"segment-{i}.pvfs" for i in range(2)]
    for path in paths:
        make_file(path)
    # Equal timelines cannot be combined, but each separate catalog is valid.
    with app.app_context():
        session = Session(
            name="Catalog run",
            status=SessionStatus.ACTIVE,
            dataflow_id="flow",
            device_flows=[],
            pvfs_finalization_mode=mode,
        )
        db.session.add(session)
        db.session.flush()
        for i, path in enumerate(paths):
            db.session.add(
                OutputFile(
                    output_id=f"c{i}",
                    logical_sink_id="logical",
                    session_id=session.id,
                    dataflow_id="flow",
                    device_id="device",
                    sink_id="sink",
                    sink_type="pvfs",
                    path=str(path),
                    segment_index=i,
                    previous_output_id=f"c{i - 1}" if i else None,
                    status="closed",
                    acquisition_state="complete",
                    termination_reason="clean",
                )
            )
        db.session.commit()
        stop = sessions.accept_manual_stop(session)
        with transaction():
            sessions._complete_proven_stop(
                session,
                stop,
                {
                    "teardown_confirmed": True,
                    "output_integrity_confirmed": True,
                    "stop_reason": "user_stop",
                },
            )
        session.pvfs_finalization_mode = "merge" if mode == "separate" else "separate"
        db.session.commit()
        if fail_publish:
            import os

            original_replace = os.replace

            def fail_second(source, target):
                if Path(target).name == "segment-1.pvfs":
                    raise OSError("simulated second-file publication failure")
                return original_replace(source, target)

            monkeypatch.setattr(os, "replace", fail_second)
        coordinator = FinalizationCoordinator(
            temp_dir=str(tmp_path),
            heartbeat_interval_seconds=0.2,
            lease_ttl_seconds=30,
            retention_seconds=3600,
        )
        outcome = coordinator.finalize_once(
            finalize_pvfs_output, worker_id="test", logical_sink_id="logical"
        )
        completion = session_completion.describe(session.id)
        if fail_publish:
            assert outcome.action in {"failed", "blocked"}
            assert completion["phase"] != "ready"
            assert not completion["outputs"][0]["files"]
            assert all(path.is_file() for path in paths)
            return
        if mode == "merge":
            assert outcome.action in {"failed", "blocked"}
            assert completion["phase"] != "ready"
            return
        assert outcome.action == "merged", outcome
        assert completion["phase"] == "ready", completion
        output = completion["outputs"][0]
        assert output["canonical_path"] is None
        assert output["pvfs_finalization_mode"] == "separate"
        assert len(output["files"]) == 2
        assert all(Path(item["path"]).is_file() for item in output["files"])
        status = session_status._sink_outputs(session.id)[("device", "sink")]
        assert status["finalization_phase"] == "ready" and len(status["files"]) == 2
        Path(output["files"][1]["path"]).unlink()
        assert session_completion.describe(session.id)["phase"] == "attention"


def test_preference_migration_defaults_existing_sessions_to_separate(tmp_path):
    import sqlalchemy as sa
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    path = (
        Path(__file__).parents[3]
        / "vue-dashboard/backend/migrations/versions/0004_pvfs_finalization_mode.py"
    )
    spec = importlib.util.spec_from_file_location("migration0004", path)
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    engine = sa.create_engine(f"sqlite:///{tmp_path / 'migration.sqlite'}")
    with engine.begin() as connection:
        connection.exec_driver_sql("CREATE TABLE sessions (id INTEGER PRIMARY KEY)")
        connection.exec_driver_sql("INSERT INTO sessions VALUES (1)")
        migration.op = Operations(MigrationContext.configure(connection))
        migration.upgrade()
        assert (
            connection.exec_driver_sql(
                "SELECT pvfs_finalization_mode FROM sessions"
            ).scalar()
            == "separate"
        )
    engine.dispose()
