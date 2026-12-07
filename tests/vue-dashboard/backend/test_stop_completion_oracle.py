"""Requirements-derived checks; expected cases were frozen in oracle/cases.md."""

from datetime import UTC, datetime, timedelta
import hashlib
import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.database import create_database_app, db
from app.domain.enums import OperationScope, OperationState, SessionStatus
from app.domain.errors import CommandInFlight
from app.models.operation import Operation
from app.models.output_file import OutputFile
from app.models.session import Session
from app.output.pvfs_finalization import finalize_csv_output
from app.repositories.output_files import NotFinalizable, OutputFilesRepository, StaleFinalizerClaim
from app.services import session_completion, session_status, sessions
from app.services.output_finalization import FinalizationCoordinator
from alembic.migration import MigrationContext
from alembic.operations import Operations
import sqlalchemy as sa


@pytest.fixture
def oracle_db(tmp_path):
    app = create_database_app("testing", {
        "SQLALCHEMY_DATABASE_URI": f"sqlite:///{(tmp_path / 'oracle.db').as_posix()}",
        "STARTUP_RECONCILIATION_ENABLED": False,
    })
    with app.app_context():
        db.create_all()
        yield app
        db.session.remove()
        db.engine.dispose()


def make_run(tmp_path, *, sinks=("csv-a",), create_outputs=True):
    session = Session(name="Disposable oracle run", status=SessionStatus.COMPLETED,
        dataflow_id="oracle-flow", device_flows=[{"device_id": "oracle-device", "sinks": [
            {"type": "csv", "sink_id": sink} for sink in sinks]}])
    db.session.add(session)
    db.session.flush()
    rows = []
    if create_outputs:
        for index, sink in enumerate(sinks):
            path = tmp_path / f"original-{index}.csv"
            path.write_bytes(b"time,value\n0,1\n1,nan\n3,4\n")
            row = OutputFile(output_id=f"component-{index}", logical_sink_id=f"logical-{index}",
                segment_index=0, session_id=session.id, dataflow_id=session.dataflow_id,
                device_id="oracle-device", sink_id=sink, sink_type="csv", path=str(path),
                status="closed", acquisition_state="complete", row_offset=3)
            db.session.add(row)
            rows.append(row)
    db.session.commit()
    operation = Operation(operation_id="oracle-stop", session_id=session.id,
        dataflow_id=session.dataflow_id, request_key="oracle-stop", scope=OperationScope.DATAFLOW,
        command="stop", command_id="oracle-stop", state=OperationState.SUCCEEDED, details={})
    db.session.add(operation)
    db.session.flush()
    session.request_finalization(operation)
    db.session.commit()
    return session, operation, rows


def release(session, operation, *, interrupted=False):
    record = session.accept_recording_release(operation, {
        "teardown_confirmed": True, "output_integrity_confirmed": not interrupted})
    db.session.commit()
    return record


def finalize(tmp_path, row):
    coordinator = FinalizationCoordinator(temp_dir=str(tmp_path), lease_ttl_seconds=30,
        retention_seconds=3600, heartbeat_interval_seconds=0.25, attempt_timeout_seconds=20)
    outcome = coordinator.finalize_once(finalize_csv_output, worker_id="oracle-worker",
                                        logical_sink_id=row.logical_sink_id)
    assert outcome is not None and outcome.action == "merged", outcome
    db.session.refresh(row)
    return outcome


def assert_recording_unready(session_id, *, start_blocked=False):
    state = session_completion.describe(session_id)
    assert state["phase"] != "ready", state
    assert state["start_blocked"] is start_blocked, state
    if start_blocked:
        with pytest.raises(CommandInFlight):
            session_completion.require_start_allowed(session_id + 1)
    else:
        session_completion.require_start_allowed(session_id + 1)
    db.session.rollback()


def test_real_single_recording_and_known_loss_are_ready_with_warnings(oracle_db, tmp_path):
    session, operation, rows = make_run(tmp_path)
    row = rows[0]
    row.sample_loss = 1
    row.byte_loss = 4
    original = Path(row.path).read_bytes()
    release(session, operation, interrupted=True)
    finalize(tmp_path, row)
    assert Path(row.canonical_path).is_file()
    assert hashlib.sha256(Path(row.canonical_path).read_bytes()).hexdigest() == row.verification_sha256
    state = session_completion.describe(session.id)
    assert state["phase"] == "ready", state
    assert state["outputs_ready"] == state["outputs_total"] == 1
    assert state["components_verified"] == state["components_total"] == 1
    assert state["start_blocked"] is False
    assert {w["code"] for w in state["warnings"]} >= {"recording_loss", "recording_interrupted"}
    assert Path(row.path).read_bytes() == original
    assert row.path == str(tmp_path / "original-0.csv")
    assert Path(row.canonical_path).read_bytes() == original
    assert row.verification_sha256 == hashlib.sha256(original).hexdigest()
    assert row.finalization_phase is None
    assert "verification_sha256" not in row.finalization_details
    snapshot = session_status.detail(session.id)
    assert snapshot["completion"] == state
    assert snapshot["sinks"][0]["output"]["verified"] is True
    session_completion.require_start_allowed(session.id + 1)


@pytest.mark.parametrize("mutation", ["release", "missing", "corrupt", "substitute", "row"])
def test_ready_negative_controls(oracle_db, tmp_path, mutation):
    session, operation, rows = make_run(tmp_path)
    record = release(session, operation)
    row = rows[0]
    finalize(tmp_path, row)
    assert session_completion.describe(session.id)["phase"] == "ready"
    if mutation == "release":
        record.recording_released_at = None
    elif mutation == "missing":
        Path(row.canonical_path).unlink()
    elif mutation == "corrupt":
        Path(row.canonical_path).write_bytes(b"corrupt")
    elif mutation == "substitute":
        Path(row.canonical_path).write_bytes(b"time,value\n0,9\n1,nan\n3,4\n")
    else:
        db.session.delete(row)
    db.session.commit()
    assert_recording_unready(session.id, start_blocked=mutation == "release")
    snapshot = session_status.detail(session.id)
    assert snapshot["completion"]["start_blocked"] is (mutation == "release")
    if mutation != "row":
        assert len(snapshot["sinks"]) == 1
        assert snapshot["sinks"][0]["output"]["verified"] is False
        assert snapshot["sinks"][0]["output"]["canonical_path"] is None


def test_absent_required_sink_remains_in_inventory(oracle_db, tmp_path):
    session, operation, rows = make_run(tmp_path, sinks=("csv-a", "csv-b"))
    db.session.delete(rows[1])
    db.session.commit()
    release(session, operation)
    finalize(tmp_path, rows[0])
    state = session_completion.describe(session.id)
    assert state["outputs_total"] == 2
    assert state["outputs_ready"] == 1
    assert_recording_unready(session.id)


def test_stop_expected_sink_cannot_disappear_before_release(oracle_db, tmp_path):
    session, operation, rows = make_run(tmp_path, sinks=("csv-a", "csv-b"))
    db.session.delete(rows[1])
    session.device_flows = [{"device_id": "oracle-device", "sinks": [{"type": "csv", "sink_id": "csv-a"}]}]
    db.session.commit()
    release(session, operation)
    finalize(tmp_path, rows[0])
    state = session_completion.describe(session.id)
    assert state["outputs_total"] == 2, state
    assert_recording_unready(session.id)


def test_retry_and_repeated_release_preserve_original_inventory(oracle_db, tmp_path):
    session, operation, rows = make_run(tmp_path)
    record = release(session, operation)
    inventory = record.recording_inventory
    row = rows[0]
    original = Path(row.path).read_bytes()
    row.artifact_state = "merge_blocked"
    row.finalization_phase = None
    row.finalizer_fence_token = 7
    db.session.commit()
    first = session_completion.retry(session.id)
    second = session_completion.retry(session.id)
    assert first["id"] == second["id"] == record.completion_id
    assert not first["start_blocked"] and not second["start_blocked"]
    release(session, operation)
    assert record.recording_inventory == inventory
    assert row.path == str(tmp_path / "original-0.csv")
    assert Path(row.path).read_bytes() == original
    assert row.finalization_details["manual_retry_after_token"] == 7
    assert db.session.scalar(db.select(db.func.count()).select_from(Session).where(Session.completion_id.is_not(None))) == 1


@pytest.mark.parametrize("force", [False, True])
def test_new_service_context_and_force_start_cannot_bypass_unconfirmed_release(oracle_db, tmp_path, force):
    make_run(tmp_path)
    new_run = Session(name="Next disposable run", device_flows=[{"device_id": "new-device", "sinks": []}])
    db.session.add(new_run)
    db.session.commit()
    new_id = new_run.id
    db.session.remove()
    supervisor = SimpleNamespace(spawn=lambda *_a, **_k: pytest.fail("Blocked start reached hardware boundary"))
    restarted = create_database_app("testing", {
        "SQLALCHEMY_DATABASE_URI": oracle_db.config["SQLALCHEMY_DATABASE_URI"],
        "STARTUP_RECONCILIATION_ENABLED": False,
    })
    with restarted.app_context():
        with pytest.raises(CommandInFlight) as exc:
            sessions.start_managed(new_id, supervisor, force=force)
        db.session.remove()
        db.engine.dispose()
    assert exc.value.code == "recording_finalization_pending"


def test_stale_finalizer_cannot_publish(oracle_db, tmp_path):
    session, operation, rows = make_run(tmp_path)
    release(session, operation)
    repo = OutputFilesRepository()
    now = datetime.now(UTC)
    old = repo.claim(rows[0].logical_sink_id, worker_id="old", now=now, lease_ttl_seconds=1)
    current = repo.claim(rows[0].logical_sink_id, worker_id="new", now=now + timedelta(seconds=2), lease_ttl_seconds=1)
    assert old is not None and current is not None
    target = tmp_path / "must-not-publish.csv"
    with pytest.raises(StaleFinalizerClaim):
        repo.publish_under_fence(old.logical_sink_id, finalization_id=old.finalization_id,
            fence_token=old.fence_token, final_output_id="stale-output",
            publish=lambda: target.write_bytes(b"must not exist"), canonical_path=str(target),
            verification_sha256="0" * 64)
    assert not target.exists()
    assert_recording_unready(session.id)


def test_one_ready_output_does_not_hide_other_required_output(oracle_db, tmp_path):
    session, operation, rows = make_run(tmp_path, sinks=("csv-a", "csv-b"))
    release(session, operation)
    finalize(tmp_path, rows[0])
    assert session_completion.describe(session.id)["outputs_ready"] == 1
    assert_recording_unready(session.id)
    finalize(tmp_path, rows[1])
    assert session_completion.describe(session.id)["phase"] == "ready"


def test_unreleased_output_cannot_be_claimed(oracle_db, tmp_path):
    session, _, rows = make_run(tmp_path)
    rows[0].finalization_required = True
    rows[0].artifact_state = "merge_pending"
    db.session.commit()
    claim = OutputFilesRepository().claim(rows[0].logical_sink_id, worker_id="oracle-worker",
                                         lease_ttl_seconds=10)
    assert claim is None
    assert_recording_unready(session.id, start_blocked=True)


def test_retry_restores_missing_canonical_file_from_retained_original(oracle_db, tmp_path):
    session, operation, rows = make_run(tmp_path)
    release(session, operation)
    row = rows[0]
    finalize(tmp_path, row)
    original = Path(row.path).read_bytes()
    Path(row.canonical_path).unlink()
    assert_recording_unready(session.id)
    session_completion.retry(session.id)
    finalize(tmp_path, row)
    assert session_completion.describe(session.id)["phase"] == "ready"
    assert Path(row.path).read_bytes() == original


@pytest.mark.parametrize("field,value", [
    ("path", "substituted-source.csv"),
    ("sink_id", "different-required-sink"),
    ("device_id", "different-producer"),
    ("dataflow_id", "different-run"),
    ("schema_hash", "different-schema"),
    ("row_offset", 4),
])
def test_inventory_mutation_between_claim_and_publish_rejects_publication(oracle_db, tmp_path, field, value):
    session, operation, rows = make_run(tmp_path)
    release(session, operation)
    row = rows[0]
    repo = OutputFilesRepository()
    claim = repo.claim(row.logical_sink_id, worker_id="oracle-worker", lease_ttl_seconds=30)
    setattr(row, field, str(tmp_path / value) if field == "path" else value)
    db.session.commit()
    target = tmp_path / "must-not-publish.csv"
    with pytest.raises(NotFinalizable):
        repo.publish_under_fence(claim.logical_sink_id, finalization_id=claim.finalization_id,
            fence_token=claim.fence_token, final_output_id="invalid-inventory-output",
            publish=lambda: target.write_bytes(b"must not exist"), canonical_path=str(target),
            verification_sha256="0" * 64)
    assert not target.exists()
    assert_recording_unready(session.id)


@pytest.mark.parametrize("mutation", ["component", "continuation", "release"])
def test_external_connection_mutation_cannot_hide_in_cached_orm_state(oracle_db, tmp_path, mutation):
    session, operation, rows = make_run(tmp_path)
    row = rows[0]
    changed_row = row
    if mutation == "continuation":
        continuation = tmp_path / "original-continuation.csv"
        continuation.write_bytes(b"time,value\n4,5\n")
        changed_row = OutputFile(output_id="continuation-component", logical_sink_id=row.logical_sink_id,
            segment_index=1, previous_output_id=row.output_id, session_id=session.id,
            dataflow_id=session.dataflow_id, device_id=row.device_id, sink_id=row.sink_id,
            sink_type="csv", path=str(continuation), status="closed", acquisition_state="complete",
            row_offset=1)
        db.session.add(changed_row)
        db.session.commit()
    record = release(session, operation)
    repo = OutputFilesRepository()
    claim = repo.claim(row.logical_sink_id, worker_id="oracle-worker", lease_ttl_seconds=30)
    original_path = changed_row.path
    assert record.recording_released_at is not None
    assert session_completion.output_is_released(row.logical_sink_id) is True
    external = sa.create_engine(oracle_db.config["SQLALCHEMY_DATABASE_URI"])
    try:
        with external.begin() as connection:
            if mutation != "release":
                connection.execute(sa.update(OutputFile).where(OutputFile.output_id == changed_row.output_id)
                                   .values(path=str(tmp_path / "externally-substituted.csv")))
            else:
                connection.execute(sa.update(Session).where(Session.id == record.id)
                                   .values(recording_released_at=None))
    finally:
        external.dispose()
    assert changed_row.path == original_path
    assert record.recording_released_at is not None
    target = tmp_path / "must-not-publish-from-stale-cache.csv"
    with pytest.raises(NotFinalizable):
        repo.publish_under_fence(claim.logical_sink_id, finalization_id=claim.finalization_id,
            fence_token=claim.fence_token, final_output_id="stale-cache-output",
            publish=lambda: target.write_bytes(b"must not exist"), canonical_path=str(target),
            verification_sha256="0" * 64)
    assert not target.exists()
    assert_recording_unready(session.id, start_blocked=mutation == "release")


def test_migration_preserves_existing_output_and_adds_completion_schema(tmp_path):
    engine = sa.create_engine(f"sqlite:///{(tmp_path / 'migration.db').as_posix()}")
    migration_dir = Path(__file__).resolve().parents[3] / "vue-dashboard/backend/migrations/versions"
    with engine.begin() as connection:
        context = MigrationContext.configure(connection)
        with Operations.context(context):
            for revision in ("0001_baseline_schema", "0002_recording_completion"):
                spec = importlib.util.spec_from_file_location(revision, migration_dir / f"{revision}.py")
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)
                if revision.startswith("0002"):
                    connection.execute(sa.text("INSERT INTO output_files (output_id, logical_sink_id, segment_index, dataflow_id, sink_type, path, acquisition_state, artifact_state, byte_loss, sample_loss) VALUES ('original-id', 'original-logical', 0, 'flow', 'csv', 'original.csv', 'complete', 'not_required', 0, 0)"))
                module.upgrade()
        row = connection.execute(sa.text("SELECT output_id, path, finalization_required, canonical_path FROM output_files")).one()
        assert tuple(row) == ("original-id", "original.csv", 0, None)
        tables = sa.inspect(connection).get_table_names()
        assert {"session_finalizations", "recording_admission"} <= set(tables)
        assert connection.scalar(sa.text("SELECT id FROM recording_admission")) == 1
    engine.dispose()
