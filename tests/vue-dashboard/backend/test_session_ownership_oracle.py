import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from app.database import db
from app.domain.enums import OperationScope, OperationState, SessionStatus
from app.models.operation import Operation
from app.models.session import Session

ROOT = Path(__file__).resolve().parents[3]
NOW = datetime(2026, 11, 16, 12, tzinfo=UTC)


def migration_config(path):
    config = Config(str(ROOT / "vue-dashboard/backend/migrations/alembic.ini"))
    config.set_main_option(
        "script_location", str(ROOT / "vue-dashboard/backend/migrations")
    )
    config.set_main_option("sqlalchemy.url", f"sqlite:///{path.as_posix()}")
    return config


def snapshot(path):
    with sqlite3.connect(path) as connection:
        return "\n".join(connection.iterdump())


@pytest.fixture
def old_db(tmp_path):
    path = tmp_path / "oracle.sqlite3"
    config = migration_config(path)
    command.upgrade(config, "0002")
    with sqlite3.connect(path) as connection:
        connection.execute(
            "INSERT INTO sessions (id, name, status, policy, dataflow_id) VALUES (1, 'oracle', 'PREPARING', 'RECOMMEND', 'run-1')"
        )
        connection.execute(
            "INSERT INTO operations (operation_id, request_key, session_id, dataflow_id, scope, command, command_id, state, details) VALUES ('stop-1', 'stop-request', 1, 'run-1', 'dataflow', 'stop', 'stop-command', 'succeeded', ?)",
            (json.dumps({"teardown_confirmed": True}),),
        )
    return path, config


def enroll_old(path, *, released=True, expected=None, inventory=None):
    with sqlite3.connect(path) as connection:
        connection.execute(
            "INSERT INTO session_finalizations (id, session_id, dataflow_id, stop_operation_id, release_confirmed, inventory_frozen, non_launch_confirmed, expected_sinks, inventory, warnings, created_at, released_at) VALUES ('completion-1', 1, 'run-1', 'stop-1', ?, ?, 0, ?, ?, '[]', '2026-11-16 11:00:00', ?)",
            (
                released,
                released,
                json.dumps(expected or []),
                json.dumps(inventory or []),
                "2026-11-16 12:00:00" if released else None,
            ),
        )


def test_oracle_migration_empty_and_history_round_trip(old_db):
    path, config = old_db
    enroll_old(path)
    with sqlite3.connect(path) as connection:
        connection.execute(
            "INSERT INTO runtime_ownerships (runtime_id, session_id, dataflow_id, manifest_hash, state, token, watchdog_id, details) VALUES ('historical-owner', 1, 'run-0', 'manifest', 'stopped', 'retained-token', 'retained-watchdog', ?)",
            (json.dumps({"history": "must survive"}),),
        )
        before_owner = connection.execute("SELECT * FROM runtime_ownerships").fetchall()
    command.upgrade(config, "0003")
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT completion_id, recording_inventory FROM sessions"
        ).fetchone() == ("completion-1", "[]")
        assert (
            connection.execute("SELECT * FROM runtime_ownerships").fetchall()
            == before_owner
        )
        assert not {"runtime_port", "runtime_token", "watchdog_id", "command_id"} & {
            row[1] for row in connection.execute("PRAGMA table_info(sessions)")
        }
        assert not connection.execute(
            "SELECT name FROM sqlite_master WHERE name='session_finalizations'"
        ).fetchall()
    command.downgrade(config, "0002")
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT id, inventory FROM session_finalizations"
        ).fetchone() == ("completion-1", "[]")
        assert (
            connection.execute("SELECT * FROM runtime_ownerships").fetchall()
            == before_owner
        )


@pytest.mark.parametrize(
    "mutation", ["token", "orphan_watchdog", "cancellation", "release", "cross_run"]
)
def test_oracle_migration_conflicts_are_atomic(old_db, mutation):
    path, config = old_db
    enroll_old(path)
    with sqlite3.connect(path) as connection:
        if mutation == "token":
            connection.execute("UPDATE sessions SET runtime_token='legacy-token'")
            connection.execute(
                "INSERT INTO runtime_ownerships (runtime_id, session_id, dataflow_id, manifest_hash, state, token) VALUES ('owner', 1, 'run-1', 'manifest', 'running', 'different-token')"
            )
        elif mutation == "orphan_watchdog":
            connection.execute(
                "UPDATE sessions SET watchdog_id='untracked-live-process'"
            )
        elif mutation == "cancellation":
            connection.execute(
                "UPDATE sessions SET cancelled_at='2026-11-16 12:00:00', cancellation_details=?",
                (json.dumps({"cancelled_at": "2026-11-16T13:00:00Z"}),),
            )
        elif mutation == "release":
            connection.execute("UPDATE session_finalizations SET inventory_frozen=0")
        else:
            connection.execute("UPDATE operations SET dataflow_id='other-run'")
    before = snapshot(path)
    with pytest.raises(ValueError, match="conflict"):
        command.upgrade(config, "0003")
    assert snapshot(path) == before


def make_completion(*, expected=None, nonlaunch=False):
    session = Session(
        name="oracle",
        status=SessionStatus.COMPLETED,
        dataflow_id="run-1",
        device_flows=[],
    )
    db.session.add(session)
    db.session.flush()
    operation = Operation(
        operation_id="stop-1",
        request_key="stop-request",
        session_id=session.id,
        dataflow_id="run-1",
        scope=OperationScope.DATAFLOW,
        command="stop",
        command_id="stop-command",
        state=OperationState.SUCCEEDED,
        details={"teardown_confirmed": True, "non_launch_confirmed": nonlaunch},
    )
    db.session.add(operation)
    session.completion_id = "completion-1"
    session.completion_operation_id = operation.operation_id
    session.recording_released_at = NOW
    session.expected_recordings = expected or []
    session.recording_inventory = []
    db.session.commit()
    return session, operation


def test_oracle_null_inventory_blocks_but_confirmed_nonlaunch_empty_passes(app):
    with app.app_context():
        session, _ = make_completion(nonlaunch=True)
        assert session.recording_completion()["phase"] == "ready"
        session.recording_inventory = None
        db.session.commit()
        assert session.recording_completion()["phase"] == "attention"
        assert session.recording_completion()["start_blocked"] is False


def test_oracle_changed_operation_command_revokes_release(app):
    with app.app_context():
        session, operation = make_completion(nonlaunch=True)
        assert session.recording_completion()["phase"] == "ready"
        operation.command = "start"
        db.session.commit()
        assert session.recording_completion()["start_blocked"] is True


def test_oracle_required_recording_cannot_disappear_from_inventory(app):
    with app.app_context():
        session, _ = make_completion(
            expected=[
                {"device_id": "device", "sink_id": "required", "sink_type": "csv"}
            ]
        )
        assert session.recording_completion()["phase"] == "attention"
        assert session.recording_completion()["start_blocked"] is False


def test_oracle_start_operation_cannot_enroll_completion(app):
    with app.app_context():
        session, operation = make_completion(nonlaunch=True)
        session.completion_id = None
        session.completion_operation_id = None
        session.recording_inventory = None
        session.recording_released_at = None
        operation.command = "start"
        db.session.commit()
        with pytest.raises(ValueError):
            session.request_finalization(operation)


def test_oracle_command_projection_ignores_stale_duplicate(app):
    from app.api.schemas import SessionSchema

    with app.app_context():
        session, operation = make_completion(nonlaunch=True)
        session.command_id = "stale-session-command"
        assert SessionSchema().dump(session)["command_id"] == operation.command_id
        assert "command_id" not in Session.__table__.columns


def test_oracle_ddl_failure_restores_entire_database(old_db):
    from sqlalchemy.exc import OperationalError

    path, config = old_db
    enroll_old(path)
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE INDEX retained_custom_runtime_index ON sessions(runtime_token)"
        )
    before = snapshot(path)
    with pytest.raises(OperationalError):
        command.upgrade(config, "0003")
    assert snapshot(path) == before


def test_oracle_unfrozen_inventory_migrates_to_sql_null(old_db):
    path, config = old_db
    enroll_old(path, released=False)
    command.upgrade(config, "0003")
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT recording_inventory IS NULL, completion_id FROM sessions"
        ).fetchone() == (1, "completion-1")


def insert_old_output(path, *, details_digest="a" * 64, typed_digest="a" * 64):
    with sqlite3.connect(path) as connection:
        connection.execute(
            "INSERT INTO output_files (output_id, session_id, dataflow_id, sink_type, path, logical_sink_id, segment_index, acquisition_state, artifact_state, byte_loss, sample_loss, finalization_required, finalization_phase, finalization_details, canonical_path, verification_sha256) VALUES ('output-1', 1, 'run-1', 'csv', 'original.csv', 'logical-1', 0, 'complete', 'merged', 17, 3, 1, 'ready', ?, 'canonical.csv', ?)",
            (
                json.dumps(
                    {
                        "verification_sha256": details_digest,
                        "artifact_version": [1, 2, 3],
                        "components": [{"output_id": "output-1"}],
                    }
                ),
                typed_digest,
            ),
        )


def test_oracle_digest_conflict_rejects_without_writes(old_db):
    path, config = old_db
    insert_old_output(path, details_digest="b" * 64)
    before = snapshot(path)
    with pytest.raises(ValueError, match="verification hashes disagree"):
        command.upgrade(config, "0003")
    assert snapshot(path) == before


def test_oracle_output_identity_loss_and_verification_survive(old_db):
    path, config = old_db
    insert_old_output(path)
    command.upgrade(config, "0003")
    with sqlite3.connect(path) as connection:
        row = connection.execute(
            "SELECT path, byte_loss, sample_loss, verification_sha256, finalization_phase, finalization_details FROM output_files"
        ).fetchone()
    assert row[:5] == ("original.csv", 17, 3, "a" * 64, None)
    assert json.loads(row[5]) == {
        "artifact_version": [1, 2, 3],
        "components": [{"output_id": "output-1"}],
    }


def test_oracle_lossy_downgrade_refuses_without_writes(old_db):
    path, config = old_db
    command.upgrade(config, "0003")
    with sqlite3.connect(path) as connection:
        connection.execute("UPDATE sessions SET recording_inventory='[]'")
    before = snapshot(path)
    with pytest.raises(ValueError, match="completion state has no completion identity"):
        command.downgrade(config, "0002")
    assert snapshot(path) == before


def test_oracle_http_reads_real_migrated_database(old_db, tmp_path):
    from app import create_app

    path, config = old_db
    enroll_old(path)
    command.upgrade(config, "head")
    application = create_app(
        "testing",
        config_overrides={
            "SQLALCHEMY_DATABASE_URI": f"sqlite:///{path.as_posix()}",
            "DEVICE_TEMPLATE_DIR": str(tmp_path / "templates"),
        },
    )
    response = application.test_client().get("/api/v1/sessions/1")
    assert response.status_code == 200, response.get_data(as_text=True)
    payload = response.get_json()
    assert payload["command_id"] == "stop-command"
    assert payload["completion"]["id"] == "completion-1"
    assert payload["completion"]["phase"] == "ready"
    assert payload["completion"]["start_blocked"] is False


def test_oracle_late_required_output_blocks_an_empty_frozen_inventory(app):
    from app.models.output_file import OutputFile

    with app.app_context():
        session, _ = make_completion()
        db.session.add(
            OutputFile(
                output_id="late-output",
                logical_sink_id="late-logical",
                session_id=session.id,
                dataflow_id="run-1",
                sink_type="csv",
                path="late.csv",
                finalization_required=True,
                artifact_state="merge_pending",
            )
        )
        db.session.commit()
        assert session.recording_completion()["phase"] == "attention"
        assert session.recording_completion()["start_blocked"] is False


def test_oracle_current_selection_does_not_release_hidden_predecessor(app):
    from app.domain.enums import (
        DeviceClaimState,
        DeviceType,
        RuntimeOwnershipState,
        WatchdogProcessState,
    )
    from app.domain.errors import DeviceClaimConflict
    from app.models.device_config import DeviceConfig
    from app.models.runtime_ownership import RuntimeOwnership
    from app.repositories.runtime_ownership import RuntimeOwnershipRepository
    from app.services.device_configs import release

    with app.app_context():
        session = Session(
            name="owners", status=SessionStatus.COMPLETED, dataflow_id="run-1"
        )
        db.session.add(session)
        db.session.flush()
        predecessor = RuntimeOwnership(
            runtime_id="unresolved-old",
            session_id=session.id,
            dataflow_id="run-1",
            manifest_hash="manifest",
            state=RuntimeOwnershipState.UNCERTAIN,
            started_at=NOW,
            watchdog_id="old-watchdog",
        )
        successor = RuntimeOwnership(
            runtime_id="released-new",
            session_id=session.id,
            dataflow_id="run-1",
            manifest_hash="manifest",
            state=RuntimeOwnershipState.STOPPED,
            started_at=NOW,
            watchdog_id="new-watchdog",
            stopped_at=NOW,
            watchdog_state=WatchdogProcessState.STOPPED,
            watchdog_exit_details={"teardown_confirmed": True},
        )
        config = DeviceConfig(
            device_type=next(iter(DeviceType)),
            hardware_id="oracle-device",
            port="TEST-ONLY",
            claim_state=DeviceClaimState.CLAIMED,
            claimed_session_id=session.id,
        )
        db.session.add_all([predecessor, successor, config])
        db.session.commit()
        session.runtime_port = 9999
        session.runtime_token = "stale-token"
        session.watchdog_id = "stale-watchdog"
        repository = RuntimeOwnershipRepository()
        assert (
            repository.list_for_session(session.id)[0].runtime_id
            == successor.runtime_id
        )
        assert (
            repository.unresolved_for_dataflow("run-1").runtime_id
            == predecessor.runtime_id
        )
        with pytest.raises(DeviceClaimConflict):
            release(config.id, expected_session_id=session.id)
        db.session.refresh(config)
        assert config.claimed_session_id == session.id
        predecessor.watchdog_exit_details = {"teardown_confirmed": True}
        predecessor.state = RuntimeOwnershipState.STOPPED
        predecessor.stopped_at = NOW
        predecessor.watchdog_state = WatchdogProcessState.STOPPED
        db.session.commit()
        assert (
            release(config.id, expected_session_id=session.id).claim_state
            == DeviceClaimState.FREE
        )


def test_oracle_normal_verified_artifact_blocks_when_changed_or_digest_removed(
    app, tmp_path
):
    import hashlib

    from app.models.output_file import OutputFile

    with app.app_context():
        session, operation = make_completion()
        session.device_flows = [
            {"device_id": "device", "sinks": [{"sink_id": "sink", "type": "csv"}]}
        ]
        session.expected_recordings = [
            {
                "device_id": "device",
                "sink_id": "sink",
                "sink_type": "csv",
                "configuration_position": [0, 0],
            }
        ]
        session.recording_inventory = None
        artifact = tmp_path / "verified.csv"
        artifact.write_bytes(b"time,value\n0,7\n")
        row = OutputFile(
            output_id="physical",
            logical_sink_id="logical",
            session_id=session.id,
            dataflow_id="run-1",
            device_id="device",
            sink_id="sink",
            sink_type="csv",
            path=str(tmp_path / "original.csv"),
        )
        db.session.add(row)
        db.session.flush()
        session.accept_recording_release(
            operation, {"teardown_confirmed": True, "output_integrity_confirmed": True}
        )
        stat = artifact.stat()
        row.artifact_state = "merged"
        row.finalization_phase = None
        row.canonical_path = str(artifact)
        row.verification_sha256 = hashlib.sha256(artifact.read_bytes()).hexdigest()
        row.finalization_details = {
            "artifact_version": [
                stat.st_dev,
                stat.st_ino,
                stat.st_size,
                stat.st_mtime_ns,
            ],
            "verification_sha256": "stale-json-digest",
        }
        db.session.commit()
        assert session.recording_completion()["phase"] == "ready"
        row.verification_sha256 = None
        db.session.commit()
        assert session.recording_completion()["phase"] != "ready"
        assert session.recording_completion()["start_blocked"] is False
        row.verification_sha256 = hashlib.sha256(artifact.read_bytes()).hexdigest()
        db.session.commit()
        artifact.write_bytes(b"time,value\n0,700000\n")
        assert session.recording_completion()["phase"] == "attention"
        assert session.recording_completion()["start_blocked"] is False


def test_oracle_truly_empty_database_upgrade_and_downgrade(tmp_path):
    path = tmp_path / "empty.sqlite3"
    config = migration_config(path)
    command.upgrade(config, "0002")
    command.upgrade(config, "0003")
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT count(*) FROM sessions").fetchone() == (0,)
        assert connection.execute(
            "SELECT version_num FROM alembic_version"
        ).fetchone() == ("0003",)
    command.downgrade(config, "0002")
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT count(*) FROM session_finalizations"
        ).fetchone() == (0,)
        assert connection.execute(
            "SELECT version_num FROM alembic_version"
        ).fetchone() == ("0002",)


def test_oracle_schedule_retains_original_planned_time(old_db):
    path, config = old_db
    with sqlite3.connect(path) as connection:
        connection.execute(
            "UPDATE sessions SET schedule=?, cancelled_at='2026-11-16 12:00:00'",
            (
                json.dumps(
                    {
                        "start_at": "2026-11-17T13:00:00Z",
                        "cancellation": {
                            "cancelled_at": "2026-11-16T12:00:00Z",
                            "reason": "user_stop",
                        },
                        "requirements": ["same"],
                    }
                ),
            ),
        )
    command.upgrade(config, "0003")
    with sqlite3.connect(path) as connection:
        schedule, planned, cancellation, cancelled = connection.execute(
            "SELECT schedule, scheduled_for, cancellation_details, cancelled_at FROM sessions"
        ).fetchone()
    assert json.loads(schedule) == {"requirements": ["same"]}
    assert planned.startswith("2026-11-17 13:00:00")
    assert json.loads(cancellation) == {"reason": "user_stop"}
    assert cancelled.startswith("2026-11-16 12:00:00")
