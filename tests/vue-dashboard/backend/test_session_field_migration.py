"""Exercise ownership migration against real SQLite with foreign keys enabled."""

from datetime import datetime
from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config
from sqlalchemy.engine import Engine

STAMP = datetime.fromisoformat("2026-11-16T10:00:00")
BACKEND = Path(__file__).resolve().parents[3] / "vue-dashboard" / "backend"


def table(connection, name):
    return sa.Table(name, sa.MetaData(), autoload_with=connection)


def rows(connection, name):
    return [
        dict(row)
        for row in connection.execute(sa.select(table(connection, name))).mappings()
    ]


def patch(connection, name, identity, values):
    target = table(connection, name)
    connection.execute(target.update().where(target.c.id == identity).values(**values))


def snapshot(engine):
    with engine.connect() as connection:
        names = sorted(sa.inspect(connection).get_table_names())
        return {
            name: {
                "columns": [
                    item["name"] for item in sa.inspect(connection).get_columns(name)
                ],
                "rows": rows(connection, name),
            }
            for name in names
        }


@pytest.fixture
def database(tmp_path):
    def foreign_keys(dbapi, _record):
        dbapi.execute("PRAGMA foreign_keys=ON")

    sa.event.listen(Engine, "connect", foreign_keys)
    url = f"sqlite:///{(tmp_path / 'ownership.sqlite3').as_posix()}"
    config = Config(str(BACKEND / "migrations/alembic.ini"))
    config.set_main_option("script_location", str(BACKEND / "migrations"))
    config.set_main_option("sqlalchemy.url", url)
    command.upgrade(config, "0002")
    engine = sa.create_engine(url)
    try:
        with engine.begin() as connection:
            session_table = table(connection, "sessions")
            operation_table = table(connection, "operations")
            completion_table = table(connection, "session_finalizations")
            for identity in range(1, 5):
                connection.execute(
                    session_table.insert().values(
                        id=identity,
                        name=f"run-{identity}",
                        created_at=STAMP,
                        dataflow_id=f"flow-{identity}",
                        status="completed" if identity in (1, 3) else "stopping",
                    )
                )
                connection.execute(
                    operation_table.insert().values(
                        id=identity,
                        operation_id=f"operation-{identity}",
                        session_id=identity,
                        dataflow_id=f"flow-{identity}",
                        request_key=f"request-{identity}",
                        scope="dataflow",
                        command="stop" if identity < 4 else "start",
                        command_id=f"command-{identity}",
                        watchdog_id="requested-watchdog" if identity == 4 else None,
                        state="succeeded",
                        created_at=STAMP,
                        details={
                            "teardown_confirmed": identity in (1, 3),
                            "non_launch_confirmed": identity == 3,
                            "output_integrity_confirmed": False,
                        },
                    )
                )
            for identity in (1, 2, 3):
                connection.execute(
                    completion_table.insert().values(
                        id=f"completion-{identity}",
                        session_id=identity,
                        dataflow_id=f"flow-{identity}",
                        stop_operation_id=f"operation-{identity}",
                        release_confirmed=identity != 2,
                        inventory_frozen=identity != 2,
                        non_launch_confirmed=identity == 3,
                        expected_sinks=[
                            {
                                "device_id": "device",
                                "sink_id": "sink",
                                "sink_type": "pvfs",
                            }
                        ],
                        inventory=[
                            {
                                "logical_sink_id": "logical",
                                "device_id": "device",
                                "sink_id": "sink",
                                "sink_type": "pvfs",
                                "components": [{"output_id": "original"}],
                            }
                        ]
                        if identity == 1
                        else [],
                        warnings=[
                            {
                                "code": "recording_interrupted",
                                "message": "known interruption",
                            }
                        ],
                        created_at=STAMP,
                        released_at=STAMP if identity != 2 else None,
                    )
                )
            patch(
                connection,
                "sessions",
                3,
                {
                    "status": "cancelled",
                    "scheduled_for": None,
                    "schedule": {
                        "mode": "once",
                        "start_at": "2026-11-16T10:00:00+00:00",
                        "requirements": [],
                        "cancellation": {
                            "code": "operator_cancelled",
                            "cancelled_at": STAMP.isoformat(),
                        },
                    },
                    "cancellation_details": {
                        "code": "operator_cancelled",
                        "cancelled_at": STAMP.isoformat(),
                    },
                    "cancelled_at": STAMP,
                },
            )
            connection.execute(
                table(connection, "runtime_ownerships")
                .insert()
                .values(
                    id=1,
                    runtime_id="runtime",
                    session_id=4,
                    dataflow_id="flow-4",
                    manifest_hash="manifest",
                    port=12345,
                    token="test-credential",
                    watchdog_id="actual-watchdog",
                    state="running",
                    started_at=STAMP,
                )
            )
            patch(
                connection,
                "sessions",
                4,
                {
                    "runtime_port": 12345,
                    "runtime_token": "test-credential",
                    "watchdog_id": "requested-watchdog",
                    "command_id": "command-4",
                },
            )
            connection.execute(
                table(connection, "output_files")
                .insert()
                .values(
                    id=1,
                    output_id="original",
                    logical_sink_id="logical",
                    segment_index=0,
                    session_id=1,
                    dataflow_id="flow-1",
                    sink_type="pvfs",
                    path="untouched-original.pvfs",
                    byte_loss=3,
                    sample_loss=7,
                    acquisition_state="interrupted",
                    artifact_state="merged",
                    finalization_required=True,
                    finalization_phase="ready",
                    canonical_path="verified.pvfs",
                    verification_sha256="a" * 64,
                    finalization_details={
                        "verification_sha256": "a" * 64,
                        "artifact_version": [1, 2, 3, 4],
                    },
                    created_at=STAMP,
                )
            )
            connection.execute(
                table(connection, "session_notes")
                .insert()
                .values(
                    session_id=1,
                    body="retained note",
                    created_at=STAMP,
                    updated_at=STAMP,
                )
            )
        yield config, engine
    finally:
        engine.dispose()
        sa.event.remove(Engine, "connect", foreign_keys)


def test_upgrade_preserves_authoritative_facts_and_foreign_key_children(database):
    config, engine = database
    before = snapshot(engine)
    command.upgrade(config, "0003")
    with engine.connect() as connection:
        assert connection.exec_driver_sql("PRAGMA foreign_keys").scalar() == 1
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []
        sessions = {row["id"]: row for row in rows(connection, "sessions")}
        assert not {"runtime_port", "runtime_token", "watchdog_id", "command_id"} & set(
            sessions[1]
        )
        assert sessions[1]["completion_id"] == "completion-1"
        assert (
            sessions[1]["recording_inventory"]
            == before["session_finalizations"]["rows"][0]["inventory"]
        )
        assert sessions[1]["recording_released_at"] == STAMP
        assert sessions[2]["recording_inventory"] is None
        assert sessions[2]["recording_released_at"] is None
        assert (
            connection.exec_driver_sql(
                "SELECT recording_inventory IS NULL FROM sessions WHERE id=2"
            ).scalar()
            == 1
        )
        assert sessions[3]["recording_inventory"] == []
        assert sessions[3]["scheduled_for"] == STAMP
        assert sessions[3]["schedule"] == {"mode": "once", "requirements": []}
        assert sessions[3]["cancellation_details"] == {"code": "operator_cancelled"}
        assert sessions[3]["cancelled_at"] == STAMP
        output = rows(connection, "output_files")[0]
        assert (
            output["path"],
            output["byte_loss"],
            output["sample_loss"],
            output["acquisition_state"],
        ) == ("untouched-original.pvfs", 3, 7, "interrupted")
        assert output["finalization_phase"] is None
        assert output["verification_sha256"] == "a" * 64
        assert output["finalization_details"] == {"artifact_version": [1, 2, 3, 4]}
        operations = rows(connection, "operations")
        assert len(operations) == 4
        assert (
            operations[0]["details"]["recording_warnings"]
            == before["session_finalizations"]["rows"][0]["warnings"]
        )
        assert (
            rows(connection, "runtime_ownerships")
            == before["runtime_ownerships"]["rows"]
        )
        assert rows(connection, "session_notes") == before["session_notes"]["rows"]
        assert "session_finalizations" not in sa.inspect(connection).get_table_names()


@pytest.mark.parametrize(
    "name,identity,values,reason",
    [
        ("sessions", 4, {"runtime_token": "different"}, "runtime_token differs"),
        ("sessions", 2, {"runtime_port": 9999}, "no durable owner"),
        ("sessions", 4, {"watchdog_id": "unknown"}, "no owner or recorded Start"),
        ("sessions", 4, {"command_id": "unknown"}, "no durable operation"),
        (
            "sessions",
            3,
            {"scheduled_for": datetime.fromisoformat("2027-01-01T00:00:00")},
            "timestamp copies disagree",
        ),
        (
            "sessions",
            3,
            {"cancellation_details": {"code": "different"}},
            "cancellation copies disagree",
        ),
        (
            "sessions",
            3,
            {"cancelled_at": datetime.fromisoformat("2027-01-01T00:00:00")},
            "timestamp copies disagree",
        ),
        (
            "session_finalizations",
            "completion-1",
            {"released_at": None},
            "flags disagree",
        ),
        (
            "session_finalizations",
            "completion-1",
            {"inventory_frozen": False},
            "flags disagree",
        ),
        (
            "session_finalizations",
            "completion-1",
            {"stop_operation_id": "missing"},
            "Stop operation is missing",
        ),
        (
            "session_finalizations",
            "completion-1",
            {"dataflow_id": "wrong-run"},
            "different run",
        ),
        (
            "session_finalizations",
            "completion-3",
            {"non_launch_confirmed": False},
            "non-launch evidence disagrees",
        ),
        (
            "operations",
            1,
            {"details": {"teardown_confirmed": False}},
            "no accepted teardown",
        ),
        (
            "operations",
            1,
            {"dataflow_id": "wrong-run"},
            "Stop operation belongs to a different run",
        ),
        ("output_files", 1, {"verification_sha256": "b" * 64}, "hashes disagree"),
        (
            "output_files",
            1,
            {"artifact_state": "merge_pending"},
            "ready phase disagrees",
        ),
    ],
)
def test_conflicts_fail_before_any_schema_or_data_changes(
    database, name, identity, values, reason
):
    config, engine = database
    with engine.begin() as connection:
        patch(connection, name, identity, values)
    before = snapshot(engine)
    with pytest.raises(ValueError, match=reason):
        command.upgrade(config, "0003")
    assert snapshot(engine) == before


def test_downgrade_roundtrip_preserves_authoritative_state(database):
    config, engine = database
    command.upgrade(config, "0003")
    first = snapshot(engine)
    command.downgrade(config, "0002")
    with engine.connect() as connection:
        assert connection.exec_driver_sql("PRAGMA foreign_key_check").all() == []
        completions = rows(connection, "session_finalizations")
        assert len(completions) == 3
        assert completions[0]["id"] == "completion-1"
        assert len(rows(connection, "session_notes")) == 1
    command.upgrade(config, "0003")
    second = snapshot(engine)
    assert first == second


def test_downgrade_rejects_unrepresentable_inventory_before_schema_changes(database):
    config, engine = database
    command.upgrade(config, "0003")
    with engine.begin() as connection:
        patch(connection, "sessions", 2, {"recording_inventory": []})
    before = snapshot(engine)
    with pytest.raises(ValueError, match="flags disagree"):
        command.downgrade(config, "0002")
    assert snapshot(engine) == before


def test_unexpected_ddl_failure_rolls_back_entire_upgrade(database, monkeypatch):
    from alembic.operations import Operations

    config, engine = database
    before = snapshot(engine)
    original = Operations.drop_column

    def fail_after_drop(self, table_name, column_name, **kwargs):
        original(self, table_name, column_name, **kwargs)
        raise RuntimeError("injected after native column removal")

    monkeypatch.setattr(Operations, "drop_column", fail_after_drop)
    with pytest.raises(RuntimeError, match="injected after native"):
        command.upgrade(config, "0003")
    assert snapshot(engine) == before


def test_retryable_failure_keeps_its_retry_stage(database):
    config, engine = database
    with engine.begin() as connection:
        patch(
            connection,
            "output_files",
            1,
            {
                "artifact_state": "merge_failed",
                "finalization_phase": "retry_wait",
                "canonical_path": None,
                "verification_sha256": None,
                "finalization_details": {"manual_retry_after_token": 7},
            },
        )
    command.upgrade(config, "0003")
    with engine.connect() as connection:
        output = rows(connection, "output_files")[0]
        assert output["artifact_state"] == "merge_failed"
        assert output["finalization_phase"] == "retry_wait"
        assert output["finalization_details"] == {"manual_retry_after_token": 7}


def test_migrated_session_columns_match_current_model(database):
    from app.models.session import Session

    config, engine = database
    command.upgrade(config, "head")
    inspector = sa.inspect(engine)
    columns = {column["name"]: column for column in inspector.get_columns("sessions")}
    assert set(columns) == set(Session.__table__.columns.keys())
    for name in (
        "completion_id",
        "completion_operation_id",
        "recording_released_at",
        "expected_recordings",
        "recording_inventory",
    ):
        assert columns[name]["nullable"] == Session.__table__.c[name].nullable
        assert isinstance(columns[name]["type"], type(Session.__table__.c[name].type))
    indexes = {index["name"]: index for index in inspector.get_indexes("sessions")}
    assert indexes["ix_sessions_completion_id"]["unique"]
    assert indexes["ix_sessions_completion_id"]["column_names"] == ["completion_id"]


@pytest.mark.parametrize(
    "kind", ["empty", "partial", "extra_component", "missing_component"]
)
def test_released_inventory_cannot_omit_required_recordings(database, kind):
    config, engine = database
    with engine.begin() as connection:
        completion = rows(connection, "session_finalizations")[0]
        if kind == "empty":
            patch(
                connection, "session_finalizations", "completion-1", {"inventory": []}
            )
        elif kind == "partial":
            expected = completion["expected_sinks"] + [
                {"device_id": "second", "sink_id": "second", "sink_type": "pvfs"}
            ]
            patch(
                connection,
                "session_finalizations",
                "completion-1",
                {"expected_sinks": expected},
            )
        elif kind == "extra_component":
            output = rows(connection, "output_files")[0]
            output.update(
                id=2,
                output_id="unexpected",
                logical_sink_id="unexpected",
                path="unexpected.pvfs",
            )
            connection.execute(
                table(connection, "output_files").insert().values(**output)
            )
        else:
            connection.execute(table(connection, "output_files").delete())
    before = snapshot(engine)
    with pytest.raises(ValueError, match="frozen inventory"):
        command.upgrade(config, "0003")
    assert snapshot(engine) == before


def test_missing_output_placeholder_remains_a_blocker(database):
    config, engine = database
    with engine.begin() as connection:
        completion = rows(connection, "session_finalizations")[0]
        missing = {"device_id": "second", "sink_id": "second", "sink_type": "pvfs"}
        placeholder = {
            **missing,
            "logical_sink_id": None,
            "components": [],
            "problem": "Required recording output is missing",
        }
        patch(
            connection,
            "session_finalizations",
            "completion-1",
            {
                "expected_sinks": completion["expected_sinks"] + [missing],
                "inventory": completion["inventory"] + [placeholder],
            },
        )
    command.upgrade(config, "0003")
    with engine.connect() as connection:
        assert rows(connection, "sessions")[0]["recording_inventory"][-1] == placeholder


@pytest.mark.parametrize(
    "kind", ["output", "owner", "failed_with_pid", "failed_but_running"]
)
def test_nonlaunch_cannot_hide_recorded_files_or_launched_owners(database, kind):
    config, engine = database
    with engine.begin() as connection:
        if kind == "output":
            output = rows(connection, "output_files")[0]
            output.update(
                id=2,
                output_id="unexpected",
                logical_sink_id="unexpected",
                path="unexpected.pvfs",
                session_id=3,
                dataflow_id="flow-3",
            )
            connection.execute(
                table(connection, "output_files").insert().values(**output)
            )
        else:
            connection.execute(
                table(connection, "runtime_ownerships")
                .insert()
                .values(
                    id=2,
                    runtime_id="unexpected-runtime",
                    session_id=3,
                    dataflow_id="flow-3",
                    manifest_hash="manifest",
                    state="running" if kind == "failed_but_running" else "stopped",
                    details={"host_launch_failed": kind != "owner"},
                    pid=99 if kind == "failed_with_pid" else None,
                )
            )
    before = snapshot(engine)
    with pytest.raises(ValueError, match="non-launch evidence conflicts"):
        command.upgrade(config, "0003")
    assert snapshot(engine) == before


def test_failed_prelaunch_owner_without_process_does_not_invent_a_launch(database):
    config, engine = database
    with engine.begin() as connection:
        connection.execute(
            table(connection, "runtime_ownerships")
            .insert()
            .values(
                id=2,
                runtime_id="failed-runtime",
                session_id=3,
                dataflow_id="flow-3",
                manifest_hash="manifest",
                state="stopped",
                details={"host_launch_failed": True},
            )
        )
    command.upgrade(config, "0003")
    with engine.connect() as connection:
        assert rows(connection, "sessions")[2]["recording_inventory"] == []


@pytest.mark.parametrize("kind", ["older", "null_timestamp", "unknown_state"])
def test_runtime_selection_uses_start_time_and_supported_unresolved_states(
    database, kind
):
    config, engine = database
    with engine.begin() as connection:
        connection.execute(
            table(connection, "runtime_ownerships")
            .insert()
            .values(
                id=2,
                runtime_id="larger-id-runtime",
                session_id=4,
                dataflow_id="flow-4",
                manifest_hash="manifest",
                port=54321,
                token="other-credential",
                state="unrecognized" if kind == "unknown_state" else "running",
                started_at=None
                if kind == "null_timestamp"
                else datetime.fromisoformat("2026-11-15T10:00:00"),
            )
        )
    command.upgrade(config, "0003")
    command.downgrade(config, "0002")
    with engine.connect() as connection:
        session = rows(connection, "sessions")[3]
        assert session["runtime_port"] == 12345
        assert session["runtime_token"] == "test-credential"
