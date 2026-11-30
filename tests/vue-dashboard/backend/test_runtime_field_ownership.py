"""Ownership checks against real SQLite with only device transport replaced."""

from datetime import UTC, datetime, timedelta

import pytest
from app.control.supervisor import HostSupervisor
from app.database import create_database_app, db
from app.domain.enums import (
    DeviceClaimState,
    DeviceType,
    OperationScope,
    OperationState,
    PolicyMode,
    RuntimeOwnershipState,
    SessionStatus,
    WatchdogProcessState,
)
from app.models.device_config import DeviceConfig
from app.models.operation import Operation
from app.models.runtime_ownership import RuntimeOwnership
from app.models.session import Session
from app.repositories.runtime_ownership import RuntimeOwnershipRepository
from app.repositories.sessions import SessionRepository
from app.services import device_configs
from app.services.reconciliation import teardown_reconciliation_due


@pytest.fixture
def ownership_app(tmp_path):
    app = create_database_app(
        "testing",
        {"SQLALCHEMY_DATABASE_URI": f"sqlite:///{tmp_path / 'ownership.sqlite3'}"},
    )
    with app.app_context():
        db.create_all()
        yield app
        db.session.remove()
        db.engine.dispose()


def make_session():
    session = Session(
        name="ownership",
        dataflow_id="flow",
        status=SessionStatus.ACTIVE,
        policy=PolicyMode.RECOMMEND,
        device_flows=[
            {
                "device_id": "device",
                "name": "device",
                "nickname": None,
                "hardware_id": "001",
                "port": "COM1",
                "parameters": {},
                "sinks": [
                    {
                        "sink_id": "csv",
                        "name": "csv",
                        "type": "csv",
                        "parameters": {"file_path": "recording.csv"},
                    }
                ],
            }
        ],
    )
    db.session.add(session)
    db.session.commit()
    return session


def make_owner(session, runtime_id="runtime", **values):
    owner = RuntimeOwnership(
        runtime_id=runtime_id,
        session_id=session.id,
        dataflow_id=session.dataflow_id,
        manifest_hash=HostSupervisor._build_manifest(session).hash,
        state=RuntimeOwnershipState.RUNNING,
        **values,
    )
    db.session.add(owner)
    db.session.commit()
    return owner


def test_session_schema_has_no_process_or_command_copies(ownership_app):
    assert not {
        "runtime_port",
        "runtime_token",
        "watchdog_id",
        "command_id",
    }.intersection(Session.__table__.columns.keys())


def test_restart_uses_owner_endpoint_even_with_stale_session_attributes(
    ownership_app, monkeypatch
):
    session = make_session()
    owner = make_owner(
        session, port=41001, token="owner-token", watchdog_id="owner-watchdog"
    )
    session.runtime_port = 41002
    session.runtime_token = "stale-token"
    session.watchdog_id = "stale-watchdog"
    supervisor = HostSupervisor()
    probes = []

    def transport(port):
        probes.append(port)
        return {
            "runtime_id": owner.runtime_id,
            "dataflow_id": owner.dataflow_id,
            "manifest_hash": owner.manifest_hash,
        }

    monkeypatch.setattr(supervisor, "_probe_status", transport)
    monkeypatch.setattr(supervisor, "_ensure_event_poller_running", lambda: None)
    result = supervisor.reconcile([session], adopt_only=True)
    assert result["adopted"] == ["flow"]
    assert probes == [41001]
    assert supervisor._children["flow"].token == "owner-token"


def test_stale_session_endpoint_cannot_create_an_unowned_runtime(
    ownership_app, monkeypatch
):
    session = make_session()
    session.runtime_port = 41002
    session.runtime_token = "stale-token"
    supervisor = HostSupervisor()
    monkeypatch.setattr(
        supervisor, "_probe_status", lambda port: pytest.fail("unowned probe")
    )
    monkeypatch.setattr(
        supervisor, "spawn", lambda *args, **kw: pytest.fail("unowned spawn")
    )
    assert SessionRepository().with_runtime_host_identity() == []
    result = supervisor.reconcile([session])
    assert result["adopted"] == []
    assert result["uncertain"][0]["reason"] == "restart_ownership_missing"


def test_teardown_eligibility_uses_owner_endpoint(ownership_app):
    session = make_session()
    owner = make_owner(session, port=41001)
    assert not teardown_reconciliation_due(session, owner)
    session.runtime_port = 41002
    owner.port = None
    owner.state = RuntimeOwnershipState.UNCERTAIN
    assert teardown_reconciliation_due(session, owner)


def test_owner_lookup_uses_id_to_break_equal_start_times(ownership_app):
    session = make_session()
    timestamp = datetime.now(UTC)
    make_owner(session, "first", started_at=timestamp)
    second = make_owner(session, "second", started_at=timestamp)
    repo = RuntimeOwnershipRepository()
    assert repo.active_for_dataflow("flow").runtime_id == second.runtime_id
    assert repo.unresolved_for_dataflow("flow").runtime_id == second.runtime_id


def test_released_latest_owner_does_not_hide_unresolved_predecessor(ownership_app):
    session = make_session()
    session.status = SessionStatus.COMPLETED
    old = make_owner(session, "old", watchdog_id="old-watchdog")
    current = make_owner(session, "current", watchdog_id="current-watchdog")
    current.state = RuntimeOwnershipState.STOPPED
    current.stopped_at = datetime.now(UTC)
    current.watchdog_state = WatchdogProcessState.STOPPED
    current.watchdog_exit_details = {"teardown_confirmed": True}
    config = DeviceConfig(
        device_type=DeviceType.POD8206HR,
        hardware_id="001",
        port="COM1",
        claim_state=DeviceClaimState.STARTING,
        claimed_session_id=session.id,
        claim_expires_at=datetime.now(UTC) - timedelta(seconds=1),
    )
    db.session.add(config)
    db.session.commit()
    assert device_configs.release_expired_starting_claims() == 0
    old.state = RuntimeOwnershipState.STOPPED
    old.stopped_at = datetime.now(UTC)
    old.watchdog_state = WatchdogProcessState.STOPPED
    old.watchdog_exit_details = {"teardown_confirmed": True}
    db.session.commit()
    assert device_configs.release_expired_starting_claims() == 1


def test_operation_ledger_retains_prelaunch_claim(ownership_app):
    session = Session(name="reserved", status=SessionStatus.PREPARING)
    db.session.add(session)
    db.session.flush()
    db.session.add(
        Operation(
            session_id=session.id,
            dataflow_id="pending-flow",
            operation_id="start",
            command_id="start",
            request_key="start",
            command="start",
            scope=OperationScope.DATAFLOW,
            state=OperationState.QUEUED,
        )
    )
    db.session.add(
        DeviceConfig(
            device_type=DeviceType.POD8206HR,
            hardware_id="001",
            port="COM1",
            claim_state=DeviceClaimState.STARTING,
            claimed_session_id=session.id,
            claim_expires_at=datetime.now(UTC) - timedelta(seconds=1),
        )
    )
    db.session.commit()
    assert device_configs.release_expired_starting_claims() == 0
