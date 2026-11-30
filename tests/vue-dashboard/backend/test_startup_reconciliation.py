import sqlite3
from contextlib import closing

import pytest
from sqlalchemy import event

from app import create_app
from app.control.supervisor import HostSupervisor
from app.database import db
from app.domain.enums import (
    OperationScope,
    OperationState,
    RuntimeOwnershipState,
    SessionStatus,
    WatchdogProcessState,
)
from app.models.operation import Operation
from app.models.runtime_ownership import RuntimeOwnership
from app.models.session import Session
from app.repositories.runtime_ownership import RuntimeOwnershipRepository
from app.services.event_ingest import ingest_report
from app.services.operations import OperationConflict, create_operation, transition_operation
from app.services.reconciliation import reconcile_startup, teardown_reconciliation_due
from app.services.sessions import stop_managed


def _app(database_url: str | None = None, **overrides):
    config = {"STARTUP_RECONCILIATION_ENABLED": False, **overrides}
    if database_url is not None:
        config["SQLALCHEMY_DATABASE_URI"] = database_url
    app = create_app("testing", config_overrides=config)
    with app.app_context():
        db.create_all()
    return app


def _session(
    *,
    session_id: int = 1,
    dataflow_id: str = "df-rec",
    status: SessionStatus = SessionStatus.STARTING,
) -> Session:
    session = Session(
        id=session_id,
        name=f"session-{session_id}",
        status=status,
        policy="recommend",
        device_flows=[
            {
                "device_id": "dev-a",
                "name": "device-a",
                "nickname": None,
                "hardware_id": "002",
                "port": "usb-a",
                "parameters": {},
                "sink_type": "csv",
                "sink_location": "/data/dev-a.csv",
            }
        ],
        command_in_flight=True,
        dataflow_id=dataflow_id,
    )
    db.session.add(session)
    db.session.commit()
    return session


def _operation(command: str, *, request_key: str = "req-rec", **kwargs) -> Operation:
    operation = create_operation(
        session_id=kwargs.pop("session_id", 1),
        dataflow_id=kwargs.pop("dataflow_id", "df-rec"),
        command=command,
        request_key=request_key,
        **kwargs,
    )
    return operation


def _dispatch(operation: Operation) -> Operation:
    transition_operation(operation.operation_id, OperationState.CLAIMED)
    return transition_operation(operation.operation_id, OperationState.DISPATCHED)


def test_queued_or_claimed_operations_fail_before_dispatch():
    app = _app()
    with app.app_context():
        session = _session()
        operation = _operation("start", manifest_hash="hash-a")
        transition_operation(operation.operation_id, OperationState.CLAIMED)

        result = reconcile_startup(status_probe=lambda port: {})

        db.session.refresh(operation)
        db.session.refresh(session)
        assert result.failed_operations == 1
        assert operation.state is OperationState.FAILED
        assert operation.error_code == "interrupted_before_dispatch"
        assert operation.finished_at is not None
        assert session.command_in_flight is False


def test_dispatched_start_succeeds_when_matching_runtime_is_running():
    app = _app()
    with app.app_context():
        session = _session()
        operation = _dispatch(_operation("start", manifest_hash="hash-a"))
        ownerships = RuntimeOwnershipRepository()
        ownerships.create_starting(
            runtime_id="rt-a",
            session_id=session.id,
            dataflow_id="df-rec",
            manifest_hash="hash-a",
            token="token-a",
        )
        ownerships.mark_running("rt-a", pid=1234, port=8206)

        result = reconcile_startup(
            status_probe=lambda port: {
                "runtime_id": "rt-a",
                "pid": 1234,
                "phase": "running",
                "dataflow_id": "df-rec",
                "manifest_hash": "hash-a",
                "reports": [],
            }
        )

        db.session.refresh(operation)
        db.session.refresh(session)
        ownership = db.session.scalar(
            db.select(RuntimeOwnership).where(RuntimeOwnership.runtime_id == "rt-a")
        )
        assert result.succeeded_operations == 1
        assert operation.state is OperationState.SUCCEEDED
        assert operation.finished_at is not None
        assert session.status is SessionStatus.ACTIVE
        assert session.command_in_flight is False
        assert ownership.state is RuntimeOwnershipState.ADOPTED
        assert ownership.adopted_at is not None


def test_first_commit_with_accepted_stop_also_commits_stopping(tmp_path):
    path = tmp_path / "first-stop.sqlite3"
    app = _app(f"sqlite:///{path}")

    class CrashAfterAcceptance(BaseException):
        pass

    with app.app_context(), closing(sqlite3.connect(path)) as observer:
        _session(status=SessionStatus.ACTIVE)

        def interrupt_after_durable_stop(_session):
            if observer.execute("SELECT 1 FROM operations WHERE command = 'stop'").fetchone():
                raise CrashAfterAcceptance

        event.listen(db.session(), "after_commit", interrupt_after_durable_stop)
        with pytest.raises(CrashAfterAcceptance):
            stop_managed(1, supervisor=None)

        assert observer.execute("SELECT status FROM sessions WHERE id = 1").fetchone() == ("STOPPING",)


@pytest.mark.parametrize("cut", ["after_stop_operation", "after_stopping"])
def test_restart_retains_accepted_stop_while_host_is_running(cut):
    app = _app()
    with app.app_context():
        session = _session(status=SessionStatus.ACTIVE)
        ownerships = RuntimeOwnershipRepository()
        ownerships.create_starting(
            runtime_id="rt-a", session_id=session.id, dataflow_id="df-rec",
            manifest_hash="hash-a", token="token-a",
        )
        ownerships.mark_running("rt-a", pid=1234, port=8206)
        if cut == "after_stopping":
            _dispatch(_operation("start", manifest_hash="hash-a"))
            session.status = SessionStatus.STOPPING
        # Pre-upgrade Stop was committed separately from STOPPING and owner intent.
        db.session.add(Operation(
            operation_id="accepted-stop", request_key="stop:df-rec", command_id="accepted-stop",
            session_id=session.id, dataflow_id="df-rec", runtime_id="rt-a",
            scope=OperationScope.DATAFLOW, command="stop", state=OperationState.QUEUED,
            details={"requested_reason": "user_stop"},
        ))
        db.session.commit()
        db.session.remove()

        def running_host(_port):
            return {"runtime_id": "rt-a", "dataflow_id": "df-rec", "phase": "running",
                    "manifest_hash": "hash-a"}

        for _ in range(2):
            reconcile_startup(status_probe=running_host)
            db.session.remove()
            session = db.session.get(Session, 1)
            owner = ownerships.get("rt-a")
            assert session.status is SessionStatus.STOPPING
            assert teardown_reconciliation_due(session, owner)
            assert owner.stopped_at is None
            stop = db.session.scalars(db.select(Operation).where(Operation.command == "stop")).one()
            assert stop.command_id == "accepted-stop"
            assert stop.state is not OperationState.SUCCEEDED


def test_adopt_only_restart_routes_previously_uncertain_user_stop_to_teardown(tmp_path, monkeypatch):
    database_url = f"sqlite:///{tmp_path / 'adopt-stop.sqlite3'}"
    app = _app(database_url)
    with app.app_context():
        session = _session(status=SessionStatus.ACTIVE)
        ownerships = RuntimeOwnershipRepository()
        ownerships.create_starting(
            runtime_id="rt-a", session_id=session.id, dataflow_id="df-rec",
            manifest_hash="hash-a", token="token-a",
        )
        ownerships.mark_running("rt-a", pid=1234, port=8206)
        stop = _operation("stop", request_key="stop:df-rec", details={"requested_reason": "user_stop"})
        stop.state = OperationState.UNCERTAIN
        db.session.commit()

    attempts = []
    supervisor = HostSupervisor()
    monkeypatch.setattr(supervisor, "reconcile_teardown", lambda session, owner: attempts.append(owner.runtime_id))
    monkeypatch.setattr(supervisor, "_probe_status", lambda port: pytest.fail("attempted adoption after Stop"))
    restarted = create_app("testing", config_overrides={
        "SQLALCHEMY_DATABASE_URI": database_url,
        "STARTUP_RECONCILIATION_ENABLED": True,
        "STARTUP_RECONCILIATION_ADOPT_ONLY": True,
        "HOST_SUPERVISOR": supervisor,
    })

    assert attempts == ["rt-a"]
    with restarted.app_context():
        assert db.session.get(Session, 1).status is SessionStatus.STOPPING


@pytest.mark.parametrize("manual_stop", [True, False], ids=["accepted-manual-stop", "older-producer-only"])
def test_late_running_report_respects_manual_stop_intent(manual_stop):
    app = _app()
    with app.app_context():
        session = _session(status=SessionStatus.STARTING)
        if manual_stop:
            details = {"requested_reason": "user_stop"}
        else:
            receipt = {"stop_reason": "runtime_failure", "command_id": "previous-watchdog-stop",
                       "requested_at": "2026-10-30T00:00:00+00:00"}
            details = {**receipt, "historical_shutdown_results": {"previous-watchdog": receipt}}
        _operation("stop", request_key="stop:df-rec", details=details)

        ingest_report({
            "dataflow_id": session.dataflow_id, "phase": "running", "comms": "current",
            "devices": [{"device_id": "dev-a", "stream_status": "healthy"}], "sequence": 1,
        })
        db.session.refresh(session)
        if manual_stop:
            assert session.status in {SessionStatus.STARTING, SessionStatus.STOPPING}
        else:
            assert session.status is SessionStatus.ACTIVE


def test_dispatched_start_becomes_uncertain_on_runtime_identity_mismatch():
    app = _app()
    with app.app_context():
        _session()
        operation = _dispatch(_operation("start", manifest_hash="hash-a"))
        ownerships = RuntimeOwnershipRepository()
        ownerships.create_starting(
            runtime_id="rt-a",
            session_id=1,
            dataflow_id="df-rec",
            manifest_hash="hash-a",
            token="token-a",
        )
        ownerships.mark_running("rt-a", pid=1234, port=8206)

        result = reconcile_startup(
            status_probe=lambda port: {
                "runtime_id": "rt-other",
                "pid": 1234,
                "phase": "running",
                "dataflow_id": "df-rec",
                "manifest_hash": "hash-a",
                "reports": [],
            }
        )

        db.session.refresh(operation)
        ownership = db.session.scalar(
            db.select(RuntimeOwnership).where(RuntimeOwnership.runtime_id == "rt-a")
        )
        assert result.uncertain_operations == 1
        assert operation.state is OperationState.UNCERTAIN
        assert operation.error_code == "runtime_identity_mismatch"
        assert ownership.state is RuntimeOwnershipState.UNCERTAIN

        with pytest.raises(OperationConflict, match="unresolved uncertain dataflow"):
            create_operation(
                session_id=1,
                dataflow_id="df-rec",
                command="restart-all-streams",
                request_key="blocked-by-uncertain",
            )


def test_unreachable_runtime_with_watchdog_hints_is_deferred_for_host_supervisor():
    """Leave adoption-eligible ownership visible to HostSupervisor.reconcile."""
    app = _app()
    with app.app_context():
        _session(status=SessionStatus.ACTIVE)
        ownerships = RuntimeOwnershipRepository()
        ownerships.create_starting(
            runtime_id="rt-orphan",
            session_id=1,
            dataflow_id="df-rec",
            manifest_hash="hash-a",
            token="token-a",
        )
        ownerships.mark_running("rt-orphan", pid=1234, port=8206)
        ownerships.set_watchdog("rt-orphan", watchdog_id="wd-orphan", pid=5678)
        ownerships.update_watchdog_seen(
            "rt-orphan",
            watchdog_id="wd-orphan",
            pid=5678,
            state=WatchdogProcessState.RUNNING,
        )

        result = reconcile_startup(
            status_probe=lambda port: (_ for _ in ()).throw(ConnectionError())
        )

        db.session.expire_all()
        ownership = ownerships.get("rt-orphan")
        assert result.deferred_runtimes == 1
        assert ownership is not None
        assert ownership.state is RuntimeOwnershipState.RUNNING
        assert ownership.watchdog_state is WatchdogProcessState.RUNNING


def test_dispatched_stop_stays_uncertain_when_stopping_runtime_is_unreachable():
    app = _app()
    with app.app_context():
        session = _session(status=SessionStatus.STOPPING)
        operation = _dispatch(_operation("stop", manifest_hash="hash-a"))
        ownerships = RuntimeOwnershipRepository()
        ownerships.create_starting(
            runtime_id="rt-stop",
            session_id=session.id,
            dataflow_id="df-rec",
            manifest_hash="hash-a",
            token="token-a",
        )
        ownerships.mark_running("rt-stop", pid=1234, port=8206)
        ownerships.mark_stopping("rt-stop")

        result = reconcile_startup(
            status_probe=lambda port: (_ for _ in ()).throw(ConnectionError("gone"))
        )

        db.session.refresh(operation)
        db.session.refresh(session)
        ownership = db.session.scalar(
            db.select(RuntimeOwnership).where(RuntimeOwnership.runtime_id == "rt-stop")
        )
        assert result.succeeded_operations == 0
        assert result.uncertain_operations == 1
        assert operation.state is OperationState.UNCERTAIN
        assert session.status is SessionStatus.STOPPING
        assert session.command_in_flight is False
        assert ownership.state is RuntimeOwnershipState.STOPPING
        assert ownership.stopped_at is None


def test_recovery_succeeds_when_matching_recovery_reports_target_healthy():
    app = _app()
    with app.app_context():
        _session(status=SessionStatus.ACTIVE)
        operation = _dispatch(
            _operation(
                "reconnect",
                request_key="req-recovery",
                target_device_id="dev-a",
                recovery_id="rec-a",
                manifest_hash="hash-a",
            )
        )
        ownerships = RuntimeOwnershipRepository()
        ownerships.create_starting(
            runtime_id="rt-a",
            session_id=1,
            dataflow_id="df-rec",
            manifest_hash="hash-a",
            token="token-a",
        )
        ownerships.mark_running("rt-a", pid=1234, port=8206)

        result = reconcile_startup(
            status_probe=lambda port: {
                "runtime_id": "rt-a",
                "pid": 1234,
                "phase": "running",
                "dataflow_id": "df-rec",
                "manifest_hash": "hash-a",
                "reports": [
                    {
                        "dataflow_id": "df-rec",
                        "phase": "running",
                        "comms": "current",
                        "sequence": 7,
                        "recovery_id": "rec-a",
                        "devices": [
                            {"device_id": "dev-a", "stream_status": "healthy"}
                        ],
                    }
                ],
            }
        )

        db.session.refresh(operation)
        assert result.succeeded_operations == 1
        assert operation.state is OperationState.SUCCEEDED


def test_app_startup_runs_reconciliation_when_enabled(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'startup.sqlite3'}"
    seed_app = _app(database_url)
    with seed_app.app_context():
        _session()
        _operation("start", manifest_hash="hash-a")

    app = create_app(
        "testing",
        config_overrides={
            "SQLALCHEMY_DATABASE_URI": database_url,
            "STARTUP_RECONCILIATION_ENABLED": True,
            "STARTUP_RECONCILIATION_STATUS_PROBE": lambda port: {},
        },
    )

    with app.app_context():
        operation = db.session.scalar(db.select(Operation))
        assert operation.state is OperationState.FAILED
        assert operation.error_code == "interrupted_before_dispatch"


def test_app_startup_reconciles_host_supervisor_dataflows(tmp_path):
    """DB-only reconciliation must not be the only thing that runs at boot.

    HostSupervisor._children is a separate, in-process registry that
    reconcile_startup() never touches. Without this wiring, a daemon restart
    while a session is running leaves stop()/dispatch() broken forever for
    that dataflow (see RuntimeNotTracked).
    """
    database_url = f"sqlite:///{tmp_path / 'startup-supervisor.sqlite3'}"
    seed_app = _app(database_url)
    with seed_app.app_context():
        session = _session(dataflow_id="df-wire-1", status=SessionStatus.ACTIVE)
        repo = RuntimeOwnershipRepository()
        repo.create_starting(runtime_id="rt-wire", session_id=session.id,
                             dataflow_id=session.dataflow_id, manifest_hash="hash-wire",
                             token="token-wire")
        repo.mark_running("rt-wire", pid=1234, port=8206)

    calls = []

    class StubSupervisor:
        def reconcile(self, sessions):
            calls.append([s.dataflow_id for s in sessions])

    create_app(
        "testing",
        config_overrides={
            "SQLALCHEMY_DATABASE_URI": database_url,
            "STARTUP_RECONCILIATION_ENABLED": True,
            "STARTUP_RECONCILIATION_STATUS_PROBE": lambda port: {},
            "HOST_SUPERVISOR": StubSupervisor(),
        },
    )

    assert calls == [["df-wire-1"]]


def test_restart_startup_uses_adopt_only_supervisor_reconciliation(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'restart-adopt-only.sqlite3'}"
    seed_app = _app(database_url)
    with seed_app.app_context():
        session = _session(dataflow_id="df-restart-1", status=SessionStatus.ACTIVE)
        repo = RuntimeOwnershipRepository()
        repo.create_starting(runtime_id="rt-wire", session_id=session.id,
                             dataflow_id=session.dataflow_id, manifest_hash="hash-wire",
                             token="token-wire")
        repo.mark_running("rt-wire", pid=1234, port=8206)

    calls = []

    class StubSupervisor:
        def reconcile(self, sessions, *, adopt_only=False):
            calls.append(([s.dataflow_id for s in sessions], adopt_only))
            return {"adopted": ["df-restart-1"], "uncertain": []}

    app = create_app(
        "testing",
        config_overrides={
            "SQLALCHEMY_DATABASE_URI": database_url,
            "STARTUP_RECONCILIATION_ENABLED": True,
            "STARTUP_RECONCILIATION_ADOPT_ONLY": True,
            "HOST_SUPERVISOR": StubSupervisor(),
        },
    )

    assert calls == [(["df-restart-1"], True)]
    assert app.extensions["restart_reconciliation_report"] == {
        "adopted": ["df-restart-1"],
        "uncertain": [],
    }


def test_app_startup_skips_host_supervisor_reconcile_when_tables_missing(tmp_path):
    """Guard: don't query the sessions table before migrations have run."""
    database_url = f"sqlite:///{tmp_path / 'startup-no-tables.sqlite3'}"

    calls = []

    class StubSupervisor:
        def reconcile(self, sessions):
            calls.append(sessions)

    create_app(
        "testing",
        config_overrides={
            "SQLALCHEMY_DATABASE_URI": database_url,
            "STARTUP_RECONCILIATION_ENABLED": True,
            "STARTUP_RECONCILIATION_STATUS_PROBE": lambda port: {},
            "HOST_SUPERVISOR": StubSupervisor(),
        },
    )

    assert calls == []


def _claimed_config_session(*, status: SessionStatus, runtime_port: int | None):
    """An ACTIVE/ENDING session that has claimed a real device config."""
    from app.domain.enums import DeviceType
    from app.services import device_configs
    from app.services.device_configs import create as create_device_config

    config = create_device_config(
        device_type=DeviceType.POD8206HR,
        hardware_id="001",
        port="COM3",
        parameters={
            "preamp_gain": 10,
            "sample_rate": 2000,
            },
    )
    session = Session(
        id=1,
        name="orphan",
        status=status,
        policy="recommend",
        device_flows=[
            {
                "device_config_id": config.id,
                "sink_type": "csv",
                "sink_location": "/data/rc.csv",
            }
        ],
        command_in_flight=False,
        dataflow_id="df-orphan",
    )
    db.session.add(session)
    db.session.commit()
    if runtime_port is not None:
        repo = RuntimeOwnershipRepository()
        repo.create_starting(runtime_id="rt-orphan", session_id=session.id,
                             dataflow_id=session.dataflow_id, manifest_hash="hash-orphan",
                             token="tok")
        repo.mark_running("rt-orphan", pid=1234, port=runtime_port)
    device_configs.claim(config.id, session.id)
    return session, config.id


def test_active_session_without_runtime_identity_retains_claim_without_proof():
    """Missing ownership and port do not prove that producers released hardware."""
    from app.domain.enums import DeviceClaimState
    from app.models.device_config import DeviceConfig

    app = _app()
    with app.app_context():
        session, config_id = _claimed_config_session(
            status=SessionStatus.ACTIVE, runtime_port=None
        )
        assert db.session.get(DeviceConfig, config_id).claim_state is DeviceClaimState.CLAIMED

        result = reconcile_startup(status_probe=lambda port: {})

        db.session.refresh(session)
        assert result.released_orphan_sessions == 0
        assert session.status is SessionStatus.ACTIVE
        config = db.session.get(DeviceConfig, config_id)
        assert config.claim_state is DeviceClaimState.CLAIMED
        assert config.claimed_session_id == session.id


def test_active_session_with_runtime_port_is_left_for_host_supervisor():
    """A session that still carries a port is HostSupervisor.reconcile's job.

    reconcile_startup must NOT release its device — the host may be live (adopt)
    or dead-but-respawnable, and either way the claim must survive.
    """
    from app.domain.enums import DeviceClaimState
    from app.models.device_config import DeviceConfig

    app = _app()
    with app.app_context():
        session, config_id = _claimed_config_session(
            status=SessionStatus.ACTIVE, runtime_port=51000
        )

        result = reconcile_startup(status_probe=lambda port: {})

        db.session.refresh(session)
        assert result.released_orphan_sessions == 0
        assert session.status is SessionStatus.ACTIVE
        assert db.session.get(DeviceConfig, config_id).claim_state is DeviceClaimState.CLAIMED
