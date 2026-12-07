from unittest.mock import Mock

import pytest

from app.api.schemas import CreateSessionRunSchema
from app.database import db, transaction
from app.domain.enums import OperationState, SessionStatus
from app.models.operation import Operation
from app.models.session import Session
from app.services import sessions
from app.services.operations import create_operation, transition_operation
from app.services.reconciliation import reconcile_startup
from .test_sessions import RUNS_API, SESSIONS_API, app, scheduled_payload


def save_keyed_session(payload, status):
    data = CreateSessionRunSchema().load(payload)
    return sessions.create(
        data, status=status, creation_request_key=data["idempotency_key"],
        creation_request_fingerprint=sessions._run_request_fingerprint(data),
        require_device_template_match=True,
    )


@pytest.mark.parametrize("retry_while_blocked", [False, True])
def test_same_start_request_dispatches_once_after_last_release(
    client, app, scheduled_payload, retry_while_blocked
):
    _, payload = scheduled_payload
    payload["execution"] = {"mode": "immediate"}
    supervisor = Mock(spec=["spawn", "dispatch"])
    app.extensions["host_supervisor"] = supervisor

    with app.app_context():
        previous_runs = []
        for flow_id in ("one", "two"):
            previous = Session(
                name=flow_id,
                status=SessionStatus.ACTIVE,
                dataflow_id=flow_id,
                device_flows=[{"device_id": "source", "sinks": [{"type": "csv", "sink_id": "csv"}]}],
            )
            db.session.add(previous)
            db.session.commit()
            stop = sessions.accept_manual_stop(previous)
            previous_runs.append((previous.id, stop.id))

    def confirm_release(session_id, stop_id):
        with app.app_context(), transaction():
            previous = db.session.get(Session, session_id)
            stop = db.session.get(Operation, stop_id)
            sessions._complete_proven_stop(previous, stop, {"teardown_confirmed": True})
        completion = client.get(f"{SESSIONS_API}{session_id}/status").json["completion"]
        assert completion["release_confirmed"] and completion["phase"] == "attention"

    def assert_blocked():
        response = client.post(RUNS_API, json=payload)
        assert response.status_code == 423, response.json
        assert response.json["code"] == "recording_finalization_pending"
        supervisor.spawn.assert_not_called()
        supervisor.dispatch.assert_not_called()

    assert_blocked()
    confirm_release(*previous_runs[0])
    if retry_while_blocked:
        assert_blocked()
    confirm_release(*previous_runs[1])

    started = client.post(RUNS_API, json=payload)
    assert started.status_code == 202, started.json
    assert started.json["status"] == "starting"
    supervisor.dispatch.assert_called_once()

    replay = client.post(RUNS_API, json=payload)
    assert replay.status_code == 202, replay.json
    assert replay.json["id"] == started.json["id"]
    assert client.get(f"{SESSIONS_API}{replay.json['id']}").json["status"] == "starting"
    supervisor.spawn.assert_called_once()
    supervisor.dispatch.assert_called_once()


@pytest.mark.parametrize("saved_status", [SessionStatus.PREPARING, SessionStatus.COMPLETED])
def test_legacy_keyed_session_replay_respects_its_saved_request_and_status(
    client, app, scheduled_payload, saved_status
):
    _, payload = scheduled_payload
    payload["execution"] = {"mode": "immediate"}
    supervisor = Mock(spec=["spawn", "dispatch"])
    app.extensions["host_supervisor"] = supervisor
    with app.app_context():
        saved_id = str(save_keyed_session(payload, saved_status).id)

    mismatch = client.post(RUNS_API, json={**payload, "name": "Different run"})
    assert mismatch.status_code == 409, mismatch.json
    assert mismatch.json["code"] == "session_run_request_conflict"
    supervisor.spawn.assert_not_called()
    supervisor.dispatch.assert_not_called()

    accepted = client.post(RUNS_API, json=payload)
    assert accepted.status_code == 202, accepted.json
    assert accepted.json["id"] == saved_id
    expected = "starting" if saved_status == SessionStatus.PREPARING else "completed"
    assert accepted.json["status"] == expected
    replay = client.post(RUNS_API, json=payload)
    assert replay.status_code == 202, replay.json
    assert replay.json["id"] == saved_id
    assert replay.json["status"] == expected
    if saved_status == SessionStatus.PREPARING:
        supervisor.spawn.assert_called_once()
        supervisor.dispatch.assert_called_once()
    else:
        supervisor.spawn.assert_not_called()
        supervisor.dispatch.assert_not_called()


def test_missing_supervisor_closes_undispatched_start_operation(client, app, scheduled_payload):
    _, payload = scheduled_payload
    payload["execution"] = {"mode": "immediate"}
    app.extensions["host_supervisor"] = None

    response = client.post(RUNS_API, json=payload)
    assert response.status_code == 503, response.json
    assert response.json["code"] == "runtime_startup_failed"
    with app.app_context():
        operation = db.session.scalars(
            db.select(Operation).join(Session).where(
                Session.creation_request_key == payload["idempotency_key"], Operation.command == "start"
            )
        ).one()
        assert operation.state == OperationState.FAILED
        assert operation.dispatched_at is None and operation.finished_at is not None


@pytest.mark.parametrize("history", ["interrupted", "uncertain", "failed_with_dispatch_timestamp"])
def test_preparing_replay_requires_evidence_of_no_dispatch(client, app, scheduled_payload, history):
    _, payload = scheduled_payload
    payload["execution"] = {"mode": "immediate"}
    supervisor = Mock(spec=["spawn", "dispatch"])
    app.extensions["host_supervisor"] = supervisor
    with app.app_context():
        saved = save_keyed_session(payload, SessionStatus.PREPARING)
        saved_id = str(saved.id)
        prior = create_operation(
            session_id=saved.id, dataflow_id="prior-attempt", command="start", request_key="prior-start",
        )
        transition_operation(prior.operation_id, OperationState.CLAIMED)
        if history != "interrupted":
            transition_operation(prior.operation_id, OperationState.DISPATCHED)
        if history == "failed_with_dispatch_timestamp":
            transition_operation(prior.operation_id, OperationState.FAILED, error_code="interrupted_before_dispatch")
        else:
            reconcile_startup()
            if history == "uncertain":
                assert prior.state == OperationState.UNCERTAIN
            else:
                assert prior.error_code == "interrupted_before_dispatch"

    for _ in range(2):
        response = client.post(RUNS_API, json=payload)
        if history == "interrupted":
            assert response.status_code == 202, response.json
            assert response.json["id"] == saved_id and response.json["status"] == "starting"
            supervisor.spawn.assert_called_once()
            supervisor.dispatch.assert_called_once()
        else:
            assert response.status_code == 423, response.json
            supervisor.spawn.assert_not_called()
            supervisor.dispatch.assert_not_called()
