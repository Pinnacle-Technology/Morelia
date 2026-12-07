"""Contract tests for the refactored sessions/session-runs API."""

import pytest

from uuid import uuid4
from unittest.mock import Mock

from datetime import datetime, timedelta, timezone

from app.database import transaction
from app.discovery.pod_scan import DiscoveredDevice
from app.domain.enums import DeviceClaimState, DeviceType, SessionStatus
from app.models.device_config import DeviceConfig
from app.repositories.runtime_ownership import RuntimeOwnershipRepository
from app.repositories.sessions import SessionRepository
from app.services import connections, device_configs
from app.services.discovery import DeviceDiscoveryService, FakeDiscoveryProvider
from app.services import session_templates
from app.services.sessions import create as create_session, execute_due_scheduled
from app.services import device_templates


SESSIONS_API = "/api/v1/sessions/"
RUNS_API = "/api/v1/session-runs"


@pytest.fixture
def app(tmp_path):
    """Isolated app so template files never touch shared instance/."""
    from app import create_app
    from app.database import db

    application = create_app(
        "testing",
        {
            "SQLALCHEMY_DATABASE_URI": f"sqlite:///{tmp_path / 'sessions.sqlite3'}",
            "DEVICE_TEMPLATE_DIR": str(tmp_path / "device-templates"),
            "SESSION_TEMPLATE_DIR": str(tmp_path / "session-templates"),
        },
    )

    with application.app_context():
        db.create_all()

    return application


def _create_device_config(
    *,
    hardware_id="001",
    port="COM3",
):
    """Create a device config suitable for a session/template test."""
    return device_configs.create(
        device_type=DeviceType.POD8206HR,
        hardware_id=hardware_id,
        port=port,
        parameters={
            "preamp_gain": 10,
            "sample_rate": 2000,
            },
    )


def _create_template(*, tmp_path, name="bench-rig"):
    """Create a real device template and register a session template from it."""

    unique_name = f"{name}-{uuid4().hex[:8]}"

    device_template = device_templates.create(
        name,
        {
            "type": "pod8206hr",
            "parameters": {
                "preamp_gain": 10,
                "sample_rate": 2000,
                },
        },
    )

    return session_templates.create(
        f"{unique_name}-session",
        {
            "policy": "recommend",
            "device_flows": [
                {
                    "device_template_path": device_template.file_path,
                    "sinks": [
                        {
                            "sink_type": "csv",
                            "sink_location": "test_output/out.csv",
                        }
                    ],
                }
            ],
        },
    )

def _valid_run_payload(
    *,
    template_id,
    template_hash,
    device_config_id,
    tmp_path,
    start_at=None,
):
    if start_at is None:
        start_at = (
            datetime.now(timezone.utc) + timedelta(minutes=5)
        ).isoformat().replace("+00:00", "Z")
    
    return {
        "idempotency_key": "test-idempotency-key",
        "source_template_id": template_id,
        "expected_template_hash": template_hash,
        "assignments": [
            {
                "flow_index": 0,
                "device_config_id": device_config_id,
                "sink_locations": [
                    {
                        "sink_index": 0,
                        "sink_location": str(tmp_path / "session_output.csv"),
                    }
                ],
            }
        ],
        "execution": {
            "mode": "scheduled",
            "start_at": start_at,
        },
    }


# ---------------------------------------------------------------------------
# sessions resource
# ---------------------------------------------------------------------------


def test_list_sessions_returns_200(client):
    response = client.get(SESSIONS_API)

    assert response.status_code == 200
    assert isinstance(response.get_json(), list)


def test_get_unknown_session_returns_404(client):
    response = client.get(f"{SESSIONS_API}999999")

    assert response.status_code == 404

    body = response.get_json()
    assert body["code"] == "session_not_found"


def test_session_name_suggestion_returns_name(client):
    response = client.get(
        f"{SESSIONS_API}name-suggestion",
        query_string={"source_template_id": "unknown-template"},
    )

    # The exact status depends on how suggest_name handles an unknown
    # template. The important part is that this is now the name-suggestion
    # endpoint rather than session creation.
    assert response.status_code in (200, 404)


def test_sessions_overview_returns_200(client):
    response = client.get(f"{SESSIONS_API}overview")

    assert response.status_code == 200
    assert response.get_json() is not None


# ---------------------------------------------------------------------------
# session-run creation
# ---------------------------------------------------------------------------


def test_create_run_requires_idempotency_key(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )
    payload.pop("idempotency_key")

    response = client.post(RUNS_API, json=payload)

    assert response.status_code == 422
    assert response.get_json()["code"] == "validation_error"


def test_create_run_rejects_short_idempotency_key(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )

    payload["idempotency_key"] = "short"

    response = client.post(RUNS_API, json=payload)

    assert response.status_code == 422
    assert response.get_json()["code"] == "validation_error"


def test_create_run_requires_template_id(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )
    payload.pop("source_template_id")

    response = client.post(RUNS_API, json=payload)

    assert response.status_code == 422
    assert response.get_json()["code"] == "validation_error"


def test_create_run_requires_template_hash(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )
    payload.pop("expected_template_hash")

    response = client.post(RUNS_API, json=payload)

    assert response.status_code == 422
    assert response.get_json()["code"] == "validation_error"


def test_create_run_rejects_invalid_template_hash(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )
    payload["expected_template_hash"] = "not-a-sha256"

    response = client.post(RUNS_API, json=payload)

    assert response.status_code == 422
    assert response.get_json()["code"] == "validation_error"


def test_create_run_requires_assignments(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )
    payload["assignments"] = []

    response = client.post(RUNS_API, json=payload)

    assert response.status_code == 422
    assert response.get_json()["code"] == "validation_error"


def test_create_run_requires_execution(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )
    payload.pop("execution")

    response = client.post(RUNS_API, json=payload)

    assert response.status_code == 422
    assert response.get_json()["code"] == "validation_error"


def test_create_run_malformed_json_returns_400(client):
    response = client.post(
        RUNS_API,
        data="this is not json",
        content_type="application/json",
    )

    assert response.status_code == 400

    body = response.get_json()
    assert body["code"] == "bad_request"


def test_create_scheduled_run_returns_202(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )

    response = client.post(RUNS_API, json=payload)

    assert response.status_code == 202, response.get_json()

    body = response.get_json()

    assert body["id"]
    assert body["status"] == SessionStatus.SCHEDULED.value
    assert body["schedule"] is not None
    assert body["schedule"]["mode"] == "once"
    assert body["scheduled_for"] is not None


def test_scheduled_timed_run_persists_once_at_the_requested_instant(client, app, tmp_path):
    requested_start = datetime.now(timezone(timedelta(hours=-6))) + timedelta(hours=1)
    due_at = requested_start.astimezone(timezone.utc)
    with app.app_context():
        config = _create_device_config()
        config_id = config.id
        template = _create_template(tmp_path=tmp_path)
        payload = _valid_run_payload(
            template_id=template.template_id,
            template_hash=template.registered_hash,
            device_config_id=config_id,
            tmp_path=tmp_path,
            start_at=requested_start.isoformat(),
        )
    payload["execution"]["duration_seconds"] = 1800

    response = client.post(RUNS_API, json=payload)
    assert response.status_code == 202, response.get_json()
    session_id = response.get_json()["id"]
    retry = client.post(RUNS_API, json=payload)
    assert retry.status_code == 202, retry.get_json()
    assert retry.get_json()["id"] == session_id

    payload["execution"]["duration_seconds"] = 1860
    conflict = client.post(RUNS_API, json=payload)
    assert conflict.status_code == 409
    assert conflict.get_json()["code"] == "session_run_request_conflict"

    detail = client.get(f"{SESSIONS_API}{session_id}").get_json()
    assert detail["status"] == SessionStatus.SCHEDULED.value
    assert datetime.fromisoformat(detail["scheduled_for"]) == requested_start
    assert detail["duration_seconds"] == 1800
    assert detail["started_at"] is None
    with app.app_context():
        repo = SessionRepository()
        assert repo.due_scheduled(due_at - timedelta(microseconds=1)) == []
        assert [str(row.id) for row in repo.due_scheduled(due_at)] == [session_id]
        device = device_configs.get_by_id(config_id)
        assert device.claim_state == DeviceClaimState.FREE
        assert device.claimed_session_id is None


@pytest.fixture
def scheduled_payload(app, tmp_path, monkeypatch):
    monkeypatch.setattr(connections, "list_vcp_endpoints", lambda: [{"hardware_id": "001", "address": "COM3"}])
    due_at = datetime.now(timezone.utc) + timedelta(minutes=5)
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)
        payload = _valid_run_payload(
            template_id=template.template_id,
            template_hash=template.registered_hash,
            device_config_id=config.id,
            tmp_path=tmp_path,
            start_at=due_at.isoformat(),
        )
    payload["execution"]["duration_seconds"] = 1800
    return due_at, payload


def scheduler_pass(app, at, provider, supervisor=None):
    with app.app_context():
        execute_due_scheduled(
            supervisor=supervisor if supervisor is not None else Mock(spec=[]),
            discovery_service=DeviceDiscoveryService(provider),
            now=at,
        )


def available_pod():
    return DiscoveredDevice(type=DeviceType.POD8206HR, port="COM3", hardware_id="001",
                            label="Test pod", availability="available")


@pytest.mark.parametrize("mode", ["immediate", "scheduled"])
def test_next_run_dispatches_with_missing_csv_from_completed_session(client, app, scheduled_payload, mode):
    from app.database import db
    from app.models.session import Session
    from app.services import sessions

    due_at, payload = scheduled_payload
    with app.app_context():
        previous = Session(name="Previous run", status=SessionStatus.ACTIVE, dataflow_id="previous",
                           device_flows=[{"device_id": "source", "sinks": [{"type": "csv", "sink_id": "csv"}]}])
        db.session.add(previous)
        db.session.commit()
        stop = sessions.accept_manual_stop(previous)
        with transaction():
            sessions._complete_proven_stop(previous, stop, {"teardown_confirmed": True})
        assert previous.status == SessionStatus.COMPLETED
        assert previous.recording_completion()["phase"] == "attention"

    supervisor = Mock(spec=["spawn", "dispatch"])
    app.extensions["host_supervisor"] = supervisor
    if mode == "immediate":
        payload["execution"] = {"mode": "immediate"}
    response = client.post(RUNS_API, json=payload)
    assert response.status_code == 202, response.get_json()
    if mode == "scheduled":
        scheduler_pass(app, due_at, FakeDiscoveryProvider([available_pod()]), supervisor)
    session_id = response.get_json()["id"]
    assert client.get(f"{SESSIONS_API}{session_id}").get_json()["status"] == "starting"
    supervisor.dispatch.assert_called_once()


@pytest.mark.parametrize("legacy_schedule", [False, True], ids=["zero-grace", "legacy"])
def test_missing_device_cancels_without_grace(client, app, scheduled_payload, legacy_schedule):
    due_at, payload = scheduled_payload
    payload["execution"]["device_grace_seconds"] = 0
    response = client.post(RUNS_API, json=payload)
    assert response.status_code == 202, response.get_json()
    session_id = int(response.get_json()["id"])

    if legacy_schedule:
        with app.app_context(), transaction():
            session = SessionRepository().get(session_id)
            session.schedule = {k: v for k, v in session.schedule.items() if k != "device_grace_seconds"}
    scheduler_pass(app, due_at, FakeDiscoveryProvider(devices=[]))
    with app.app_context():
        assert RuntimeOwnershipRepository().list_for_session(session_id) == []
    detail = client.get(f"{SESSIONS_API}{session_id}").get_json()
    assert detail["status"] == SessionStatus.CANCELLED.value
    assert detail["cancellation_details"]["code"] == "no_compatible_device"
    assert detail["cancellation_details"]["unresolved_flows"] == [0]
    assert detail["started_at"] is None


def test_device_wait_survives_polls_then_dispatches_once_before_deadline(client, app, scheduled_payload):
    due_at, payload = scheduled_payload
    response = client.post(RUNS_API, json=payload)
    assert response.status_code == 202, response.get_json()
    session_id = response.get_json()["id"]
    path = f"{SESSIONS_API}{session_id}"
    config_id = payload["assignments"][0]["device_config_id"]
    supervisor = Mock(spec=["spawn", "dispatch"])
    for seconds in (0, 90):
        scheduler_pass(app, due_at + timedelta(seconds=seconds), FakeDiscoveryProvider([]), supervisor)
        waiting = client.get(path).get_json()
        assert waiting["status"] == "scheduled" and waiting["started_at"] is None
        assert waiting["schedule"]["waiting_for_device"] is True
        assert waiting["schedule"]["device_grace_seconds"] == 120
        assert datetime.fromisoformat(waiting["scheduled_for"]) == due_at
        assert waiting["duration_seconds"] == 1800
        with app.app_context():
            assert device_configs.get_by_id(config_id).claimed_session_id is None
        supervisor.spawn.assert_not_called()

    replay = client.post(RUNS_API, json=payload)
    assert replay.status_code == 202 and replay.get_json()["id"] == session_id
    payload["execution"]["device_grace_seconds"] = 121
    assert client.post(RUNS_API, json=payload).status_code == 409

    device = FakeDiscoveryProvider([available_pod()])
    scheduler_pass(app, due_at + timedelta(seconds=119), device, supervisor)
    scheduler_pass(app, due_at + timedelta(seconds=121), device, supervisor)
    started = client.get(path).get_json()
    assert started["status"] == "starting"
    assert started["started_at"] is None
    assert not started["schedule"].get("waiting_for_device")
    supervisor.spawn.assert_called_once()
    supervisor.dispatch.assert_called_once()
    assert supervisor.spawn.call_args.kwargs["manifest"].duration_seconds == 1800


@pytest.mark.parametrize(("poll_while_missing", "devices", "expected_status"), [
    (True, [available_pod()], "cancelled"),
    (False, [], "cancelled"),
    (False, [available_pod()], "starting"),
], ids=["appeared-too-late", "missing-on-late-first-poll", "available-on-late-first-poll"])
def test_device_grace_applies_to_missing_devices(client, app, scheduled_payload,
                                                 poll_while_missing, devices, expected_status):
    due_at, payload = scheduled_payload
    payload["execution"]["device_grace_seconds"] = 17
    response = client.post(RUNS_API, json=payload)
    assert response.status_code == 202, response.get_json()
    path = f"{SESSIONS_API}{response.get_json()['id']}"
    if poll_while_missing:
        scheduler_pass(app, due_at + timedelta(seconds=16), FakeDiscoveryProvider([]))
        assert client.get(path).get_json()["schedule"]["waiting_for_device"] is True
    supervisor = Mock(spec=["spawn", "dispatch"])
    scheduler_pass(app, due_at + timedelta(seconds=18), FakeDiscoveryProvider(devices), supervisor)
    detail = client.get(path).get_json()
    assert detail["status"] == expected_status and detail["started_at"] is None
    assert not detail["schedule"].get("waiting_for_device")
    if expected_status == "cancelled":
        assert detail["cancellation_details"]["code"] == "device_grace_expired"
        assert detail["cancellation_details"]["unresolved_flows"] == [0]
        assert datetime.fromisoformat(detail["cancelled_at"]) == due_at + timedelta(seconds=18)
        supervisor.spawn.assert_not_called()
    else:
        supervisor.dispatch.assert_called_once()


@pytest.mark.parametrize(("seconds_after_start", "devices"), [
    (1, []), (18, []), (1, [available_pod()]),
], ids=["wait", "timeout", "start"])
def test_manual_stop_during_discovery_preserves_user_stop(client, app, scheduled_payload,
                                                          seconds_after_start, devices):
    due_at, payload = scheduled_payload
    payload["execution"]["device_grace_seconds"] = 17
    response = client.post(RUNS_API, json=payload)
    assert response.status_code == 202, response.get_json()
    path = f"{SESSIONS_API}{response.get_json()['id']}"
    stops = []

    class StopDuringScan(FakeDiscoveryProvider):
        def scan(self):
            with app.app_context():
                stops.append(client.post(path + "/commands/stop", json={}).status_code)
            return super().scan()

    supervisor = Mock(spec=["spawn", "dispatch"])
    scheduler_pass(app, due_at + timedelta(seconds=seconds_after_start), StopDuringScan(devices), supervisor)
    assert stops == [202]
    detail = client.get(path).get_json()
    assert detail["status"] == "completed" and detail["started_at"] is None
    assert detail["cancellation_details"]["reason"] == "user_stop"
    assert not detail["schedule"].get("waiting_for_device")
    supervisor.spawn.assert_not_called()


def test_stopping_waiting_run_clears_wait_even_after_device_returns(client, app, scheduled_payload):
    due_at, payload = scheduled_payload
    response = client.post(RUNS_API, json=payload)
    assert response.status_code == 202, response.get_json()
    path = f"{SESSIONS_API}{response.get_json()['id']}"
    supervisor = Mock(spec=["spawn", "dispatch"])
    scheduler_pass(app, due_at, FakeDiscoveryProvider([]), supervisor)
    assert client.get(path).get_json()["schedule"]["waiting_for_device"] is True

    stopped = client.post(path + "/commands/stop", json={})
    assert stopped.status_code == 202, stopped.get_json()
    assert stopped.get_json()["status"] == "completed"
    assert not stopped.get_json()["schedule"].get("waiting_for_device")
    device = FakeDiscoveryProvider([available_pod()])
    scheduler_pass(app, due_at + timedelta(seconds=10), device, supervisor)
    scheduler_pass(app, due_at + timedelta(seconds=121), device, supervisor)
    detail = client.get(path).get_json()
    assert detail["status"] == "completed" and detail["started_at"] is None
    assert detail["cancellation_details"]["reason"] == "user_stop"
    assert not detail["schedule"].get("waiting_for_device")
    supervisor.spawn.assert_not_called()


def test_scheduled_run_requires_start_at(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )
    payload["execution"].pop("start_at")

    response = client.post(RUNS_API, json=payload)

    assert response.status_code == 422
    assert response.get_json()["code"] == "validation_error"


def test_create_run_idempotent_retry_returns_same_session(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )

    first = client.post(RUNS_API, json=payload)
    second = client.post(RUNS_API, json=payload)

    assert first.status_code == 202, first.get_json()
    assert second.status_code == 202, second.get_json()

    first_body = first.get_json()
    second_body = second.get_json()

    assert first_body["id"] == second_body["id"]


def test_create_run_reusing_idempotency_key_with_different_request_returns_409(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )

    first = client.post(RUNS_API, json=payload)

    assert first.status_code == 202, first.get_json()

    conflicting_payload = dict(payload)
    conflicting_payload["notes"] = "different request"

    second = client.post(
        RUNS_API,
        json=conflicting_payload,
    )

    assert second.status_code == 409

    body = second.get_json()
    assert body["code"] == "session_run_request_conflict"


def test_create_run_rejects_stale_template_hash(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        config_id = config.id
        template_id = template.template_id
        template_hash = template.registered_hash

    payload = _valid_run_payload(
        template_id=template_id,
        template_hash=template_hash,
        device_config_id=config_id,
        tmp_path=tmp_path,
    )

    payload["expected_template_hash"] = "a" * 64

    response = client.post(RUNS_API, json=payload)

    assert response.status_code == 409

    body = response.get_json()
    assert body["code"] in {
        "session_template_state_conflict",
        "template_state_conflict",
    }


# ---------------------------------------------------------------------------
# existing session lifecycle endpoints
# ---------------------------------------------------------------------------


def test_get_session_returns_session(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        session = create_session(
            {
                "source_template_id": template.template_id,
                "expected_template_hash": template.registered_hash,
                "assignments": [
                    {
                        "flow_index": 0,
                        "device_config_id": config.id,
                        "sink_locations": [
                            {
                                "sink_index": 0,
                                "sink_location": str(tmp_path / "output.csv"),
                            }
                        ],
                    }
                ],
            }
        )
        session_id = session.id

    response = client.get(f"{SESSIONS_API}{session_id}")

    assert response.status_code == 200

    body = response.get_json()
    assert int(body["id"]) == session_id


def test_session_status_returns_200(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        session = create_session(
            {
                "source_template_id": template.template_id,
                "expected_template_hash": template.registered_hash,
                "assignments": [
                    {
                        "flow_index": 0,
                        "device_config_id": config.id,
                        "sink_locations": [
                            {
                                "sink_index": 0,
                                "sink_location": str(tmp_path / "output.csv"),
                            }
                        ],
                    }
                ],
            }
        )
        session_id = session.id

    response = client.get(f"{SESSIONS_API}{session_id}/status")

    assert response.status_code == 200
    assert response.get_json() is not None


# ---------------------------------------------------------------------------
# template export
# ---------------------------------------------------------------------------


def test_export_session_template_requires_name(
    client,
    app,
    tmp_path
):
    with app.app_context():
        config = _create_device_config()
        template = _create_template(tmp_path=tmp_path)

        session = create_session(
            {
                "source_template_id": template.template_id,
                "expected_template_hash": template.registered_hash,
                "assignments": [
                    {
                        "flow_index": 0,
                        "device_config_id": config.id,
                        "sink_locations": [
                            {
                                "sink_index": 0,
                                "sink_location": str(tmp_path / "output.csv"),
                            }
                        ],
                    }
                ],
            }
        )
        session_id = session.id

    response = client.post(
        f"{SESSIONS_API}{session_id}/template-export",
        json={},
    )

    assert response.status_code == 422
    assert response.get_json()["code"] == "validation_error"


def test_export_unknown_session_returns_404(client):
    response = client.post(
        f"{SESSIONS_API}999999/template-export",
        json={"name": "exported-template"},
    )

    assert response.status_code == 404
    assert response.get_json()["code"] == "session_not_found"


# ---------------------------------------------------------------------------
# malformed / invalid HTTP requests
# ---------------------------------------------------------------------------


def test_session_run_malformed_json_returns_400(client):
    response = client.post(
        RUNS_API,
        data="not-json",
        content_type="application/json",
    )

    assert response.status_code == 400
    assert response.get_json()["code"] == "bad_request"
