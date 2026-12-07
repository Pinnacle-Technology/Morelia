from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from unittest.mock import Mock

import pytest
from sqlalchemy import event

from app.database import db, transaction
from app.domain.enums import DeviceClaimState, SessionStatus
from app.domain.errors import RuntimeStartupFailed
from app.models.device_config import DeviceConfig
from app.models.session import Session
from app.repositories.sessions import SessionRepository
from app.services import manifests, sessions

from .test_sessions import RUNS_API, SESSIONS_API, app, scheduled_payload


def test_same_key_insert_race_returns_one_dispatched_run(app, scheduled_payload, monkeypatch):
    _, payload = scheduled_payload
    payload["execution"] = {"mode": "immediate"}
    supervisor = Mock(spec=["spawn", "dispatch"])
    app.extensions["host_supervisor"] = supervisor
    both_missed = Barrier(2, timeout=10)
    duplicate_key = Event()
    lookup = SessionRepository.get_by_creation_request_key

    def rendezvous_after_miss(repo, key):
        session = lookup(repo, key)
        if session is None:
            both_missed.wait()
        return session

    def record_constraint(error):
        if "UNIQUE constraint failed: sessions.creation_request_key" in str(error.original_exception):
            duplicate_key.set()

    def submit():
        return app.test_client().post(RUNS_API, json=payload)

    monkeypatch.setattr(SessionRepository, "get_by_creation_request_key", rendezvous_after_miss)
    with app.app_context():
        engine = db.engine
    event.listen(engine, "handle_error", record_constraint)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(submit) for _ in range(2)]
            responses = [future.result(timeout=20) for future in futures]
    finally:
        event.remove(engine, "handle_error", record_constraint)

    assert duplicate_key.is_set(), "Neither request hit the SQLite unique constraint"
    assert all(response.status_code in {202, 409, 423} for response in responses)
    accepted = [response.json for response in responses if response.status_code == 202]
    assert accepted and all(row["status"] == "starting" for row in accepted)
    replay = submit()
    assert replay.status_code == 202, replay.json
    assert {row["id"] for row in accepted} == {replay.json["id"]}
    with app.app_context():
        assert db.session.scalars(
            db.select(Session.id).where(Session.creation_request_key == payload["idempotency_key"])
        ).all() == [int(replay.json["id"])]
    supervisor.spawn.assert_called_once()
    supervisor.dispatch.assert_called_once()


@pytest.mark.parametrize("pause_at", ["manifest", "failing_spawn"])
def test_overlapping_immediate_requests_cannot_acknowledge_an_unstarted_run(
    app, scheduled_payload, monkeypatch, pause_at,
):
    _, payload = scheduled_payload
    payload["execution"] = {"mode": "immediate"}
    supervisor = Mock(spec=["spawn", "dispatch", "stop"])
    supervisor.stop.return_value = None
    app.extensions["host_supervisor"] = supervisor
    preparing = Event()
    replay_found_key = Event()
    resolve = manifests.resolve
    lookup = SessionRepository.get_by_creation_request_key

    def wait_for_replay(*args, **kwargs):
        preparing.set()
        assert replay_found_key.wait(10), "Concurrent retry did not observe the request key"
        if pause_at == "failing_spawn":
            raise RuntimeStartupFailed(error_type="DeviceUnavailable", message="Device did not open")
        return resolve(*args, **kwargs)

    def observe_lookup(repo, key):
        session = lookup(repo, key)
        if preparing.is_set() and session is not None:
            replay_found_key.set()
        return session

    if pause_at == "manifest":
        monkeypatch.setattr(manifests, "resolve", wait_for_replay)
    else:
        supervisor.spawn.side_effect = wait_for_replay
    monkeypatch.setattr(SessionRepository, "get_by_creation_request_key", observe_lookup)

    def submit():
        return app.test_client().post(RUNS_API, json=payload)

    with ThreadPoolExecutor(max_workers=1) as pool:
        original = pool.submit(submit)
        assert preparing.wait(10), f"First Start did not reach {pause_at}"
        try:
            concurrent = submit()
        finally:
            replay_found_key.set()
        first = original.result(timeout=10)

    supervisor.spawn.assert_called_once()
    if pause_at == "failing_spawn":
        assert first.status_code == 503 and first.json["code"] == "runtime_startup_failed"
        assert concurrent.status_code in {409, 423, 503}, concurrent.json
        supervisor.dispatch.assert_not_called()
        return
    assert first.status_code == 202, first.json
    assert first.json["status"] == "starting"
    if concurrent.status_code == 202:
        assert concurrent.json["id"] == first.json["id"]
        assert concurrent.json["status"] == "starting"
    else:
        assert concurrent.status_code in {409, 423}, concurrent.json
    replay = submit()
    assert replay.status_code == 202 and replay.json["id"] == first.json["id"]
    supervisor.dispatch.assert_called_once()


def test_stop_between_device_claim_and_start_reservation_allows_same_key_after_release(
    app, client, scheduled_payload, monkeypatch,
):
    _, payload = scheduled_payload
    payload["execution"] = {"mode": "immediate"}
    supervisor = Mock(spec=["spawn", "dispatch"])
    app.extensions["host_supervisor"] = supervisor
    with app.app_context():
        previous = Session(name="Stopping run", status=SessionStatus.ACTIVE,
                           dataflow_id="previous-flow", device_flows=[])
        db.session.add(previous)
        db.session.commit()
        previous_id = previous.id

    claim = sessions._claim_device_configs

    def enroll_stop_after_claim(*args, **kwargs):
        claimed = claim(*args, **kwargs)
        with app.app_context():
            sessions.accept_manual_stop(db.session.get(Session, previous_id))
        return claimed

    with monkeypatch.context() as timing:
        timing.setattr(sessions, "_claim_device_configs", enroll_stop_after_claim)
        rejected = client.post(RUNS_API, json=payload)

    assert rejected.status_code == 423, rejected.json
    assert rejected.json["code"] == "recording_finalization_pending"
    with app.app_context():
        device = db.session.get(DeviceConfig, payload["assignments"][0]["device_config_id"])
        assert device.claimed_session_id is None and device.claim_state == DeviceClaimState.FREE
        previous = db.session.get(Session, previous_id)
        stop = sessions.accept_manual_stop(previous)
        with transaction():
            sessions._complete_proven_stop(previous, stop, {"teardown_confirmed": True})
    supervisor.spawn.assert_not_called()
    supervisor.dispatch.assert_not_called()

    accepted = client.post(RUNS_API, json=payload)
    assert accepted.status_code == 202, accepted.json
    assert accepted.json["status"] == "starting"
    replay = client.post(RUNS_API, json=payload)
    assert replay.status_code == 202 and replay.json["id"] == accepted.json["id"]
    incidents = client.get("/api/v1/incidents", query_string={"session": accepted.json["id"]})
    assert incidents.status_code == 200
    assert incidents.json["items"] == []
    supervisor.spawn.assert_called_once()
    supervisor.dispatch.assert_called_once()


def test_stopping_the_preparing_run_prevents_same_key_replay_from_launching_it(
    app, client, scheduled_payload, monkeypatch,
):
    _, payload = scheduled_payload
    payload["execution"] = {"mode": "immediate"}
    supervisor = Mock(spec=["spawn", "dispatch"])
    app.extensions["host_supervisor"] = supervisor
    claim = sessions._claim_device_configs
    stopped = {}

    def stop_this_run_after_claim(session, session_id, **kwargs):
        claimed = claim(session, session_id, **kwargs)
        with app.app_context():
            stop = app.test_client().post(f"{SESSIONS_API}{session_id}/commands/stop", json={})
            assert stop.status_code == 202, stop.json
            stopped.update(stop.json)
        return claimed

    with monkeypatch.context() as timing:
        timing.setattr(sessions, "_claim_device_configs", stop_this_run_after_claim)
        interrupted = client.post(RUNS_API, json=payload)

    assert interrupted.status_code == 423, interrupted.json
    assert stopped["cancellation_details"]["reason"] == "user_stop"
    assert stopped["cancelled_at"] is not None
    replay = client.post(RUNS_API, json=payload)
    assert replay.status_code == 202, replay.json
    assert replay.json["id"] == stopped["id"]
    assert replay.json["status"] == stopped["status"] == "completed"
    assert replay.json["cancelled_at"] == stopped["cancelled_at"]
    assert replay.json["cancellation_details"] == stopped["cancellation_details"]
    with app.app_context():
        device = db.session.get(DeviceConfig, payload["assignments"][0]["device_config_id"])
        assert device.claimed_session_id is None and device.claim_state == DeviceClaimState.FREE
    supervisor.spawn.assert_not_called()
    supervisor.dispatch.assert_not_called()
