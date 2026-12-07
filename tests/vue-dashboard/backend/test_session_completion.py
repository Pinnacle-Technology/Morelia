"""Exercise the user's release-and-usable-recording rule with disposable SQLite."""

from hashlib import sha256

import pytest
from app.database import db, transaction
from app.domain.enums import SessionStatus
from app.domain.errors import CommandInFlight
from app.models.output_file import OutputFile
from app.models.runtime_manifest import RuntimeManifest
from app.models.session import Session
from app.services import session_completion, sessions


def seed(tmp_path, *, count=1, expected=None):
    session = Session(
        name="recording completion",
        status=SessionStatus.ACTIVE,
        dataflow_id="completion-flow",
        device_flows=[],
    )
    db.session.add(session)
    db.session.flush()
    if expected is not None:
        db.session.add(
            RuntimeManifest(
                session_id=session.id,
                hash="frozen-manifest",
                schema_version="1",
                content={
                    "device_flows": [
                        {
                            "device_id": "source",
                            "sinks": [
                                {"sink_id": f"sink-{i}", "type": "csv"}
                                for i in range(expected)
                            ],
                        }
                    ]
                },
            )
        )
    rows = []
    for i in range(count):
        path = tmp_path / f"original-{i}.csv"
        path.write_text("time,value\n0,1\n1,2\n")
        row = OutputFile(
            output_id=f"component-{i}",
            logical_sink_id=f"logical-{i}",
            session_id=session.id,
            dataflow_id=session.dataflow_id,
            device_id="source",
            sink_id=f"sink-{i}",
            sink_type="csv",
            path=str(path),
            acquisition_state="interrupted",
            termination_reason="writer_failure",
            status="open",
        )
        rows.append(row)
        db.session.add(row)
    db.session.commit()
    op = sessions.accept_manual_stop(session)
    return session, op, rows


def release(session, op, *, clean=False):
    with transaction():
        sessions._complete_proven_stop(
            session,
            op,
            {
                "teardown_confirmed": True,
                "output_integrity_confirmed": clean,
                "stop_reason": "user_stop",
            },
        )


def verified(row, tmp_path):
    path = tmp_path / f"{row.output_id}-verified.csv"
    path.write_text("time,value\n0,1\n1,2\n")
    row.artifact_state = "merged"
    row.finalization_phase = None
    row.canonical_path = str(path)
    row.verification_sha256 = sha256(path.read_bytes()).hexdigest()
    row.final_output_id = f"final-{row.output_id}"
    stat = path.stat()
    row.finalization_details = {
        "components": [{"output_id": row.output_id, "status": "verified"}],
        "warnings": [],
        "artifact_version": [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns],
    }
    db.session.commit()


def test_release_and_verified_artifact_allow_historical_loss(app, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path)
        rows[0].sample_loss = 3
        db.session.commit()
        release(session, op)
        assert session_completion.describe(session.id)["phase"] == "recovering"
        assert rows[0].acquisition_state == "interrupted"
        original = rows[0].path
        verified(rows[0], tmp_path)
        result = session_completion.describe(session.id)
        assert result["phase"] == "ready"
        assert result["outputs_ready"] == 1
        assert result["start_blocked"] is False
        assert {w["code"] for w in result["warnings"]} >= {
            "recording_interrupted",
            "recording_loss",
        }
        assert rows[0].path == original
        assert rows[0].sample_loss == 3
        assert op.details["output_integrity_confirmed"] is False


def test_valid_files_without_release_never_complete(app, tmp_path):
    with app.app_context():
        session, _op, rows = seed(tmp_path)
        verified(rows[0], tmp_path)
        result = session_completion.describe(session.id)
        assert result["phase"] == "stopping"
        assert result["start_blocked"] is True
        assert not session_completion.output_is_released(rows[0].logical_sink_id)
        with pytest.raises(CommandInFlight):
            session_completion.retry(session.id)


@pytest.mark.parametrize("missing_field", ["verification_sha256", "canonical_path"])
def test_merged_output_without_publication_evidence_is_retryable(app, client, tmp_path, missing_field):
    with app.app_context():
        session, op, rows = seed(tmp_path)
        release(session, op)
        verified(rows[0], tmp_path)
        setattr(rows[0], missing_field, None)
        db.session.commit()
        session_id = session.id
    snapshot = client.get(f"/api/v1/sessions/{session_id}/status").json
    completion = snapshot["completion"]
    assert completion["phase"] == snapshot["sinks"][0]["output"]["finalization_phase"] == "attention"
    assert completion["retryable"] and not completion["start_blocked"]
    assert "publication evidence" in completion["blockers"][0]["message"]
    retry = client.post(f"/api/v1/sessions/{session_id}/commands/finalize", json={})
    assert retry.status_code == 202 and retry.json["phase"] == "recovering"


def test_missing_expected_recording_cannot_disappear_from_count(app, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path, expected=2)
        release(session, op)
        verified(rows[0], tmp_path)
        result = session_completion.describe(session.id)
        assert result["outputs_total"] == 2
        assert result["outputs_ready"] == 1
        assert result["phase"] == "attention"
        assert "missing" in result["blockers"][0]["message"]
        assert result["retryable"] is False


def test_successful_sibling_does_not_hide_blocked_output(app, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path, count=2)
        release(session, op)
        verified(rows[0], tmp_path)
        rows[1].artifact_state = "merge_blocked"
        rows[1].finalization_details = {
            "error": {"message": "Catalog pairing is ambiguous", "retryable": False}
        }
        db.session.commit()
        result = session_completion.describe(session.id)
        assert result["phase"] == "attention"
        assert result["outputs_ready"] == 1
        assert result["blockers"][0]["message"] == "Catalog pairing is ambiguous"
        assert result["retryable"] is True


def test_completion_exposes_the_device_for_each_output_issue(app, client, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path, expected=1)
        manifest = db.session.scalar(db.select(RuntimeManifest))
        flow = manifest.content["device_flows"][0]
        manifest.content = {"device_flows": [{**flow, "nickname": "12"}]}
        db.session.commit()
        release(session, op)
        verified(rows[0], tmp_path)
        rows[0].sample_loss = 1
        rows[0].finalization_details = {**rows[0].finalization_details, "warnings": ["Catalogs differ."]}
        (tmp_path / "component-0-verified.csv").unlink()
        db.session.commit()
        session_id = session.id
    completion = client.get(f"/api/v1/sessions/{session_id}/status").json["completion"]
    assert completion["outputs_ready"] == 0
    blocker, = completion["blockers"]
    warnings = {warning["code"]: warning for warning in completion["warnings"]}
    for issue in (blocker, warnings["recording_warning"], warnings["recording_loss"]):
        assert issue["device_id"] == "source"
        assert issue["device_label"] == "12"
    assert "device_id" not in warnings["recording_interrupted"]


def test_inventory_freeze_rejects_late_component(app, tmp_path):
    with app.app_context():
        session, op, _rows = seed(tmp_path)
        release(session, op)
        assert session_completion.output_is_released("logical-0")
        db.session.add(
            OutputFile(
                output_id="late",
                logical_sink_id="logical-0",
                session_id=session.id,
                dataflow_id=session.dataflow_id,
                sink_type="csv",
                path=str(tmp_path / "late.csv"),
                segment_index=1,
                previous_output_id="component-0",
            )
        )
        db.session.commit()
        assert not session_completion.output_is_released("logical-0")
        assert session_completion.describe(session.id)["phase"] == "attention"


def test_duplicate_release_and_restart_do_not_requeue_success(app, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path)
        release(session, op)
        completion_id = session_completion.describe(session.id)["id"]
        verified(rows[0], tmp_path)
        release(session, op)
        session_id = session.id
        db.session.remove()
        session_completion.reconcile_pending()
        result = session_completion.describe(session_id)
        assert result["id"] == completion_id and result["phase"] == "ready"
        assert (
            db.session.scalar(
                db.select(db.func.count()).select_from(Session).where(Session.completion_id.is_not(None))
            )
            == 1
        )


def test_explicit_retry_is_file_only_and_preserves_monotonic_fence(
    app, client, tmp_path
):
    with app.app_context():
        session, op, rows = seed(tmp_path)
        release(session, op)
        rows[0].artifact_state = "merge_blocked"
        rows[0].finalizer_fence_token = 5
        db.session.commit()
        session_id = session.id
    response = client.post(f"/api/v1/sessions/{session_id}/commands/finalize", json={})
    assert response.status_code == 202
    assert response.json["phase"] == "recovering"
    with app.app_context():
        row = db.session.scalar(db.select(OutputFile))
        assert row.finalizer_fence_token == 5
        assert row.finalization_details["manual_retry_after_token"] == 5


def test_start_admission_opens_on_release_with_a_missing_required_recording(app, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path, expected=2)
        with pytest.raises(CommandInFlight) as failure, transaction():
            session_completion.require_start_allowed(123)
        assert failure.value.code == "recording_finalization_pending"
        release(session, op)
        assert session.status == SessionStatus.COMPLETED
        assert session.recording_completion()["phase"] == "attention"
        assert session.recording_completion()["start_blocked"] is False
        with transaction():
            session_completion.require_start_allowed(123)
        verified(rows[0], tmp_path)
        with transaction():
            session_completion.require_start_allowed(123)


def test_retry_leaves_automatic_attempt_alone_while_retrying_failed_sibling(app, client, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path, count=2, expected=3)
        release(session, op)
        waiting, failed = rows
        waiting.artifact_state = "merge_failed"
        waiting.finalization_phase = "retry_wait"
        waiting.finalizer_fence_token = 3
        failed.artifact_state = "merge_blocked"
        failed.finalization_phase = None
        db.session.commit()
        session_id = session.id
    url = f"/api/v1/sessions/{session_id}"
    completion = client.get(url + "/status").json["completion"]
    assert completion["retryable"]
    assert {out["logical_sink_id"]: out["retryable"] for out in completion["outputs"]} == {
        "logical-0": False, "logical-1": True, None: False,
    }
    assert any("No output was registered" in issue["message"] for issue in completion["blockers"])
    for _ in range(2):
        response = client.post(url + "/commands/finalize", json={})
        assert response.status_code == 202
        assert response.json["retryable"] is False
        assert response.json["start_blocked"] is False
        with app.app_context():
            waiting, failed = db.session.scalars(db.select(OutputFile).order_by(OutputFile.id)).all()
            assert (waiting.artifact_state, waiting.finalization_phase) == ("merge_failed", "retry_wait")
            assert "manual_retry_after_token" not in waiting.finalization_details
            assert failed.finalization_phase == "queued"


def test_retry_becomes_available_when_registered_source_returns(app, client, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path)
        release(session, op)
        verified(rows[0], tmp_path)
        session_id = session.id
    (tmp_path / "component-0-verified.csv").unlink()
    source = tmp_path / "original-0.csv"
    moved = source.rename(tmp_path / "archived.csv")
    url = f"/api/v1/sessions/{session_id}"
    completion = client.get(url + "/status").json["completion"]
    assert completion["phase"] == "attention" and completion["retryable"] is False
    assert completion["start_blocked"] is False
    assert client.post(url + "/commands/finalize", json={}).json["phase"] == "attention"
    moved.rename(source)
    assert client.get(url + "/status").json["completion"]["retryable"]
    assert client.post(url + "/commands/finalize", json={}).json["phase"] == "recovering"


def test_non_launch_cancellation_is_explicit_empty_inventory(app):
    with app.app_context():
        session = Session(
            name="cancel before launch", status=SessionStatus.PREPARING, device_flows=[]
        )
        db.session.add(session)
        db.session.commit()
        sessions.accept_manual_stop(session)
        result = session_completion.describe(session.id)
        assert result["phase"] == "ready"
        assert result["outputs_total"] == 0 and result["release_confirmed"] is True


def test_status_api_exposes_same_authoritative_result(app, client, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path)
        release(session, op)
        verified(rows[0], tmp_path)
        session_id = session.id
    response = client.get(f"/api/v1/sessions/{session_id}/status")
    assert response.status_code == 200
    assert response.json["completion"]["phase"] == "ready"
    assert response.json["session"]["completion"] == response.json["completion"]


def test_catalog_checks_hardware_release_without_verifying_released_recordings(app, client, tmp_path, monkeypatch):
    with app.app_context():
        session, operation, rows = seed(tmp_path)
        release(session, operation)
        verified(rows[0], tmp_path)
        operation_id = operation.id

    def unexpected_file_check(*args):
        pytest.fail("Catalog verified a released recording")

    monkeypatch.setattr(session_completion, "artifact_is_current", unexpected_file_check)
    row, = client.get("/api/v1/sessions/catalog").json
    assert row["release_confirmed"] and row["blocking_completion"] is None

    from app.models.operation import Operation

    with app.app_context():
        operation = db.session.get(Operation, operation_id)
        operation.details = {**operation.details, "teardown_confirmed": False}
        db.session.commit()
    row, = client.get("/api/v1/sessions/catalog").json
    assert not row["release_confirmed"]
    assert row["blocking_completion"]["start_blocked"] is True
    assert row["blocking_completion"]["phase"] == "attention"


def test_one_status_response_uses_one_recording_readiness_snapshot(app, client, tmp_path, monkeypatch):
    with app.app_context():
        session, op, rows = seed(tmp_path)
        release(session, op)
        verified(rows[0], tmp_path)
        session_id = session.id
    check = session_completion.artifact_is_current
    path = tmp_path / "component-0-verified.csv"

    def remove_after_check(row, components):
        current = check(row, components)
        path.unlink(missing_ok=True)
        return current

    monkeypatch.setattr(session_completion, "artifact_is_current", remove_after_check)
    for expected in ("ready", "attention"):
        response = client.get(f"/api/v1/sessions/{session_id}/status").json
        assert response["completion"]["phase"] == expected
        assert response["session"]["completion"] == response["completion"]
        assert response["sinks"][0]["output"]["finalization_phase"] == expected


def test_repeated_release_retains_earlier_recording_warning(app, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path)
        release(session, op, clean=False)
        release(session, op, clean=True)
        verified(rows[0], tmp_path)
        assert "recording_interrupted" in {
            warning["code"] for warning in session.recording_completion()["warnings"]
        }


@pytest.mark.parametrize("mutation", ["missing", "revoked", "foreign", "non_stop"])
def test_empty_inventory_still_requires_bound_release_operation(app, mutation):
    with app.app_context():
        session = Session(name="cancel before launch", status=SessionStatus.PREPARING, device_flows=[])
        db.session.add(session)
        db.session.commit()
        operation = sessions.accept_manual_stop(session)
        assert session.recording_completion()["phase"] == "ready"
        if mutation == "missing":
            db.session.delete(operation)
        elif mutation == "revoked":
            operation.details = {**operation.details, "teardown_confirmed": False}
        elif mutation == "non_stop":
            operation.command = "start"
        else:
            other = Session(name="different run", device_flows=[])
            db.session.add(other)
            db.session.flush()
            operation.session_id = other.id
        db.session.commit()
        state = session.recording_completion()
        assert state["phase"] == "attention"
        assert state["release_confirmed"] is False
        assert state["start_blocked"] is True
        assert state["retryable"] is False


def test_obsolete_completion_attributes_cannot_create_readiness(app, tmp_path):
    with app.app_context():
        session, _, rows = seed(tmp_path)
        verified(rows[0], tmp_path)
        session.release_confirmed = True
        session.inventory_frozen = True
        session.inventory = []
        assert session.recording_completion()["phase"] == "stopping"
        assert not session_completion.output_is_released(rows[0].logical_sink_id)
