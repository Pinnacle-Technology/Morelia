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


def test_start_admission_blocks_until_ready_including_force(app, tmp_path):
    with app.app_context():
        session, op, rows = seed(tmp_path)
        release(session, op)
        with pytest.raises(CommandInFlight) as failure, transaction():
            session_completion.require_start_allowed(123)
        assert failure.value.code == "recording_finalization_pending"
        verified(rows[0], tmp_path)
        with transaction():
            session_completion.require_start_allowed(123)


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
