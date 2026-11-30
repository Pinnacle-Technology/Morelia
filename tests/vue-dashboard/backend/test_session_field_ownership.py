"""Check single-owner scheduling and API projections against conflicting inputs."""

from datetime import UTC, datetime, timedelta

import pytest
from app.api.schemas import SessionSchema
from app.database import db
from app.domain.enums import (
    OperationScope,
    OperationState,
    RuntimeOwnershipState,
    SessionStatus,
)
from app.models.operation import Operation
from app.models.runtime_ownership import RuntimeOwnership
from app.models.session import Session
from app.repositories.sessions import SessionRepository
from app.services.sessions import accept_manual_stop


def test_schedule_and_cancellation_have_one_stored_copy(app):
    with app.app_context():
        planned = datetime(2026, 11, 20, 13, tzinfo=UTC)
        cancelled = planned - timedelta(hours=1)
        row = SessionRepository().create(
            {
                "name": "canonical schedule",
                "status": SessionStatus.CANCELLED,
                "schedule": {
                    "mode": "once",
                    "start_at": planned.isoformat(),
                    "cancellation": {
                        "code": "no_compatible_device",
                        "cancelled_at": cancelled.isoformat(),
                    },
                },
            }
        )
        db.session.expire_all()
        row = db.session.get(Session, row.id)
        assert row.schedule == {"mode": "once"}
        assert row.cancellation_details == {"code": "no_compatible_device"}
        assert row.scheduled_for.replace(tzinfo=UTC) == planned
        assert row.cancelled_at.replace(tzinfo=UTC) == cancelled
        public = SessionSchema().dump(row)
        assert (
            datetime.fromisoformat(public["schedule"]["start_at"]).replace(tzinfo=UTC)
            == planned
        )
        assert public["schedule"]["cancellation"]["code"] == "no_compatible_device"
        assert public["cancellation_details"]["cancelled_at"] == cancelled.isoformat()


@pytest.mark.parametrize(
    "data",
    [
        {
            "schedule": {"start_at": "2026-11-20T12:00:00Z"},
            "scheduled_for": "2026-11-21T12:00:00Z",
        },
        {
            "schedule": {"cancellation": {"code": "first"}},
            "cancellation_details": {"code": "second"},
        },
        {
            "cancellation_details": {"cancelled_at": "2026-11-20T12:00:00Z"},
            "cancelled_at": "2026-11-21T12:00:00Z",
        },
    ],
)
def test_conflicting_schedule_inputs_do_not_create_session(app, data):
    with app.app_context():
        with pytest.raises(ValueError, match="Conflicting"):
            SessionRepository().create({"name": "conflict", **data})
        assert db.session.scalar(db.select(db.func.count()).select_from(Session)) == 0


def test_cancel_before_start_preserves_planned_time_and_stops_claiming(app):
    with app.app_context():
        planned = datetime.now(UTC) - timedelta(minutes=1)
        row = SessionRepository().create(
            {
                "name": "cancel before start",
                "status": SessionStatus.SCHEDULED,
                "schedule": {"mode": "once"},
                "scheduled_for": planned,
            }
        )
        assert row in SessionRepository().due_scheduled(datetime.now(UTC))
        accept_manual_stop(row)
        assert row.scheduled_for.replace(tzinfo=UTC) == planned
        assert SessionRepository().due_scheduled(datetime.now(UTC)) == []
        assert row.recording_completion()["phase"] == "ready"


def test_command_response_comes_from_operation_not_stale_session_attribute(app):
    with app.app_context():
        row = SessionRepository().create({"name": "command owner"})
        for index in range(2):
            db.session.add(
                Operation(
                    operation_id=f"operation-{index}",
                    request_key=f"request-{index}",
                    session_id=row.id,
                    dataflow_id="run",
                    scope=OperationScope.DATAFLOW,
                    command="stop",
                    command_id=f"command-{index}",
                    state=OperationState.SUCCEEDED,
                )
            )
        db.session.commit()
        row.command_id = "obsolete-duplicate"
        assert SessionSchema().dump(row)["command_id"] == "command-1"
        assert {
            "command_id",
            "runtime_port",
            "runtime_token",
            "watchdog_id",
        }.isdisjoint(Session.__table__.columns.keys())


def test_running_owner_invalidates_nonlaunch_even_with_launch_failure_flag(app):
    with app.app_context():
        row = SessionRepository().create({"name": "contradictory nonlaunch"})
        accept_manual_stop(row)
        assert row.recording_completion()["phase"] == "ready"
        db.session.add(
            RuntimeOwnership(
                session_id=row.id,
                runtime_id="contradictory-runtime",
                dataflow_id=f"unstarted-{row.id}",
                manifest_hash="manifest",
                state=RuntimeOwnershipState.RUNNING,
                details={"host_launch_failed": True},
            )
        )
        db.session.commit()
        assert row.recording_completion()["start_blocked"] is True
        assert row.recording_completion()["phase"] == "attention"
