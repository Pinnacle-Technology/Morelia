from datetime import UTC, datetime

from app.database import db
from app.domain.enums import PolicyMode, SessionStatus


class Session(db.Model):
    "Database model for each session"

    __tablename__ = "sessions"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(255), nullable=False)
    status = db.Column(db.Enum(SessionStatus), nullable=False, default=SessionStatus.PREPARING)
    policy = db.Column(db.Enum(PolicyMode))
    experiment_id = db.Column(
        db.String(64),
        db.ForeignKey("experiments.id", ondelete="RESTRICT"),
        nullable=True,
    )
    notes = db.Column(db.Text, nullable=True)
    duration_seconds = db.Column(db.Integer, nullable=True)
    pvfs_finalization_mode = db.Column(db.String(16), nullable=False, default="separate", server_default="separate")
    # First real sample received by HealthSink; anchors the session countdown.
    started_at = db.Column(db.DateTime(timezone=True), nullable=True)
    ended_at = db.Column(db.DateTime(timezone=True), nullable=True)
    schedule = db.Column(db.JSON, nullable=True)
    scheduled_for = db.Column(db.DateTime(timezone=True), nullable=True, index=True)
    schedule_claim_token = db.Column(db.String(64), nullable=True)
    schedule_claim_expires_at = db.Column(db.DateTime(timezone=True), nullable=True, index=True)
    cancellation_details = db.Column(db.JSON, nullable=True)
    cancelled_at = db.Column(db.DateTime(timezone=True), nullable=True)
    device_flows = db.Column(db.JSON, nullable=False, default=list)
    command_in_flight = db.Column(db.Boolean, nullable=False, default=False)
    dataflow_id = db.Column(db.String(64))
    completion_id = db.Column(db.String(64), nullable=True, unique=True, index=True)
    completion_operation_id = db.Column(db.String(64), nullable=True)
    recording_released_at = db.Column(db.DateTime(timezone=True), nullable=True)
    expected_recordings = db.Column(db.JSON(none_as_null=True), nullable=True)
    recording_inventory = db.Column(db.JSON(none_as_null=True), nullable=True)
    source_template_id = db.Column(db.String(64), nullable=True)
    source_template_name = db.Column(db.String(255), nullable=True)
    source_template_ref = db.Column(db.String(1024), nullable=True)
    source_template_hash = db.Column(db.String(64), nullable=True)
    source_template_snapshot = db.Column(db.JSON, nullable=True)
    creation_request_key = db.Column(db.String(128), nullable=True, unique=True, index=True)
    creation_request_fingerprint = db.Column(db.String(64), nullable=True)
    created_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))

    _runtime_ownerships = db.relationship("RuntimeOwnership", lazy="selectin", viewonly=True)

    @property
    def recording_bounds(self):
        """Recorded sample timestamps, combined across runtime replacements."""
        merged = {}
        for owner in self._runtime_ownerships:
            state = (owner.details or {}).get("recording_state") or {}
            for bound in state.get("recording_bounds", []):
                key = (bound["source_id"], bound["sink_id"])
                if key not in merged:
                    merged[key] = dict(bound)
                else:
                    for field, select in (("first_sample_at", min), ("last_sample_at", max)):
                        merged[key][field] = select(
                            merged[key][field],
                            bound[field],
                            key=datetime.fromisoformat,
                        )
        return list(merged.values())

    def request_finalization(self, operation):
        """Capture required recordings before Stop can release their producers."""
        from uuid import uuid4

        from app.models.operation import Operation
        from app.services.session_completion import _configured_sinks, lock_admission

        lock_admission()
        if operation.command != "stop":
            raise ValueError("Recording completion requires a Stop operation")
        if operation.session_id != self.id or (
            self.dataflow_id and operation.dataflow_id != self.dataflow_id
        ):
            raise ValueError("Recording completion operation belongs to a different run")
        if self.completion_id is None:
            self.completion_id = uuid4().hex
            self.completion_operation_id = operation.operation_id
            self.expected_recordings = _configured_sinks(self)
        else:
            original = db.session.scalar(
                db.select(Operation).where(Operation.operation_id == self.completion_operation_id)
            )
            if (
                original is None
                or original.session_id != self.id
                or (self.dataflow_id and original.dataflow_id != self.dataflow_id)
            ):
                raise ValueError("Recording completion belongs to a different run")
        db.session.flush()
        return self

    def accept_recording_release(self, operation, evidence):
        """Accept teardown proof and freeze the recordings that must be finalized."""
        from app.services.session_completion import _freeze_released_recordings, _schedule

        if evidence.get("teardown_confirmed") is not True:
            raise ValueError("Finalization requires confirmed teardown")
        self.request_finalization(operation)
        previous = self.completion_operation_id
        # The accepted operation owns release evidence and historical warnings.
        from app.models.operation import Operation

        previous_operation = db.session.scalar(
            db.select(Operation).where(Operation.operation_id == previous)
        )
        warnings = list(
            ((previous_operation.details or {}) if previous_operation else {}).get(
                "recording_warnings", []
            )
        )
        details = {**(operation.details or {}), **evidence}
        for warning in details.get("recording_warnings", []):
            if warning not in warnings:
                warnings.append(warning)
        if evidence.get("output_integrity_confirmed") is not True:
            warning = {
                "code": "recording_interrupted",
                "message": "Earlier recording errors remain in the experiment diagnostics.",
            }
            if warning not in warnings:
                warnings.append(warning)
        operation.details = {**details, "recording_warnings": warnings}
        self.completion_operation_id = operation.operation_id
        self.recording_released_at = self.recording_released_at or datetime.now(UTC)
        if self.recording_inventory is None:
            _freeze_released_recordings(self, evidence)
        _schedule(self)
        return self

    def recording_completion(self):
        """Report recording readiness from the accepted release and verified artifacts."""
        from app.services.session_completion import describe_session

        return describe_session(self)

    def retry_finalization(self):
        """Retry released file work without sending another hardware command."""
        from app.services.session_completion import retry

        return retry(self.id)

    def configure_schedule(
        self, schedule, *, scheduled_for=None, cancellation=None, cancelled_at=None
    ):
        """Store scheduling and cancellation facts once when accepting a run configuration."""
        config = dict(schedule) if schedule is not None else None
        nested_cancellation = (config or {}).pop("cancellation", None)
        legacy_start = (config or {}).pop("start_at", None)

        def timestamp(value):
            if value is None:
                return None
            parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
            return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)

        planned = timestamp(scheduled_for)
        old_planned = timestamp(legacy_start)
        if planned is not None and old_planned is not None and planned != old_planned:
            raise ValueError("Conflicting scheduled start times")
        details = dict(cancellation) if cancellation is not None else None
        nested = dict(nested_cancellation) if nested_cancellation is not None else None
        times = [timestamp(cancelled_at)]
        for item in (details, nested):
            if item is not None:
                times.append(timestamp(item.pop("cancelled_at", None)))
        if details is not None and nested is not None and details != nested:
            raise ValueError("Conflicting cancellation details")
        present_times = [value for value in times if value is not None]
        if present_times and any(value != present_times[0] for value in present_times):
            raise ValueError("Conflicting cancellation timestamps")
        self.schedule = config
        self.scheduled_for = planned if planned is not None else old_planned
        self.cancellation_details = details if details is not None else nested
        self.cancelled_at = present_times[0] if present_times else None

    __table_args__ = (
        db.Index(
            "ix_sessions_source_template_history",
            "source_template_id",
            "created_at",
            "id",
        ),
        db.Index("ix_sessions_status_scheduled_for", "status", "scheduled_for"),
    )
