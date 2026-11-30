"""Track released experiments until every required recording is usable."""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path

from sqlalchemy.dialects.sqlite import insert

from app.database import db, transaction
from app.domain.enums import RuntimeOwnershipState
from app.domain.errors import CommandInFlight, SessionNotFound
from app.models.operation import Operation
from app.models.output_file import OutputFile
from app.models.runtime_manifest import RuntimeManifest
from app.models.runtime_ownership import RuntimeOwnership
from app.models.session import Session
from app.models.session_finalization import RecordingAdmission

FILE_TYPES = frozenset({"pvfs", "edf", "csv"})


def _file_version(stat) -> tuple:
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)


def artifact_is_current(row: OutputFile) -> bool:
    """Check that the published file still has the version verified by the worker."""
    try:
        files = (row.finalization_details or {}).get("files")
        if files:
            return bool(row.verification_sha256) and all(
                item.get("sha256") and tuple(item.get("artifact_version", []))
                == _file_version(Path(item["path"]).stat()) for item in files
            )
        version = _file_version(Path(row.canonical_path).stat())
        # The bounded finalizer hashes bytes; status only checks its immutable file version.
        expected = (row.finalization_details or {}).get("artifact_version")
        return bool(row.verification_sha256 and expected and tuple(expected) == version)
    except (OSError, TypeError, ValueError):
        return False


def lock_admission() -> None:
    """Serialize Stop enrollment and new-run reservation in the caller's transaction."""
    db.session.execute(insert(RecordingAdmission).values(id=1).on_conflict_do_nothing())
    db.session.execute(db.update(RecordingAdmission).where(RecordingAdmission.id == 1).values(id=1))


def _configured_sinks(session: Session) -> list[dict]:
    manifest = db.session.scalar(
        db.select(RuntimeManifest)
        .where(
            RuntimeManifest.session_id == session.id,
        )
        .order_by(RuntimeManifest.id.desc())
    )
    flows = (
        (manifest.content or {}).get("device_flows", []) if manifest else session.device_flows or []
    )
    result = []
    for flow_index, flow in enumerate(flows):
        for sink_index, sink in enumerate(flow.get("sinks", [])):
            kind = str(sink.get("type", sink.get("sink_type", "")))
            if kind in FILE_TYPES:
                result.append(
                    {
                        "device_id": flow.get("device_id") or flow.get("source_id"),
                        "sink_id": sink.get("sink_id"),
                        "sink_type": kind,
                        "configuration_position": [flow_index, sink_index],
                    }
                )
    return result


def _component(row: OutputFile) -> dict:
    return {
        "output_id": row.output_id,
        "segment_index": row.segment_index,
        "previous_output_id": row.previous_output_id,
        "path": row.path,
        "sink_type": row.sink_type,
        "session_id": row.session_id,
        "dataflow_id": row.dataflow_id,
        "device_id": row.device_id,
        "sink_id": row.sink_id,
        "schema_hash": row.schema_hash,
        "row_offset": row.row_offset,
        "byte_offset": row.byte_offset,
    }


def _issue(code: str, message: str, **identity) -> dict:
    return {"code": code, "message": message, **identity}


def _accepted_release_operation(session: Session) -> Operation | None:
    if session.recording_released_at is None or not session.completion_operation_id:
        return None
    operation = db.session.scalar(
        db.select(Operation)
        .where(Operation.operation_id == session.completion_operation_id)
        .execution_options(populate_existing=True)
    )
    if (
        operation is None
        or operation.command != "stop"
        or operation.session_id != session.id
        or (session.dataflow_id and operation.dataflow_id != session.dataflow_id)
        or (operation.details or {}).get("teardown_confirmed") is not True
    ):
        return None
    return operation


def _inventory_problem(session: Session, operation: Operation) -> str | None:
    inventory = session.recording_inventory
    if inventory is None:
        return "The released recording inventory is missing"
    actual = list(
        db.session.scalars(
            db.select(OutputFile.output_id).where(
                OutputFile.session_id == session.id, OutputFile.sink_type.in_(FILE_TYPES)
            )
        )
    )
    if (operation.details or {}).get("non_launch_confirmed") is True:
        owners = db.session.scalars(
            db.select(RuntimeOwnership)
            .where(RuntimeOwnership.session_id == session.id)
            .execution_options(populate_existing=True)
        ).all()
        launched = any(
            (owner.details or {}).get("host_launch_failed") is not True
            or owner.pid is not None
            or owner.watchdog_id
            or owner.watchdog_pid is not None
            or owner.state not in {RuntimeOwnershipState.STARTING, RuntimeOwnershipState.STOPPED}
            for owner in owners
        )
        if actual or inventory or launched:
            return "Non-launch evidence conflicts with recorded outputs or runtime ownership"
        return None
    represented = {
        (item.get("device_id"), item.get("sink_id"), item.get("sink_type")) for item in inventory
    }
    for expected in session.expected_recordings or []:
        identity = (expected.get("device_id"), expected.get("sink_id"), expected.get("sink_type"))
        if identity not in represented:
            return "A required recording disappeared from the frozen inventory"
    frozen_ids = [
        component.get("output_id") for item in inventory for component in item.get("components", [])
    ]
    if sorted(actual) != sorted(frozen_ids):
        return "Recording components differ from the frozen inventory"
    return None


def _freeze_inventory(session: Session) -> list[dict]:
    rows = list(
        db.session.scalars(
            db.select(OutputFile)
            .where(OutputFile.session_id == session.id, OutputFile.sink_type.in_(FILE_TYPES))
            .order_by(OutputFile.logical_sink_id, OutputFile.segment_index)
        )
    )
    groups = defaultdict(list)
    for row in rows:
        groups[row.logical_sink_id].append(row)
    inventory = []
    for logical, components in groups.items():
        first = components[0]
        problem = None
        if [c.segment_index for c in components] != list(range(len(components))):
            problem = "Recording component indices are missing or duplicated"
        elif first.previous_output_id is not None or any(
            current.previous_output_id != previous.output_id
            for previous, current in zip(components, components[1:], strict=False)
        ):
            problem = "Recording component predecessor links do not match"
        elif any(
            (c.dataflow_id, c.device_id, c.sink_id, c.sink_type)
            != (first.dataflow_id, first.device_id, first.sink_id, first.sink_type)
            for c in components
        ) or (session.dataflow_id and first.dataflow_id != session.dataflow_id):
            problem = "Recording components belong to different producers or sinks"
        inventory.append(
            {
                "logical_sink_id": logical,
                "device_id": first.device_id,
                "sink_id": first.sink_id,
                "sink_type": first.sink_type,
                "pvfs_finalization_mode": session.pvfs_finalization_mode or "separate",
                "components": [_component(c) for c in components],
                "problem": problem,
            }
        )
    for expected in session.expected_recordings or []:
        matched = [
            item
            for item in inventory
            if (item["device_id"], item["sink_id"], item["sink_type"])
            == (expected["device_id"], expected["sink_id"], expected["sink_type"])
        ]
        if not matched or expected["device_id"] is None or expected["sink_id"] is None:
            inventory.append(
                {
                    **expected,
                    "logical_sink_id": None,
                    "components": [],
                    "problem": "Required recording output or its identity is missing",
                }
            )
    if not inventory and not session.device_flows:
        inventory.append(
            {
                "logical_sink_id": None,
                "components": [],
                "problem": "The run has no confirmed recording inventory",
            }
        )
    return inventory


def _freeze_released_recordings(session: Session, evidence: dict) -> None:
    # Startup may resolve identities, but cannot erase a requested recording.
    resolved = _configured_sinks(session)
    expected = []
    for original in session.expected_recordings or []:
        match = next(
            (
                item
                for item in resolved
                if item["configuration_position"] == original["configuration_position"]
                and item["sink_type"] == original["sink_type"]
            ),
            None,
        )
        expected.append(
            {
                **original,
                "device_id": original["device_id"] or (match or {}).get("device_id"),
                "sink_id": original["sink_id"] or (match or {}).get("sink_id"),
            }
        )
    known = {(item["device_id"], item["sink_id"], item["sink_type"]) for item in expected}
    expected.extend(
        item
        for item in resolved
        if (item["device_id"], item["sink_id"], item["sink_type"]) not in known
    )
    session.expected_recordings = expected
    session.recording_inventory = (
        [] if evidence.get("non_launch_confirmed") is True else _freeze_inventory(session)
    )


def _schedule(record: Session) -> None:
    operation = _accepted_release_operation(record)
    if operation is None or _inventory_problem(record, operation):
        return
    for item in record.recording_inventory:
        if item.get("problem") or not item.get("logical_sink_id"):
            continue
        head = db.session.scalar(
            db.select(OutputFile).where(
                OutputFile.logical_sink_id == item["logical_sink_id"], OutputFile.segment_index == 0
            )
        )
        if head is None or head.finalization_required:
            continue
        head.finalization_required = True
        head.finalization_phase = "queued"
        head.finalization_details = {}
        head.artifact_state = "merge_pending"
        head.canonical_path = None
        head.verification_sha256 = None


def output_is_released(logical_sink_id: str) -> bool:
    """Check the frozen component identities before an output worker can claim them."""
    head = db.session.scalar(
        db.select(OutputFile)
        .where(OutputFile.logical_sink_id == logical_sink_id, OutputFile.segment_index == 0)
        .execution_options(populate_existing=True)
    )
    if head is None:
        return False
    record = db.session.scalar(
        db.select(Session)
        .where(Session.id == head.session_id)
        .execution_options(populate_existing=True)
    )
    if record is None:
        return False
    operation = _accepted_release_operation(record)
    if operation is None or _inventory_problem(record, operation):
        return False
    item = next(
        (
            item
            for item in record.recording_inventory
            if item.get("logical_sink_id") == logical_sink_id
        ),
        None,
    )
    if item is None or item.get("problem"):
        return False
    rows = db.session.scalars(
        db.select(OutputFile)
        .where(OutputFile.logical_sink_id == logical_sink_id)
        .order_by(OutputFile.segment_index)
        .execution_options(populate_existing=True)
    ).all()
    return [_component(row) for row in rows] == item["components"]


def describe(session_id: int) -> dict | None:
    """Load the session's recording completion projection."""
    session = db.session.get(Session, session_id, populate_existing=True)
    return describe_session(session) if session else None


def describe_session(record: Session) -> dict | None:
    """Project recording readiness from durable release and verified artifacts."""
    if record.id is not None:
        record = db.session.get(Session, record.id, populate_existing=True)
    if record is None:
        return None
    if record.completion_id is None:
        return None
    operation = db.session.scalar(
        db.select(Operation)
        .where(Operation.operation_id == record.completion_operation_id)
        .execution_options(populate_existing=True)
    )
    warnings = list((operation.details or {}).get("recording_warnings", [])) if operation else []
    blockers, outputs = [], []
    accepted_operation = _accepted_release_operation(record)
    release_confirmed = accepted_operation is not None
    if record.recording_released_at is not None and not release_confirmed:
        blockers.append(
            _issue(
                "release_evidence_invalid",
                "The accepted device-release operation is missing or changed",
            )
        )
    inventory_problem = (
        _inventory_problem(record, accepted_operation) if accepted_operation is not None else None
    )
    if inventory_problem:
        blockers.append(_issue("recording_inventory_unconfirmed", inventory_problem))
    verified_components = 0
    phases = []
    for item in record.recording_inventory or []:
        logical = item.get("logical_sink_id")
        row = (
            db.session.scalar(
                db.select(OutputFile).where(
                    OutputFile.logical_sink_id == logical, OutputFile.segment_index == 0
                )
            )
            if logical
            else None
        )
        problem = item.get("problem")
        if not problem and not output_is_released(logical):
            problem = "Recording inventory changed after device release"
        details = (row.finalization_details or {}) if row else {}
        ready = bool(
            row
            and row.artifact_state == "merged"
            and (row.canonical_path or details.get("files"))
            and row.verification_sha256
            and not problem
        )
        if ready and not artifact_is_current(row):
            ready, problem = False, "The verified recording file is missing or its contents changed"
        if (
            row
            and (
                row.artifact_state == "merge_blocked"
                or (row.artifact_state == "merge_failed" and not row.finalization_phase)
            )
            and not problem
        ):
            error = details.get("error") or {}
            problem = error.get("message") if isinstance(error, dict) else str(error)
            problem = problem or "Recording finalization needs attention"
        if problem:
            blockers.append(_issue("recording_not_ready", problem, logical_sink_id=logical))
        phase = (
            "ready"
            if ready
            else "attention"
            if problem
            else (row.finalization_phase if row else None) or "queued"
        )
        phases.append(phase)
        verified = (
            len(item.get("components", []))
            if ready
            else sum(
                c.get("status") in {"recovered", "no_repair_needed", "verified", "catalog_attached", "catalog_present"}
                for c in details.get("components", [])
                if isinstance(c, dict)
            )
        )
        verified_components += min(verified, len(item.get("components", [])))
        warnings.extend(
            w if isinstance(w, dict) else _issue("recording_warning", str(w))
            for w in details.get("warnings", [])
        )
        if logical:
            losses = db.session.scalars(
                db.select(OutputFile).where(OutputFile.logical_sink_id == logical)
            ).all()
            sample_loss = max((r.sample_loss or 0 for r in losses), default=0)
            byte_loss = max((r.byte_loss or 0 for r in losses), default=0)
            if sample_loss or byte_loss:
                warnings.append(
                    _issue(
                        "recording_loss",
                        "The recording retains known missing data.",
                        logical_sink_id=logical,
                        sample_loss=sample_loss,
                        byte_loss=byte_loss,
                    )
                )
        outputs.append(
            {
                "logical_sink_id": logical,
                "sink_type": item.get("sink_type"),
                "phase": phase,
                "ready": ready,
                "canonical_path": row.canonical_path if ready else None,
                "files": details.get("files", []) if ready else [],
                "validation_scope": details.get("validation_scope"),
                "pvfs_finalization_mode": item.get("pvfs_finalization_mode", "separate"),
                "components": details.get("components", []),
                "error": problem,
            }
        )
    all_ready = record.recording_inventory is not None and all(
        output["ready"] for output in outputs
    )
    if record.recording_released_at is None:
        phase = "stopping"
    elif blockers:
        phase = "attention"
    elif all_ready:
        phase = "ready"
    elif "recovering" in phases or "queued" in phases or "retry_wait" in phases:
        phase = "recovering"
    elif "merging" in phases:
        phase = "merging"
    else:
        phase = "verifying"
    return {
        "id": record.completion_id,
        "phase": phase,
        "release_confirmed": release_confirmed,
        "inventory_frozen": record.recording_inventory is not None,
        "outputs_total": len(outputs),
        "outputs_ready": sum(out["ready"] for out in outputs),
        "components_total": sum(
            len(item.get("components", [])) for item in record.recording_inventory or []
        ),
        "components_verified": verified_components,
        "components_finalized": verified_components,
        "warnings": warnings,
        "blockers": blockers,
        "outputs": outputs,
        "retryable": bool(blockers and release_confirmed and not inventory_problem),
        "start_blocked": phase != "ready",
    }


def require_start_allowed(session_id: int) -> None:
    """Reject new acquisition while any enrolled Stop workflow remains unfinished."""
    lock_admission()
    for previous_id in db.session.scalars(
        db.select(Session.id).where(Session.completion_id.is_not(None))
    ):
        completion = describe(previous_id)
        if completion and completion["start_blocked"]:
            raise CommandInFlight(
                session_id,
                code="recording_finalization_pending",
                details={
                    "blocking_session_id": previous_id,
                    "completion_id": completion["id"],
                    "phase": completion["phase"],
                },
            )


def retry(session_id: int) -> dict:
    """Retry failed file work without sending another hardware Stop command."""
    with transaction():
        lock_admission()
        session = db.session.get(Session, session_id, populate_existing=True)
        if session is None:
            raise SessionNotFound(session_id)
        record = session
        operation = _accepted_release_operation(record)
        if record.completion_id is None or operation is None:
            raise CommandInFlight(session_id, code="device_release_unconfirmed")
        if _inventory_problem(record, operation):
            raise CommandInFlight(session_id, code="recording_inventory_unconfirmed")
        for item in record.recording_inventory:
            logical = item.get("logical_sink_id")
            if not logical or item.get("problem"):
                continue
            head = db.session.scalar(
                db.select(OutputFile).where(
                    OutputFile.logical_sink_id == logical, OutputFile.segment_index == 0
                )
            )
            if head and (
                head.artifact_state in {"merge_failed", "merge_blocked"}
                or (head.artifact_state == "merged" and not artifact_is_current(head))
            ):
                head.artifact_state = "merge_pending"
                head.finalization_phase = "queued"
                details = dict(head.finalization_details or {})
                details["manual_retry_after_token"] = head.finalizer_fence_token or 0
                head.finalization_details = details
    return describe(session_id)


def reconcile_pending() -> list:
    """Restore queued jobs from accepted release evidence after process restart."""
    with transaction():
        for record in db.session.scalars(
            db.select(Session).where(
                Session.completion_id.is_not(None),
                Session.recording_released_at.is_not(None),
            )
        ):
            _schedule(record)
    return []
