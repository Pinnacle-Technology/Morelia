"""Track released experiments until every required recording is usable."""

from __future__ import annotations

from collections import Counter, defaultdict
from pathlib import Path
from typing import NamedTuple

from sqlalchemy.dialects.sqlite import insert

from app.database import db, transaction
from app.domain.enums import RuntimeOwnershipState
from app.domain.errors import CommandInFlight, SessionNotFound
from app.models.operation import Operation
from app.models.output_file import OutputFile
from app.models.runtime_ownership import RuntimeOwnership
from app.models.session import Session
from app.models.session_finalization import RecordingAdmission
from app.repositories.sessions import session_device_flows

FILE_TYPES = frozenset({"pvfs", "edf", "csv"})


def _file_version(stat) -> tuple:
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)


def artifact_is_current(row: OutputFile, components: list[dict] | None = None) -> bool:
    """Check that the published file still has the version verified by the worker."""
    try:
        if not row.verification_sha256:
            return False
        files = (row.finalization_details or {}).get("files")
        if files is not None:
            represented = [output_id for entry in files for output_id in entry["output_ids"]]
            if not represented or len(set(represented)) != len(represented):
                return False
            if components is not None and set(represented) != {c["output_id"] for c in components}:
                return False
            return all(
                item.get("sha256") and tuple(item.get("artifact_version", []))
                == _file_version(Path(item["path"]).stat()) for item in files
            )
        version = _file_version(Path(row.canonical_path).stat())
        # The bounded finalizer hashes bytes; status only checks its immutable file version.
        expected = (row.finalization_details or {}).get("artifact_version")
        return bool(expected and tuple(expected) == version)
    except (AttributeError, KeyError, OSError, TypeError, ValueError):
        return False


def lock_admission() -> None:
    """Serialize Stop enrollment and new-run reservation in the caller's transaction."""
    db.session.execute(insert(RecordingAdmission).values(id=1).on_conflict_do_nothing())
    db.session.execute(db.update(RecordingAdmission).where(RecordingAdmission.id == 1).values(id=1))


def _configured_sinks(session: Session) -> list[dict]:
    result = []
    for flow_index, flow in enumerate(session_device_flows(session)):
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


def released_sessions():
    """Select sessions with accepted device teardown evidence, independent of file state."""
    launched = db.select(RuntimeOwnership.id).where(
        RuntimeOwnership.session_id == Session.id,
        db.or_(
            db.func.json_type(RuntimeOwnership.details, "$.host_launch_failed").is_distinct_from("true"),
            RuntimeOwnership.pid.is_not(None),
            RuntimeOwnership.watchdog_id != "",
            RuntimeOwnership.watchdog_pid.is_not(None),
            RuntimeOwnership.state.not_in((RuntimeOwnershipState.STARTING, RuntimeOwnershipState.STOPPED)),
        ),
    ).correlate(Session).exists()
    return db.select(Session.id).select_from(Session).join(
        Operation, Operation.operation_id == Session.completion_operation_id,
    ).where(
        Session.recording_released_at.is_not(None),
        Operation.command == "stop",
        Operation.session_id == Session.id,
        db.or_(db.func.coalesce(Session.dataflow_id, "") == "", Operation.dataflow_id == Session.dataflow_id),
        db.func.json_type(Operation.details, "$.teardown_confirmed") == "true",
        db.or_(db.func.json_type(Operation.details, "$.non_launch_confirmed").is_distinct_from("true"), ~launched),
    )


def _accepted_release_operation(session: Session) -> Operation | None:
    return db.session.scalar(
        released_sessions().where(Session.id == session.id).with_only_columns(Operation)
        .execution_options(populate_existing=True)
    )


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
        if actual or inventory:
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


def _published_catalog_files(head: OutputFile, inventory: dict) -> dict:
    details = head.finalization_details or {}
    if (
        head.sink_type != "pvfs" or not isinstance(details, dict)
        or details.get("validation_scope") != "catalog"
        or not isinstance(details.get("components"), list)
        or not isinstance(details.get("files"), list)
    ):
        return {}
    components = {
        entry["output_id"]: entry for entry in details["components"]
        if isinstance(entry, dict) and isinstance(entry.get("output_id"), str)
    }
    sources = {
        entry["output_id"]: entry["path"] for entry in inventory.get("components") or []
        if isinstance(entry, dict) and isinstance(entry.get("output_id"), str)
        and isinstance(entry.get("path"), str)
    }
    previous = {}
    legacy_directory = Path(head.path).parent / f".final-{head.finalization_id}"
    for entry in details["files"]:
        if not isinstance(entry, dict):
            continue
        ids = entry.get("output_ids", [])
        if (
            not isinstance(ids, list) or len(ids) != 1 or not isinstance(ids[0], str)
            or ids[0] not in components or ids[0] not in sources
        ):
            continue
        output_id = ids[0]
        component = components[output_id]
        path = entry.get("path")
        if not isinstance(path, str) or not path or not isinstance(entry.get("sha256"), str):
            continue
        original = Path(path) == Path(sources[output_id]).absolute()
        if not original and Path(path).parent == legacy_directory:
            continue
        if not original and component.get("verified_path") != path:
            continue
        previous[output_id] = {
            "path": path,
            "sha256": entry["sha256"],
            "original": original or component.get("status") == "catalog_present",
            "component": component,
            "output_warnings": details.get("warnings", []),
        }
    return previous


def _catalog_metadata_changed(head: OutputFile, inventory: dict) -> bool:
    if head.sink_type != "pvfs" or head.artifact_state != "merged":
        return False
    previous = _published_catalog_files(head, inventory)
    if (
        not previous or len(previous) != len(inventory["components"])
        or len(previous) != len(head.finalization_details["files"])
    ):
        return False
    changed = False
    try:
        for entry in head.finalization_details["files"]:
            version = entry.get("artifact_version") or []
            current = _file_version(Path(entry["path"]).stat())
            if not isinstance(version, list) or len(version) != 4 or current[2] != version[2]:
                return False
            changed |= current != tuple(version)
    except (OSError, ValueError):
        return False
    return changed


def _legacy_publication_paths(head: OutputFile) -> list[Path]:
    if head.sink_type != "pvfs" or not head.finalization_id:
        return []
    details = head.finalization_details or {}
    if not isinstance(details, dict):
        return []
    directory = Path(head.path).parent / f".final-{head.finalization_id}"
    files = details.get("files")
    if not files:
        if head.canonical_path and Path(head.canonical_path) == directory / "recording.pvfs":
            return [Path(head.canonical_path)]
        return []
    if not isinstance(files, list):
        return []
    paths = [
        Path(entry["path"]) for entry in files
        if isinstance(entry, dict) and isinstance(entry.get("path"), str)
    ]
    return paths if any(path.parent == directory for path in paths) else []


def _valid_sha256(value) -> bool:
    return (
        isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)
    )


def _legacy_original_proof(head: OutputFile, inventory: dict) -> dict:
    sources = inventory.get("components") or []
    details = head.finalization_details
    receipts = details.get("components")
    if not sources or not isinstance(receipts, list) or len(receipts) != len(sources):
        return {}
    files = details.get("files")
    canonical = not files
    if canonical:
        if len(sources) != 1:
            return {}
        files = [{"output_ids": [head.output_id], "sha256": head.verification_sha256}]
    elif details.get("validation_scope") != "catalog" or len(files) != len(sources):
        return {}
    directory = Path(head.path).parent / f".final-{head.finalization_id}"
    previous = {}
    for source, receipt, entry in zip(sources, receipts, files, strict=True):
        if not all(isinstance(row, dict) for row in (source, receipt, entry)):
            return {}
        output_id = source.get("output_id")
        digest = receipt.get("source_sha256")
        if (
            not isinstance(output_id, str) or not isinstance(source.get("path"), str)
            or receipt.get("output_id") != output_id or entry.get("output_ids") != [output_id]
            or not _valid_sha256(digest) or not _valid_sha256(entry.get("sha256"))
            or entry["sha256"] != receipt.get("verified_sha256")
        ):
            return {}
        if canonical:
            if receipt.get("status") != "no_repair_needed" or digest != head.verification_sha256:
                return {}
        else:
            expected = directory / f"segment-{source.get('segment_index')}.pvfs"
            if (
                not isinstance(entry.get("path"), str) or Path(entry["path"]) != expected
                or receipt.get("status") not in {"catalog_present", "catalog_attached"}
                or (receipt["status"] == "catalog_present" and digest != entry["sha256"])
            ):
                return {}
        for group in (details.get("warnings", []), receipt.get("warnings", [])):
            if not isinstance(group, list) or any(not isinstance(w, str) for w in group):
                return {}
        previous[output_id] = {
            "path": source["path"], "sha256": digest, "original": True,
            "component": receipt, "verify_source": True,
            "output_warnings": details.get("warnings", []),
        }
    return previous


def _needs_automatic_recheck(head: OutputFile, inventory: dict) -> bool:
    if head.artifact_state != "merged":
        return False
    old_paths = _legacy_publication_paths(head)
    if old_paths:
        try:
            return (
                any(not path.exists() for path in old_paths)
                and bool(_legacy_original_proof(head, inventory))
                and all(Path(c["path"]).is_file() for c in inventory["components"])
            )
        except (OSError, ValueError):
            return False
    return _catalog_metadata_changed(head, inventory)


def _queue_recheck(head: OutputFile, inventory: dict, *, automatic: bool = False) -> None:
    details = dict(head.finalization_details or {})
    if head.artifact_state == "merged":
        if _legacy_publication_paths(head):
            previous = _legacy_original_proof(head, inventory)
            if not previous:
                return
        else:
            previous = _published_catalog_files(head, inventory)
        if previous:
            details["previous_catalog_files"] = previous
    details["manual_retry_after_token"] = head.finalizer_fence_token or 0
    if details.get("previous_catalog_files"):
        details["verify_published_only"] = automatic
    db.session.execute(
        db.update(OutputFile)
        .where(
            OutputFile.id == head.id,
            OutputFile.artifact_state == head.artifact_state,
            OutputFile.finalizer_fence_token == head.finalizer_fence_token,
        )
        .values(
            artifact_state="merge_pending",
            finalization_phase="queued",
            finalization_details=details,
        )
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
        if head is None:
            continue
        if head.finalization_required:
            if _needs_automatic_recheck(head, item) and output_is_released(head.logical_sink_id):
                _queue_recheck(head, item, automatic=True)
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


class _OutputStatus(NamedTuple):
    phase: str
    problem: str | None = None
    retryable: bool = False


def _output_head(session_id: int, item: dict) -> OutputFile | None:
    logical = item.get("logical_sink_id")
    if not logical:
        return None
    return db.session.scalar(
        db.select(OutputFile).where(
            OutputFile.session_id == session_id, OutputFile.logical_sink_id == logical, OutputFile.segment_index == 0
        )
        .execution_options(populate_existing=True)
    )


def _output_status(row: OutputFile | None, item: dict) -> _OutputStatus:
    if item.get("problem"):
        if (
            not item.get("logical_sink_id") and not item.get("components")
            and item.get("sink_type") in FILE_TYPES and item.get("sink_id") and item.get("device_id")
        ):
            return _OutputStatus(
                "attention", f"Required {item['sink_type'].upper()} recording is missing. No output was registered."
            )
        return _OutputStatus("attention", item["problem"])
    if row is None or not output_is_released(row.logical_sink_id):
        return _OutputStatus("attention", "Recording inventory changed after device release")

    details = row.finalization_details or {}
    if row.artifact_state == "merged":
        if artifact_is_current(row, item["components"]):
            return _OutputStatus("ready")
        if _needs_automatic_recheck(row, item):
            return _OutputStatus("verifying")
        if _legacy_publication_paths(row) and not _legacy_original_proof(row, item):
            return _OutputStatus("attention", "The previously published recording is missing or changed. "
                                 "The saved component evidence cannot verify a replacement.")
        if row.verification_sha256 and (row.canonical_path or details.get("files")):
            problem = "The verified recording file is missing or its contents changed"
        else:
            problem = "Recording finalization is missing its publication evidence"
    elif row.artifact_state == "merge_blocked" or (row.artifact_state == "merge_failed" and not row.finalization_phase):
        error = details.get("error") or {}
        problem = error.get("message") if isinstance(error, dict) else str(error)
        problem = problem or "Recording finalization needs attention"
    else:
        return _OutputStatus(row.finalization_phase if row.finalization_phase in {
            "recovering", "merging", "verifying", "retry_wait",
        } else "queued")

    for component in item["components"]:
        try:
            if Path(component["path"]).is_file():
                continue
        except (OSError, ValueError, TypeError):
            pass
        return _OutputStatus("attention", f"{problem}. Restore the registered source file to retry: {component['path']}")
    return _OutputStatus("attention", problem, retryable=True)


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
    nicknames = {
        flow.get("device_id") or flow.get("source_id"): flow["nickname"]
        for flow in session_device_flows(record)
        if (flow.get("device_id") or flow.get("source_id")) and flow.get("nickname")
    }
    nickname_counts = Counter(nicknames.values())
    for item in record.recording_inventory or []:
        logical = item.get("logical_sink_id")
        device_id = item.get("device_id")
        identity = {"logical_sink_id": logical, "device_id": device_id}
        nickname = nicknames.get(device_id)
        if nickname and nickname_counts[nickname] == 1:
            identity["device_label"] = nickname
        row = _output_head(record.id, item)
        status = _output_status(row, item)
        phase, problem = status.phase, status.problem
        ready = phase == "ready"
        details = (row.finalization_details or {}) if row else {}
        if problem:
            blockers.append(_issue("recording_not_ready", problem, **identity))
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
            {**identity, **w} if isinstance(w, dict) else _issue("recording_warning", str(w), **identity)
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
                        **identity,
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
                "retryable": status.retryable,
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
        "retryable": any(out["retryable"] for out in outputs),
        "start_blocked": not release_confirmed,
    }


def require_start_allowed(session_id: int) -> None:
    """Reserve Start once every enrolled Stop has confirmed hardware release."""
    lock_admission()
    pending = db.session.execute(
        db.select(Session.id, Session.completion_id, Session.recording_released_at)
        .where(Session.completion_id.is_not(None), Session.id.not_in(released_sessions()))
        .limit(1)
    ).first()
    if pending:
        raise CommandInFlight(
            session_id,
            code="recording_finalization_pending",
            details={
                "blocking_session_id": pending.id,
                "completion_id": pending.completion_id,
                "phase": "stopping" if pending.recording_released_at is None else "attention",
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
            head = _output_head(record.id, item)
            if head is not None and _output_status(head, item).retryable:
                _queue_recheck(head, item)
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
