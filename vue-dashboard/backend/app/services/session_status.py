"""Read-only session status aggregation — the fleet overview (6f) and the
one-shot detail snapshot (6g).

Pure business logic, no Flask imports. Both entry points fuse durable DB state
(session lifecycle, latest persisted report, operations/incidents/gaps history,
runtime ownership) with the *live* health the ``EventPoller`` owns in memory.

Health vs. phase — two different provenances:
  - ``health`` (``HealthState``) is a live property: it depends on plane→host
    reachability (``LinkStatus``), which only the poller can observe by probing.
    The caller passes it in as ``live_health`` (``dataflow_id -> HealthState``);
    when there is no live snapshot for a dataflow, health is ``None`` — we do not
    fabricate reachability from a stale persisted report.
  - ``phase`` (``RuntimePhase``) and the per-device stream states come from the
    newest ``backend_events`` row, so they stay meaningful with nothing live.

The ``suspect``-hidden rule: a ``suspect`` stream status is an in-window,
non-operator-facing state (architecture plan lines 75-77). ``health_state.derive``
already folds it into ``healthy``; ``detail`` re-applies the same fold when it
surfaces the *raw* per-device stream states, so the two views cannot disagree.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy.orm import defer

from app.config import get_config
from app.control.event_poller import telemetry_freshness
from app.database import db
from app.domain.enums import HealthState, IncidentStatus, SessionStatus
from app.domain.errors import SessionNotFound
from app.domain.recovery_progress import normalize_recovery_progress
from app.models.backend_event import BackendEvent
from app.models.device_config import DeviceConfig
from app.models.device_registration import DeviceRegistration
from app.models.incident import Incident
from app.models.output_file import OutputFile
from app.models.runtime_ownership import RuntimeOwnership
from app.models.session import Session
from app.repositories.backend_events import BackendEventRepository
from app.repositories.incidents import IncidentRepository
from app.repositories.recovery_gaps import RecoveryGapRepository
from app.repositories.runtime_ownership import RuntimeOwnershipRepository
from app.repositories.sessions import SessionRepository, published_session_clause, session_device_flows
from app.services import escalation, operations, recovery_contract, session_completion
from app.services.incidents import requires_action_for_reason

# A session counts as "running" in the fleet tally when its lifecycle is ACTIVE
# (started, not yet ended). Lifecycle is the authority here — not liveness — so
# the count is stable even while the poller is catching up on health.
_RUNNING_STATUSES = frozenset({SessionStatus.ACTIVE})

# Cap the operation ledger surfaced in a detail snapshot so the payload stays
# bounded; newest first, so the cap drops only the oldest rows.
_OPERATIONS_LIMIT = 50

# An incident is still "open" for the sink-status axis while it is OPEN or
# ACKNOWLEDGED (ack is an annotation, not a resolution — see app.services.incidents).
_OPEN_INCIDENT_STATUSES = frozenset(
    {IncidentStatus.OPEN.value, IncidentStatus.ACKNOWLEDGED.value}
)

# Per-sink freshness markers — a SEPARATE axis from SinkHealth. ``current`` when
# the newest live report carried the sink; ``stale`` when only durable evidence
# (open incidents / output_files) exists; ``unknown`` when live sink state could
# not be loaded at all (failure-handling path).
_SINK_STATUS_CURRENT = "current"
_SINK_STATUS_STALE = "stale"
_SINK_STATUS_UNKNOWN = "unknown"

# Bounded, already-redacted per-sink diagnostic fields carried through from the
# report wire (SinkReport) — never secrets or raw samples.
_SINK_DIAGNOSTIC_FIELDS = ("failure_kind", "exception_type", "message", "last_success_seq")

_sessions = SessionRepository()
_events = BackendEventRepository()
_runtimes = RuntimeOwnershipRepository()
_incidents = IncidentRepository()
_gaps = RecoveryGapRepository()


def _health_value(
    session: Session,
    live_health: Mapping[str, HealthState] | None,
) -> str | None:
    """Live health for a session's dataflow, or None when nothing is live."""
    if not session.dataflow_id or not live_health:
        return None
    state = live_health.get(session.dataflow_id)
    return state.value if state is not None else None


def _phase_value(latest: BackendEvent | None) -> str | None:
    return latest.phase if latest is not None else None


def _nonnegative_seconds(value: object) -> float | None:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return None
    try:
        seconds = float(value)
    except (OverflowError, ValueError):
        return None
    return seconds if math.isfinite(seconds) and seconds >= 0 else None


def _latest_report(
    latest: BackendEvent | None,
    *,
    phase_report: BackendEvent | None = None,
    session_policy: object = None,
    controls_current: bool = False,
) -> dict[str, object] | None:
    """Shape live payload state while retaining host-owned phase metadata."""
    if latest is None:
        return None
    payload = latest.payload or {}
    raw_devices = payload.get("devices") or []
    diagnostics = payload.get("diagnostics")
    diagnostic_streams = diagnostics.get("streams") if isinstance(diagnostics, Mapping) else []
    diagnostic_by_device = {
        stream.get("device_id"): stream
        for stream in diagnostic_streams or []
        if isinstance(stream, Mapping) and stream.get("device_id") is not None
    }
    watchdog_block = diagnostics.get("watchdog") if isinstance(diagnostics, Mapping) else None
    raw_interval = (
        watchdog_block.get("report_interval_seconds")
        if isinstance(watchdog_block, Mapping)
        else None
    )
    interval_seconds = (
        float(raw_interval)
        if isinstance(raw_interval, (int, float))
        and not isinstance(raw_interval, bool)
        and raw_interval > 0
        else escalation.DEFAULT_REPORT_INTERVAL_SECONDS
    )
    devices = [
        _latest_report_device(
            device,
            diagnostic_by_device.get(device.get("device_id"), {}),
            interval_seconds=interval_seconds,
            session_policy=session_policy,
            controls_current=controls_current,
        )
        for device in raw_devices
        if isinstance(device, Mapping)
    ]
    return {
        "event_id": latest.id,
        "sequence": latest.sequence,
        "phase": latest.phase or (phase_report.phase if phase_report is not None else None),
        "comms": latest.comms or (phase_report.comms if phase_report is not None else None),
        "recovery_id": latest.recovery_id or (
            phase_report.recovery_id if phase_report is not None else None
        ),
        "received_at": latest.received_at,
        "devices": devices,
        "diagnostics": diagnostics,
    }


def _latest_report_device(
    device: Mapping[str, object],
    diagnostic: Mapping[str, object],
    *,
    interval_seconds: float,
    session_policy: object = None,
    controls_current: bool = False,
) -> dict[str, object | None]:
    """Project bounded watchdog recovery context onto one device row."""
    heartbeat = diagnostic.get("heartbeat")
    heartbeat = heartbeat if isinstance(heartbeat, Mapping) else {}
    source_read = diagnostic.get("source_read")
    source_read = source_read if isinstance(source_read, Mapping) else {}
    disconnect = diagnostic.get("disconnect")
    disconnect = disconnect if isinstance(disconnect, Mapping) else {}
    recovery = diagnostic.get("recovery")
    recovery = recovery if isinstance(recovery, Mapping) else {}
    worker = diagnostic.get("worker")
    worker = worker if isinstance(worker, Mapping) else {}
    worker_fault_raw = worker.get("fault")
    worker_fault_raw = worker_fault_raw if isinstance(worker_fault_raw, Mapping) else {}
    worker_fault = None
    if worker_fault_raw:
        worker_fault = {
            "sink_id": worker_fault_raw.get("sink_id"),
            "error_type": worker_fault_raw.get("error_type"),
            "reason": worker_fault_raw.get("reason"),
            "action": worker_fault_raw.get("action"),
            "worker_exitcode": worker_fault_raw.get("worker_exitcode"),
        }
    action = diagnostic.get("action")
    reason = (
        worker_fault_raw.get("reason")
        or diagnostic.get("initiating_failure_reason")
        or diagnostic.get("failure_reason")
        or heartbeat.get("reason")
        or source_read.get("message")
    )
    if diagnostic.get("initiating_failure_reason") in {"cleanup_failed", "port_release_timeout"}:
        reason = diagnostic["initiating_failure_reason"]
    stage = recovery.get("status")
    source_read_state = source_read.get("state")
    disconnect_elapsed_seconds = _nonnegative_seconds(disconnect.get("elapsed_sec"))
    disconnect_window_seconds = _nonnegative_seconds(
        disconnect.get("max_heartbeat_age_sec")
    )
    disconnect_remaining_seconds = _nonnegative_seconds(
        disconnect.get("remaining_sec")
    )
    if (
        disconnect_remaining_seconds is None
        and disconnect_elapsed_seconds is not None
        and disconnect_window_seconds is not None
    ):
        disconnect_remaining_seconds = max(
            0.0,
            disconnect_window_seconds - disconnect_elapsed_seconds,
        )
    recovery_view = recovery_contract.project(
        action=action,
        stage=stage,
        source_read_state=source_read_state,
        policy=recovery.get("policy") or session_policy,
        hardware_present=recovery.get("hardware_present"),
        controls_current=controls_current,
        failure_reason=diagnostic.get("initiating_failure_reason"),
    )
    pending = recovery_view["recovery_state"] in {
        "recovering",
        "waiting_for_hardware",
    }
    # The watchdog publishes its ACTUAL restart budget as {"current", "max"}
    # (Watchdog._recovery_attempt). This row previously reported
    # ``consecutive_nonhealthy_ticks`` under the name ``recovery_attempt``, which
    # is a duration proxy, not an attempt count — so "attempt 2 of 3" existed at
    # the source and was dropped one hop later. Both are surfaced now, under
    # names that say what they are.
    attempt = recovery.get("attempt")
    attempt = attempt if isinstance(attempt, Mapping) else {}
    nonhealthy_ticks = diagnostic.get("consecutive_nonhealthy_ticks")
    return {
        "device_id": device.get("device_id"),
        "stream_status": device.get("stream_status"),
        "action": action,
        "reason": reason,
        "worker_fault": worker_fault,
        # Source-level automatic reconnect happens before the watchdog needs to
        # take a stream action. Preserve that stage so the UI can show progress
        # instead of an empty recovery card during the reconnect window.
        "recovery_stage": stage or source_read_state,
        "recovery_progress": normalize_recovery_progress(recovery.get("progress")),
        "recovery_attempt": attempt.get("current"),
        "recovery_attempt_max": attempt.get("max"),
        "disconnect_elapsed_seconds": disconnect_elapsed_seconds,
        "disconnect_remaining_seconds": disconnect_remaining_seconds,
        "disconnect_window_seconds": disconnect_window_seconds,
        "nonhealthy_ticks": nonhealthy_ticks,
        # Seconds this device has been continuously non-healthy, so the frontend
        # never has to know the watchdog's cadence to render "down for 45s".
        "nonhealthy_seconds": escalation.nonhealthy_seconds(
            diagnostic, interval_seconds=interval_seconds
        ),
        "pending_recovery": pending,
        **recovery_view,
    }


def _active_runtime_view(runtimes: list[RuntimeOwnership]) -> dict[str, object | None]:
    """The newest runtime-ownership row for a session, in ANY state.

    Not filtered to "active" states like ``active_for_dataflow`` is — a
    stop-proof-missing session (UNCERTAIN) should still show its last-known
    identity. ``runtimes`` is already newest-first, so row 0 is current.
    """
    ownership = runtimes[0] if runtimes else None
    recovery = None
    if ownership is not None:
        raw_recovery = (ownership.details or {}).get("recovery")
        if isinstance(raw_recovery, Mapping):
            recovery = dict(raw_recovery)
            recovery["operator_message"] = (
                "Automatic recovery is retrying while hardware access remains blocked."
                if recovery.get("phase") == "retry_wait"
                else "Automatic runtime recovery is in progress."
            )
    return {
        "runtime_id": ownership.runtime_id if ownership is not None else None,
        "watchdog_id": ownership.watchdog_id if ownership is not None else None,
        "watchdog_state": (
            ownership.watchdog_state.value
            if ownership is not None and ownership.watchdog_state is not None
            else None
        ),
        "recovery": recovery,
    }


def _telemetry_view(session_id: int) -> dict[str, object | None]:
    """Freshness of the latest direct watchdog-process telemetry for a session.

    Same classification/thresholds the poller uses for its telemetry
    incidents (``app.control.event_poller.telemetry_freshness``), so this
    field and those incidents never disagree.
    """
    latest = _events.latest_direct_telemetry_for_session(session_id)
    config = get_config()
    return {
        "last_report_at": latest.received_at if latest is not None else None,
        "outbox_health": telemetry_freshness(
            latest,
            now=datetime.now(UTC),
            stale_after_seconds=config.WATCHDOG_TELEMETRY_STALE_AFTER_SECONDS,
            overflow_after_seconds=config.WATCHDOG_TELEMETRY_OVERFLOW_AFTER_SECONDS,
        ),
        "telemetry_diagnostics": (
            (latest.payload or {}).get("diagnostics") if latest is not None else None
        ),
    }


def _live_sinks(latest: BackendEvent | None) -> dict[tuple[object, object], Mapping]:
    """Per-sink live snapshots from the newest report, keyed by ``(source_id, sink_id)``.

    Per-sink state rides its own ``sinks`` key in the report payload, strictly
    separate from ``devices`` (source/stream health). A report predating the
    per-sink contract simply has no ``sinks`` key and yields no live snapshots.
    """
    if latest is None:
        return {}
    raw = (latest.payload or {}).get("sinks") or []
    live: dict[tuple[object, object], Mapping] = {}
    for sink in raw:
        if not isinstance(sink, Mapping):
            continue
        live[(sink.get("source_id"), sink.get("sink_id"))] = sink
    return live


def _open_sink_incidents(
    incidents: list[Incident],
) -> dict[tuple[object, object], list[Incident]]:
    """Group still-open per-sink incidents by ``(source_id, sink_id)``.

    A sink incident carries ``device_id`` = owning source AND a non-null
    ``sink_id`` (packet 21). Source incidents (``sink_id`` NULL) belong to the
    source axis and are excluded here, so a sink failure never reads as source
    failure and vice versa.
    """
    grouped: dict[tuple[object, object], list[Incident]] = {}
    for incident in incidents:
        if incident.sink_id is None:
            continue
        if incident.status not in _OPEN_INCIDENT_STATUSES:
            continue
        grouped.setdefault((incident.device_id, incident.sink_id), []).append(incident)
    return grouped


def _sink_outputs(
    session_id: int, completion_outputs: list[dict] | None = None,
) -> dict[tuple[object, object], dict[str, object]]:
    """Durable per-sink output evidence from ``output_files``, keyed by identity.

    Loss counters are monotonic, so the sink's durable loss is the max across all
    of its components/logical outputs. The current finalization/delivery
    disposition comes from the newest logical output's head component
    (``segment_index == 0``). Only rows carrying a ``sink_id`` participate; a
    query failure degrades to "no durable evidence" rather than breaking status.
    """
    try:
        rows = db.session.scalars(
            db.select(OutputFile)
            .where(
                OutputFile.session_id == session_id,
                OutputFile.sink_id.is_not(None),
            )
            .order_by(OutputFile.created_at.asc(), OutputFile.id.asc())
        ).all()
    except Exception:
        return {}

    if completion_outputs is None and any(row.finalization_required for row in rows):
        completion_outputs = (session_completion.describe(session_id) or {}).get("outputs", [])
    by_logical = {out["logical_sink_id"]: out for out in completion_outputs or []}
    by_sink: dict[tuple[object, object], list[OutputFile]] = {}
    for row in rows:
        by_sink.setdefault((row.device_id, row.sink_id), []).append(row)

    outputs: dict[tuple[object, object], dict[str, object]] = {}
    for identity, sink_rows in by_sink.items():
        newest = sink_rows[-1]  # rows ascending by created_at
        head = next(
            (
                r
                for r in sink_rows
                if r.logical_sink_id == newest.logical_sink_id and r.segment_index == 0
            ),
            newest,
        )
        components = sorted(
            (row for row in sink_rows if row.logical_sink_id == head.logical_sink_id),
            key=lambda row: row.segment_index,
        )
        head_path = Path(head.path)
        merged_path = head_path.with_name(
            f"{head_path.stem}.merged{head_path.suffix}"
        )
        canonical_path = None
        finalized_files = []
        finalization_phase = head.finalization_phase
        validation_scope = (head.finalization_details or {}).get("validation_scope")
        if head.finalization_required:
            output = by_logical.get(head.logical_sink_id)
            if output:
                canonical_path = output["canonical_path"]
                finalized_files = output["files"]
                finalization_phase = output["phase"]
                validation_scope = output["validation_scope"]
            elif head.artifact_state in {"merged", "merge_blocked"}:
                finalization_phase = "attention"
        elif head.artifact_state == "merged" and head.final_output_id:
            canonical_path = str(merged_path)
        elif len(components) == 1 and head.artifact_state == "not_required":
            canonical_path = head.path
        outputs[identity] = {
            "logical_sink_id": head.logical_sink_id,
            "sink_type": head.sink_type,
            "artifact_state": head.artifact_state,
            "delivery_state": newest.delivery_state,
            "base_path": head.path,
            "canonical_path": canonical_path,
            "files": finalized_files,
            "validation_scope": validation_scope,
            "pvfs_finalization_mode": (head.finalization_details or {}).get("pvfs_finalization_mode"),
            "final_output_id": head.final_output_id,
            "finalized_at": head.finalized_at,
            "finalization_attempts": head.finalizer_fence_token or 0,
            "verified": finalization_phase == "ready" if head.finalization_required else bool(
                (canonical_path or finalized_files) and head.final_output_id
            ),
            "finalization_phase": finalization_phase,
            "finalization_details": head.finalization_details,
            "component_count": len(components),
            "recovery_count": max(len(components) - 1, 0),
            "captured_samples": sum(row.row_offset or 0 for row in components),
            "captured_bytes": sum(row.byte_offset or 0 for row in components),
            "sample_loss": max((r.sample_loss or 0) for r in components),
            "byte_loss": max((r.byte_loss or 0) for r in components),
            "components": [
                {
                    "output_id": row.output_id,
                    "segment_index": row.segment_index,
                    "path": row.path,
                    "acquisition_state": row.acquisition_state,
                    "termination_reason": row.termination_reason,
                    "captured_samples": row.row_offset or 0,
                    "captured_bytes": row.byte_offset or 0,
                }
                for row in components
            ],
        }
    return outputs


def _sink_diagnostics(snapshot: Mapping) -> dict[str, object] | None:
    """Bounded, pre-redacted diagnostic fields from one live sink snapshot."""
    diagnostics = {
        name: snapshot[name]
        for name in _SINK_DIAGNOSTIC_FIELDS
        if snapshot.get(name) is not None
    }
    return diagnostics or None


def _sink_entry_from_snapshot(
    source_id: object,
    sink_id: object,
    snapshot: Mapping,
    last_update: object,
) -> dict[str, object]:
    """A ``current`` per-sink entry built from its live report snapshot."""
    return {
        "source_id": source_id,
        "sink_id": sink_id,
        "sink_class": snapshot.get("sink_class"),
        "status": _SINK_STATUS_CURRENT,
        "last_update": last_update,
        "health": snapshot.get("health"),
        "delivery": snapshot.get("delivery"),
        "finalization": snapshot.get("finalization"),
        "component": snapshot.get("component"),
        "buffered_samples": snapshot.get("buffered_samples"),
        "buffered_bytes": snapshot.get("buffered_bytes"),
        "sample_loss": snapshot.get("sample_loss"),
        "byte_loss": snapshot.get("byte_loss"),
        "sink_sequence": snapshot.get("sequence"),
        "diagnostics": _sink_diagnostics(snapshot),
    }


def _sink_entry_without_live(
    source_id: object,
    sink_id: object,
    status: str,
) -> dict[str, object]:
    """A per-sink entry with no live snapshot (``stale`` or ``unknown``).

    Live runtime axes are None (not fabricated); durable evidence (open
    incidents / output_files) is attached by the caller.
    """
    return {
        "source_id": source_id,
        "sink_id": sink_id,
        "sink_class": None,
        "status": status,
        "last_update": None,
        "health": None,
        "delivery": None,
        "finalization": None,
        "component": None,
        "buffered_samples": None,
        "buffered_bytes": None,
        "sample_loss": None,
        "byte_loss": None,
        "sink_sequence": None,
        "diagnostics": None,
    }


def _sink_status_view(
    session_id: int,
    latest: BackendEvent | None,
    incidents: list[Incident],
    completion_outputs: list[dict],
) -> list[dict[str, object]]:
    """Per-sink status, keyed by ``(source_id, sink_id)`` — separate from source health.

    Fuses three provenances kept apart: the newest report's live per-sink
    snapshot (health/delivery/buffer/loss/component/finalization), still-open
    per-sink incidents, and durable ``output_files`` finalization/delivery/loss.
    A sink present in the live report is ``current``; one known only from durable
    evidence is ``stale``; a sink whose live snapshot cannot be parsed degrades
    to ``unknown`` — never fabricated as healthy. Source status is untouched:
    this axis is never folded back into ``health``/``phase``.
    """
    live = _live_sinks(latest)
    open_incidents = _open_sink_incidents(incidents)
    outputs = _sink_outputs(session_id, completion_outputs)

    last_update = latest.received_at if latest is not None else None
    identities = set(live) | set(open_incidents) | set(outputs)

    entries: list[dict[str, object]] = []
    for identity in identities:
        source_id, sink_id = identity
        snapshot = live.get(identity)
        if snapshot is not None:
            try:
                entry = _sink_entry_from_snapshot(
                    source_id, sink_id, snapshot, last_update
                )
            except Exception:
                # Failure handling: a malformed live snapshot yields a
                # sink-addressed unknown status rather than breaking the rest.
                entry = _sink_entry_without_live(
                    source_id, sink_id, _SINK_STATUS_UNKNOWN
                )
        else:
            entry = _sink_entry_without_live(source_id, sink_id, _SINK_STATUS_STALE)
        entry["open_incidents"] = open_incidents.get(identity, [])
        entry["output"] = outputs.get(identity)
        entries.append(entry)

    # Stable ordering so the response fixture can be frozen for downstream
    # CLI/Vue/release tests.
    entries.sort(key=lambda e: (str(e["source_id"] or ""), str(e["sink_id"] or "")))
    return entries


def catalog(*, live_health: Mapping[str, HealthState] | None = None) -> list[dict]:
    """Load the dashboard rows and the recording details needed for blocked starts."""
    phase = (
        _events.latest_phase_report_query(Session.id)
        .with_only_columns(BackendEvent.phase).correlate(Session).scalar_subquery()
    )
    query = (
        db.select(Session, phase, Session.id.in_(session_completion.released_sessions()))
        .options(defer(Session.source_template_snapshot), defer(Session.recording_inventory))
        .where(published_session_clause())
        .order_by(Session.id)
    )
    attention = {}
    for incident in db.session.execute(
        db.select(Incident.session_id, Incident.reason, Incident.opened_at)
        .where(Incident.status.in_(_OPEN_INCIDENT_STATUSES))
        .order_by(Incident.opened_at.desc(), Incident.id.desc())
    ):
        if requires_action_for_reason(incident.reason):
            attention.setdefault(incident.session_id, incident)

    rows = []
    for session, latest_phase, released in db.session.execute(query):
        incident = attention.get(session.id)
        rows.append({
            "session": session,
            "health": _health_value(session, live_health),
            "phase": latest_phase,
            "attention_reason": incident.reason if incident else None,
            "attention_since": incident.opened_at if incident else None,
            "release_confirmed": released,
            "blocking_completion": (
                session_completion.describe_session(session) if session.completion_id and not released else None
            ),
        })
    return rows


def fleet_overview(
    *,
    live_health: Mapping[str, HealthState] | None = None,
) -> dict[str, object]:
    """Fleet-wide overview: running tally + per-session lifecycle/health/phase (6f)."""
    sessions = _sessions.public_all()
    rows: list[dict[str, object]] = []
    running = 0
    for session in sessions:
        if session.status in _RUNNING_STATUSES:
            running += 1
        latest = _events.latest_report_for_session(session.id)
        actionable_incident = next(
            (
                incident
                for incident in _incidents.list_unresolved_for_session(session.id)
                if requires_action_for_reason(incident.reason)
            ),
            None,
        )
        rows.append(
            {
                "id": session.id,
                "name": session.name,
                "status": session.status,
                "phase": _phase_value(latest),
                "health": _health_value(session, live_health),
                "completion": session_completion.describe(session.id),
                "attention_reason": (
                    actionable_incident.reason if actionable_incident is not None else None
                ),
                "attention_since": (
                    actionable_incident.opened_at if actionable_incident is not None else None
                ),
            }
        )
    return {
        "running_count": running,
        "total_count": len(sessions),
        "sessions": rows,
    }


def _assigned_devices(session: Session) -> list[dict]:
    flows = session_device_flows(session)
    config_ids = {flow["device_config_id"] for flow in flows if flow.get("device_config_id") is not None}
    config_identities = {}
    if config_ids:
        configs = db.select(DeviceConfig.id, DeviceConfig.device_type, DeviceConfig.hardware_id)
        config_identities = {
            row.id: (row.device_type, row.hardware_id)
            for row in db.session.execute(configs.where(DeviceConfig.id.in_(config_ids)))
        }

    identities = []
    for flow in flows:
        device_type = flow.get("device_type") or (flow.get("device_id") or "").partition(":")[0]
        identity = config_identities.get(flow.get("device_config_id"), (device_type, flow.get("hardware_id")))
        identities.append(identity)

    hardware_ids = {hardware_id for _, hardware_id in identities if hardware_id}
    nicknames = {}
    if hardware_ids:
        registrations = db.select(DeviceRegistration).where(DeviceRegistration.hardware_id.in_(hardware_ids))
        nicknames = {(row.device_type, row.hardware_id): row.nickname for row in db.session.scalars(registrations)}
    return [
        {"hardware_id": hardware_id, "registered_nickname": nicknames.get((device_type, hardware_id))}
        for device_type, hardware_id in identities
    ]


def detail(
    session_id: int,
    *,
    live_health: Mapping[str, HealthState] | None = None,
) -> dict[str, object]:
    """One-shot detail snapshot for a session (6g).

    Aggregate join across the session row, its runtime ownership records, the
    latest persisted stream report (suspect folded away), the operation ledger,
    and the incident/recovery-gap history.

    Raises SessionNotFound when no session has that id.
    """
    session = _sessions.get(session_id)
    if session is None:
        raise SessionNotFound(session_id)

    phase_report = _events.latest_report_for_session(session_id)
    latest = _events.latest_runtime_report_for_session(session_id)
    telemetry = _telemetry_view(session_id)
    latest_direct = _events.latest_direct_telemetry_for_session(session_id)
    active_runtime = (
        _runtimes.active_for_dataflow(session.dataflow_id)
        if session.dataflow_id
        else None
    )
    controls_current = bool(
        telemetry["outbox_health"] == "current"
        and active_runtime is not None
        and latest_direct is not None
        and latest_direct.runtime_id == active_runtime.runtime_id
        and latest_direct.watchdog_id == active_runtime.watchdog_id
        and active_runtime.watchdog_state is not None
        and active_runtime.watchdog_state.value == "running"
        and active_runtime.watchdog_control_port is not None
    )
    runtimes = _runtimes.list_for_session(session_id)
    incidents = _incidents.list_for_session(session_id)
    completion = session_completion.describe(session_id)
    try:
        sinks = _sink_status_view(session_id, latest, incidents, (completion or {}).get("outputs", []))
    except Exception:
        # Failure handling: never let per-sink aggregation break the rest of
        # the session response.
        sinks = []
    return {
        "session": session,
        "completion": completion,
        "assigned_devices": _assigned_devices(session),
        "health": _health_value(session, live_health),
        "phase": _phase_value(phase_report),
        "latest_report": _latest_report(
            latest,
            phase_report=phase_report,
            session_policy=session.policy,
            controls_current=controls_current,
        ),
        "runtimes": runtimes,
        "operations": operations.list_for_session(session_id, limit=_OPERATIONS_LIMIT),
        "incidents": incidents,
        "gaps": _gaps.list_for_session(session_id),
        "sinks": sinks,
        **_active_runtime_view(runtimes),
        **telemetry,
    }
