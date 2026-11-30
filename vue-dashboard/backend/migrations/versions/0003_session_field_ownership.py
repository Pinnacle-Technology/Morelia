"""Keep session, runtime, operation, and recording facts with their owners."""

from datetime import UTC, datetime

import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

NEW_COLUMNS = (
    ("completion_id", sa.String(64)),
    ("completion_operation_id", sa.String(64)),
    ("recording_released_at", sa.DateTime(timezone=True)),
    ("expected_recordings", sa.JSON(none_as_null=True)),
    ("recording_inventory", sa.JSON(none_as_null=True)),
)
OLD_COLUMNS = (
    ("runtime_port", sa.Integer()),
    ("runtime_token", sa.String(128)),
    ("watchdog_id", sa.String(64)),
    ("command_id", sa.String(64)),
)
TERMINAL_PHASES = {"merged": "ready", "merge_blocked": "attention"}
UNRESOLVED_STATES = {"starting", "running", "adopted", "recovering", "stopping", "uncertain"}
FILE_TYPES = {"pvfs", "edf", "csv"}


def _conflict(identity, reason):
    raise ValueError(f"Migration 0003 conflict for {identity}: {reason}; reconcile before retrying")


def _object(value, identity):
    if value is None:
        return {}
    if not isinstance(value, dict):
        _conflict(identity, "expected a JSON object")
    return dict(value)


def _instant(value, identity):
    if value is None:
        return None
    try:
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value)
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    except (TypeError, ValueError):
        _conflict(identity, "invalid timestamp")


def _same_time(left, right, identity):
    if (
        left is not None
        and right is not None
        and _instant(left, identity) != _instant(right, identity)
    ):
        _conflict(identity, "timestamp copies disagree")
    return _instant(left if left is not None else right, identity)


def _tables(connection, *names):
    metadata = sa.MetaData()
    return {name: sa.Table(name, metadata, autoload_with=connection) for name in names}


def _rows(connection, table):
    return list(connection.execute(sa.select(table)).mappings())


def _sqlite_transaction(connection):
    if connection.dialect.name != "sqlite":
        return
    version = tuple(
        map(int, connection.exec_driver_sql("SELECT sqlite_version()").scalar().split("."))
    )
    if version < (3, 35, 0):
        raise RuntimeError("Migration 0003 requires SQLite 3.35 or newer for safe column removal")
    if connection.exec_driver_sql("PRAGMA foreign_key_check").first() is not None:
        raise ValueError("Migration 0003 requires existing foreign-key violations to be repaired")
    # Native DROP COLUMN leaves child rows intact; a table rebuild can cascade-delete them.
    if not connection.connection.driver_connection.in_transaction:
        connection.exec_driver_sql("BEGIN")


def _schedule(row):
    identity = f"session {row['id']}"
    schedule = _object(row["schedule"], identity)
    planned = _same_time(row["scheduled_for"], schedule.pop("start_at", None), identity)
    column = _object(row["cancellation_details"], identity)
    nested = _object(schedule.pop("cancellation", None), identity)
    cancelled = _same_time(row["cancelled_at"], column.pop("cancelled_at", None), identity)
    cancelled = _same_time(cancelled, nested.pop("cancelled_at", None), identity)
    if column and nested and column != nested:
        _conflict(identity, "cancellation copies disagree")
    return {
        "schedule": schedule if row["schedule"] is not None else None,
        "scheduled_for": planned,
        "cancellation_details": column or nested or None,
        "cancelled_at": cancelled,
    }


def _current_owner(owners):
    unresolved = [owner for owner in owners if str(owner["state"]).lower() in UNRESOLVED_STATES]
    return max(
        unresolved,
        key=lambda item: (
            item["started_at"] is not None,
            _instant(item["started_at"], f"runtime {item['runtime_id']}")
            or datetime.min.replace(tzinfo=UTC),
            item["id"],
        ),
        default=None,
    )


def _runtime(row, owners, operations):
    identity = f"session {row['id']}"
    own = [owner for owner in owners if owner["session_id"] == row["id"]]
    matching_run = [owner for owner in own if owner["dataflow_id"] == row["dataflow_id"]]
    current = _current_owner(matching_run)
    if row["runtime_port"] is not None or row["runtime_token"] is not None:
        if current is None:
            _conflict(identity, "legacy runtime endpoint has no durable owner")
        for old, new in (("runtime_port", "port"), ("runtime_token", "token")):
            if row[old] is not None and row[old] != current[new]:
                _conflict(identity, f"{old} differs from the durable runtime owner")
    commands = [item for item in operations if item["session_id"] == row["id"]]
    if row["command_id"] and not any(item["command_id"] == row["command_id"] for item in commands):
        _conflict(identity, "command identity has no durable operation")
    if row["watchdog_id"]:
        recorded = any(owner["watchdog_id"] == row["watchdog_id"] for owner in own)
        placeholder = any(
            item["command"] == "start" and item["watchdog_id"] == row["watchdog_id"]
            for item in commands
        )
        if not recorded and not placeholder:
            _conflict(identity, "watchdog identity has no owner or recorded Start intent")


def _inventory(row, owners, outputs):
    identity = f"completion {row['id']} / session {row['session_id']}"
    if not row["release_confirmed"]:
        return
    actual = [
        output["output_id"]
        for output in outputs
        if output["session_id"] == row["session_id"] and output["sink_type"] in FILE_TYPES
    ]
    if row["non_launch_confirmed"]:
        own = [owner for owner in owners if owner["session_id"] == row["session_id"]]
        launched = any(
            _object(owner["details"], identity).get("host_launch_failed") is not True
            or owner["pid"] is not None
            or owner["watchdog_id"]
            or owner["watchdog_pid"] is not None
            or str(owner["state"]).lower() not in {"starting", "stopped"}
            for owner in own
        )
        if actual or row["inventory"] or launched:
            _conflict(
                identity, "non-launch evidence conflicts with recorded outputs or launched runtime"
            )
        return
    represented, frozen = set(), []
    for item in row["inventory"]:
        item = _object(item, identity)
        represented.add((item.get("device_id"), item.get("sink_id"), item.get("sink_type")))
        components = item.get("components", [])
        if not isinstance(components, list):
            _conflict(identity, "frozen components must be a list")
        for component in components:
            output_id = _object(component, identity).get("output_id")
            if not isinstance(output_id, str) or not output_id:
                _conflict(identity, "frozen component has no output identity")
            frozen.append(output_id)
    for expected in row["expected_sinks"]:
        expected = _object(expected, identity)
        sink = (expected.get("device_id"), expected.get("sink_id"), expected.get("sink_type"))
        if sink not in represented:
            _conflict(identity, "required recording disappeared from the frozen inventory")
    if sorted(actual) != sorted(frozen):
        _conflict(identity, "recording components differ from the frozen inventory")


def _completion(row, session, operation, owners, outputs):
    identity = f"completion {row['id']} / session {row['session_id']}"
    if (
        operation is None
        or operation["session_id"] != row["session_id"]
        or operation["command"] != "stop"
    ):
        _conflict(identity, "accepted Stop operation is missing or belongs to another session")
    if row["dataflow_id"] is not None and row["dataflow_id"] != session["dataflow_id"]:
        _conflict(identity, "recording belongs to a different run")
    if session["dataflow_id"] is not None and operation["dataflow_id"] != session["dataflow_id"]:
        _conflict(identity, "accepted Stop operation belongs to a different run")
    details = _object(operation["details"], identity)
    released = bool(row["release_confirmed"])
    if released != (row["released_at"] is not None) or released != bool(row["inventory_frozen"]):
        _conflict(identity, "release timestamp and inventory flags disagree")
    if released and details.get("teardown_confirmed") is not True:
        _conflict(identity, "released recording has no accepted teardown evidence")
    if bool(row["non_launch_confirmed"]) != (details.get("non_launch_confirmed") is True):
        _conflict(identity, "non-launch evidence disagrees")
    if not isinstance(row["expected_sinks"], list) or not isinstance(row["inventory"], list):
        _conflict(identity, "recording requirements and inventory must be lists")
    if (not released or row["non_launch_confirmed"]) and row["inventory"]:
        _conflict(identity, "unexpected components in an unfrozen or non-launched recording")
    _inventory(row, owners, outputs)
    warnings = details.get("recording_warnings", [])
    if not isinstance(warnings, list) or not isinstance(row["warnings"], list):
        _conflict(identity, "recording warnings must be lists")
    warnings = list(warnings)
    for warning in row["warnings"]:
        if warning not in warnings:
            warnings.append(warning)
    requested = _same_time(
        details.get("recording_completion_requested_at"), row["created_at"], identity
    )
    details["recording_completion_requested_at"] = requested.isoformat()
    if warnings:
        details["recording_warnings"] = warnings
    return {
        "completion_id": row["id"],
        "completion_operation_id": row["stop_operation_id"],
        "recording_released_at": row["released_at"],
        "expected_recordings": row["expected_sinks"],
        "recording_inventory": row["inventory"] if released else None,
    }, details


def _output(row):
    identity = f"output {row['output_id']}"
    details = _object(row["finalization_details"], identity)
    copied = details.pop("verification_sha256", None)
    digest = row["verification_sha256"]
    if copied is not None and digest is not None and copied != digest:
        _conflict(identity, "verification hashes disagree")
    phase = row["finalization_phase"]
    terminal = TERMINAL_PHASES.get(row["artifact_state"])
    if phase == "ready" and terminal != "ready":
        _conflict(identity, "ready phase disagrees with artifact state")
    if (
        row["finalization_required"]
        and terminal == "ready"
        and (phase not in (None, "ready") or not row["canonical_path"] or not (digest or copied))
    ):
        _conflict(identity, "published artifact lacks consistent verification evidence")
    return {
        "finalization_details": details if row["finalization_details"] is not None else None,
        "verification_sha256": digest or copied,
        "finalization_phase": None if terminal else phase,
    }


def upgrade():
    connection = op.get_bind()
    _sqlite_transaction(connection)
    tables = _tables(
        connection,
        "sessions",
        "runtime_ownerships",
        "operations",
        "session_finalizations",
        "output_files",
    )
    sessions = _rows(connection, tables["sessions"])
    operations = _rows(connection, tables["operations"])
    owners = _rows(connection, tables["runtime_ownerships"])
    outputs = _rows(connection, tables["output_files"])
    session_updates, operation_updates = {}, {}
    for session in sessions:
        _runtime(session, owners, operations)
        session_updates[session["id"]] = _schedule(session)
    sessions_by_id = {row["id"]: row for row in sessions}
    operations_by_id = {row["operation_id"]: row for row in operations}
    for row in _rows(connection, tables["session_finalizations"]):
        if row["session_id"] not in sessions_by_id:
            _conflict(f"completion {row['id']}", "session is missing")
        update, details = _completion(
            row,
            sessions_by_id[row["session_id"]],
            operations_by_id.get(row["stop_operation_id"]),
            owners,
            outputs,
        )
        session_updates[row["session_id"]].update(update)
        operation_updates[row["stop_operation_id"]] = details
    output_updates = [(row["id"], _output(row)) for row in outputs]
    # Validate every record before changing schema or data.
    for name, kind in NEW_COLUMNS:
        op.add_column("sessions", sa.Column(name, kind, nullable=True))
    op.create_index("ix_sessions_completion_id", "sessions", ["completion_id"], unique=True)
    sessions_table = _tables(connection, "sessions")["sessions"]
    sessions_table.c.recording_inventory.type = sa.JSON(none_as_null=True)
    sessions_table.c.expected_recordings.type = sa.JSON(none_as_null=True)
    for identity, values in session_updates.items():
        connection.execute(
            sessions_table.update().where(sessions_table.c.id == identity).values(**values)
        )
    operations_table = tables["operations"]
    for identity, details in operation_updates.items():
        connection.execute(
            operations_table.update()
            .where(operations_table.c.operation_id == identity)
            .values(details=details)
        )
    outputs = tables["output_files"]
    for identity, values in output_updates:
        connection.execute(outputs.update().where(outputs.c.id == identity).values(**values))
    op.drop_table("session_finalizations")
    for name, _ in OLD_COLUMNS:
        op.drop_column("sessions", name)


def downgrade():
    connection = op.get_bind()
    _sqlite_transaction(connection)
    tables = _tables(connection, "sessions", "runtime_ownerships", "operations", "output_files")
    sessions = _rows(connection, tables["sessions"])
    operations = _rows(connection, tables["operations"])
    owners = _rows(connection, tables["runtime_ownerships"])
    outputs = _rows(connection, tables["output_files"])
    operations_by_id = {row["operation_id"]: row for row in operations}
    session_updates, completions = [], []
    for session in sessions:
        identity = f"session {session['id']}"
        schedule = _object(session["schedule"], identity)
        cancellation = _object(session["cancellation_details"], identity)
        _schedule(session)
        if session["scheduled_for"] is not None:
            schedule["start_at"] = _instant(session["scheduled_for"], identity).isoformat()
        if session["cancelled_at"] is not None:
            cancellation["cancelled_at"] = _instant(session["cancelled_at"], identity).isoformat()
        if cancellation:
            schedule["cancellation"] = cancellation
        own = [
            row
            for row in owners
            if row["session_id"] == session["id"] and row["dataflow_id"] == session["dataflow_id"]
        ]
        current = _current_owner(own)
        commands = [row for row in operations if row["session_id"] == session["id"]]
        latest = max(commands, key=lambda row: row["id"], default=None)
        session_updates.append(
            (
                session["id"],
                {
                    "schedule": schedule or None,
                    "cancellation_details": cancellation or None,
                    "runtime_port": current["port"] if current else None,
                    "runtime_token": current["token"] if current else None,
                    "watchdog_id": current["watchdog_id"] if current else None,
                    "command_id": latest["command_id"] if latest else None,
                },
            )
        )
        if session["completion_id"] is None:
            if any(session[name] is not None for name, _ in NEW_COLUMNS if name != "completion_id"):
                _conflict(identity, "completion state has no completion identity")
            continue
        operation = operations_by_id.get(session["completion_operation_id"])
        if operation is None:
            _conflict(identity, "completion operation is missing")
        details = _object(operation["details"], identity)
        row = {
            "id": session["completion_id"],
            "session_id": session["id"],
            "dataflow_id": session["dataflow_id"],
            "stop_operation_id": session["completion_operation_id"],
            "release_confirmed": session["recording_released_at"] is not None,
            "inventory_frozen": session["recording_inventory"] is not None,
            "non_launch_confirmed": details.get("non_launch_confirmed") is True,
            "expected_sinks": session["expected_recordings"],
            "inventory": session["recording_inventory"] or [],
            "warnings": details.get("recording_warnings", []),
            "created_at": _instant(
                details.get("recording_completion_requested_at") or operation["created_at"],
                identity,
            ),
            "released_at": session["recording_released_at"],
        }
        _completion(row, session, operation, owners, outputs)
        completions.append(row)
    output_updates = []
    for row in outputs:
        values = _output(row)
        if values["verification_sha256"]:
            details = values["finalization_details"] or {}
            details["verification_sha256"] = values["verification_sha256"]
            values["finalization_details"] = details
        values["finalization_phase"] = TERMINAL_PHASES.get(
            row["artifact_state"], row["finalization_phase"]
        )
        output_updates.append((row["id"], values))
    for name, kind in OLD_COLUMNS:
        op.add_column("sessions", sa.Column(name, kind, nullable=True))
    op.create_table(
        "session_finalizations",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column(
            "session_id",
            sa.Integer(),
            sa.ForeignKey("sessions.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("dataflow_id", sa.String(255)),
        sa.Column("stop_operation_id", sa.String(64), nullable=False),
        sa.Column("release_confirmed", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("inventory_frozen", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("non_launch_confirmed", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("expected_sinks", sa.JSON(), nullable=False),
        sa.Column("inventory", sa.JSON(), nullable=False),
        sa.Column("warnings", sa.JSON(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("released_at", sa.DateTime(timezone=True)),
    )
    op.create_index(
        "ix_session_finalizations_session_id", "session_finalizations", ["session_id"], unique=True
    )
    restored = _tables(connection, "sessions", "session_finalizations")
    for identity, values in session_updates:
        connection.execute(
            restored["sessions"]
            .update()
            .where(restored["sessions"].c.id == identity)
            .values(**values)
        )
    for row in completions:
        connection.execute(restored["session_finalizations"].insert().values(**row))
    for identity, values in output_updates:
        connection.execute(
            tables["output_files"]
            .update()
            .where(tables["output_files"].c.id == identity)
            .values(**values)
        )
    op.drop_index("ix_sessions_completion_id", table_name="sessions")
    for name, _ in NEW_COLUMNS:
        op.drop_column("sessions", name)
