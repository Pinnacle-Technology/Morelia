# Backend class reference

Source inventory: **352 class definitions in 85 files**, from 156 Python files under `vue-dashboard/backend/app`.

This reference describes the source in the working tree, including uncommitted files. It includes public, private, nested, and function-local classes. Tests, migrations, the frontend, and the separate `src/Morelia` library are outside its scope.

Each entry links to its defining module and shows bases, decorators, class-level fields/assignments (including ORM columns, schema fields, and enum values), and directly declared method signatures. Types and defaults are copied from source; missing annotations are not inferred. Method bodies, imports, inherited/generated members, and attributes assigned inside methods are omitted. Nested classes have separate entries. Class summaries come from the first paragraph of their docstrings. Code blocks are interface excerpts, not standalone runnable modules.

Classes are listed at their definition, not repeated for import aliases or re-exports. For the canonical runtime import surface, see [`app/contracts/runtime_protocol.py`](../app/contracts/runtime_protocol.py). Module-level functions and type aliases are not class definitions and are outside this inventory.

The [duration implementation plan](run-now-duration-plan.md) documents proposed first/last-recorded sample timing and a deadline derived from start plus requested duration. It extends existing classes; the earlier `ExecutionWindow`, `StopOutcome`, and `RunLifecycleStore` proposals are not part of that design. This inventory reflects source definitions, not planned fields or interfaces.

Regenerate from the repository root with Python 3.11 or newer:

```sh
python vue-dashboard/backend/tools/generate_class_reference.py
```

Use `--check` to detect drift without writing. The generator parses source with Python's AST; it does not import the backend, load environment values, connect to a database, or open hardware.

## File index

| File | Classes |
| --- | --- |
| [app/api/plot_stream.py](#module-1) | `_PlotSubscriber`, `PlotBroker`, `InProcessPlotTransport` |
| [app/api/schemas.py](#module-2) | `JSONDateTime`, `SinkSchema`, `DeviceFlowSchema`, `ScheduledDeviceRequirementSchema`, `ScheduleCancellationSchema`, `ScheduleSchema`, `SinkLocationAssignmentSchema`, `FlowAssignmentSchema`, `SessionRunTemplateInputSchema`, `SessionRunExecutionSchema`, `CreateSessionRunSchema`, `SessionNameSuggestionQuerySchema`, `SessionNameSuggestionSchema`, `SessionSchema`, `SessionNoteSchema`, `SessionNoteListQuerySchema`, `SessionNotePageSchema`, `CreateSessionNoteSchema`, `UpdateSessionNoteSchema`, `FleetSessionRowSchema`, `FleetOverviewSchema`, `LatestStreamEventDeviceSchema`, `LatestStreamEventSchema`, `OperationListQuerySchema`, `ResolveOperationSchema`, `OperationSchema`, `RuntimeOwnershipSchema`, `RuntimeRecoveryStatusSchema`, `ReconciliationSummarySchema`, `DeviceTemplateContentSchema`, `CreateDeviceTemplateSchema`, `DeviceTemplateSchema`, `DeviceTemplateTomlSchema`, `DeviceTemplateSourceSchema`, `DeviceTemplateTomlValidationSchema`, `DeviceTemplateMatchSchema`, `DeviceTemplateTypeSchema`, `RenameDeviceTemplateSchema`, `ReferencingSessionSchema`, `ReferencingTemplateSchema`, `DeviceTemplateRenameResponseSchema`, `DeviceTemplateDeleteResponseSchema`, `CreateDeviceConfigSchema`, `CreateDeviceConfigFromTemplateSchema`, `NameDeviceConfigSchema`, `RegisterDeviceNameSchema`, `DeviceRegistrationSchema`, `EditDeviceConfigSchema`, `DeviceConfigSchema`, `DeviceConfigDeleteResponseSchema`, `CreateSessionTemplateSchema`, `SessionTemplateTomlSchema`, `SessionTemplateSourceSchema`, `CreateSessionTemplateFromTomlSchema`, `SessionTemplateTomlSummarySchema`, `SessionTemplateTomlValidationSchema`, `SessionTemplateRunSchema`, `SessionTemplateRunBlockerSchema`, `SessionTemplateSchema`, `ResolveSessionTemplateRenameSchema`, `ExperimentSchema`, `ExperimentCreateSchema`, `ExperimentUpdateSchema`, `AssignmentCandidateSchema`, `AssignmentSchema`, `AssignmentWarningSchema`, `UnresolvedAssignmentSchema`, `AssignmentPlanSchema`, `ExportSessionTemplateSchema`, `RecoverSessionSchema`, `StopSessionSchema`, `IncidentListQuerySchema`, `AckIncidentSchema`, `IncidentSchema`, `IncidentPageSchema`, `DirectoryQuerySchema`, `NewDirectorySchema`, `DirectoryEntrySchema`, `RootListingSchema`, `DirectoryListingSchema`, `GapListQuerySchema`, `RecoveryGapSchema`, `GapPageSchema`, `SessionActivityListQuerySchema`, `SessionActivityEntrySchema`, `SessionActivityPageSchema`, `SessionDiagnosticListQuerySchema`, `SessionDiagnosticExportQuerySchema`, `SessionDiagnosticPageSchema`, `SinkOutputComponentSchema`, `SinkOutputStateSchema`, `SinkStatusSchema`, `SessionStatusSnapshotSchema`, `DiscoveredDeviceSchema`, `ScanResultSchema`, `DevicePoolRowSchema`, `DevicePoolSchema` |
| [app/cli/daemon_client.py](#module-3) | `DaemonUnavailable`, `DaemonError`, `DaemonHttpResponse`, `DaemonTransport`, `UrllibDaemonTransport`, `DaemonClient` |
| [app/cli/device_cmd.py](#module-4) | `ConfigSource` |
| [app/cli/doctor.py](#module-5) | `_SinkDependency` |
| [app/config.py](#module-6) | `Config`, `DevelopmentConfig`, `TestingConfig`, `ProductionConfig` |
| [app/contracts/watchdog_process_protocol.py](#module-7) | `WatchdogTelemetryEnvelope` |
| [app/control/control_plane_state.py](#module-8) | `ControlPlaneState` |
| [app/control/event_poller.py](#module-9) | `DataflowTarget`, `PollSnapshot`, `EventPoller` |
| [app/control/scheduled_runs.py](#module-10) | `ScheduledRunCoordinator` |
| [app/control/supervisor.py](#module-11) | `HostAlreadyRunning`, `_ChildEntry`, `HostSupervisor` |
| [app/control/watchdog_recovery.py](#module-12) | `RecoveryAction`, `WatchdogEvidence`, `RecoveryAssessment`, `WatchdogRecoveryCoordinator` |
| [app/database.py](#module-13) | `Base` |
| [app/discovery/pod_scan.py](#module-14) | `DiscoveredDevice`, `PodProbe` |
| [app/domain/enums.py](#module-15) | `SessionStatus`, `HealthStatus`, `PolicyMode`, `StreamStatus`, `CommsStatus`, `LinkStatus`, `HealthState`, `IncidentStatus`, `GapConfidence`, `DeviceType`, `DeviceClaimState`, `SinkType`, `SinkCategory`, `OperationScope`, `OperationState`, `RuntimeOwnershipState`, `WatchdogProcessState` |
| [app/domain/errors.py](#module-16) | `SessionNotFound`, `SessionNoteNotFound`, `SessionRunRequestConflict`, `CommandInFlight`, `RecoveryCommandNotAllowed`, `InvalidTransition`, `EmptySession`, `RuntimeStartupFailed`, `OperationNotFound`, `OperationResolutionError`, `UnknownConfigType`, `UnsupportedDeviceType`, `DeviceTemplateNotFound`, `DeviceTemplateNameExists`, `DeviceConfigNotFound`, `DeviceConfigExists`, `DeviceNicknameExists`, `DeviceConfigNotFree`, `DeviceClaimConflict`, `InvalidHardwareId`, `InvalidSessionEntry`, `UnresolvableSession`, `SinkLocationExists`, `SinkParentUnavailable`, `UnknownDataflow`, `RuntimeNotTracked`, `StopProofMissing`, `StaleWatchdogReport`, `IncidentNotFound`, `SessionTemplateNotFound`, `SessionTemplateNameExists`, `SessionTemplateReconciliationRetry`, `SessionTemplateDuplicate`, `SessionTemplateStateConflict`, `SessionTemplateRunBlocked` |
| [app/finalizer_process/driver.py](#module-17) | `FinalizerProcessDriver` |
| [app/logging_config.py](#module-18) | `SessionDiagnosticJsonlHandler` |
| [app/models/backend_event.py](#module-19) | `BackendEvent` |
| [app/models/device_config.py](#module-20) | `DeviceConfig` |
| [app/models/device_registration.py](#module-21) | `DeviceRegistration` |
| [app/models/device_seen.py](#module-22) | `DeviceSeen` |
| [app/models/device_template.py](#module-23) | `DeviceTemplate` |
| [app/models/experiment.py](#module-24) | `Experiment` |
| [app/models/incident.py](#module-25) | `Incident` |
| [app/models/operation.py](#module-26) | `Operation` |
| [app/models/output_file.py](#module-27) | `OutputFile` |
| [app/models/recovery_gap.py](#module-28) | `RecoveryGap` |
| [app/models/runtime_manifest.py](#module-29) | `RuntimeManifest` |
| [app/models/runtime_ownership.py](#module-30) | `RuntimeOwnership` |
| [app/models/session.py](#module-31) | `Session` |
| [app/models/session_activity_entry.py](#module-32) | `SessionActivityEntry` |
| [app/models/session_note.py](#module-33) | `SessionNote` |
| [app/models/session_template.py](#module-34) | `SessionTemplate`, `SessionTemplateDependency` |
| [app/output/edf_merger.py](#module-35) | `EdfMergeError` |
| [app/output/influx_sink.py](#module-36) | `InfluxSinkError`, `InfluxCredentialError`, `InfluxUnavailableError`, `_RealInfluxClient`, `ManagedInfluxSink`, `_suppress` |
| [app/output/managed_csv_sink.py](#module-37) | `ManagedCsvSinkError`, `ManagedCsvSink`, `_TextTarget`, `_CountingWriter`, `_CsvRecoveryAdapter`, `_CsvTextTarget` |
| [app/output/managed_edf_sink.py](#module-38) | `ManagedEdfSinkError`, `ManagedEdfSink` |
| [app/output/managed_file.py](#module-39) | `OutputFileAlreadyExistsError`, `OutputPathNotWritableError`, `ComponentAllocationError`, `ManagedOutputFile` |
| [app/output/managed_pvfs_sink.py](#module-40) | `ManagedPvfsSinkError`, `ManagedPvfsSink` |
| [app/output/plot_sink.py](#module-41) | `PlotTransport`, `PlotSinkError`, `ManagedPlotSink` |
| [app/output/pvfs_merger.py](#module-42) | `PvfsMergeError`, `_Schema` |
| [app/output/quest_sink.py](#module-43) | `QuestSinkError`, `QuestUnavailableError`, `_RealQuestClient`, `ManagedQuestSink`, `_suppress` |
| [app/repositories/backend_events.py](#module-44) | `BackendEventRepository` |
| [app/repositories/device_configs.py](#module-45) | `DeviceConfigRepository` |
| [app/repositories/device_registrations.py](#module-46) | `DeviceRegistrationRepository` |
| [app/repositories/device_seen.py](#module-47) | `DeviceSeenRepository` |
| [app/repositories/experiments.py](#module-48) | `ExperimentRepository` |
| [app/repositories/incidents.py](#module-49) | `IncidentRepository` |
| [app/repositories/output_files.py](#module-50) | `StaleFinalizerClaim`, `NotFinalizable`, `ComponentRef`, `FinalizationClaim`, `OutputFilesRepository` |
| [app/repositories/recovery_gaps.py](#module-51) | `RecoveryGapRepository` |
| [app/repositories/runtime_ownership.py](#module-52) | `RuntimeOwnershipRepository` |
| [app/repositories/session_activity_entries.py](#module-53) | `SessionActivityEntryRepository` |
| [app/repositories/session_notes.py](#module-54) | `SessionNoteRepository` |
| [app/repositories/session_templates.py](#module-55) | `SessionTemplateRepository` |
| [app/repositories/sessions.py](#module-56) | `SessionRunRef`, `TemplateRunHistory`, `SessionRepository` |
| [app/runtime_child/acknowledged_dataflow.py](#module-57) | `ShutdownReporter`, `_SourceLifecycleProxy`, `_LifecycleSentinel`, `AcknowledgedDataFlow` |
| [app/runtime_child/acknowledged_monitor.py](#module-58) | `AcknowledgedDataFlowMonitor` |
| [app/runtime_child/driver.py](#module-59) | `RuntimePhase`, `DeviceReport`, `SinkHealth`, `SinkDeliveryState`, `SinkFinalization`, `SinkReport`, `RuntimeReport` |
| [app/runtime_child/morelia.py](#module-60) | `WorkerStartupError`, `_SinkErrorSender`, `_SourceErrorSender`, `MoreliaRuntime` |
| [app/runtime_child/sink_factory.py](#module-61) | `RuntimeContext`, `SinkConstructionError`, `SinkTypeNotImplemented`, `SinkDependencyMissing`, `_Dependency` |
| [app/runtime_host/lifecycle.py](#module-62) | `CommandInFlight`, `ScopedLifecycleLocks`, `LifecycleSafetyGate` |
| [app/runtime_host/manifest.py](#module-63) | `SinkConfig`, `DeviceFlow`, `Manifest` |
| [app/runtime_host/server.py](#module-64) | `_LoopbackRuntimeHTTPServer`, `RuntimeHostLease`, `_RequestHandler`, `DataflowRuntimeHost`, `DataflowRuntimeHost._make_handler.Handler` |
| [app/runtime_host/watchdog_process_driver.py](#module-65) | `WatchdogStartupError`, `WatchdogProcessDriver` |
| [app/services/device_list.py](#module-66) | `DevicePoolRow` |
| [app/services/device_ports.py](#module-67) | `PortResolutionError` |
| [app/services/discovery.py](#module-68) | `DiscoveryProvider`, `ScanResult`, `FakeDiscoveryProvider`, `SerialPodProvider`, `DeviceDiscoveryService` |
| [app/services/experiments.py](#module-69) | `ExperimentError`, `ExperimentNotFound`, `ExperimentNameConflict`, `ExperimentArchived`, `ExperimentHasSessions` |
| [app/services/operations.py](#module-70) | `OperationConflict`, `RequestKeyConflict`, `OperationTransitionError`, `OperationClassification` |
| [app/services/output_finalization.py](#module-71) | `MergeRequest`, `MergeResult`, `FinalizationOutcome`, `FinalizationCoordinator`, `AcquisitionCompletion`, `OutputReconciliationRefused` |
| [app/services/reconciliation.py](#module-72) | `ReconciliationSummary`, `_RuntimeEvidence` |
| [app/services/registry.py](#module-73) | `DeviceSpec`, `SinkSpec` |
| [app/services/session_diagnostics.py](#module-74) | `_AliasRegistry` |
| [app/services/session_templates.py](#module-75) | `_FileObservation`, `SessionTemplateFile`, `RunTemplateResolution`, `_PlanTemplate` |
| [app/services/sink_paths.py](#module-76) | `InvalidFolderName` |
| [app/watchdog/adapters.py](#module-77) | `WatchdogAdapterError`, `WatchdogTimeoutError`, `WatchdogUnavailableError`, `WatchdogInvalidResponseError`, `WatchdogUnsupportedProtocolError`, `CommandAcknowledgement`, `WatchdogHttpResponse`, `WatchdogTransport`, `UrllibWatchdogTransport`, `ControlPlaneCommandSender` |
| [app/watchdog/messages.py](#module-78) | `CorrelationEnvelope`, `CommandEnvelope` |
| [app/watchdog_process/control.py](#module-79) | `WatchdogControlError`, `WatchdogControlAuthenticationError`, `_Identity`, `_Manifest`, `ControllableWatchdog`, `_Server`, `_Handler`, `WatchdogControlServer`, `WatchdogControlClient` |
| [app/watchdog_process/hardware_lease.py](#module-80) | `HardwareLeaseBusy`, `HardwareLeaseSet` |
| [app/watchdog_process/outbox.py](#module-81) | `OutboxReport`, `WatchdogOutbox` |
| [app/watchdog_process/process.py](#module-82) | `WatchdogIdentity`, `WatchdogProcess` |
| [app/watchdog_process/process_tree.py](#module-83) | `_IoCounters`, `_BasicLimitInformation`, `_ExtendedLimitInformation`, `ProcessTreeGuard` |
| [app/watchdog_process/sink_delivery_outbox.py](#module-84) | `SinkDeliveryRecord`, `SinkLossReport`, `SinkDeliveryOutbox` |
| [app/watchdog_process/telemetry_client.py](#module-85) | `DeliveryOutcome`, `DeliveryResult`, `TelemetryClient` |

<a id="module-1"></a>

## `app/api/plot_stream.py`

[Source](../app/api/plot_stream.py) · 3 class definition(s)

### `_PlotSubscriber`

> One browser subscription's bounded, drop-oldest buffer.

```python
# app/api/plot_stream.py
class _PlotSubscriber:

    def __init__(self, broker: PlotBroker, key: tuple[int, str], maxlen: int) -> None: ...

    @property
    def key(self) -> tuple[int, str]: ...

    def offer(self, batch: dict[str, Any]) -> None: ...

    def drain(self) -> list[dict[str, Any]]: ...

    def pending(self) -> int: ...

    def close(self) -> None: ...
```

### `PlotBroker`

> Fan-out registry of live plot subscriptions, keyed by session+sink.

```python
# app/api/plot_stream.py
class PlotBroker:

    def __init__(self, default_maxlen: int=_DEFAULT_MAX_QUEUE) -> None: ...

    def subscribe(self, session_id: int, sink_id: str, maxlen: int | None=None) -> _PlotSubscriber: ...

    def publish(self, session_id: int, sink_id: str, batch: dict[str, Any]) -> int: ...

    def subscriber_count(self, session_id: int, sink_id: str) -> int: ...

    def _remove(self, sub: _PlotSubscriber) -> None: ...
```

### `InProcessPlotTransport`

> Sink-facing publish handle bridging a managed plot sink to a broker.

```python
# app/api/plot_stream.py
class InProcessPlotTransport:

    def __init__(self, broker: PlotBroker, session_id: int, sink_id: str) -> None: ...

    def publish(self, batch: dict[str, Any]) -> int: ...
```

<a id="module-2"></a>

## `app/api/schemas.py`

[Source](../app/api/schemas.py) · 97 class definition(s)

### `JSONDateTime`

> DateTime request field that can also dump an ISO string stored in JSON.

```python
# app/api/schemas.py
class JSONDateTime(fields.DateTime):

    def _serialize(self, value, attr, obj, **kwargs): ...
```

### `SinkSchema`

> One output sink in a device flow's ordered ``sinks`` collection.

```python
# app/api/schemas.py
class SinkSchema(Schema):
    sink_name = fields.String(load_default=None, validate=validate.Length(min=1))
    sink_type = fields.Enum(SinkType, by_value=True, required=True)
    sink_location = fields.String(load_default=None, validate=validate.Length(min=1))
    sink_parameters = fields.Dict(keys=fields.String(), values=fields.Raw(), load_default=dict)
```

### `DeviceFlowSchema`

> One device/source plus its non-empty ordered collection of sinks.

```python
# app/api/schemas.py
class DeviceFlowSchema(Schema):
    nickname = fields.String(load_default=None)
    device_config_id = fields.Integer(load_default=None)
    device_template_path = fields.String(load_default=None)
    device_template_content_hash = fields.String(load_default=None)
    hardware_id = fields.String(load_default=None)
    port = fields.String(load_default=None)
    sinks = fields.List(fields.Nested(SinkSchema), required=True, validate=validate.Length(min=1, error='A device flow needs at least one sink.'))
```

### `ScheduledDeviceRequirementSchema`

```python
# app/api/schemas.py
class ScheduledDeviceRequirementSchema(Schema):
    flow_index = fields.Integer(dump_only=True)
    preferred_device_config_id = fields.Integer(dump_only=True)
    required_device_type = fields.String(dump_only=True)
    required_device_template_path = fields.String(dump_only=True)
    required_configuration_hash = fields.String(dump_only=True)
    required_parameters = fields.Dict(dump_only=True)
    preferred_hardware_id = fields.String(dump_only=True, allow_none=True)
    preferred_parameters = fields.Dict(dump_only=True)
    selected_device_config_id = fields.Integer(dump_only=True, allow_none=True)
    match = fields.String(dump_only=True, allow_none=True)
```

### `ScheduleCancellationSchema`

```python
# app/api/schemas.py
class ScheduleCancellationSchema(Schema):
    code = fields.String(dump_only=True)
    detail = fields.String(dump_only=True)
    cancelled_at = fields.DateTime(dump_only=True)
    unresolved_flows = fields.List(fields.Integer(), dump_only=True)
```

### `ScheduleSchema`

> Durable one-shot schedule returned with a session.

```python
# app/api/schemas.py
class ScheduleSchema(Schema):
    mode = fields.String(dump_only=True)
    start_at = JSONDateTime(dump_only=True)
    fallback_policy = fields.String(dump_only=True)
    requirements = fields.List(fields.Nested(ScheduledDeviceRequirementSchema), dump_only=True)
    cancellation = fields.Nested(ScheduleCancellationSchema, dump_only=True, allow_none=True)
```

### `SinkLocationAssignmentSchema`

> One sink index per one file path location

```python
# app/api/schemas.py
class SinkLocationAssignmentSchema(Schema):
    sink_index = fields.Integer(required=True, validate=validate.Range(min=0))
    sink_location = fields.String(required=True, validate=validate.Length(min=1))
```

### `FlowAssignmentSchema`

> The reviewed assignment for one template flow: one flow index with multiple sink indexes : location pairs.

```python
# app/api/schemas.py
class FlowAssignmentSchema(Schema):
    flow_index = fields.Integer(required=True, validate=validate.Range(min=0))
    device_config_id = fields.Integer(required=True)
    sink_locations = fields.List(fields.Nested(SinkLocationAssignmentSchema), load_default=list)
```

### `SessionRunTemplateInputSchema`

> Template revision, assignments, and metadata shared by both run modes.

```python
# app/api/schemas.py
class SessionRunTemplateInputSchema(Schema):
    source_template_id = fields.String(required=True, validate=validate.Length(min=1))
    expected_template_hash = fields.String(required=True, validate=validate.Regexp('^[0-9a-f]{64}$', error='must be a SHA-256 hex digest'))
    assignments = fields.List(fields.Nested(FlowAssignmentSchema), required=True, validate=validate.Length(min=1))
    name = fields.String(load_default=None, validate=validate.Length(min=1, max=120))
    experiment_id = fields.String(load_default=None)
    notes = fields.String(load_default=None, allow_none=True)
```

### `SessionRunExecutionSchema`

```python
# app/api/schemas.py
class SessionRunExecutionSchema(Schema):
    mode = fields.String(required=True, validate=validate.OneOf(['immediate', 'scheduled']))
    start_at = fields.DateTime(load_default=None)

    @validates_schema
    def check_execution(self, data, **kwargs): ...
```

### `CreateSessionRunSchema`

> Atomic immediate run or durable future schedule.

```python
# app/api/schemas.py
class CreateSessionRunSchema(SessionRunTemplateInputSchema):
    idempotency_key = fields.String(required=True, validate=validate.Length(min=8, max=128))
    execution = fields.Nested(SessionRunExecutionSchema, required=True)
    force = fields.Boolean(load_default=False)

    @validates_schema
    def check_force(self, data, **kwargs): ...
```

### `SessionNameSuggestionQuerySchema`

```python
# app/api/schemas.py
class SessionNameSuggestionQuerySchema(Schema):
    source_template_id = fields.String(required=True, validate=validate.Length(min=1))
```

### `SessionNameSuggestionSchema`

> Template-scoped default name preview computed by the backend.

```python
# app/api/schemas.py
class SessionNameSuggestionSchema(Schema):
    name = fields.String(dump_only=True)
```

### `SessionSchema`

> How a stored session is represented on the wire (response shape).

```python
# app/api/schemas.py
class SessionSchema(Schema):
    id = fields.String(dump_only=True)
    name = fields.String()
    status = fields.Enum(SessionStatus, by_value=True)
    policy = fields.Enum(PolicyMode, by_value=True)
    experiment_id = fields.String(allow_none=True)
    notes = fields.String(allow_none=True)
    schedule = fields.Nested(ScheduleSchema, allow_none=True)
    device_flows = fields.List(fields.Raw())
    command_id = fields.String(allow_none=True)
    source_template_id = fields.String(dump_only=True, allow_none=True)
    source_template_name = fields.String(dump_only=True, allow_none=True)
    source_template_ref = fields.String(dump_only=True, allow_none=True)
    source_template_hash = fields.String(dump_only=True, allow_none=True)
    source_template_snapshot = fields.Raw(dump_only=True, allow_none=True)
    scheduled_for = fields.DateTime(dump_only=True, allow_none=True)
    cancellation_details = fields.Raw(dump_only=True, allow_none=True)
    cancelled_at = fields.DateTime(dump_only=True, allow_none=True)
    created_at = fields.DateTime(dump_only=True)
```

### `SessionNoteSchema`

```python
# app/api/schemas.py
class SessionNoteSchema(Schema):
    id = fields.Integer(dump_only=True)
    session_id = fields.Integer(dump_only=True)
    body = fields.String(dump_only=True)
    show_timestamp = fields.Boolean(dump_only=True)
    created_at = fields.DateTime(dump_only=True)
    updated_at = fields.DateTime(dump_only=True)
```

### `SessionNoteListQuerySchema`

```python
# app/api/schemas.py
class SessionNoteListQuerySchema(Schema):
    limit = fields.Integer(load_default=100, validate=validate.Range(min=1, max=100))
    before_id = fields.Integer(load_default=None, allow_none=True, validate=validate.Range(min=1))
```

### `SessionNotePageSchema`

```python
# app/api/schemas.py
class SessionNotePageSchema(Schema):
    items = fields.List(fields.Nested(SessionNoteSchema), dump_only=True)
    has_more = fields.Boolean(dump_only=True)
    next_before_id = fields.Integer(dump_only=True, allow_none=True)
```

### `CreateSessionNoteSchema`

```python
# app/api/schemas.py
class CreateSessionNoteSchema(Schema):
    body = fields.String(required=True, validate=validate.Length(min=1, max=4000))
    show_timestamp = fields.Boolean(load_default=False)

    @validates_schema
    def validate_body(self, data, **kwargs): ...
```

### `UpdateSessionNoteSchema`

```python
# app/api/schemas.py
class UpdateSessionNoteSchema(Schema):
    body = fields.String(validate=validate.Length(min=1, max=4000))
    show_timestamp = fields.Boolean()

    @validates_schema
    def validate_update(self, data, **kwargs): ...
```

### `FleetSessionRowSchema`

> One fleet row, including context for an operator-actionable incident.

```python
# app/api/schemas.py
class FleetSessionRowSchema(Schema):
    id = fields.Integer()
    name = fields.String()
    status = fields.Enum(SessionStatus, by_value=True)
    phase = fields.String(allow_none=True)
    health = fields.String(allow_none=True)
    attention_reason = fields.String(allow_none=True)
    attention_since = fields.DateTime(allow_none=True)
```

### `FleetOverviewSchema`

> Fleet-wide session overview (6f).

```python
# app/api/schemas.py
class FleetOverviewSchema(Schema):
    running_count = fields.Integer()
    total_count = fields.Integer()
    sessions = fields.List(fields.Nested(FleetSessionRowSchema))
```

### `LatestStreamEventDeviceSchema`

```python
# app/api/schemas.py
class LatestStreamEventDeviceSchema(Schema):
    device_id = fields.String(allow_none=True)
    stream_status = fields.String(allow_none=True)
    action = fields.String(allow_none=True)
    reason = fields.String(allow_none=True)
    recovery_stage = fields.String(allow_none=True)
    recovery_attempt = fields.Integer(allow_none=True)
    recovery_attempt_max = fields.Integer(allow_none=True)
    disconnect_elapsed_seconds = fields.Float(allow_none=True)
    disconnect_remaining_seconds = fields.Float(allow_none=True)
    disconnect_window_seconds = fields.Float(allow_none=True)
    nonhealthy_ticks = fields.Integer(allow_none=True)
    nonhealthy_seconds = fields.Float(allow_none=True)
    pending_recovery = fields.Boolean()
    recovery_policy = fields.String(allow_none=True)
    recovery_state = fields.String()
    requires_approval = fields.Boolean()
    hardware_present = fields.Boolean(allow_none=True)
    control_available = fields.Boolean()
    allowed_recovery_actions = fields.List(fields.String())
```

### `LatestStreamEventSchema`

> The newest persisted runtime report surfaced in a status snapshot (6g).

```python
# app/api/schemas.py
class LatestStreamEventSchema(Schema):
    event_id = fields.Integer()
    sequence = fields.Integer()
    phase = fields.String(allow_none=True)
    comms = fields.String(allow_none=True)
    recovery_id = fields.String(allow_none=True)
    received_at = fields.DateTime(allow_none=True)
    devices = fields.List(fields.Nested(LatestStreamEventDeviceSchema))
    diagnostics = fields.Raw(allow_none=True)
```

### `OperationListQuerySchema`

```python
# app/api/schemas.py
class OperationListQuerySchema(Schema):
    state = fields.Enum(OperationState, by_value=True, load_default=None)
    session_id = fields.Integer(load_default=None, data_key='session')
    dataflow_id = fields.String(load_default=None, data_key='dataflow')
```

### `ResolveOperationSchema`

```python
# app/api/schemas.py
class ResolveOperationSchema(Schema):
    outcome = fields.String(required=True, validate=validate.OneOf(['succeeded', 'failed']))
    resolved_by = fields.String(required=True, validate=validate.Length(min=1, max=255))
    resolution_note = fields.String(required=True, validate=validate.Length(min=1, max=1024))
```

### `OperationSchema`

```python
# app/api/schemas.py
class OperationSchema(Schema):
    id = fields.Integer(dump_only=True)
    operation_id = fields.String(dump_only=True)
    request_key = fields.String()
    session_id = fields.Integer()
    dataflow_id = fields.String()
    scope = fields.Enum(OperationScope, by_value=True)
    target_device_id = fields.String(allow_none=True)
    command = fields.String()
    request_id = fields.String(allow_none=True)
    command_id = fields.String()
    watchdog_id = fields.String(allow_none=True)
    recovery_id = fields.String(allow_none=True)
    manifest_hash = fields.String(allow_none=True)
    runtime_id = fields.String(allow_none=True)
    state = fields.Enum(OperationState, by_value=True)
    queued_at = fields.DateTime(allow_none=True)
    claimed_at = fields.DateTime(allow_none=True)
    dispatched_at = fields.DateTime(allow_none=True)
    running_at = fields.DateTime(allow_none=True)
    verifying_at = fields.DateTime(allow_none=True)
    finished_at = fields.DateTime(allow_none=True)
    error_code = fields.String(allow_none=True)
    error_message = fields.String(allow_none=True)
    details = fields.Raw(allow_none=True)
    resolved_by = fields.String(allow_none=True)
    resolved_at = fields.DateTime(allow_none=True)
    resolution_note = fields.String(allow_none=True)
    created_at = fields.DateTime(dump_only=True)
    updated_at = fields.DateTime(dump_only=True)
```

### `RuntimeOwnershipSchema`

```python
# app/api/schemas.py
class RuntimeOwnershipSchema(Schema):
    id = fields.Integer(dump_only=True)
    runtime_id = fields.String()
    session_id = fields.Integer()
    dataflow_id = fields.String()
    manifest_hash = fields.String()
    pid = fields.Integer(allow_none=True)
    port = fields.Integer(allow_none=True)
    state = fields.Enum(RuntimeOwnershipState, by_value=True)
    started_at = fields.DateTime(dump_only=True)
    last_seen_at = fields.DateTime(allow_none=True)
    adopted_at = fields.DateTime(allow_none=True)
    stopped_at = fields.DateTime(allow_none=True)
    details = fields.Raw(allow_none=True)
    watchdog_id = fields.String(allow_none=True)
    watchdog_state = fields.Enum(WatchdogProcessState, by_value=True, allow_none=True)
    watchdog_control_port = fields.Integer(allow_none=True)
    watchdog_last_seen_at = fields.DateTime(allow_none=True)
```

### `RuntimeRecoveryStatusSchema`

```python
# app/api/schemas.py
class RuntimeRecoveryStatusSchema(Schema):
    phase = fields.String()
    reason = fields.String()
    attempt = fields.Integer()
    next_retry_at = fields.String(allow_none=True)
    hardware_access = fields.String()
    evidence = fields.Raw()
    operator_message = fields.String()
```

### `ReconciliationSummarySchema`

```python
# app/api/schemas.py
class ReconciliationSummarySchema(Schema):
    succeeded_operations = fields.Integer()
    failed_operations = fields.Integer()
    uncertain_operations = fields.Integer()
    adopted_runtimes = fields.Integer()
    stopped_runtimes = fields.Integer()
    uncertain_runtimes = fields.Integer()
    deferred_runtimes = fields.Integer()
    released_orphan_sessions = fields.Integer()
```

### `DeviceTemplateContentSchema`

```python
# app/api/schemas.py
class DeviceTemplateContentSchema(Schema):
    type = fields.String(required=True, validate=validate.Length(min=1))
    parameters = fields.Dict(keys=fields.String(), values=fields.Raw(), load_default=dict)
```

### `CreateDeviceTemplateSchema`

```python
# app/api/schemas.py
class CreateDeviceTemplateSchema(DeviceTemplateContentSchema):
    name = fields.String(required=True, validate=validate.Length(min=1, max=255))
```

### `DeviceTemplateSchema`

```python
# app/api/schemas.py
class DeviceTemplateSchema(Schema):
    name = fields.String()
    file_path = fields.String()
    type = fields.String()
    content = fields.Raw()
    content_hash = fields.String()
    created_at = fields.DateTime(dump_only=True)
    modified_at = fields.DateTime(dump_only=True, allow_none=True)
    status = fields.String(dump_only=True)
    validation_error = fields.String(dump_only=True, allow_none=True)
```

### `DeviceTemplateTomlSchema`

> An in-memory device-template TOML draft.

```python
# app/api/schemas.py
class DeviceTemplateTomlSchema(Schema):
    toml = fields.String(required=True, validate=validate.Length(min=1, max=1000000))
```

### `DeviceTemplateSourceSchema`

```python
# app/api/schemas.py
class DeviceTemplateSourceSchema(DeviceTemplateTomlSchema):
    reference = fields.String(dump_only=True)
```

### `DeviceTemplateTomlValidationSchema`

```python
# app/api/schemas.py
class DeviceTemplateTomlValidationSchema(Schema):
    content = fields.Raw(dump_only=True)
    parameter_count = fields.Integer(dump_only=True)
    content_hash = fields.String(dump_only=True)
    matches = fields.List(fields.Nested('DeviceTemplateSchema'), dump_only=True)
```

### `DeviceTemplateMatchSchema`

```python
# app/api/schemas.py
class DeviceTemplateMatchSchema(Schema):
    content = fields.Raw(dump_only=True)
    content_hash = fields.String(dump_only=True)
    matches = fields.List(fields.Nested('DeviceTemplateSchema'), dump_only=True)
```

### `DeviceTemplateTypeSchema`

```python
# app/api/schemas.py
class DeviceTemplateTypeSchema(Schema):
    type = fields.String(dump_only=True)
    required_parameters = fields.List(fields.String(), dump_only=True)
    optional_parameters = fields.List(fields.String(), dump_only=True)
```

### `RenameDeviceTemplateSchema`

```python
# app/api/schemas.py
class RenameDeviceTemplateSchema(Schema):
    new_name = fields.String(required=True, validate=validate.Length(min=1, max=255))
```

### `ReferencingSessionSchema`

```python
# app/api/schemas.py
class ReferencingSessionSchema(Schema):
    id = fields.String(dump_only=True)
    name = fields.String()
    status = fields.Enum(SessionStatus, by_value=True)
    policy = fields.Enum(PolicyMode, by_value=True)
    experiment_id = fields.String(allow_none=True)
    schedule = fields.Raw(allow_none=True)
    device_flows = fields.Raw()
    created_at = fields.DateTime(dump_only=True)
```

### `ReferencingTemplateSchema`

> A compact template reference returned by device-template safeguards.

```python
# app/api/schemas.py
class ReferencingTemplateSchema(Schema):
    id = fields.String(dump_only=True)
    name = fields.String(dump_only=True)
    reference = fields.String(dump_only=True)
    state = fields.String(dump_only=True)
```

### `DeviceTemplateRenameResponseSchema`

```python
# app/api/schemas.py
class DeviceTemplateRenameResponseSchema(Schema):
    device_template = fields.Nested(DeviceTemplateSchema)
    referencing_sessions = fields.List(fields.Nested('ReferencingTemplateSchema'))
    warning = fields.String()
```

### `DeviceTemplateDeleteResponseSchema`

```python
# app/api/schemas.py
class DeviceTemplateDeleteResponseSchema(Schema):
    deleted_name = fields.String()
    referencing_sessions = fields.List(fields.Nested('ReferencingTemplateSchema'))
    warning = fields.String()
```

### `CreateDeviceConfigSchema`

```python
# app/api/schemas.py
class CreateDeviceConfigSchema(Schema):
    device_type = fields.Enum(DeviceType, by_value=True, required=True, data_key='type')
    hardware_id = fields.String(required=True, validate=validate.Length(min=1, max=255))
    port = fields.String(required=True, validate=validate.Length(min=1, max=255))
    parameters = fields.Dict(keys=fields.String(), values=fields.Raw(), load_default=dict)
    nickname = fields.String(allow_none=True, load_default=None)
```

### `CreateDeviceConfigFromTemplateSchema`

```python
# app/api/schemas.py
class CreateDeviceConfigFromTemplateSchema(Schema):
    template_name = fields.String(required=True, validate=validate.Length(min=1, max=255))
    hardware_id = fields.String(required=True, validate=validate.Length(min=1, max=255))
    port = fields.String(required=True, validate=validate.Length(min=1, max=255))
    nickname = fields.String(allow_none=True, load_default=None)
```

### `NameDeviceConfigSchema`

```python
# app/api/schemas.py
class NameDeviceConfigSchema(Schema):
    device_type = fields.Enum(DeviceType, by_value=True, required=True, data_key='type')
    hardware_id = fields.String(required=True, validate=validate.Length(min=1, max=255))
    nickname = fields.String(required=True, validate=validate.Length(min=1, max=255))
```

### `RegisterDeviceNameSchema`

> Input for naming a physical device before configuration.

```python
# app/api/schemas.py
class RegisterDeviceNameSchema(NameDeviceConfigSchema):
    ...
```

### `DeviceRegistrationSchema`

```python
# app/api/schemas.py
class DeviceRegistrationSchema(Schema):
    id = fields.Integer(dump_only=True)
    device_type = fields.Enum(DeviceType, by_value=True, data_key='type')
    hardware_id = fields.String()
    nickname = fields.String()
    device_config_id = fields.Integer(allow_none=True)
    created_at = fields.DateTime(dump_only=True)
    updated_at = fields.DateTime(dump_only=True)
```

### `EditDeviceConfigSchema`

> Edit parameters; optionally push them to the linked template or relink to another (not both).

```python
# app/api/schemas.py
class EditDeviceConfigSchema(Schema):
    parameters = fields.Dict(keys=fields.String(), values=fields.Raw(), required=True)
    update_source_template = fields.Boolean(load_default=False)
    source_template = fields.String(load_default=None, validate=validate.Length(min=1))

    @validates_schema
    def _reject_conflicting_provenance(self, data, **kwargs): ...
```

### `DeviceConfigSchema`

```python
# app/api/schemas.py
class DeviceConfigSchema(Schema):
    id = fields.Integer(dump_only=True)
    device_type = fields.Enum(DeviceType, by_value=True, data_key='type')
    hardware_id = fields.String()
    port = fields.String()
    parameters = fields.Raw()
    color = fields.String(validate=validate.Regexp('^#[0-9a-fA-F]{6}$'))
    nickname = fields.String(allow_none=True)
    source_template = fields.String(allow_none=True)
    source_template_hash = fields.String(allow_none=True)
    source_template_history = fields.String(allow_none=True)
    claim_state = fields.Enum(DeviceClaimState, by_value=True)
    claimed_session_id = fields.Integer(allow_none=True)
    claim_expires_at = fields.DateTime(allow_none=True)
    created_at = fields.DateTime(dump_only=True)
    updated_at = fields.DateTime(dump_only=True)
```

### `DeviceConfigDeleteResponseSchema`

```python
# app/api/schemas.py
class DeviceConfigDeleteResponseSchema(Schema):
    deleted_id = fields.Integer()
```

### `CreateSessionTemplateSchema`

> What a user/client submit to create a template. device_flows already contain device template path and sink info

```python
# app/api/schemas.py
class CreateSessionTemplateSchema(Schema):
    name = fields.String(required=True, validate=validate.Length(min=1, max=255))
    policy = fields.Enum(PolicyMode, by_value=True, load_default=PolicyMode.RECOMMEND)
    device_flows = fields.List(fields.Raw(), required=True)
```

### `SessionTemplateTomlSchema`

> An in-memory TOML draft submitted for validation.

```python
# app/api/schemas.py
class SessionTemplateTomlSchema(Schema):
    toml = fields.String(required=True, validate=validate.Length(min=1, max=1000000))
```

### `SessionTemplateSourceSchema`

> Editable source for one flat-library session template.

```python
# app/api/schemas.py
class SessionTemplateSourceSchema(SessionTemplateTomlSchema):
    reference = fields.String(dump_only=True)
```

### `CreateSessionTemplateFromTomlSchema`

> A named TOML draft submitted for persistence.

```python
# app/api/schemas.py
class CreateSessionTemplateFromTomlSchema(SessionTemplateTomlSchema):
    name = fields.String(required=True, validate=validate.Length(min=1, max=255))
```

### `SessionTemplateTomlSummarySchema`

```python
# app/api/schemas.py
class SessionTemplateTomlSummarySchema(Schema):
    device_flows = fields.Integer(dump_only=True)
    sinks = fields.Integer(dump_only=True)
    hardware_preferences = fields.Integer(dump_only=True)
    policy = fields.String(dump_only=True)
```

### `SessionTemplateTomlValidationSchema`

```python
# app/api/schemas.py
class SessionTemplateTomlValidationSchema(Schema):
    content = fields.Raw(dump_only=True)
    summary = fields.Nested(SessionTemplateTomlSummarySchema, dump_only=True)
```

### `SessionTemplateRunSchema`

> Enough of a session run to name it in a template listing.

```python
# app/api/schemas.py
class SessionTemplateRunSchema(Schema):
    id = fields.Integer(dump_only=True)
    name = fields.String(dump_only=True)
    status = fields.Enum(SessionStatus, by_value=True, dump_only=True)
    created_at = fields.DateTime(dump_only=True, allow_none=True)
```

### `SessionTemplateRunBlockerSchema`

> A server-owned reason a template cannot enter assignment or run creation.

```python
# app/api/schemas.py
class SessionTemplateRunBlockerSchema(Schema):
    code = fields.String(dump_only=True)
    message = fields.String(dump_only=True)
    flow_index = fields.Integer(dump_only=True, allow_none=True)
    device_template_path = fields.String(dump_only=True, allow_none=True)
    expected_hash = fields.String(dump_only=True, allow_none=True)
    actual_hash = fields.String(dump_only=True, allow_none=True)
    recovery_action = fields.String(dump_only=True)
```

### `SessionTemplateSchema`

> A flat-file template definition joined with its registry state.

```python
# app/api/schemas.py
class SessionTemplateSchema(Schema):
    template_id = fields.String(dump_only=True, allow_none=True)
    name = fields.String(dump_only=True)
    reference = fields.String(dump_only=True)
    registered_hash = fields.String(dump_only=True, allow_none=True)
    observed_hash = fields.String(dump_only=True, allow_none=True)
    state = fields.String(dump_only=True)
    lifecycle_state = fields.String(dump_only=True, allow_none=True)
    integrity_state = fields.String(dump_only=True, allow_none=True)
    lineage_parent_id = fields.String(dump_only=True, allow_none=True)
    duplicate_of_template_id = fields.String(dump_only=True, allow_none=True)
    content = fields.Raw(dump_only=True, allow_none=True)
    warnings = fields.List(fields.String(), dump_only=True, dump_default=list)
    runnable = fields.Boolean(dump_only=True)
    run_blockers = fields.List(fields.Nested(SessionTemplateRunBlockerSchema), dump_only=True, dump_default=list)
    allowed_actions = fields.List(fields.String(), dump_only=True, dump_default=list)
    run_count = fields.Integer(dump_only=True, allow_none=True)
    latest_session = fields.Nested(SessionTemplateRunSchema, dump_only=True, allow_none=True)
    created_at = fields.DateTime(dump_only=True, allow_none=True)
    updated_at = fields.DateTime(dump_only=True, allow_none=True)
```

### `ResolveSessionTemplateRenameSchema`

```python
# app/api/schemas.py
class ResolveSessionTemplateRenameSchema(Schema):
    selected_relative_path = fields.String(required=True, validate=[validate.Length(min=1, max=1024), validate.Regexp('^(?!.*\\.\\.)[^/\\\\]+$')])
```

### `ExperimentSchema`

```python
# app/api/schemas.py
class ExperimentSchema(Schema):
    id = fields.String(dump_only=True)
    name = fields.String(required=True, validate=validate.Length(min=1, max=255))
    description = fields.String(allow_none=True, load_default=None, validate=validate.Length(max=4000))
    archived_at = fields.DateTime(allow_none=True, dump_only=True)
    created_at = fields.DateTime(dump_only=True)
    updated_at = fields.DateTime(dump_only=True)
```

### `ExperimentCreateSchema`

```python
# app/api/schemas.py
class ExperimentCreateSchema(Schema):
    name = fields.String(required=True, validate=validate.Length(min=1, max=255))
    description = fields.String(allow_none=True, load_default=None, validate=validate.Length(max=4000))
```

### `ExperimentUpdateSchema`

```python
# app/api/schemas.py
class ExperimentUpdateSchema(Schema):
    name = fields.String(validate=validate.Length(min=1, max=255))
    description = fields.String(allow_none=True, validate=validate.Length(max=4000))

    @validates_schema
    def validate_update(self, data, **kwargs): ...
```

### `AssignmentCandidateSchema`

```python
# app/api/schemas.py
class AssignmentCandidateSchema(Schema):
    device_config_id = fields.Integer()
    device_type = fields.String()
    hardware_id = fields.String(allow_none=True)
    port = fields.String()
```

### `AssignmentSchema`

```python
# app/api/schemas.py
class AssignmentSchema(AssignmentCandidateSchema):
    flow_index = fields.Integer()
    match = fields.String(validate=validate.OneOf(['exact', 'generic']))
```

### `AssignmentWarningSchema`

```python
# app/api/schemas.py
class AssignmentWarningSchema(Schema):
    flow_index = fields.Integer()
    code = fields.String(validate=validate.OneOf(['identity_unavailable']))
    message = fields.String()
    requested_hardware_id = fields.String(allow_none=True)
    alternatives = fields.List(fields.Nested(AssignmentCandidateSchema))
```

### `UnresolvedAssignmentSchema`

```python
# app/api/schemas.py
class UnresolvedAssignmentSchema(Schema):
    flow_index = fields.Integer()
    code = fields.String(validate=validate.OneOf(['no_compatible_device', 'identity_unavailable']))
    message = fields.String()
    device_type = fields.String(allow_none=True)
    requested_hardware_id = fields.String(allow_none=True)
```

### `AssignmentPlanSchema`

```python
# app/api/schemas.py
class AssignmentPlanSchema(Schema):
    template_name = fields.String()
    scan_id = fields.String()
    scanned_at = fields.DateTime()
    assignments = fields.List(fields.Nested(AssignmentSchema))
    warnings = fields.List(fields.Nested(AssignmentWarningSchema))
    unresolved_requirements = fields.List(fields.Nested(UnresolvedAssignmentSchema))
    complete = fields.Boolean()
```

### `ExportSessionTemplateSchema`

```python
# app/api/schemas.py
class ExportSessionTemplateSchema(Schema):
    name = fields.String(required=True, validate=validate.Length(min=1, max=255))
    binding_mode = fields.String(load_default='generic', validate=validate.OneOf(['generic', 'device-hardcoded']))
```

### `RecoverSessionSchema`

> Input for a targeted per-stream recovery command.

```python
# app/api/schemas.py
class RecoverSessionSchema(Schema):
    device_id = fields.String(required=True, validate=validate.Length(min=1))
    action = fields.String(required=True, validate=validate.OneOf(['restart']))
```

### `StopSessionSchema`

```python
# app/api/schemas.py
class StopSessionSchema(Schema):
    force = fields.Boolean(load_default=False)
```

### `IncidentListQuerySchema`

```python
# app/api/schemas.py
class IncidentListQuerySchema(Schema):
    session = fields.Integer(allow_none=True, load_default=None)
    status = fields.Enum(IncidentStatus, by_value=True, load_default=None)
    page_size = fields.Integer(load_default=50, validate=validate.Range(min=1, max=200))
    cursor = fields.String(allow_none=True, load_default=None)
```

### `AckIncidentSchema`

```python
# app/api/schemas.py
class AckIncidentSchema(Schema):
    acknowledged_by = fields.String(load_default=None, validate=validate.Length(min=1, max=255))
    note = fields.String(load_default=None, validate=validate.Length(min=1, max=1024))
```

### `IncidentSchema`

```python
# app/api/schemas.py
class IncidentSchema(Schema):
    id = fields.Integer(dump_only=True)
    incident_id = fields.String()
    session_id = fields.Integer()
    dataflow_id = fields.String()
    device_id = fields.String(allow_none=True)
    sink_id = fields.String(allow_none=True)
    runtime_id = fields.String(allow_none=True)
    operation_id = fields.String(allow_none=True)
    recovery_id = fields.String(allow_none=True)
    status = fields.String()
    reason = fields.String()
    policy = fields.String(allow_none=True)
    details = fields.Raw(allow_none=True)
    opened_at = fields.DateTime(allow_none=True)
    acknowledged_at = fields.DateTime(allow_none=True)
    acknowledged_by = fields.String(allow_none=True)
    acknowledgement_note = fields.String(allow_none=True)
    resolved_at = fields.DateTime(allow_none=True)
    resolution = fields.String(allow_none=True)
    axis = fields.Method('_axis', dump_only=True)
    needs_action = fields.Method('_needs_action', dump_only=True)

    def _axis(self, incident) -> str: ...

    def _needs_action(self, incident) -> bool: ...
```

### `IncidentPageSchema`

```python
# app/api/schemas.py
class IncidentPageSchema(Schema):
    items = fields.List(fields.Nested(IncidentSchema))
    next_cursor = fields.String(allow_none=True)
    has_more = fields.Boolean()
```

### `DirectoryQuerySchema`

> Absolute folder to list. Omitted/blank starts at the configured OUTPUT_DIR.

```python
# app/api/schemas.py
class DirectoryQuerySchema(Schema):
    path = fields.String(load_default='')
```

### `NewDirectorySchema`

> One new folder under ``path``. ``name`` is a single segment, not a path.

```python
# app/api/schemas.py
class NewDirectorySchema(Schema):
    path = fields.String(load_default='')
    name = fields.String(required=True, validate=validate.Length(min=1, max=255))
```

### `DirectoryEntrySchema`

```python
# app/api/schemas.py
class DirectoryEntrySchema(Schema):
    name = fields.String()
    path = fields.String()
```

### `RootListingSchema`

> Filesystem roots — drive letters on Windows, a single "/" on POSIX.

```python
# app/api/schemas.py
class RootListingSchema(Schema):
    roots = fields.List(fields.Nested(DirectoryEntrySchema))
```

### `DirectoryListingSchema`

> Absolute host paths for one folder in the sink-location folder picker.

```python
# app/api/schemas.py
class DirectoryListingSchema(Schema):
    path = fields.String()
    parent = fields.String(allow_none=True)
    name = fields.String()
    separator = fields.String()
    exists = fields.Boolean()
    writable = fields.Boolean()
    directories = fields.List(fields.Nested(DirectoryEntrySchema))
```

### `GapListQuerySchema`

```python
# app/api/schemas.py
class GapListQuerySchema(Schema):
    session = fields.Integer(allow_none=True, load_default=None)
    confidence = fields.String(allow_none=True, load_default=None, validate=validate.OneOf(['confirmed', 'estimated', 'uncertain']))
    page_size = fields.Integer(load_default=50, validate=validate.Range(min=1, max=200))
    cursor = fields.String(allow_none=True, load_default=None)
```

### `RecoveryGapSchema`

```python
# app/api/schemas.py
class RecoveryGapSchema(Schema):
    id = fields.Integer(dump_only=True)
    gap_id = fields.String()
    incident_id = fields.String(allow_none=True)
    session_id = fields.Integer()
    dataflow_id = fields.String()
    device_id = fields.String(allow_none=True)
    sink_id = fields.String(allow_none=True)
    operation_id = fields.String(allow_none=True)
    recovery_id = fields.String(allow_none=True)
    previous_segment_id = fields.String(allow_none=True)
    next_segment_id = fields.String(allow_none=True)
    reason = fields.String()
    policy = fields.String(allow_none=True)
    confidence = fields.String()
    gap_start = fields.Raw(allow_none=True)
    gap_end = fields.Raw(allow_none=True)
    details = fields.Raw(allow_none=True)
    created_at = fields.DateTime(dump_only=True)
```

### `GapPageSchema`

```python
# app/api/schemas.py
class GapPageSchema(Schema):
    items = fields.List(fields.Nested(RecoveryGapSchema))
    next_cursor = fields.String(allow_none=True)
    has_more = fields.Boolean()
```

### `SessionActivityListQuerySchema`

```python
# app/api/schemas.py
class SessionActivityListQuerySchema(Schema):
    page_size = fields.Integer(load_default=100, validate=validate.Range(min=1, max=200))
    cursor = fields.String(allow_none=True, load_default=None)
```

### `SessionActivityEntrySchema`

```python
# app/api/schemas.py
class SessionActivityEntrySchema(Schema):
    activity_id = fields.String()
    session_id = fields.Integer()
    dataflow_id = fields.String(allow_none=True)
    kind = fields.String()
    category = fields.String()
    severity = fields.String()
    title = fields.String()
    summary = fields.String()
    source_type = fields.String()
    source_id = fields.String()
    operation_id = fields.String(allow_none=True)
    incident_id = fields.String(allow_none=True)
    gap_id = fields.String(allow_none=True)
    command_id = fields.String(allow_none=True)
    recovery_id = fields.String(allow_none=True)
    details = fields.Raw(allow_none=True)
    occurred_at = fields.DateTime()
    created_at = fields.DateTime()
```

### `SessionActivityPageSchema`

```python
# app/api/schemas.py
class SessionActivityPageSchema(Schema):
    items = fields.List(fields.Nested(SessionActivityEntrySchema))
    next_cursor = fields.String(allow_none=True)
    has_more = fields.Boolean()
```

### `SessionDiagnosticListQuerySchema`

```python
# app/api/schemas.py
class SessionDiagnosticListQuerySchema(Schema):
    page_size = fields.Integer(load_default=500, validate=validate.Range(min=1, max=2000))
    cursor = fields.String(load_default=None, allow_none=True)
```

### `SessionDiagnosticExportQuerySchema`

```python
# app/api/schemas.py
class SessionDiagnosticExportQuerySchema(Schema):
    view = fields.String(load_default='default', validate=validate.OneOf(['default', 'verbose']))
```

### `SessionDiagnosticPageSchema`

```python
# app/api/schemas.py
class SessionDiagnosticPageSchema(Schema):
    items = fields.List(fields.Dict(keys=fields.String(), values=fields.Raw()), required=True)
    has_more = fields.Boolean(required=True)
    next_cursor = fields.String(allow_none=True)
```

### `SinkOutputComponentSchema`

> One retained physical component in a recoverable file output.

```python
# app/api/schemas.py
class SinkOutputComponentSchema(Schema):
    output_id = fields.String()
    segment_index = fields.Integer()
    path = fields.String()
    acquisition_state = fields.String()
    termination_reason = fields.String(allow_none=True)
    captured_samples = fields.Integer()
    captured_bytes = fields.Integer()
```

### `SinkOutputStateSchema`

> Persisted merge/delivery facts for a sink's output (not the live status snapshot).

```python
# app/api/schemas.py
class SinkOutputStateSchema(Schema):
    logical_sink_id = fields.String(allow_none=True)
    sink_type = fields.String(allow_none=True)
    artifact_state = fields.String(allow_none=True)
    delivery_state = fields.String(allow_none=True)
    base_path = fields.String(allow_none=True)
    canonical_path = fields.String(allow_none=True)
    final_output_id = fields.String(allow_none=True)
    finalized_at = fields.DateTime(allow_none=True)
    finalization_attempts = fields.Integer()
    verified = fields.Boolean()
    component_count = fields.Integer()
    recovery_count = fields.Integer()
    captured_samples = fields.Integer()
    captured_bytes = fields.Integer()
    sample_loss = fields.Integer(allow_none=True)
    byte_loss = fields.Integer(allow_none=True)
    components = fields.List(fields.Nested(SinkOutputComponentSchema))
```

### `SinkStatusSchema`

> Live sink health and delivery state, tracked separately from its source.

```python
# app/api/schemas.py
class SinkStatusSchema(Schema):
    source_id = fields.String(allow_none=True)
    sink_id = fields.String(allow_none=True)
    sink_class = fields.String(allow_none=True)
    status = fields.String()
    last_update = fields.DateTime(allow_none=True)
    health = fields.String(allow_none=True)
    delivery = fields.String(allow_none=True)
    finalization = fields.String(allow_none=True)
    component = fields.String(allow_none=True)
    buffered_samples = fields.Integer(allow_none=True)
    buffered_bytes = fields.Integer(allow_none=True)
    sample_loss = fields.Integer(allow_none=True)
    byte_loss = fields.Integer(allow_none=True)
    sink_sequence = fields.Integer(allow_none=True)
    diagnostics = fields.Raw(allow_none=True)
    open_incidents = fields.List(fields.Nested(IncidentSchema))
    output = fields.Nested(SinkOutputStateSchema, allow_none=True)
```

### `SessionStatusSnapshotSchema`

> Richer-than-``GET /sessions/<id>`` aggregate detail snapshot (6g).

```python
# app/api/schemas.py
class SessionStatusSnapshotSchema(Schema):
    session = fields.Nested(SessionSchema)
    health = fields.String(allow_none=True)
    phase = fields.String(allow_none=True)
    latest_report = fields.Nested(LatestStreamEventSchema, allow_none=True)
    runtimes = fields.List(fields.Nested(RuntimeOwnershipSchema))
    operations = fields.List(fields.Nested(OperationSchema))
    incidents = fields.List(fields.Nested(IncidentSchema))
    gaps = fields.List(fields.Nested(RecoveryGapSchema))
    sinks = fields.List(fields.Nested(SinkStatusSchema))
    runtime_id = fields.String(allow_none=True)
    watchdog_id = fields.String(allow_none=True)
    watchdog_state = fields.String(allow_none=True)
    recovery = fields.Nested(RuntimeRecoveryStatusSchema, allow_none=True)
    last_report_at = fields.DateTime(allow_none=True)
    outbox_health = fields.String()
    telemetry_diagnostics = fields.Raw(allow_none=True)
```

### `DiscoveredDeviceSchema`

```python
# app/api/schemas.py
class DiscoveredDeviceSchema(Schema):
    type = fields.Enum(DeviceType, by_value=True)
    port = fields.String()
    hardware_id = fields.String(allow_none=True)
    label = fields.String()
    availability = fields.String(validate=validate.OneOf(['available', 'unopenable', 'not_found']))
```

### `ScanResultSchema`

```python
# app/api/schemas.py
class ScanResultSchema(Schema):
    scan_id = fields.String()
    scanned_at = fields.DateTime()
    devices = fields.List(fields.Nested(DiscoveredDeviceSchema))
```

### `DevicePoolRowSchema`

```python
# app/api/schemas.py
class DevicePoolRowSchema(Schema):
    id = fields.Integer(allow_none=True)
    type = fields.String()
    port = fields.String()
    hardware_id = fields.String(allow_none=True)
    color = fields.String(allow_none=True, validate=validate.Regexp('^#[0-9a-fA-F]{6}$'))
    availability = fields.String(validate=validate.OneOf(['available', 'unopenable', 'not_found']))
    status = fields.String(validate=validate.OneOf(['free', 'claimed', 'unconfigured']))
    owner = fields.Integer(allow_none=True)
    nickname = fields.String(allow_none=True)
    label = fields.String(allow_none=True)
    source_template = fields.String(allow_none=True)
    source_template_hash = fields.String(allow_none=True)
    configuration_hash = fields.String(allow_none=True)
```

### `DevicePoolSchema`

```python
# app/api/schemas.py
class DevicePoolSchema(Schema):
    scan_id = fields.String()
    scanned_at = fields.DateTime()
    devices = fields.List(fields.Nested(DevicePoolRowSchema))
```

<a id="module-3"></a>

## `app/cli/daemon_client.py`

[Source](../app/cli/daemon_client.py) · 6 class definition(s)

### `DaemonUnavailable`

> The local control-plane daemon could not be reached.

```python
# app/cli/daemon_client.py
class DaemonUnavailable(RuntimeError):
    ...
```

### `DaemonError`

> The daemon returned a non-success response or invalid data.

```python
# app/cli/daemon_client.py
class DaemonError(RuntimeError):

    def __init__(self, title: str, detail: str, *, status_code: int | None=None, code: str | None=None, extensions: dict | None=None) -> None: ...
```

### `DaemonHttpResponse`

> Transport-neutral HTTP response for daemon client tests and urllib.

```python
# app/cli/daemon_client.py
@dataclass(frozen=True, slots=True)
class DaemonHttpResponse:
    status_code: int
    content_type: str
    body: bytes
```

### `DaemonTransport`

```python
# app/cli/daemon_client.py
class DaemonTransport(Protocol):

    def request_json(self, *, method: str, url: str, payload: Mapping[str, object] | None, timeout_seconds: float, max_response_bytes: int) -> DaemonHttpResponse: ...

    def request_lines(self, *, method: str, url: str, accept: str, timeout_seconds: float, should_stop: Callable[[], bool] | None=None) -> Iterator[str]: ...
```

### `UrllibDaemonTransport`

> Small standard-library HTTP transport with bounded response reads.

```python
# app/cli/daemon_client.py
class UrllibDaemonTransport:

    def request_json(self, *, method: str, url: str, payload: Mapping[str, object] | None, timeout_seconds: float, max_response_bytes: int) -> DaemonHttpResponse: ...

    def request_lines(self, *, method: str, url: str, accept: str, timeout_seconds: float, should_stop: Callable[[], bool] | None=None) -> Iterator[str]: ...

    @staticmethod
    def _error_lines(status_code: int, content_type: str, body: bytes) -> Iterator[str]: ...

    @staticmethod
    def _read_response(response, max_response_bytes: int) -> DaemonHttpResponse: ...
```

### `DaemonClient`

> Thin JSON client for the local Pinnacle daemon.

```python
# app/cli/daemon_client.py
class DaemonClient:

    def __init__(self, *, base_url: str | None=None, timeout_seconds: float=DEFAULT_TIMEOUT_SECONDS, max_response_bytes: int=DEFAULT_MAX_RESPONSE_BYTES, transport: DaemonTransport | None=None) -> None: ...

    def get(self, path: str) -> Any: ...

    def post(self, path: str, payload: Mapping[str, object]) -> Any: ...

    def put(self, path: str, payload: Mapping[str, object]) -> Any: ...

    def delete(self, path: str) -> Any: ...

    def iter_lines(self, path: str, *, accept: str='application/json', should_stop: Callable[[], bool] | None=None) -> Iterator[str]: ...

    def _request(self, method: str, path: str, payload: Mapping[str, object] | None) -> Any: ...

    def _url(self, path: str) -> str: ...

    @staticmethod
    def _parse_json_response(response: DaemonHttpResponse) -> Any: ...

    @staticmethod
    def _daemon_error(response: DaemonHttpResponse, values: Mapping[str, object]) -> DaemonError: ...
```

<a id="module-4"></a>

## `app/cli/device_cmd.py`

[Source](../app/cli/device_cmd.py) · 1 class definition(s)

### `ConfigSource`

> Raw config file content plus an optional parser hint from the suffix.

```python
# app/cli/device_cmd.py
@dataclass(frozen=True, slots=True)
class ConfigSource:
    path: Path
    content: str
    format: str | None
```

<a id="module-5"></a>

## `app/cli/doctor.py`

[Source](../app/cli/doctor.py) · 1 class definition(s)

### `_SinkDependency`

> Static dependency/platform metadata for one sink type (packet 08).

```python
# app/cli/doctor.py
@dataclass(frozen=True)
class _SinkDependency:
    extra: str | None
    imports: tuple[str, ...]
    distributions: tuple[str, ...]
    platforms: tuple[str, ...] | None
    note: str
```

<a id="module-6"></a>

## `app/config.py`

[Source](../app/config.py) · 4 class definition(s)

### `Config`

> Base configuration shared by every environment.

```python
# app/config.py
class Config:
    SECRET_KEY = os.environ.get('SECRET_KEY', 'dev-insecure-change-me')
    DEBUG = False
    TESTING = False
    LOG_LEVEL = os.environ.get('LOG_LEVEL', 'INFO')
    LOG_FORMAT = 'console'
    DIAGNOSTIC_LOG_DIR = os.environ.get('DIAGNOSTIC_LOG_DIR', str(_INSTANCE_DIR / 'diagnostics'))
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    CONTROL_PLANE_BASE_URL = os.environ.get('PINNACLE_DAEMON_URL', 'http://127.0.0.1:5000')
    RUNTIME_DRIVER = os.environ.get('RUNTIME_DRIVER', 'morelia')
    OUTPUT_DIR = os.environ.get('OUTPUT_DIR', 'output')
    SESSION_TEMPLATE_DIR = os.environ.get('SESSION_TEMPLATE_DIR', 'session-templates')
    DEVICE_TEMPLATE_DIR = os.environ.get('DEVICE_TEMPLATE_DIR', 'device-templates')
    SESSION_SCHEDULER_ENABLED = os.environ.get('SESSION_SCHEDULER_ENABLED', '1').strip().lower() not in {'0', 'false', 'no', 'off'}
    SESSION_SCHEDULER_INTERVAL_SECONDS = float(os.environ.get('SESSION_SCHEDULER_INTERVAL_SECONDS', '1.0'))
    HOST_SUPERVISOR = None
    WATCHDOG_FAILURE_THRESHOLD = int(os.environ.get('WATCHDOG_FAILURE_THRESHOLD', '3'))
    WATCHDOG_MAX_HEARTBEAT_AGE_SECONDS = float(os.environ.get('WATCHDOG_MAX_HEARTBEAT_AGE_SECONDS', '10.0'))
    WATCHDOG_FIRST_PACKET_TIMEOUT_SECONDS = float(os.environ.get('WATCHDOG_FIRST_PACKET_TIMEOUT_SECONDS', str(WATCHDOG_MAX_HEARTBEAT_AGE_SECONDS)))
    WATCHDOG_REPORT_INTERVAL_SECONDS = float(os.environ.get('WATCHDOG_REPORT_INTERVAL_SECONDS', '3.0'))
    WATCHDOG_STREAM_INTERVAL_SECONDS = float(os.environ.get('WATCHDOG_STREAM_INTERVAL_SECONDS', '1.0'))
    WATCHDOG_OPERATION_TIMEOUT_SECONDS = float(os.environ.get('WATCHDOG_OPERATION_TIMEOUT_SECONDS', '5.0'))
    STREAM_PORT_ABSENT_ESCALATION_SECONDS = float(os.environ.get('STREAM_PORT_ABSENT_ESCALATION_SECONDS', '30.0'))
    WATCHDOG_DATAFLOW_STOP_TIMEOUT_SECONDS = float(os.environ.get('WATCHDOG_DATAFLOW_STOP_TIMEOUT_SECONDS', '15.0'))
    WATCHDOG_PROCESS_LOOP_INTERVAL_SECONDS = float(os.environ.get('WATCHDOG_PROCESS_LOOP_INTERVAL_SECONDS', '1.0'))
    WATCHDOG_TELEMETRY_TIMEOUT_SECONDS = float(os.environ.get('WATCHDOG_TELEMETRY_TIMEOUT_SECONDS', '5.0'))
    WATCHDOG_CONTROL_TIMEOUT_SECONDS = float(os.environ.get('WATCHDOG_CONTROL_TIMEOUT_SECONDS', '2.0'))
    WATCHDOG_PROCESS_STOP_TIMEOUT_SECONDS = float(os.environ.get('WATCHDOG_PROCESS_STOP_TIMEOUT_SECONDS', '20.0'))
    WATCHDOG_PROCESS_STOP_POLL_INTERVAL_SECONDS = float(os.environ.get('WATCHDOG_PROCESS_STOP_POLL_INTERVAL_SECONDS', '0.1'))
    WATCHDOG_PROCESS_REAP_TIMEOUT_SECONDS = float(os.environ.get('WATCHDOG_PROCESS_REAP_TIMEOUT_SECONDS', '5.0'))
    WATCHDOG_PROCESS_LEGACY_STOP_TIMEOUT_SECONDS = float(os.environ.get('WATCHDOG_PROCESS_LEGACY_STOP_TIMEOUT_SECONDS', '8.0'))
    WATCHDOG_CONTROL_SERVER_STOP_TIMEOUT_SECONDS = float(os.environ.get('WATCHDOG_CONTROL_SERVER_STOP_TIMEOUT_SECONDS', '5.0'))
    WATCHDOG_OUTBOX_BUSY_TIMEOUT_MILLISECONDS = int(os.environ.get('WATCHDOG_OUTBOX_BUSY_TIMEOUT_MILLISECONDS', '5000'))
    WATCHDOG_THREAD_JOIN_GRACE_SECONDS = float(os.environ.get('WATCHDOG_THREAD_JOIN_GRACE_SECONDS', '1.0'))
    RUNTIME_HOST_STOP_DRAIN_TIMEOUT_SECONDS = float(os.environ.get('RUNTIME_HOST_STOP_DRAIN_TIMEOUT_SECONDS', '30.0'))
    RUNTIME_HOST_STOP_DRAIN_POLL_INTERVAL_SECONDS = float(os.environ.get('RUNTIME_HOST_STOP_DRAIN_POLL_INTERVAL_SECONDS', '0.2'))
    RUNTIME_HOST_STATUS_PROBE_TIMEOUT_SECONDS = float(os.environ.get('RUNTIME_HOST_STATUS_PROBE_TIMEOUT_SECONDS', '2.0'))
    RUNTIME_HOST_PROCESS_WAIT_TIMEOUT_SECONDS = float(os.environ.get('RUNTIME_HOST_PROCESS_WAIT_TIMEOUT_SECONDS', '5.0'))
    RUNTIME_HOST_SERVER_PUSH_TIMEOUT_SECONDS = float(os.environ.get('RUNTIME_HOST_SERVER_PUSH_TIMEOUT_SECONDS', '5.0'))
    RUNTIME_HOST_SERVER_STOP_TIMEOUT_SECONDS = float(os.environ.get('RUNTIME_HOST_SERVER_STOP_TIMEOUT_SECONDS', '5.0'))
    RUNTIME_HOST_MAIN_LOOP_INTERVAL_SECONDS = float(os.environ.get('RUNTIME_HOST_MAIN_LOOP_INTERVAL_SECONDS', '1.0'))
    CONTROL_PLANE_POLL_INTERVAL_SECONDS = float(os.environ.get('CONTROL_PLANE_POLL_INTERVAL_SECONDS', '1.0'))
    CONTROL_PLANE_DELAYED_AFTER_SECONDS = float(os.environ.get('CONTROL_PLANE_DELAYED_AFTER_SECONDS', '5.0'))
    CONTROL_PLANE_UNREACHABLE_AFTER_SECONDS = float(os.environ.get('CONTROL_PLANE_UNREACHABLE_AFTER_SECONDS', '15.0'))
    CONTROL_PLANE_POLLER_STOP_TIMEOUT_SECONDS = float(os.environ.get('CONTROL_PLANE_POLLER_STOP_TIMEOUT_SECONDS', '5.0'))
    WATCHDOG_TELEMETRY_STALE_AFTER_SECONDS = float(os.environ.get('WATCHDOG_TELEMETRY_STALE_AFTER_SECONDS', '10.0'))
    WATCHDOG_TELEMETRY_OVERFLOW_AFTER_SECONDS = float(os.environ.get('WATCHDOG_TELEMETRY_OVERFLOW_AFTER_SECONDS', '60.0'))
    WATCHDOG_STALE_AFTER_SECONDS = float(os.environ.get('WATCHDOG_STALE_AFTER_SECONDS', '10.0'))
    SOURCE_STATUS_STALE_AFTER_SECONDS = float(os.environ.get('SOURCE_STATUS_STALE_AFTER_SECONDS', '3.0'))
    WATCHDOG_RECOVERY_VERIFY_TIMEOUT_SECONDS = float(os.environ.get('WATCHDOG_RECOVERY_VERIFY_TIMEOUT_SECONDS', '5.0'))
    WATCHDOG_RECOVERY_RETRY_DELAYS_SECONDS = tuple((float(value) for value in os.environ.get('WATCHDOG_RECOVERY_RETRY_DELAYS_SECONDS', '1,2,5,10,30,60').split(',') if value.strip()))
    WATCHDOG_RECOVERY_MAX_ATTEMPTS = int(os.environ.get('WATCHDOG_RECOVERY_MAX_ATTEMPTS', '10'))
    STARTUP_RECONCILIATION_ENABLED = os.environ.get('STARTUP_RECONCILIATION_ENABLED', '1').strip().lower() not in {'0', 'false', 'no', 'off'}
    STARTUP_RECONCILIATION_STATUS_PROBE = None
    STARTUP_RECONCILIATION_ADOPT_ONLY = False
    WATCHDOG_OUTBOX_DIR = os.environ.get('WATCHDOG_OUTBOX_DIR', str(_INSTANCE_DIR / 'watchdog-outbox'))
    SINK_DELIVERY_OUTBOX_DIR = os.environ.get('SINK_DELIVERY_OUTBOX_DIR', 'sink-delivery-outbox')
    SINK_DELIVERY_OUTBOX_MAX_AGE_SECONDS = float(os.environ.get('SINK_DELIVERY_OUTBOX_MAX_AGE_SECONDS', '300.0'))
    SINK_DELIVERY_OUTBOX_MAX_BYTES_PER_SINK = int(os.environ.get('SINK_DELIVERY_OUTBOX_MAX_BYTES_PER_SINK', str(256 * 1024 * 1024)))
    SINK_DELIVERY_OUTBOX_MAX_TOTAL_BYTES = int(os.environ.get('SINK_DELIVERY_OUTBOX_MAX_TOTAL_BYTES', str(2 * 1024 * 1024 * 1024)))
    SINK_DELIVERY_OUTBOX_BUSY_TIMEOUT_MILLISECONDS = int(os.environ.get('SINK_DELIVERY_OUTBOX_BUSY_TIMEOUT_MILLISECONDS', '5000'))
    WATCHDOG_HARDWARE_LOCK_DIR = os.environ.get('WATCHDOG_HARDWARE_LOCK_DIR', str(_INSTANCE_DIR / 'watchdog-hardware-locks'))
    WATCHDOG_RESPAWN_MAX_ATTEMPTS = int(os.environ.get('WATCHDOG_RESPAWN_MAX_ATTEMPTS', '3'))
    WATCHDOG_RESPAWN_RETRY_DELAY_SECONDS = float(os.environ.get('WATCHDOG_RESPAWN_RETRY_DELAY_SECONDS', '1.0'))
    WATCHDOG_STALE_GRACE_ATTEMPTS = int(os.environ.get('WATCHDOG_STALE_GRACE_ATTEMPTS', '20'))
    FINALIZER_COMPONENT_RETENTION_SECONDS = float(os.environ.get('FINALIZER_COMPONENT_RETENTION_SECONDS', str(7 * 24 * 3600)))
    FINALIZER_LEASE_TTL_SECONDS = float(os.environ.get('FINALIZER_LEASE_TTL_SECONDS', '300.0'))
    FINALIZER_HEARTBEAT_INTERVAL_SECONDS = float(os.environ.get('FINALIZER_HEARTBEAT_INTERVAL_SECONDS', '15.0'))
    FINALIZER_MAX_MERGE_ATTEMPTS = int(os.environ.get('FINALIZER_MAX_MERGE_ATTEMPTS', '5'))
    FINALIZER_RETRY_BACKOFF_SECONDS = tuple((float(value) for value in os.environ.get('FINALIZER_RETRY_BACKOFF_SECONDS', '5,15,60,300').split(',') if value.strip()))
    FINALIZER_POLL_INTERVAL_SECONDS = float(os.environ.get('FINALIZER_POLL_INTERVAL_SECONDS', '5.0'))
    FINALIZER_PROCESS_ENABLED = os.environ.get('FINALIZER_PROCESS_ENABLED', 'true').lower() in {'1', 'true', 'yes'}
    FINALIZER_TEMP_DIR = os.environ.get('FINALIZER_TEMP_DIR', 'finalizer-temp')
    INGEST_BASE_URL = os.environ.get('INGEST_BASE_URL', CONTROL_PLANE_BASE_URL)
    INGEST_TOKEN = os.environ.get('INGEST_TOKEN', '') or None
    SSE_POLL_INTERVAL = float(os.environ.get('SSE_POLL_INTERVAL', '2'))
    SSE_HEARTBEAT_INTERVAL = float(os.environ.get('SSE_HEARTBEAT_INTERVAL', '15'))
    API_TITLE = 'Guarded Experiment Dashboard API'
    API_VERSION = 'v1'
    OPENAPI_VERSION = '3.0.3'
    OPENAPI_URL_PREFIX = '/'
    OPENAPI_JSON_PATH = 'openapi.json'
    OPENAPI_SWAGGER_UI_PATH = '/docs'
    OPENAPI_SWAGGER_UI_URL = 'https://cdn.jsdelivr.net/npm/swagger-ui-dist/'
```

### `DevelopmentConfig`

> Local development: verbose errors, auto-reload-friendly.

```python
# app/config.py
class DevelopmentConfig(Config):
    DEBUG = True
    SQLALCHEMY_DATABASE_URI = os.environ.get('DATABASE_URL', 'sqlite:///guarded-experiment.sqlite3')
```

### `TestingConfig`

> Test runs: TESTING=True makes Flask propagate errors to pytest instead of swallowing them into 500 responses, which makes failures legible.

```python
# app/config.py
class TestingConfig(Config):
    TESTING = True
    SQLALCHEMY_DATABASE_URI = 'sqlite:///:memory:'
    STARTUP_RECONCILIATION_ENABLED = False
    SESSION_SCHEDULER_ENABLED = False
    FINALIZER_PROCESS_ENABLED = False
    DIAGNOSTIC_LOG_DIR = None
    INGEST_BASE_URL = ''
    SSE_POLL_INTERVAL = 0.0
    SSE_HEARTBEAT_INTERVAL = 9999.0
```

### `ProductionConfig`

> Production: never trust a default secret.

```python
# app/config.py
class ProductionConfig(Config):
    SECRET_KEY = os.environ.get('SECRET_KEY')
    SQLALCHEMY_DATABASE_URI = os.environ.get('DATABASE_URL')
    LOG_FORMAT = 'json'
```

<a id="module-7"></a>

## `app/contracts/watchdog_process_protocol.py`

[Source](../app/contracts/watchdog_process_protocol.py) · 1 class definition(s)

### `WatchdogTelemetryEnvelope`

> One durable telemetry report sent directly by a watchdog process.

```python
# app/contracts/watchdog_process_protocol.py
@dataclass(frozen=True, slots=True)
class WatchdogTelemetryEnvelope:
    report_id: str
    dataflow_id: str
    runtime_id: str
    watchdog_id: str
    manifest_hash: str
    event_type: str
    payload: Mapping[str, Any]
    _REQUIRED: ClassVar[frozenset[str]] = frozenset({*_STRING_FIELDS, 'payload'})

    def __post_init__(self) -> None: ...

    def to_dict(self) -> dict[str, Any]: ...

    @classmethod
    def from_dict(cls, values: Mapping[str, object]) -> WatchdogTelemetryEnvelope: ...
```

<a id="module-8"></a>

## `app/control/control_plane_state.py`

[Source](../app/control/control_plane_state.py) · 1 class definition(s)

### `ControlPlaneState`

> Thread-safe gate for lifecycle commands and restart-preserving exit.

```python
# app/control/control_plane_state.py
class ControlPlaneState:

    def __init__(self) -> None: ...

    def begin_restart(self) -> None: ...

    @property
    def quiescing(self) -> bool: ...

    @property
    def preserve_runtime_hosts_on_exit(self) -> bool: ...
```

<a id="module-9"></a>

## `app/control/event_poller.py`

[Source](../app/control/event_poller.py) · 3 class definition(s)

### `DataflowTarget`

> One live dataflow host the poller should probe.

```python
# app/control/event_poller.py
@dataclass(frozen=True, slots=True)
class DataflowTarget:
    dataflow_id: str
    port: int
```

### `PollSnapshot`

> Latest poller-owned liveness observation for a dataflow.

```python
# app/control/event_poller.py
@dataclass(frozen=True, slots=True)
class PollSnapshot:
    dataflow_id: str
    link_status: LinkStatus
    health_state: HealthState
    last_received_at: datetime | None
    age_seconds: float | None
    probe_succeeded: bool
    last_error: str | None = None
```

### `EventPoller`

> Poll runtime-host ``/status`` rings and compute link liveness.

```python
# app/control/event_poller.py
class EventPoller:

    def __init__(self, *, targets: Callable[[], Iterable[DataflowTarget]], probe_status: Callable[[int], Mapping[str, Any]], interval_seconds: float=DEFAULT_POLL_INTERVAL_SECONDS, delayed_after_seconds: float=DEFAULT_DELAYED_AFTER_SECONDS, unreachable_after_seconds: float=DEFAULT_UNREACHABLE_AFTER_SECONDS, telemetry_stale_after_seconds: float=DEFAULT_TELEMETRY_STALE_AFTER_SECONDS, telemetry_overflow_after_seconds: float=DEFAULT_TELEMETRY_OVERFLOW_AFTER_SECONDS, watchdog_stale_after_seconds: float=DEFAULT_WATCHDOG_STALE_AFTER_SECONDS, clock: Callable[[], datetime] | None=None) -> None: ...

    @property
    def is_running(self) -> bool: ...

    def snapshot(self, dataflow_id: str) -> PollSnapshot | None: ...

    def snapshots(self) -> dict[str, PollSnapshot]: ...

    def discard(self, dataflow_id: str) -> None: ...

    def poll_once(self) -> list[PollSnapshot]: ...

    def start(self, *, app: Flask | None=None) -> None: ...

    def stop(self, timeout: float | None=None) -> None: ...

    def __enter__(self) -> EventPoller: ...

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None) -> None: ...

    def _run_loop(self) -> None: ...

    def _poll_target(self, target: DataflowTarget) -> PollSnapshot: ...

    def _link_status(self, *, probe_succeeded: bool, age_seconds: float | None, latest_report: RuntimeReport | None) -> LinkStatus: ...

    def _evaluate_incident_signals(self, dataflow_id: str, *, link_status: LinkStatus, probe_succeeded: bool, watchdog_state_raw: str | None, respawn_exhausted: bool) -> None: ...

    @staticmethod
    def _newest_ownership_for_dataflow(session_id: int, dataflow_id: str): ...

    def _current_direct_telemetry(self, dataflow_id: str, *, runtime_id: str | None, watchdog_id: str | None) -> BackendEvent | None: ...

    def _is_stale(self, last_seen_at: datetime | None, threshold_seconds: float) -> bool: ...

    @staticmethod
    def _health_state(*, link_status: LinkStatus, direct_telemetry: BackendEvent | None, host_report: RuntimeReport | None, phase: RuntimePhase, watchdog_state_raw: str | None, respawn_exhausted: bool) -> HealthState: ...

    def _age_seconds(self, last_received_at: datetime | None) -> float | None: ...

    @staticmethod
    def _last_received_at(dataflow_id: str) -> datetime | None: ...
```

<a id="module-10"></a>

## `app/control/scheduled_runs.py`

[Source](../app/control/scheduled_runs.py) · 1 class definition(s)

### `ScheduledRunCoordinator`

```python
# app/control/scheduled_runs.py
class ScheduledRunCoordinator:

    def __init__(self, app, *, interval_seconds: float=1.0) -> None: ...

    def start(self) -> None: ...

    def stop(self) -> None: ...

    def run_once(self): ...

    def _loop(self) -> None: ...
```

<a id="module-11"></a>

## `app/control/supervisor.py`

[Source](../app/control/supervisor.py) · 3 class definition(s)

### `HostAlreadyRunning`

> A live Dataflow Runtime Host is already tracked for this dataflow.

```python
# app/control/supervisor.py
class HostAlreadyRunning(RuntimeError):
    ...
```

### `_ChildEntry`

```python
# app/control/supervisor.py
@dataclass
class _ChildEntry:
    proc: subprocess.Popen | None
    runtime_id: str
    port: int
    token: str | None
    manifest_path: str
    log_path: str = ''
```

### `HostSupervisor`

> Process manager for Dataflow Runtime Host children.

```python
# app/control/supervisor.py
class HostSupervisor:

    def __init__(self) -> None: ...

    def spawn(self, session: Session, *, manifest: Manifest | None=None, adopt_watchdog_id: str | None=None, adopt_watchdog_pid: int | None=None, adopt_watchdog_control_port: int | None=None, recovery_token: str | None=None) -> int: ...

    def _get_child(self, dataflow_id: str) -> _ChildEntry: ...

    def _pop_child(self, dataflow_id: str) -> _ChildEntry: ...

    def dispatch(self, session: Session, envelope: CommandEnvelope) -> None: ...

    def stop(self, session: Session, *, envelope: CommandEnvelope | None=None) -> None: ...

    def _drain_terminal_report(self, entry: _ChildEntry) -> tuple[bool, dict]: ...

    def stop_all(self, *, force: bool=False) -> dict[str, object]: ...

    def _stop_orphaned_runtime(self, ownership: RuntimeOwnership) -> None: ...

    def quiesce(self) -> dict[str, int]: ...

    def _schedule_session_finalization(self, session: Session, *, completion_cause: str, termination_reason: str=output_finalization.TERMINATION_CLEAN) -> list: ...

    def _complete_shutdown_session(self, session: Session) -> None: ...

    def reconcile(self, sessions: list[Session], *, adopt_only: bool=False) -> dict[str, list]: ...

    def poll_targets(self) -> list[DataflowTarget]: ...

    def runtime_log_path(self, dataflow_id: str) -> str: ...

    @property
    def event_poller(self) -> EventPoller: ...

    def start_event_poller(self, *, interval_seconds: float | None=None, delayed_after_seconds: float | None=None, unreachable_after_seconds: float | None=None) -> None: ...

    def stop_event_poller(self) -> None: ...

    def _ensure_event_poller_running(self) -> None: ...

    @staticmethod
    def _probe_status(port: int) -> dict: ...

    def _probe_and_reconcile_watchdog(self, port: int) -> dict: ...

    def _reconcile_watchdog_status(self, status: dict) -> None: ...

    def _sync_watchdog_state(self, ownership: RuntimeOwnership, reported_state_raw: str, status: dict) -> None: ...

    def _recovery_manager(self) -> WatchdogRecoveryCoordinator: ...

    def _recover_dead_runtime(self, session: Session, ownership: RuntimeOwnership, *, probe_error: Exception) -> None: ...

    @staticmethod
    def _recovery_attempt(ownership: RuntimeOwnership) -> int: ...

    def _defer_recovery(self, session: Session, ownership: RuntimeOwnership, *, reason: str, evidence: dict[str, object], attempt: int | None=None) -> None: ...

    def _abandon_recovery(self, session: Session, ownership: RuntimeOwnership, *, reason: str, evidence: dict[str, object], attempt: int) -> None: ...

    def _schedule_recovery_retry(self, *, session_id: int, dataflow_id: str, delay_seconds: float) -> None: ...

    def _cancel_recovery_retry(self, dataflow_id: str) -> None: ...

    @staticmethod
    def _build_manifest(session: Session) -> Manifest: ...

    def _manifest_for_reconcile(self, session: Session, dataflow_id: str) -> Manifest: ...
```

<a id="module-12"></a>

## `app/control/watchdog_recovery.py`

[Source](../app/control/watchdog_recovery.py) · 4 class definition(s)

### `RecoveryAction`

> The only safe actions after a runtime host is confirmed dead.

```python
# app/control/watchdog_recovery.py
class RecoveryAction(StrEnum):
    START_FRESH = 'start_fresh'
    ADOPT = 'adopt'
    STOP_THEN_FRESH = 'stop_then_fresh'
    RETRY = 'retry'
```

### `WatchdogEvidence`

> Evidence about the watchdog that may have survived its runtime host.

```python
# app/control/watchdog_recovery.py
@dataclass(frozen=True, slots=True)
class WatchdogEvidence:
    pid_alive: bool | None
    identity_verified: bool = False
    adoption_failed: bool = False
```

### `RecoveryAssessment`

```python
# app/control/watchdog_recovery.py
@dataclass(frozen=True, slots=True)
class RecoveryAssessment:
    action: RecoveryAction
    reason: str
    evidence: dict[str, object]
```

### `WatchdogRecoveryCoordinator`

> Collect independent process, identity, and hardware-lease evidence.

```python
# app/control/watchdog_recovery.py
class WatchdogRecoveryCoordinator:

    def __init__(self, *, hardware_lock_dir: str | Path, pid_alive: Callable[[int], bool]=pid_is_alive, control_client_factory: Callable[..., WatchdogControlClient]=WatchdogControlClient, terminate_pid: Callable[[int], None]=_kill_pid) -> None: ...

    def assess(self, ownership: RuntimeOwnership, manifest: Manifest) -> RecoveryAssessment: ...

    def stop_exact_watchdog(self, ownership: RuntimeOwnership, manifest: Manifest, *, recovery_id: str, timeout_seconds: float | None=None) -> bool: ...

    def _leases_are_free(self, manifest: Manifest) -> bool: ...
```

<a id="module-13"></a>

## `app/database.py`

[Source](../app/database.py) · 1 class definition(s)

### `Base`

> Declarative base for all persisted models.

```python
# app/database.py
class Base(DeclarativeBase):
    ...
```

<a id="module-14"></a>

## `app/discovery/pod_scan.py`

[Source](../app/discovery/pod_scan.py) · 2 class definition(s)

### `DiscoveredDevice`

> Normalized descriptor for one discovered POD serial device.

```python
# app/discovery/pod_scan.py
@dataclass(frozen=True, slots=True)
class DiscoveredDevice:
    type: DeviceType
    port: str
    hardware_id: str | None
    label: str
    availability: str
```

### `PodProbe`

> Raw result of trying to talk to one serial port as a POD device.

```python
# app/discovery/pod_scan.py
@dataclass(frozen=True, slots=True)
class PodProbe:
    opened: bool
    pinged: bool
    type_number: int | None
    hardware_id: str | None
```

<a id="module-15"></a>

## `app/domain/enums.py`

[Source](../app/domain/enums.py) · 17 class definition(s)

### `SessionStatus`

> Session lifecycle for a single, non-restartable run.

```python
# app/domain/enums.py
class SessionStatus(StrEnum):
    PREPARING = 'preparing'
    SCHEDULED = 'scheduled'
    STARTING = 'starting'
    ACTIVE = 'active'
    STOPPING = 'stopping'
    COMPLETED = 'completed'
    CANCELLED = 'cancelled'
```

### `HealthStatus`

> Action-focused overall status of ``HealthState``.

```python
# app/domain/enums.py
class HealthStatus(StrEnum):
    HEALTHY = 'healthy'
    RECOVERING = 'recovering'
    NEEDS_ACTION = 'needs_action'
    UNKNOWN = 'unknown'
```

### `PolicyMode`

> Recovery policy mode.

```python
# app/domain/enums.py
class PolicyMode(StrEnum):
    RECOMMEND = 'recommend'
    AUTOMATE = 'automate'
```

### `StreamStatus`

> Runtime host observation of a device stream.

```python
# app/domain/enums.py
class StreamStatus(StrEnum):
    HEALTHY = 'healthy'
    SUSPECT = 'suspect'
    UNHEALTHY = 'unhealthy'
```

### `CommsStatus`

> The dataflow runtime host's OWN view of its link to the watchdog driver.

```python
# app/domain/enums.py
class CommsStatus(StrEnum):
    CURRENT = 'current'
    DELAYED = 'delayed'
    UNREACHABLE = 'unreachable'
    STOPPED = 'stopped'
```

### `LinkStatus`

> The control-plane's status report on whether it can reach a dataflow host.

```python
# app/domain/enums.py
class LinkStatus(StrEnum):
    REACHABLE = 'reachable'
    DELAYED = 'delayed'
    UNREACHABLE = 'unreachable'
```

### `HealthState`

> Operator-facing overall session health — the at-a-glance badge.

```python
# app/domain/enums.py
class HealthState(StrEnum):
    HEALTHY = 'healthy'
    DELAYED = 'delayed'
    UNREACHABLE = 'unreachable'
    STOPPED = 'stopped'
    RECOVERING = 'recovering'
    FAILED = 'failed'
    UNKNOWN = 'unknown'
```

### `IncidentStatus`

> Operator-facing incident lifecycle.

```python
# app/domain/enums.py
class IncidentStatus(StrEnum):
    OPEN = 'open'
    ACKNOWLEDGED = 'acknowledged'
    RESOLVED = 'resolved'
```

### `GapConfidence`

> How confidently the control plane can describe a recovery gap.

```python
# app/domain/enums.py
class GapConfidence(StrEnum):
    CONFIRMED = 'confirmed'
    UNCERTAIN = 'uncertain'
```

### `DeviceType`

> Supported hardware device type keys.

```python
# app/domain/enums.py
class DeviceType(StrEnum):
    UNKNOWN = 'unknown'
    POD8206HR = 'pod8206hr'
    POD8229 = 'pod8229'
    POD8274D = 'pod8274d'
    POD8401HR = 'pod8401hr'
    POD8480SC = 'pod8480sc'
```

### `DeviceClaimState`

> Control-plane pool state for a persisted physical device config.

```python
# app/domain/enums.py
class DeviceClaimState(StrEnum):
    FREE = 'free'
    STARTING = 'starting'
    CLAIMED = 'claimed'
```

### `SinkType`

> Supported data sink type keys.

```python
# app/domain/enums.py
class SinkType(StrEnum):
    CSV = 'csv'
    EDF = 'edf'
    PVFS = 'pvfs'
    INFLUX = 'influx'
    QUEST = 'quest'
    PLOT = 'plot'
```

### `SinkCategory`

> Stable behavioral grouping for a sink type.

```python
# app/domain/enums.py
class SinkCategory(StrEnum):
    FILE = 'file'
    SERVICE = 'service'
    PLOT = 'plot'
```

### `OperationScope`

> The conflict domain an operation locks while active.

```python
# app/domain/enums.py
class OperationScope(StrEnum):
    DATAFLOW = 'dataflow'
    STREAM = 'stream'
```

### `OperationState`

> Durable state machine for state-changing runtime operations.

```python
# app/domain/enums.py
class OperationState(StrEnum):
    QUEUED = 'queued'
    CLAIMED = 'claimed'
    DISPATCHED = 'dispatched'
    RUNNING = 'running'
    VERIFYING = 'verifying'
    SUCCEEDED = 'succeeded'
    FAILED = 'failed'
    UNCERTAIN = 'uncertain'
```

### `RuntimeOwnershipState`

> Control-plane ownership state for a runtime host process.

```python
# app/domain/enums.py
class RuntimeOwnershipState(StrEnum):
    STARTING = 'starting'
    RUNNING = 'running'
    ADOPTED = 'adopted'
    RECOVERING = 'recovering'
    STOPPING = 'stopping'
    STOPPED = 'stopped'
    UNCERTAIN = 'uncertain'
```

### `WatchdogProcessState`

> Control-plane view of the currently active watchdog process for a runtime host. Distinct from ``RuntimeOwnershipState``: a runtime host can stay ``running`` across multiple watchdog-process respawns.

```python
# app/domain/enums.py
class WatchdogProcessState(StrEnum):
    STARTING = 'starting'
    RUNNING = 'running'
    ADOPTED = 'adopted'
    STOPPING = 'stopping'
    STOPPED = 'stopped'
    CRASHED = 'crashed'
    UNCERTAIN = 'uncertain'
```

<a id="module-16"></a>

## `app/domain/errors.py`

[Source](../app/domain/errors.py) · 35 class definition(s)

### `SessionNotFound`

```python
# app/domain/errors.py
class SessionNotFound(Exception):

    def __init__(self, session_id: int): ...
```

### `SessionNoteNotFound`

```python
# app/domain/errors.py
class SessionNoteNotFound(Exception):

    def __init__(self, session_id: int, note_id: int): ...
```

### `SessionRunRequestConflict`

> An idempotency key was reused for a different run request.

```python
# app/domain/errors.py
class SessionRunRequestConflict(Exception):
    code = 'session_run_request_conflict'

    def __init__(self, request_key: str): ...
```

### `CommandInFlight`

```python
# app/domain/errors.py
class CommandInFlight(Exception):

    def __init__(self, session_id: int, *, code: str='command_in_flight', details: dict | None=None): ...
```

### `RecoveryCommandNotAllowed`

> A recovery command did not match current, actionable telemetry.

```python
# app/domain/errors.py
class RecoveryCommandNotAllowed(Exception):

    def __init__(self, message: str, *, details: dict | None=None): ...
```

### `InvalidTransition`

```python
# app/domain/errors.py
class InvalidTransition(Exception):

    def __init__(self, current): ...
```

### `EmptySession`

```python
# app/domain/errors.py
class EmptySession(Exception):

    def __init__(self, session_id: int): ...
```

### `RuntimeStartupFailed`

> A runtime child reported a typed failure before becoming ready.

```python
# app/domain/errors.py
class RuntimeStartupFailed(RuntimeError):
    code = 'runtime_startup_failed'

    def __init__(self, *, error_type: str, message: str, device_id=None, sink_id=None, sink_type=None): ...
```

### `OperationNotFound`

```python
# app/domain/errors.py
class OperationNotFound(Exception):

    def __init__(self, operation_id: str): ...
```

### `OperationResolutionError`

```python
# app/domain/errors.py
class OperationResolutionError(Exception):

    def __init__(self, operation_id: str, reason: str): ...
```

### `UnknownConfigType`

```python
# app/domain/errors.py
class UnknownConfigType(Exception):

    def __init__(self, category: str, type_key: str): ...
```

### `UnsupportedDeviceType`

```python
# app/domain/errors.py
class UnsupportedDeviceType(Exception):

    def __init__(self, device_type: str): ...
```

### `DeviceTemplateNotFound`

```python
# app/domain/errors.py
class DeviceTemplateNotFound(Exception):

    def __init__(self, name: str): ...
```

### `DeviceTemplateNameExists`

```python
# app/domain/errors.py
class DeviceTemplateNameExists(ValueError):

    def __init__(self, name: str): ...
```

### `DeviceConfigNotFound`

```python
# app/domain/errors.py
class DeviceConfigNotFound(Exception):

    def __init__(self, config_id: int): ...
```

### `DeviceConfigExists`

```python
# app/domain/errors.py
class DeviceConfigExists(ValueError):

    def __init__(self, device_type: str, hardware_id: str): ...
```

### `DeviceNicknameExists`

```python
# app/domain/errors.py
class DeviceNicknameExists(ValueError):

    def __init__(self, nickname: str): ...
```

### `DeviceConfigNotFree`

```python
# app/domain/errors.py
class DeviceConfigNotFree(Exception):

    def __init__(self, config_id: int): ...
```

### `DeviceClaimConflict`

```python
# app/domain/errors.py
class DeviceClaimConflict(Exception):

    def __init__(self, config_id: int, *, claimed_session_id: int | None): ...
```

### `InvalidHardwareId`

```python
# app/domain/errors.py
class InvalidHardwareId(ValueError):

    def __init__(self, hardware_id: str): ...
```

### `InvalidSessionEntry`

```python
# app/domain/errors.py
class InvalidSessionEntry(ValueError):

    def __init__(self, field: str, message: str): ...
```

### `UnresolvableSession`

```python
# app/domain/errors.py
class UnresolvableSession(Exception):

    def __init__(self, session_id: int, missing_config: str): ...
```

### `SinkLocationExists`

> A device flow's sink_location already has a file at it before a run.

```python
# app/domain/errors.py
class SinkLocationExists(Exception):

    def __init__(self, sink_location: str, *, nickname: str | None=None, suggested_location: str | None=None, flow_index: int | None=None, sink_index: int | None=None): ...
```

### `SinkParentUnavailable`

> A sink path names a parent that cannot accept a new output file.

```python
# app/domain/errors.py
class SinkParentUnavailable(Exception):

    def __init__(self, sink_location: str, *, directory: str, reason: str, nickname: str | None=None) -> None: ...
```

### `UnknownDataflow`

```python
# app/domain/errors.py
class UnknownDataflow(Exception):

    def __init__(self, dataflow_id: str): ...
```

### `RuntimeNotTracked`

> The supervisor has no in-memory record of a runtime for this dataflow.

```python
# app/domain/errors.py
class RuntimeNotTracked(Exception):

    def __init__(self, dataflow_id: str): ...
```

### `StopProofMissing`

> A managed stop tore the process down but found no durable proof of a clean stop. Claims and runtime identity stay untouched and the session stays ACTIVE (retryable); ``--force`` is the only way to resolve it.

```python
# app/domain/errors.py
class StopProofMissing(RuntimeError):

    def __init__(self, dataflow_id: str, *, runtime_id: str) -> None: ...
```

### `StaleWatchdogReport`

> A watchdog-state write named a ``watchdog_id`` that is not the active one.

```python
# app/domain/errors.py
class StaleWatchdogReport(Exception):

    def __init__(self, runtime_id: str, *, reported_watchdog_id: str, active_watchdog_id: str | None): ...
```

### `IncidentNotFound`

```python
# app/domain/errors.py
class IncidentNotFound(Exception):

    def __init__(self, incident_id: str): ...
```

### `SessionTemplateNotFound`

```python
# app/domain/errors.py
class SessionTemplateNotFound(Exception):

    def __init__(self, reference: str): ...
```

### `SessionTemplateNameExists`

```python
# app/domain/errors.py
class SessionTemplateNameExists(ValueError):

    def __init__(self, name: str): ...
```

### `SessionTemplateReconciliationRetry`

> The template catalog changed repeatedly while reconciliation was committing.

```python
# app/domain/errors.py
class SessionTemplateReconciliationRetry(Exception):

    def __init__(self): ...
```

### `SessionTemplateDuplicate`

> A create/import matches an existing registered template definition.

```python
# app/domain/errors.py
class SessionTemplateDuplicate(SessionTemplateNameExists):
    code = 'duplicate_template'

    def __init__(self, existing_template: dict, current_state: str, allowed_actions: list[str]): ...
```

### `SessionTemplateStateConflict`

> An action is not legal from the template's current reconciled state.

```python
# app/domain/errors.py
class SessionTemplateStateConflict(SessionTemplateNameExists):
    code = 'template_state_conflict'

    def __init__(self, message: str, current_state: str, allowed_actions: list[str]): ...
```

### `SessionTemplateRunBlocked`

> A template exists, but its current revision cannot safely produce a run.

```python
# app/domain/errors.py
class SessionTemplateRunBlocked(SessionTemplateStateConflict):
    code = 'session_template_run_blocked'

    def __init__(self, message: str, current_state: str, allowed_actions: list[str], run_blockers: list[dict]): ...
```

<a id="module-17"></a>

## `app/finalizer_process/driver.py`

[Source](../app/finalizer_process/driver.py) · 1 class definition(s)

### `FinalizerProcessDriver`

> Own exactly one finalizer child and replace it after an unexpected exit.

```python
# app/finalizer_process/driver.py
class FinalizerProcessDriver:

    def __init__(self, *, config_name: str | None=None, ready_timeout_seconds: float=10.0, poll_interval_seconds: float=1.0, popen: Callable[..., subprocess.Popen]=subprocess.Popen, start_monitor: bool=True) -> None: ...

    @property
    def process(self) -> subprocess.Popen | None: ...

    def start(self) -> None: ...

    def check_and_restart(self) -> bool: ...

    def stop(self) -> None: ...

    def _monitor_loop(self) -> None: ...

    def _spawn_locked(self) -> None: ...
```

<a id="module-18"></a>

## `app/logging_config.py`

[Source](../app/logging_config.py) · 1 class definition(s)

### `SessionDiagnosticJsonlHandler`

> Append already-redacted records to a session/layer JSONL file.

```python
# app/logging_config.py
class SessionDiagnosticJsonlHandler(logging.Handler):

    def __init__(self, root: str | os.PathLike[str], *, layer: str, default_context: Mapping[str, Any] | None=None) -> None: ...

    def emit(self, record: logging.LogRecord) -> None: ...
```

<a id="module-19"></a>

## `app/models/backend_event.py`

[Source](../app/models/backend_event.py) · 1 class definition(s)

### `BackendEvent`

> Durable, ordered event log entry; its autoincrement id is the SSE cursor.

```python
# app/models/backend_event.py
class BackendEvent(db.Model):
    __tablename__ = 'backend_events'
    id = db.Column(db.Integer, primary_key=True)
    event_type = db.Column(db.String(64), nullable=False)
    session_id = db.Column(db.Integer, db.ForeignKey('sessions.id'), nullable=False, index=True)
    dataflow_id = db.Column(db.String(64), nullable=False, index=True)
    runtime_id = db.Column(db.String(64), nullable=True)
    watchdog_id = db.Column(db.String(64), nullable=True, index=True)
    report_id = db.Column(db.String(64), nullable=True)
    recovery_id = db.Column(db.String(64), nullable=True, index=True)
    sequence = db.Column(db.Integer, nullable=True)
    phase = db.Column(db.String(32), nullable=True)
    comms = db.Column(db.String(32), nullable=True)
    payload = db.Column(db.JSON, nullable=False)
    received_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))
    __table_args__ = (db.UniqueConstraint('dataflow_id', 'sequence', name='uq_backend_events_dataflow_sequence'), db.UniqueConstraint('report_id', name='uq_backend_events_report_id'), db.Index('ix_backend_events_session_id_id', 'session_id', 'id'))
```

<a id="module-20"></a>

## `app/models/device_config.py`

[Source](../app/models/device_config.py) · 1 class definition(s)

### `DeviceConfig`

> Persisted, port-bound configuration for one physical device.

```python
# app/models/device_config.py
class DeviceConfig(db.Model):
    __tablename__ = 'device_configs'
    __table_args__ = (db.UniqueConstraint('device_type', 'hardware_id', name='uq_device_configs_device_type_hardware_id'),)
    id = db.Column(db.Integer, primary_key=True)
    device_type = db.Column(db.Enum(DeviceType, values_callable=_enum_values), nullable=False, index=True)
    hardware_id = db.Column(db.String(255), nullable=False, index=True)
    port = db.Column(db.String(255), nullable=False)
    parameters = db.Column(db.JSON, nullable=False, default=dict)
    color = db.Column(db.String(7), nullable=False, default=_random_color)
    nickname = db.Column(db.String(255), nullable=True)
    source_template = db.Column(db.String(1024), nullable=True)
    source_template_hash = db.Column(db.String(64), nullable=True)
    source_template_history = db.Column(db.String(1024), nullable=True)
    claim_state = db.Column(db.Enum(DeviceClaimState, values_callable=_enum_values), nullable=False, default=DeviceClaimState.FREE, index=True)
    claimed_session_id = db.Column(db.Integer, db.ForeignKey('sessions.id'), nullable=True, index=True)
    claim_expires_at = db.Column(db.DateTime(timezone=True), nullable=True, index=True)
    created_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))
    updated_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC), onupdate=lambda: datetime.now(UTC))
```

<a id="module-21"></a>

## `app/models/device_registration.py`

[Source](../app/models/device_registration.py) · 1 class definition(s)

### `DeviceRegistration`

> Operator name registered before a physical device is configured.

```python
# app/models/device_registration.py
class DeviceRegistration(db.Model):
    __tablename__ = 'device_registrations'
    __table_args__ = (db.UniqueConstraint('device_type', 'hardware_id', name='uq_device_registrations_device_type_hardware_id'),)
    id = db.Column(db.Integer, primary_key=True)
    device_type = db.Column(db.Enum(DeviceType, values_callable=_enum_values), nullable=False, index=True)
    hardware_id = db.Column(db.String(255), nullable=False, index=True)
    nickname = db.Column(db.String(255), nullable=False, unique=True, index=True)
    device_config_id = db.Column(db.Integer, db.ForeignKey('device_configs.id', ondelete='SET NULL'), nullable=True, unique=True, index=True)
    created_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))
    updated_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC), onupdate=lambda: datetime.now(UTC))
```

<a id="module-22"></a>

## `app/models/device_seen.py`

[Source](../app/models/device_seen.py) · 1 class definition(s)

### `DeviceSeen`

> One row per discovered device per scan — discovery evidence, not ownership.

```python
# app/models/device_seen.py
class DeviceSeen(db.Model):
    __tablename__ = 'device_seen'
    id = db.Column(db.Integer, primary_key=True)
    physical_device_id = db.Column(db.String(255), nullable=False, index=True)
    scan_id = db.Column(db.String(64), nullable=False, index=True)
    seen_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC))
    port = db.Column(db.String(255), nullable=False)
    availability = db.Column(db.String(16), nullable=False)
    display_label = db.Column(db.String(255), nullable=True)
    warnings_json = db.Column(db.JSON, nullable=True)
    raw_json = db.Column(db.JSON, nullable=True)
```

<a id="module-23"></a>

## `app/models/device_template.py`

[Source](../app/models/device_template.py) · 1 class definition(s)

### `DeviceTemplate`

```python
# app/models/device_template.py
@dataclass(slots=True)
class DeviceTemplate:
    name: str
    file_path: str
    type: str
    content: dict[str, Any]
    content_hash: str
    created_at: datetime | None = None
    modified_at: datetime | None = None
    status: str = 'VALID'
    validation_error: str | None = None
```

<a id="module-24"></a>

## `app/models/experiment.py`

[Source](../app/models/experiment.py) · 1 class definition(s)

### `Experiment`

> Organizational grouping for sessions; never a runtime owner.

```python
# app/models/experiment.py
class Experiment(db.Model):
    __tablename__ = 'experiments'
    id = db.Column(db.String(64), primary_key=True, default=lambda: uuid4().hex)
    name = db.Column(db.String(255, collation='NOCASE'), nullable=False, unique=True, index=True)
    description = db.Column(db.Text, nullable=True)
    archived_at = db.Column(db.DateTime(timezone=True), nullable=True)
    created_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC))
    updated_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC), onupdate=lambda: datetime.now(UTC))
```

<a id="module-25"></a>

## `app/models/incident.py`

[Source](../app/models/incident.py) · 1 class definition(s)

### `Incident`

> Operator-facing failure or recovery event tied to a session/dataflow.

```python
# app/models/incident.py
class Incident(db.Model):
    __tablename__ = 'incidents'
    id = db.Column(db.Integer, primary_key=True)
    incident_id = db.Column(db.String(64), nullable=False, unique=True, index=True)
    session_id = db.Column(db.Integer, db.ForeignKey('sessions.id'), nullable=False, index=True)
    dataflow_id = db.Column(db.String(64), nullable=False, index=True)
    device_id = db.Column(db.String(255), nullable=True, index=True)
    sink_id = db.Column(db.String(255), nullable=True)
    runtime_id = db.Column(db.String(64), nullable=True)
    operation_id = db.Column(db.String(64), nullable=True)
    recovery_id = db.Column(db.String(64), nullable=True, index=True)
    status = db.Column(db.String(32), nullable=False, default=IncidentStatus.OPEN.value, index=True)
    reason = db.Column(db.String(255), nullable=False)
    policy = db.Column(db.String(32), nullable=True)
    details = db.Column(db.JSON, nullable=True)
    opened_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))
    acknowledged_at = db.Column(db.DateTime(timezone=True), nullable=True)
    acknowledged_by = db.Column(db.String(255), nullable=True)
    acknowledgement_note = db.Column(db.Text, nullable=True)
    resolved_at = db.Column(db.DateTime(timezone=True), nullable=True)
    resolution = db.Column(db.String(255), nullable=True)
```

<a id="module-26"></a>

## `app/models/operation.py`

[Source](../app/models/operation.py) · 1 class definition(s)

### `Operation`

> Durable ledger row for one state-changing runtime operation.

```python
# app/models/operation.py
class Operation(db.Model):
    __tablename__ = 'operations'
    __table_args__ = (db.UniqueConstraint('dataflow_id', 'request_key', name='uq_operations_dataflow_request_key'),)
    id = db.Column(db.Integer, primary_key=True)
    operation_id = db.Column(db.String(64), nullable=False, unique=True, index=True)
    request_key = db.Column(db.String(128), nullable=False)
    session_id = db.Column(db.Integer, db.ForeignKey('sessions.id'), nullable=False, index=True)
    dataflow_id = db.Column(db.String(64), nullable=False, index=True)
    scope = db.Column(db.Enum(OperationScope, values_callable=_enum_values), nullable=False, index=True)
    target_device_id = db.Column(db.String(255), nullable=True, index=True)
    command = db.Column(db.String(64), nullable=False)
    request_id = db.Column(db.String(64), nullable=True)
    command_id = db.Column(db.String(64), nullable=False, index=True)
    watchdog_id = db.Column(db.String(64), nullable=True)
    recovery_id = db.Column(db.String(64), nullable=True, index=True)
    runtime_id = db.Column(db.String(64), nullable=True, index=True)
    manifest_hash = db.Column(db.String(64), nullable=True)
    state = db.Column(db.Enum(OperationState, values_callable=_enum_values), nullable=False, default=OperationState.QUEUED, index=True)
    queued_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))
    claimed_at = db.Column(db.DateTime(timezone=True), nullable=True)
    dispatched_at = db.Column(db.DateTime(timezone=True), nullable=True)
    running_at = db.Column(db.DateTime(timezone=True), nullable=True)
    verifying_at = db.Column(db.DateTime(timezone=True), nullable=True)
    finished_at = db.Column(db.DateTime(timezone=True), nullable=True)
    error_code = db.Column(db.String(64), nullable=True)
    error_message = db.Column(db.String(1024), nullable=True)
    details = db.Column(db.JSON, nullable=True)
    resolved_by = db.Column(db.String(255), nullable=True)
    resolved_at = db.Column(db.DateTime(timezone=True), nullable=True)
    resolution_note = db.Column(db.String(1024), nullable=True)
    created_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))
    updated_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC), onupdate=lambda: datetime.now(UTC))
```

<a id="module-27"></a>

## `app/models/output_file.py`

[Source](../app/models/output_file.py) · 1 class definition(s)

### `OutputFile`

> Metadata row for one physical output component of a logical sink output.

```python
# app/models/output_file.py
class OutputFile(db.Model):
    __tablename__ = 'output_files'
    id = db.Column(db.Integer, primary_key=True)
    output_id = db.Column(db.String(36), nullable=False, unique=True, index=True)
    logical_sink_id = db.Column(db.String(36), nullable=False, index=True)
    segment_index = db.Column(db.Integer, nullable=False, default=0)
    previous_output_id = db.Column(db.String(36), nullable=True)
    final_output_id = db.Column(db.String(36), nullable=True)
    session_id = db.Column(db.Integer, db.ForeignKey('sessions.id'), nullable=True, index=True)
    dataflow_id = db.Column(db.String(255), nullable=False, index=True)
    device_id = db.Column(db.String(255), nullable=True)
    sink_id = db.Column(db.String(255), nullable=True)
    sink_type = db.Column(db.String(64), nullable=False)
    path = db.Column(db.String(1024), nullable=False, unique=True, index=True)
    schema_hash = db.Column(db.String(64), nullable=True)
    status = db.Column(db.String(16), nullable=False, default='open')
    acquisition_state = db.Column(db.String(16), nullable=False, default='open')
    artifact_state = db.Column(db.String(16), nullable=False, default='not_required')
    termination_reason = db.Column(db.String(32), nullable=True)
    delivery_state = db.Column(db.String(16), nullable=True)
    byte_offset = db.Column(db.Integer, nullable=False, default=0)
    row_offset = db.Column(db.Integer, nullable=False, default=0)
    byte_loss = db.Column(db.Integer, nullable=False, default=0)
    sample_loss = db.Column(db.Integer, nullable=False, default=0)
    finalization_id = db.Column(db.String(64), nullable=True)
    finalizer_fence_token = db.Column(db.BigInteger, nullable=True)
    finalized_at = db.Column(db.DateTime(timezone=True), nullable=True)
    created_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))
    __table_args__ = (db.UniqueConstraint('logical_sink_id', 'segment_index', name='uq_output_files_logical_segment'), db.UniqueConstraint('logical_sink_id', 'path', name='uq_output_files_logical_path'), db.CheckConstraint('previous_output_id IS NULL OR previous_output_id <> output_id', name='ck_output_files_no_self_predecessor'))
```

<a id="module-28"></a>

## `app/models/recovery_gap.py`

[Source](../app/models/recovery_gap.py) · 1 class definition(s)

### `RecoveryGap`

> Persisted output continuity gap around a recovery boundary.

```python
# app/models/recovery_gap.py
class RecoveryGap(db.Model):
    __tablename__ = 'recovery_gaps'
    id = db.Column(db.Integer, primary_key=True)
    gap_id = db.Column(db.String(64), nullable=False, unique=True, index=True)
    incident_id = db.Column(db.String(64), db.ForeignKey('incidents.incident_id'), nullable=True, index=True)
    session_id = db.Column(db.Integer, db.ForeignKey('sessions.id'), nullable=False, index=True)
    dataflow_id = db.Column(db.String(64), nullable=False, index=True)
    device_id = db.Column(db.String(255), nullable=True, index=True)
    sink_id = db.Column(db.String(255), nullable=True)
    operation_id = db.Column(db.String(64), nullable=True)
    recovery_id = db.Column(db.String(64), nullable=True, index=True)
    previous_segment_id = db.Column(db.String(128), nullable=True)
    next_segment_id = db.Column(db.String(128), nullable=True)
    boundary_kind = db.Column(db.String(32), nullable=True, index=True)
    boundary_version = db.Column(db.Integer, nullable=True)
    output_id = db.Column(db.String(36), nullable=True, index=True)
    previous_output_id = db.Column(db.String(36), nullable=True)
    next_output_id = db.Column(db.String(36), nullable=True)
    pre_offset = db.Column(db.JSON, nullable=True)
    post_offset = db.Column(db.JSON, nullable=True)
    boundary_payload = db.Column(db.JSON, nullable=True)
    reason = db.Column(db.String(255), nullable=False)
    policy = db.Column(db.String(32), nullable=True)
    confidence = db.Column(db.String(32), nullable=False, default=GapConfidence.UNCERTAIN.value, index=True)
    gap_start = db.Column(db.JSON, nullable=True)
    gap_end = db.Column(db.JSON, nullable=True)
    details = db.Column(db.JSON, nullable=True)
    created_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))
```

<a id="module-29"></a>

## `app/models/runtime_manifest.py`

[Source](../app/models/runtime_manifest.py) · 1 class definition(s)

### `RuntimeManifest`

> Persisted snapshot of a resolved runtime manifest.

```python
# app/models/runtime_manifest.py
class RuntimeManifest(db.Model):
    __tablename__ = 'runtime_manifests'
    id = db.Column(db.Integer, primary_key=True)
    hash = db.Column(db.String(64), nullable=False, unique=True)
    schema_version = db.Column(db.String(8), nullable=False)
    session_id = db.Column(db.Integer, db.ForeignKey('sessions.id'), nullable=False)
    content = db.Column(db.JSON, nullable=False)
```

<a id="module-30"></a>

## `app/models/runtime_ownership.py`

[Source](../app/models/runtime_ownership.py) · 1 class definition(s)

### `RuntimeOwnership`

> Durable identity and supervision record for one runtime host and watchdog process.

```python
# app/models/runtime_ownership.py
class RuntimeOwnership(db.Model):
    __tablename__ = 'runtime_ownerships'
    id = db.Column(db.Integer, primary_key=True)
    runtime_id = db.Column(db.String(64), nullable=False, unique=True, index=True)
    session_id = db.Column(db.Integer, db.ForeignKey('sessions.id'), nullable=False, index=True)
    dataflow_id = db.Column(db.String(64), nullable=False, index=True)
    manifest_hash = db.Column(db.String(64), nullable=False, index=True)
    pid = db.Column(db.Integer, nullable=True)
    port = db.Column(db.Integer, nullable=True, index=True)
    token = db.Column(db.String(128), nullable=True)
    state = db.Column(db.Enum(RuntimeOwnershipState, values_callable=_enum_values), nullable=False, default=RuntimeOwnershipState.STARTING, index=True)
    started_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))
    last_seen_at = db.Column(db.DateTime(timezone=True), nullable=True)
    adopted_at = db.Column(db.DateTime(timezone=True), nullable=True)
    stopped_at = db.Column(db.DateTime(timezone=True), nullable=True)
    details = db.Column(db.JSON, nullable=True)
    watchdog_id = db.Column(db.String(64), nullable=True, index=True)
    watchdog_token_hash = db.Column(db.String(128), nullable=True)
    watchdog_pid = db.Column(db.Integer, nullable=True)
    watchdog_control_port = db.Column(db.Integer, nullable=True)
    watchdog_state = db.Column(db.Enum(WatchdogProcessState, values_callable=_enum_values), nullable=True, index=True)
    watchdog_outbox_path = db.Column(db.String(255), nullable=True)
    watchdog_last_seen_at = db.Column(db.DateTime(timezone=True), nullable=True)
    watchdog_adopted_at = db.Column(db.DateTime(timezone=True), nullable=True)
    watchdog_exit_details = db.Column(db.JSON, nullable=True)
```

<a id="module-31"></a>

## `app/models/session.py`

[Source](../app/models/session.py) · 1 class definition(s)

### `Session`

> Database model for each session

```python
# app/models/session.py
class Session(db.Model):
    __tablename__ = 'sessions'
    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(255), nullable=False)
    status = db.Column(db.Enum(SessionStatus), nullable=False, default=SessionStatus.PREPARING)
    policy = db.Column(db.Enum(PolicyMode))
    experiment_id = db.Column(db.String(64), db.ForeignKey('experiments.id', ondelete='RESTRICT'), nullable=True)
    notes = db.Column(db.Text, nullable=True)
    schedule = db.Column(db.JSON, nullable=True)
    scheduled_for = db.Column(db.DateTime(timezone=True), nullable=True, index=True)
    schedule_claim_token = db.Column(db.String(64), nullable=True)
    schedule_claim_expires_at = db.Column(db.DateTime(timezone=True), nullable=True, index=True)
    cancellation_details = db.Column(db.JSON, nullable=True)
    cancelled_at = db.Column(db.DateTime(timezone=True), nullable=True)
    device_flows = db.Column(db.JSON, nullable=False, default=list)
    command_in_flight = db.Column(db.Boolean, nullable=False, default=False)
    command_id = db.Column(db.String(64))
    dataflow_id = db.Column(db.String(64))
    watchdog_id = db.Column(db.String(64))
    runtime_port = db.Column(db.Integer, nullable=True)
    runtime_token = db.Column(db.String(128), nullable=True)
    source_template_id = db.Column(db.String(64), nullable=True)
    source_template_name = db.Column(db.String(255), nullable=True)
    source_template_ref = db.Column(db.String(1024), nullable=True)
    source_template_hash = db.Column(db.String(64), nullable=True)
    source_template_snapshot = db.Column(db.JSON, nullable=True)
    creation_request_key = db.Column(db.String(128), nullable=True, unique=True, index=True)
    creation_request_fingerprint = db.Column(db.String(64), nullable=True)
    created_at = db.Column(db.DateTime(timezone=True), default=lambda: datetime.now(UTC))
    __table_args__ = (db.Index('ix_sessions_source_template_history', 'source_template_id', 'created_at', 'id'), db.Index('ix_sessions_status_scheduled_for', 'status', 'scheduled_for'))
```

<a id="module-32"></a>

## `app/models/session_activity_entry.py`

[Source](../app/models/session_activity_entry.py) · 1 class definition(s)

### `SessionActivityEntry`

> Durable, human-readable history for one session.

```python
# app/models/session_activity_entry.py
class SessionActivityEntry(db.Model):
    __tablename__ = 'session_activity_entries'
    id = db.Column(db.Integer, primary_key=True)
    activity_id = db.Column(db.String(64), nullable=False, unique=True, index=True)
    session_id = db.Column(db.Integer, db.ForeignKey('sessions.id', ondelete='CASCADE'), nullable=False, index=True)
    dataflow_id = db.Column(db.String(64), nullable=True, index=True)
    kind = db.Column(db.String(64), nullable=False, index=True)
    category = db.Column(db.String(32), nullable=False, index=True)
    severity = db.Column(db.String(16), nullable=False, index=True)
    title = db.Column(db.String(160), nullable=False)
    summary = db.Column(db.String(1024), nullable=False)
    source_type = db.Column(db.String(64), nullable=False)
    source_id = db.Column(db.String(128), nullable=False)
    operation_id = db.Column(db.String(64), nullable=True, index=True)
    incident_id = db.Column(db.String(64), nullable=True, index=True)
    gap_id = db.Column(db.String(64), nullable=True, index=True)
    command_id = db.Column(db.String(64), nullable=True, index=True)
    recovery_id = db.Column(db.String(64), nullable=True, index=True)
    details = db.Column(db.JSON, nullable=True)
    occurred_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC))
    created_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC))
    __table_args__ = (db.UniqueConstraint('session_id', 'source_type', 'source_id', 'kind', name='uq_session_activity_session_source_kind'), db.Index('ix_session_activity_session_occurred', 'session_id', 'occurred_at', 'id'))
```

<a id="module-33"></a>

## `app/models/session_note.py`

[Source](../app/models/session_note.py) · 1 class definition(s)

### `SessionNote`

> Operator annotation owned by one session.

```python
# app/models/session_note.py
class SessionNote(db.Model):
    __tablename__ = 'session_notes'
    id = db.Column(db.Integer, primary_key=True)
    session_id = db.Column(db.Integer, db.ForeignKey('sessions.id', ondelete='CASCADE'), nullable=False)
    body = db.Column(db.Text, nullable=False)
    show_timestamp = db.Column(db.Boolean, nullable=False, default=False)
    created_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC))
    updated_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC))
    __table_args__ = (db.Index('ix_session_notes_session_created', 'session_id', 'created_at', 'id'),)
```

<a id="module-34"></a>

## `app/models/session_template.py`

[Source](../app/models/session_template.py) · 2 class definition(s)

### `SessionTemplate`

> Durable identity and observations; never stores runnable template content.

```python
# app/models/session_template.py
class SessionTemplate(db.Model):
    __tablename__ = 'session_templates'
    template_id = db.Column(db.String(64), primary_key=True)
    relative_path = db.Column(db.String(1024), nullable=False, index=True)
    registered_hash = db.Column(db.String(64), nullable=False, index=True)
    observed_hash = db.Column(db.String(64), nullable=True, index=True)
    filesystem_identity = db.Column(db.String(255), nullable=True)
    lifecycle_state = db.Column(db.String(32), nullable=False, default='PENDING', index=True)
    integrity_state = db.Column(db.String(32), nullable=False, default='UNKNOWN', index=True)
    lineage_parent_id = db.Column(db.String(64), db.ForeignKey('session_templates.template_id', ondelete='SET NULL'), nullable=True, index=True)
    created_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC))
    updated_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC), onupdate=lambda: datetime.now(UTC))
    __table_args__ = (db.CheckConstraint("lifecycle_state IN ('PENDING', 'ACTIVE', 'ARCHIVED', 'REPLACED')", name='ck_session_templates_lifecycle_state'), db.CheckConstraint("integrity_state IN ('UNKNOWN', 'MATCHED', 'CHANGED', 'MISSING', 'INVALID')", name='ck_session_templates_integrity_state'), db.Index('uq_session_templates_current_path', 'relative_path', unique=True, sqlite_where=text("lifecycle_state != 'REPLACED'")), db.Index('uq_session_templates_current_hash', 'registered_hash', unique=True, sqlite_where=text("lifecycle_state != 'REPLACED'")))
    dependencies = db.relationship('SessionTemplateDependency', back_populates='template', cascade='all, delete-orphan', passive_deletes=True)

    @property
    def state(self) -> str: ...
```

### `SessionTemplateDependency`

> Resolved dependency fingerprints for one registry identity.

```python
# app/models/session_template.py
class SessionTemplateDependency(db.Model):
    __tablename__ = 'session_template_dependencies'
    id = db.Column(db.Integer, primary_key=True)
    template_id = db.Column(db.String(64), db.ForeignKey('session_templates.template_id', ondelete='CASCADE'), nullable=False, index=True)
    relative_path = db.Column(db.String(1024), nullable=False)
    resolved_hash = db.Column(db.String(64), nullable=False)
    fingerprint = db.Column(db.String(64), nullable=False, index=True)
    resolved_at = db.Column(db.DateTime(timezone=True), nullable=False, default=lambda: datetime.now(UTC))
    template = db.relationship('SessionTemplate', back_populates='dependencies')
```

<a id="module-35"></a>

## `app/output/edf_merger.py`

[Source](../app/output/edf_merger.py) · 1 class definition(s)

### `EdfMergeError`

> A classified reason an EDF merge could not be produced (retryable).

```python
# app/output/edf_merger.py
class EdfMergeError(Exception):
    ...
```

<a id="module-36"></a>

## `app/output/influx_sink.py`

[Source](../app/output/influx_sink.py) · 6 class definition(s)

### `InfluxSinkError`

> Base error for the managed Influx sink; carries the offending ``sink_id``.

```python
# app/output/influx_sink.py
class InfluxSinkError(Exception):

    def __init__(self, sink_id: str | None, message: str) -> None: ...
```

### `InfluxCredentialError`

> The credential environment variable is unset or empty.

```python
# app/output/influx_sink.py
class InfluxCredentialError(InfluxSinkError):

    def __init__(self, sink_id: str | None, env_var: str) -> None: ...
```

### `InfluxUnavailableError`

> The destination failed its readiness check at start (fail-start contract).

```python
# app/output/influx_sink.py
class InfluxUnavailableError(InfluxSinkError):

    def __init__(self, sink_id: str | None, url: str, reason: str) -> None: ...
```

### `_RealInfluxClient`

> Thin adapter over ``influxdb_client`` implementing the write-client contract.

```python
# app/output/influx_sink.py
class _RealInfluxClient:

    def __init__(self, *, url: str, token: str, org: str, bucket: str) -> None: ...

    def ready(self) -> bool: ...

    def write(self, payload: bytes) -> None: ...

    def close(self) -> None: ...
```

### `ManagedInfluxSink`

> Influx sink with worker-side secret resolution and bounded delivery replay.

```python
# app/output/influx_sink.py
class ManagedInfluxSink:

    def __init__(self, *, api_token_env: str, dataflow_id: str, device_id: str | None=None, sink_id: str | None=None, logical_sink_id: str | None=None, acquisition_id: str | None=None, schema_hash: str | None=None, session_id: int | None=None, url: str=DEFAULT_URL, org: str=DEFAULT_ORG, bucket: str=DEFAULT_BUCKET, measurement: str=DEFAULT_MEASUREMENT, observe_on_scheduler: str | None=None, buffer_max_age_seconds: float | None=None, buffer_max_bytes: int | None=None, pod: object=None, secret_resolver: Callable[[str], str | None] | None=None, client_factory: Callable[..., Any] | None=None, delivery_outbox: SinkDeliveryOutbox | None=None, outbox_factory: Callable[[], SinkDeliveryOutbox] | None=None, on_sink_error: Callable[[dict[str, Any]], None] | None=None, reconnect_min_interval_seconds: float=1.0) -> None: ...

    @property
    def sink_key(self) -> str: ...

    @property
    def _device_name(self) -> str: ...

    @property
    def opened(self) -> bool: ...

    def open(self) -> ManagedInfluxSink: ...

    def __enter__(self) -> ManagedInfluxSink: ...

    def __exit__(self, *args: object) -> None: ...

    def close(self) -> None: ...

    def write_row(self, row: Mapping[str, Any]) -> None: ...

    def flush(self, *args: object) -> None: ...

    def replay(self) -> None: ...

    def _deliver(self, payload: bytes) -> None: ...

    def _replay_pending(self) -> None: ...

    def _ensure_connected(self) -> bool: ...

    def _mark_degraded(self, exc: BaseException) -> None: ...

    def bind_error_callback(self, callback: Callable[[dict[str, Any]], None] | None) -> None: ...

    def _report_sink_error(self, *, state: str) -> None: ...

    @property
    def delivery_degraded(self) -> bool: ...

    @property
    def is_degraded(self) -> bool: ...

    def loss_report(self) -> SinkLossReport: ...

    def pending_count(self) -> int: ...

    def get_dict(self) -> dict[str, Any]: ...

    def _resolve_token(self) -> str: ...

    def _resolve_outbox(self) -> SinkDeliveryOutbox: ...

    def _client_ready(self) -> bool: ...

    def _teardown_client(self) -> None: ...

    def _encode(self, timestamp: int, fields: Mapping[str, Any]) -> bytes: ...
```

### `_suppress`

> Tiny ``contextlib.suppress(Exception)`` without importing at module top.

```python
# app/output/influx_sink.py
class _suppress:

    def __enter__(self) -> None: ...

    def __exit__(self, exc_type: object, *_rest: object) -> bool: ...
```

<a id="module-37"></a>

## `app/output/managed_csv_sink.py`

[Source](../app/output/managed_csv_sink.py) · 6 class definition(s)

### `ManagedCsvSinkError`

> The sink cannot open, resume, or write the requested recording.

```python
# app/output/managed_csv_sink.py
class ManagedCsvSinkError(Exception):
    ...
```

### `ManagedCsvSink`

> Coordinate CSV writing, file ownership, and recovery checks.

```python
# app/output/managed_csv_sink.py
class ManagedCsvSink:
    supports_missing_samples = True

    def __init__(self, *, path: str | Path, dataflow_id: str, fieldnames: list[str], output_id: str | None=None, session_id: int | None=None, device_id: str | None=None, sink_id: str | None=None, schema_hash: str | None=None, pod: object=None, observe_on_scheduler: str | None=None, checkpoint_interval_sec: float=1.0) -> None: ...

    @property
    def opened(self) -> bool: ...

    def open(self) -> ManagedCsvSink: ...

    def close(self) -> None: ...

    def _release_database_context(self) -> None: ...

    def write_row(self, row: dict) -> None: ...

    def flush(self, *args: object) -> None: ...

    def _checkpoint(self) -> None: ...

    def _maybe_checkpoint(self) -> None: ...

    @property
    def managed(self) -> ManagedOutputFile | None: ...

    def get_dict(self) -> dict: ...

    def __enter__(self) -> ManagedCsvSink: ...

    def __exit__(self, *args: object) -> None: ...

    def _resumable_row(self, path: Path) -> OutputFile | None: ...

    def _validate_identity(self, row: OutputFile, path: Path) -> None: ...

    def _prepare_serializer(self) -> None: ...

    def _validate_csv(self, handle, byte_offset: int, row_offset: int) -> int: ...

    def _header_bytes(self) -> bytes: ...

    def _packet_row(self, timestamp: object, packet: object) -> dict[str, object]: ...
```

### `_TextTarget`

> Describe the write(text) method needed by Python's CSV writer.

```python
# app/output/managed_csv_sink.py
class _TextTarget(Protocol):

    def write(self, value: str, /) -> int: ...
```

### `_CountingWriter`

> Count rows only after the CSV writer successfully writes them.

```python
# app/output/managed_csv_sink.py
class _CountingWriter:

    def __init__(self, target: _TextTarget) -> None: ...

    def writerow(self, row: Iterable[object]) -> int: ...
```

### `_CsvRecoveryAdapter`

> Use Morelia to format packets and count rows. ManagedCsvSink owns the file.

```python
# app/output/managed_csv_sink.py
class _CsvRecoveryAdapter:

    def __init__(self, *, pod: object, target: _TextTarget, fieldnames: Sequence[str]) -> None: ...

    @staticmethod
    def validate(*, pod: object, fieldnames: Sequence[str]) -> None: ...

    @property
    def rows_written(self) -> int: ...

    def write_packet(self, timestamp: int, packet: object) -> None: ...
```

### `_CsvTextTarget`

> Send CSV text to ManagedOutputFile as UTF-8 bytes.

```python
# app/output/managed_csv_sink.py
class _CsvTextTarget:

    def __init__(self, managed: ManagedOutputFile) -> None: ...

    def write(self, text: str) -> int: ...
```

<a id="module-38"></a>

## `app/output/managed_edf_sink.py`

[Source](../app/output/managed_edf_sink.py) · 2 class definition(s)

### `ManagedEdfSinkError`

> Raised when an EDF segment cannot be allocated, opened, or reconstructed.

```python
# app/output/managed_edf_sink.py
class ManagedEdfSinkError(Exception):
    ...
```

### `ManagedEdfSink`

> EDF sink backed by exclusively-allocated, immutable, linked segments.

```python
# app/output/managed_edf_sink.py
class ManagedEdfSink:

    def __init__(self, *, path: str | Path, dataflow_id: str, channels: list[str] | None=None, sample_rate: float | None=None, output_id: str | None=None, logical_sink_id: str | None=None, segment_index: int=0, previous_output_id: str | None=None, session_id: int | None=None, device_id: str | None=None, sink_id: str | None=None, schema_hash: str | None=None, pod: object=None, observe_on_scheduler: str | None=None) -> None: ...

    @property
    def opened(self) -> bool: ...

    @property
    def record(self) -> OutputFile | None: ...

    def open(self) -> ManagedEdfSink: ...

    def recover(self, *, termination_reason: str='recovery') -> ManagedEdfSink: ...

    def close(self, *, termination_reason: str='clean') -> None: ...

    def __enter__(self) -> ManagedEdfSink: ...

    def __exit__(self, *args: object) -> None: ...

    def write_frame(self, samples) -> None: ...

    def write_row(self, row: dict) -> None: ...

    def flush(self, *args: object) -> None: ...

    def get_dict(self) -> dict: ...

    @property
    def _record_frames(self) -> int: ...

    def _start_segment(self, managed: ManagedOutputFile) -> None: ...

    def _finalize_segment(self, *, termination_reason: str, acquisition_state: str) -> None: ...

    def _write_buffer(self) -> None: ...

    def _make_writer(self, path: str): ...

    def _write_headers(self) -> None: ...

    def _frame_from_packet(self, packet: object) -> list[float]: ...

    def _resolve_channels_and_rate(self) -> None: ...

    def _release_database_context(self) -> None: ...
```

<a id="module-39"></a>

## `app/output/managed_file.py`

[Source](../app/output/managed_file.py) · 4 class definition(s)

### `OutputFileAlreadyExistsError`

> Path already exists when creating a new managed output file.

```python
# app/output/managed_file.py
class OutputFileAlreadyExistsError(Exception):
    ...
```

### `OutputPathNotWritableError`

> Parent directory does not exist or is not writable.

```python
# app/output/managed_file.py
class OutputPathNotWritableError(Exception):
    ...
```

### `ComponentAllocationError`

> A new file could not be assigned to continue an existing recording.

```python
# app/output/managed_file.py
class ComponentAllocationError(Exception):
    ...
```

### `ManagedOutputFile`

> Wrap a file and track its progress.

```python
# app/output/managed_file.py
class ManagedOutputFile:

    def __init__(self, record: OutputFile, handle: IO[bytes]) -> None: ...

    @property
    def record(self) -> OutputFile: ...

    def write(self, data: bytes) -> int: ...

    def advance_row_offset(self, rows: int) -> None: ...

    def write_buffered(self, data: bytes) -> int: ...

    def checkpoint(self, row_offset: int) -> None: ...

    def flush(self) -> None: ...

    def close(self, *, termination_reason: str | None=None, acquisition_state: str | None=None, row_offset: int | None=None) -> None: ...

    def __enter__(self) -> ManagedOutputFile: ...

    def __exit__(self, *args: object) -> None: ...
```

<a id="module-40"></a>

## `app/output/managed_pvfs_sink.py`

[Source](../app/output/managed_pvfs_sink.py) · 2 class definition(s)

### `ManagedPvfsSinkError`

> Raised when a PVFS segment cannot be allocated, opened, or reconstructed.

```python
# app/output/managed_pvfs_sink.py
class ManagedPvfsSinkError(Exception):
    ...
```

### `ManagedPvfsSink`

> PVFS sink backed by exclusively-allocated, immutable, linked segments.

```python
# app/output/managed_pvfs_sink.py
class ManagedPvfsSink:
    supports_missing_samples = True

    def __init__(self, *, path: str | Path, dataflow_id: str, channels: list[str] | None=None, units: list[str] | None=None, sample_rate: float | None=None, output_id: str | None=None, logical_sink_id: str | None=None, segment_index: int=0, previous_output_id: str | None=None, session_id: int | None=None, device_id: str | None=None, sink_id: str | None=None, schema_hash: str | None=None, pod: object=None, observe_on_scheduler: str | None=None, use_writer_process: bool=False, device_preferences: list[dict] | None=None) -> None: ...

    @property
    def opened(self) -> bool: ...

    @property
    def record(self) -> OutputFile | None: ...

    @property
    def use_writer_process(self) -> bool: ...

    @property
    def writer_alive(self) -> bool: ...

    @property
    def forced_termination(self) -> bool: ...

    def open(self) -> 'ManagedPvfsSink': ...

    def recover(self, *, termination_reason: str='recovery') -> 'ManagedPvfsSink': ...

    def close(self, *, termination_reason: str='clean') -> None: ...

    def __enter__(self) -> 'ManagedPvfsSink': ...

    def __exit__(self, *args: object) -> None: ...

    def bind_error_callback(self, callback: Callable[[dict], None] | None) -> None: ...

    def bind_shutdown_reporter(self, reporter) -> None: ...

    def write_frame(self, samples) -> None: ...

    def write_row(self, row: dict) -> None: ...

    def flush(self, *args: object) -> None: ...

    def get_dict(self) -> dict: ...

    def component_metadata(self) -> dict: ...

    @property
    def _flush_threshold(self) -> int: ...

    def _start_segment(self, managed: ManagedOutputFile) -> None: ...

    def _start_in_process(self, path: str) -> None: ...

    def _start_writer_process(self, path: str) -> None: ...

    def _finalize_segment(self, *, termination_reason: str, acquisition_state: str) -> None: ...

    def _finalize_in_process(self, termination_reason: str) -> str | None: ...

    def _verify_finalized_container(self, path: str) -> None: ...

    def _report_close_failure(self, reason: str) -> None: ...

    def _stop_writer_process(self) -> str | None: ...

    def _emit_shutdown_action(self, phase, action, *, outcome=ShutdownOutcome.ACKNOWLEDGED, reason=None): ...

    def _emit_shutdown_failure(self, action, exc): ...

    def _write_buffer(self) -> None: ...

    def _frame_from_packet(self, packet: object) -> list[float]: ...

    def _mark_record_failed(self, termination_reason: str) -> None: ...

    def _resolve_channels_units_rate(self) -> None: ...

    def _release_database_context(self) -> None: ...
```

<a id="module-41"></a>

## `app/output/plot_sink.py`

[Source](../app/output/plot_sink.py) · 3 class definition(s)

### `PlotTransport`

> Minimal duck-typed publish surface a plot sink needs.

```python
# app/output/plot_sink.py
@runtime_checkable
class PlotTransport(Protocol):

    def publish(self, batch: dict[str, Any]) -> Any: ...
```

### `PlotSinkError`

> Base error for the managed plot sink; carries the offending ``sink_id``.

```python
# app/output/plot_sink.py
class PlotSinkError(Exception):

    def __init__(self, sink_id: str | None, message: str) -> None: ...
```

### `ManagedPlotSink`

> Bounded live-plot producer publishing decimated batches to a browser channel.

```python
# app/output/plot_sink.py
class ManagedPlotSink:

    def __init__(self, *, dataflow_id: str, device_id: str | None=None, sink_id: str | None=None, session_id: int | None=None, schema_hash: str | None=None, chunk_samples: int | None=None, max_display_rate: float | None=None, channel_names: Sequence[str] | None=None, observe_on_scheduler: str | None=None, pod: object=None, transport: PlotTransport | None=None, transport_factory: Callable[[], PlotTransport | None] | None=None) -> None: ...

    @property
    def sink_id(self) -> str | None: ...

    @property
    def opened(self) -> bool: ...

    @property
    def _min_emit_interval(self) -> float: ...

    def open(self) -> ManagedPlotSink: ...

    def __enter__(self) -> ManagedPlotSink: ...

    def __exit__(self, *args: object) -> None: ...

    def close(self) -> None: ...

    def write_row(self, row: Mapping[str, Any]) -> None: ...

    def flush(self, *args: object) -> None: ...

    def _append_sample(self, sample: list[float]) -> None: ...

    def _emit_current(self) -> None: ...

    def _publish(self, batch: dict[str, Any]) -> bool: ...

    @property
    def presentation_connected(self) -> bool: ...

    @property
    def dropped_batches(self) -> int: ...

    @property
    def emitted_batches(self) -> int: ...

    @property
    def is_degraded(self) -> bool: ...

    def pending_count(self) -> int: ...

    def get_state(self) -> dict[str, Any]: ...

    def get_dict(self) -> dict[str, Any]: ...

    def _resolve_channels(self, row: Mapping[str, Any]) -> list[str]: ...

    def _resolve_channels_from_packet(self, packet: object) -> list[str]: ...

    @staticmethod
    def _derive_channel_labels(samples: list[list[float]]) -> list[str]: ...
```

<a id="module-42"></a>

## `app/output/pvfs_merger.py`

[Source](../app/output/pvfs_merger.py) · 2 class definition(s)

### `PvfsMergeError`

> A classified reason a PVFS merge could not be produced (retryable).

```python
# app/output/pvfs_merger.py
class PvfsMergeError(Exception):
    ...
```

### `_Schema`

> The uniform PVFS metadata a compatible chain must share.

```python
# app/output/pvfs_merger.py
class _Schema:
    __slots__ = ('channels', 'units', 'sample_rate', 'experiment_start')

    def __init__(self, channels: tuple[str, ...], units: tuple[str, ...], sample_rate: float, experiment_start: float): ...

    def signature(self) -> tuple: ...
```

<a id="module-43"></a>

## `app/output/quest_sink.py`

[Source](../app/output/quest_sink.py) · 5 class definition(s)

### `QuestSinkError`

> Base error for the managed Quest sink; carries the offending ``sink_id``.

```python
# app/output/quest_sink.py
class QuestSinkError(Exception):

    def __init__(self, sink_id: str | None, message: str) -> None: ...
```

### `QuestUnavailableError`

> The destination failed its reachability check at start (fail-start contract).

```python
# app/output/quest_sink.py
class QuestUnavailableError(QuestSinkError):

    def __init__(self, sink_id: str | None, host: str, port: int, reason: str) -> None: ...
```

### `_RealQuestClient`

> Official QuestDB sender using acknowledged ILP/HTTP writes.

```python
# app/output/quest_sink.py
class _RealQuestClient:

    def __init__(self, *, host: str, port: int) -> None: ...

    def ready(self) -> bool: ...

    def validate_schema(self, table: str) -> None: ...

    def _exec(self, query: str) -> list[list[Any]]: ...

    def write(self, payload: bytes) -> None: ...

    def close(self) -> None: ...
```

### `ManagedQuestSink`

> Quest (QuestDB ILP) sink with bounded delivery replay.

```python
# app/output/quest_sink.py
class ManagedQuestSink:

    def __init__(self, *, dataflow_id: str, device_id: str | None=None, sink_id: str | None=None, logical_sink_id: str | None=None, acquisition_id: str | None=None, schema_hash: str | None=None, session_id: int | None=None, host: str=DEFAULT_HOST, port: int=DEFAULT_PORT, measurement: str=DEFAULT_MEASUREMENT, observe_on_scheduler: str | None=None, buffer_max_age_seconds: float | None=None, buffer_max_bytes: int | None=None, pod: object=None, client_factory: Callable[..., Any] | None=None, delivery_outbox: SinkDeliveryOutbox | None=None, outbox_factory: Callable[[], SinkDeliveryOutbox] | None=None, on_sink_error: Callable[[dict[str, Any]], None] | None=None, reconnect_min_interval_seconds: float=1.0) -> None: ...

    @property
    def sink_key(self) -> str: ...

    @property
    def _device_name(self) -> str: ...

    @property
    def opened(self) -> bool: ...

    def open(self) -> ManagedQuestSink: ...

    def __enter__(self) -> ManagedQuestSink: ...

    def __exit__(self, *args: object) -> None: ...

    def close(self) -> None: ...

    def write_row(self, row: Mapping[str, Any]) -> None: ...

    def flush(self, *args: object) -> None: ...

    def replay(self) -> None: ...

    def _deliver(self, payload: bytes) -> None: ...

    def _replay_pending(self) -> None: ...

    def _ensure_connected(self) -> bool: ...

    def _mark_degraded(self, exc: BaseException) -> None: ...

    def bind_error_callback(self, callback: Callable[[dict[str, Any]], None] | None) -> None: ...

    def _report_sink_error(self, *, state: str) -> None: ...

    @property
    def delivery_degraded(self) -> bool: ...

    @property
    def is_degraded(self) -> bool: ...

    def loss_report(self) -> SinkLossReport: ...

    def pending_count(self) -> int: ...

    def get_dict(self) -> dict[str, Any]: ...

    def _resolve_outbox(self) -> SinkDeliveryOutbox: ...

    def _client_ready(self) -> bool: ...

    def _teardown_client(self) -> None: ...

    def _encode(self, timestamp: int, fields: Mapping[str, Any]) -> bytes: ...
```

### `_suppress`

> Tiny ``contextlib.suppress(Exception)`` without importing at module top.

```python
# app/output/quest_sink.py
class _suppress:

    def __enter__(self) -> None: ...

    def __exit__(self, exc_type: object, *_rest: object) -> bool: ...
```

<a id="module-44"></a>

## `app/repositories/backend_events.py`

[Source](../app/repositories/backend_events.py) · 1 class definition(s)

### `BackendEventRepository`

> Append-only event log; reads are used for SSE replay.

```python
# app/repositories/backend_events.py
class BackendEventRepository:

    def append(self, *, event_type: str, session_id: int, dataflow_id: str, payload: Mapping[str, Any], sequence: int | None=None, runtime_id: str | None=None, watchdog_id: str | None=None, report_id: str | None=None, recovery_id: str | None=None, phase: str | None=None, comms: str | None=None, commit: bool=True) -> int: ...

    def latest_for_session(self, session_id: int) -> BackendEvent | None: ...

    def latest_report_for_session(self, session_id: int) -> BackendEvent | None: ...

    def latest_runtime_report_for_session(self, session_id: int) -> BackendEvent | None: ...

    def latest_direct_telemetry_for_session(self, session_id: int) -> BackendEvent | None: ...

    def latest_direct_telemetry_for_identity(self, dataflow_id: str, *, runtime_id: str, watchdog_id: str) -> BackendEvent | None: ...

    def since(self, session_id: int, after_id: int, limit: int) -> list[BackendEvent]: ...
```

<a id="module-45"></a>

## `app/repositories/device_configs.py`

[Source](../app/repositories/device_configs.py) · 1 class definition(s)

### `DeviceConfigRepository`

> Database access for persisted physical device configs.

```python
# app/repositories/device_configs.py
class DeviceConfigRepository:

    def create(self, *, device_type: DeviceType, hardware_id: str, port: str, parameters: Mapping[str, object] | None=None, nickname: str | None=None, source_template: str | None=None, source_template_hash: str | None=None) -> DeviceConfig: ...

    def get(self, device_config_id: int) -> DeviceConfig | None: ...

    def get_by_identity(self, device_type: DeviceType, hardware_id: str) -> DeviceConfig | None: ...

    def delete(self, row: DeviceConfig) -> None: ...

    def list(self) -> list[DeviceConfig]: ...

    def find_by_hardware_id(self, hardware_id: str) -> list[DeviceConfig]: ...

    def device_type_by_hardware_id(self) -> dict[str, DeviceType]: ...
```

<a id="module-46"></a>

## `app/repositories/device_registrations.py`

[Source](../app/repositories/device_registrations.py) · 1 class definition(s)

### `DeviceRegistrationRepository`

> Database access for pre-configuration device names.

```python
# app/repositories/device_registrations.py
class DeviceRegistrationRepository:

    def get_by_nickname(self, nickname: str) -> DeviceRegistration | None: ...

    def get_by_identity(self, device_type: DeviceType, hardware_id: str) -> DeviceRegistration | None: ...

    def list(self) -> list[DeviceRegistration]: ...

    def get_config_by_identity(self, device_type: DeviceType, hardware_id: str) -> DeviceConfig | None: ...

    def create(self, *, device_type: DeviceType, hardware_id: str, nickname: str, device_config_id: int | None=None) -> DeviceRegistration: ...
```

<a id="module-47"></a>

## `app/repositories/device_seen.py`

[Source](../app/repositories/device_seen.py) · 1 class definition(s)

### `DeviceSeenRepository`

> Database access for per-scan device discovery evidence.

```python
# app/repositories/device_seen.py
class DeviceSeenRepository:

    def record_scan(self, scan_id: str, devices: list[DiscoveredDevice]) -> None: ...
```

<a id="module-48"></a>

## `app/repositories/experiments.py`

[Source](../app/repositories/experiments.py) · 1 class definition(s)

### `ExperimentRepository`

```python
# app/repositories/experiments.py
class ExperimentRepository:

    def get(self, experiment_id: str) -> Experiment | None: ...

    def get_by_name(self, name: str) -> Experiment | None: ...

    def list(self, *, include_archived: bool=False) -> list[Experiment]: ...

    def create(self, *, name: str, description: str | None) -> Experiment: ...

    def references(self, experiment_id: str) -> int: ...

    def update(self, row: Experiment, *, name: str, description: str | None) -> Experiment: ...

    def archive(self, row: Experiment) -> Experiment: ...

    def delete(self, row: Experiment) -> None: ...
```

<a id="module-49"></a>

## `app/repositories/incidents.py`

[Source](../app/repositories/incidents.py) · 1 class definition(s)

### `IncidentRepository`

> Database access for incident history.

```python
# app/repositories/incidents.py
class IncidentRepository:

    def create(self, *, session_id: int, dataflow_id: str, reason: str, incident_id: str | None=None, device_id: str | None=None, sink_id: str | None=None, runtime_id: str | None=None, operation_id: str | None=None, recovery_id: str | None=None, status: IncidentStatus | str=IncidentStatus.OPEN, policy: str | None=None, details: Mapping[str, Any] | None=None) -> Incident: ...

    def get(self, incident_id: str) -> Incident | None: ...

    def list_for_session(self, session_id: int, *, status: IncidentStatus | str | None=None) -> list[Incident]: ...

    def list_unresolved_for_session(self, session_id: int) -> list[Incident]: ...

    def list_page(self, *, session_id: int | None=None, status: IncidentStatus | str | None=None, page_size: int=50, after: tuple[datetime | None, int] | None=None) -> tuple[list[Incident], bool]: ...

    def find_open_for_device(self, session_id: int, dataflow_id: str, device_id: str | None, *, reason: str | None=None) -> Incident | None: ...

    def acknowledge(self, incident_id: str, *, acknowledged_by: str | None=None, note: str | None=None) -> Incident: ...

    def resolve(self, incident_id: str, *, resolution: str) -> Incident: ...
```

<a id="module-50"></a>

## `app/repositories/output_files.py`

[Source](../app/repositories/output_files.py) · 5 class definition(s)

### `StaleFinalizerClaim`

> A finalization transition named a superseded attempt / fence token.

```python
# app/repositories/output_files.py
class StaleFinalizerClaim(Exception):

    def __init__(self, logical_sink_id: str, *, reported_finalization_id: str | None, reported_fence_token: int | None, active_finalization_id: str | None, active_fence_token: int | None, active_state: str | None) -> None: ...
```

### `NotFinalizable`

> Finalization was requested for an output that is not acquisition-complete.

```python
# app/repositories/output_files.py
class NotFinalizable(Exception):

    def __init__(self, logical_sink_id: str, reason: str) -> None: ...
```

### `ComponentRef`

> Immutable snapshot of one physical component handed to a merger.

```python
# app/repositories/output_files.py
@dataclass(frozen=True)
class ComponentRef:
    output_id: str
    segment_index: int
    path: str
    previous_output_id: str | None
    sink_type: str
    schema_hash: str | None
    byte_offset: int
    row_offset: int
    acquisition_state: str
    termination_reason: str | None
```

### `FinalizationClaim`

> A durable, fenced lease on one logical output's merge attempt.

```python
# app/repositories/output_files.py
@dataclass(frozen=True)
class FinalizationClaim:
    logical_sink_id: str
    finalization_id: str
    fence_token: int
    sink_type: str
    base_path: str
    components: tuple[ComponentRef, ...] = field(default_factory=tuple)

    @property
    def component_count(self) -> int: ...
```

### `OutputFilesRepository`

> Fenced persistence for the output finalization job state machine.

```python
# app/repositories/output_files.py
class OutputFilesRepository:

    def list_components(self, logical_sink_id: str) -> list[OutputFile]: ...

    def get_head(self, logical_sink_id: str) -> OutputFile | None: ...

    def _require_head(self, logical_sink_id: str) -> OutputFile: ...

    def is_finalizable(self, logical_sink_id: str) -> bool: ...

    @staticmethod
    def _finalizable_reason(components: list[OutputFile]) -> str | None: ...

    def mark_merge_pending(self, logical_sink_id: str) -> OutputFile: ...

    def mark_merge_blocked(self, logical_sink_id: str, *, finalization_id: str | None=None, fence_token: int | None=None, now: datetime | None=None) -> OutputFile: ...

    def claim(self, logical_sink_id: str, *, worker_id: str, now: datetime | None=None, lease_ttl_seconds: float, max_attempts: int | None=None, retry_backoff_seconds: tuple[float, ...]=()) -> FinalizationClaim | None: ...

    def claim_next(self, *, worker_id: str, now: datetime | None=None, lease_ttl_seconds: float, max_attempts: int | None=None, retry_backoff_seconds: tuple[float, ...]=()) -> FinalizationClaim | None: ...

    @staticmethod
    def _retry_is_ready(head: OutputFile, *, now: datetime, attempt_count: int, retry_backoff_seconds: tuple[float, ...]) -> bool: ...

    @staticmethod
    def _lease_is_stale(head: OutputFile, *, now: datetime, lease_ttl_seconds: float) -> bool: ...

    def heartbeat(self, logical_sink_id: str, *, finalization_id: str, fence_token: int, now: datetime | None=None) -> None: ...

    def publish_under_fence(self, logical_sink_id: str, *, finalization_id: str, fence_token: int, final_output_id: str, publish: Callable[[], None], now: datetime | None=None) -> OutputFile: ...

    def mark_merged(self, logical_sink_id: str, *, finalization_id: str, fence_token: int, final_output_id: str, now: datetime | None=None) -> OutputFile: ...

    def mark_merge_failed(self, logical_sink_id: str, *, finalization_id: str, fence_token: int, now: datetime | None=None) -> OutputFile: ...

    def _raise_stale(self, logical_sink_id: str, finalization_id: str, fence_token: int) -> None: ...
```

<a id="module-51"></a>

## `app/repositories/recovery_gaps.py`

[Source](../app/repositories/recovery_gaps.py) · 1 class definition(s)

### `RecoveryGapRepository`

> Database access for recovery output continuity gaps.

```python
# app/repositories/recovery_gaps.py
class RecoveryGapRepository:

    def create(self, *, session_id: int, dataflow_id: str, reason: str, gap_id: str | None=None, incident_id: str | None=None, device_id: str | None=None, sink_id: str | None=None, operation_id: str | None=None, recovery_id: str | None=None, previous_segment_id: str | None=None, next_segment_id: str | None=None, boundary_kind: str | None=None, boundary_version: int | None=None, output_id: str | None=None, previous_output_id: str | None=None, next_output_id: str | None=None, pre_offset: Mapping[str, Any] | None=None, post_offset: Mapping[str, Any] | None=None, boundary_payload: Mapping[str, Any] | None=None, policy: str | None=None, confidence: GapConfidence | str=GapConfidence.UNCERTAIN, gap_start: Mapping[str, Any] | None=None, gap_end: Mapping[str, Any] | None=None, details: Mapping[str, Any] | None=None, commit: bool=True) -> RecoveryGap: ...

    def get(self, gap_id: str) -> RecoveryGap | None: ...

    def list_for_session(self, session_id: int) -> list[RecoveryGap]: ...

    def list_page(self, *, session_id: int | None=None, confidence: GapConfidence | str | None=None, page_size: int=50, after: tuple[datetime | None, int] | None=None) -> tuple[list[RecoveryGap], bool]: ...

    def list_for_incident(self, incident_id: str) -> list[RecoveryGap]: ...

    def find_by_recovery_id(self, recovery_id: str) -> RecoveryGap | None: ...
```

<a id="module-52"></a>

## `app/repositories/runtime_ownership.py`

[Source](../app/repositories/runtime_ownership.py) · 1 class definition(s)

### `RuntimeOwnershipRepository`

> Persistence operations for runtime host ownership records.

```python
# app/repositories/runtime_ownership.py
class RuntimeOwnershipRepository:

    def create_starting(self, *, runtime_id: str, session_id: int, dataflow_id: str, manifest_hash: str, token: str | None, details: dict | None=None) -> RuntimeOwnership: ...

    def get(self, runtime_id: str) -> RuntimeOwnership | None: ...

    def list_for_session(self, session_id: int) -> list[RuntimeOwnership]: ...

    def list_active(self) -> list[RuntimeOwnership]: ...

    def active_for_dataflow(self, dataflow_id: str) -> RuntimeOwnership | None: ...

    def unresolved_for_dataflow(self, dataflow_id: str) -> RuntimeOwnership | None: ...

    def mark_running(self, runtime_id: str, *, pid: int, port: int) -> RuntimeOwnership: ...

    def mark_seen(self, runtime_id: str) -> RuntimeOwnership: ...

    def mark_adopted(self, runtime_id: str, *, port: int) -> RuntimeOwnership: ...

    def mark_stopping(self, runtime_id: str) -> RuntimeOwnership: ...

    def mark_stopped(self, runtime_id: str) -> RuntimeOwnership: ...

    def mark_uncertain(self, runtime_id: str, *, details: dict | None=None) -> RuntimeOwnership: ...

    def mark_recovering(self, runtime_id: str, *, phase: str, reason: str, attempt: int, next_retry_at: str | None, evidence: dict | None=None) -> RuntimeOwnership: ...

    def set_watchdog(self, runtime_id: str, *, watchdog_id: str, token_hash: str | None=None, pid: int | None=None, outbox_path: str | None=None, control_port: int | None=None) -> RuntimeOwnership: ...

    def mark_watchdog_adopted(self, runtime_id: str, *, watchdog_id: str, pid: int | None=None, control_port: int | None=None) -> RuntimeOwnership: ...

    def adopt_watchdog(self, runtime_id: str, *, watchdog_id: str, pid: int | None=None, control_port: int | None=None) -> RuntimeOwnership: ...

    def update_watchdog_seen(self, runtime_id: str, *, watchdog_id: str, pid: int | None=None, control_port: int | None=None, state: WatchdogProcessState=WatchdogProcessState.RUNNING) -> RuntimeOwnership: ...

    def mark_watchdog_crashed(self, runtime_id: str, *, watchdog_id: str, details: dict | None=None) -> RuntimeOwnership: ...

    def mark_watchdog_stopped(self, runtime_id: str, *, watchdog_id: str, details: dict | None=None) -> RuntimeOwnership: ...

    def mark_watchdog_uncertain(self, runtime_id: str, *, watchdog_id: str, details: dict) -> RuntimeOwnership: ...

    def clear_watchdog(self, runtime_id: str) -> RuntimeOwnership: ...

    @staticmethod
    def _required(runtime_id: str) -> RuntimeOwnership: ...

    @staticmethod
    def _fence_watchdog_report(row: RuntimeOwnership, watchdog_id: str) -> None: ...
```

<a id="module-53"></a>

## `app/repositories/session_activity_entries.py`

[Source](../app/repositories/session_activity_entries.py) · 1 class definition(s)

### `SessionActivityEntryRepository`

> Persist and page the human-readable projection of session events.

```python
# app/repositories/session_activity_entries.py
class SessionActivityEntryRepository:

    def create(self, *, session_id: int, dataflow_id: str | None, kind: str, category: str, severity: str, title: str, summary: str, source_type: str, source_id: str, activity_id: str | None=None, operation_id: str | None=None, incident_id: str | None=None, gap_id: str | None=None, command_id: str | None=None, recovery_id: str | None=None, details: Mapping[str, Any] | None=None, occurred_at: datetime | None=None, commit: bool=True) -> SessionActivityEntry: ...

    def list_for_session(self, session_id: int) -> list[SessionActivityEntry]: ...

    def list_page(self, *, session_id: int, page_size: int=50, after: tuple[datetime, int] | None=None) -> tuple[list[SessionActivityEntry], bool]: ...
```

<a id="module-54"></a>

## `app/repositories/session_notes.py`

[Source](../app/repositories/session_notes.py) · 1 class definition(s)

### `SessionNoteRepository`

```python
# app/repositories/session_notes.py
class SessionNoteRepository:

    def list_page(self, session_id: int, *, limit: int, before_id: int | None=None) -> tuple[list[SessionNote], bool]: ...

    def get(self, note_id: int) -> SessionNote | None: ...

    def create(self, session_id: int, *, body: str, show_timestamp: bool) -> SessionNote: ...

    def update(self, note_id: int, *, body: str | None=None, show_timestamp: bool | None=None) -> SessionNote | None: ...
```

<a id="module-55"></a>

## `app/repositories/session_templates.py`

[Source](../app/repositories/session_templates.py) · 1 class definition(s)

### `SessionTemplateRepository`

> Flush-only persistence primitives for registry identity and observations.

```python
# app/repositories/session_templates.py
class SessionTemplateRepository:

    def create(self, *, relative_path: str, registered_hash: str, template_id: str | None=None, observed_hash: str | None=None, filesystem_identity: str | None=None, lifecycle_state: str='PENDING', integrity_state: str='UNKNOWN', lineage_parent_id: str | None=None) -> SessionTemplate: ...

    def get_by_id(self, template_id: str) -> SessionTemplate | None: ...

    def list(self) -> list[SessionTemplate]: ...

    def transition(self, template_id: str, *, lifecycle_state: str, integrity_state: str) -> SessionTemplate: ...

    def reconcile(self, template_id: str, *, relative_path: str, registered_hash: str, observed_hash: str | None, filesystem_identity: str | None, lifecycle_state: str, integrity_state: str, lineage_parent_id: str | None=None) -> SessionTemplate: ...

    def replace_dependencies(self, template_id: str, dependencies: Iterable[Mapping[str, Any]]) -> list[SessionTemplateDependency]: ...

    def list_dependencies(self, template_id: str) -> list[SessionTemplateDependency]: ...

    def delete(self, row: SessionTemplate) -> None: ...

    @staticmethod
    def _require(template_id: str) -> SessionTemplate: ...

    @staticmethod
    def _validate_states(lifecycle_state: str, integrity_state: str) -> None: ...
```

<a id="module-56"></a>

## `app/repositories/sessions.py`

[Source](../app/repositories/sessions.py) · 3 class definition(s)

### `SessionRunRef`

> Enough of a session to name it, without loading the run itself.

```python
# app/repositories/sessions.py
@dataclass(frozen=True)
class SessionRunRef:
    id: int
    name: str
    status: SessionStatus
    created_at: datetime | None
```

### `TemplateRunHistory`

> What one template revision has produced so far.

```python
# app/repositories/sessions.py
@dataclass(frozen=True)
class TemplateRunHistory:
    run_count: int = 0
    latest: SessionRunRef | None = None
```

### `SessionRepository`

```python
# app/repositories/sessions.py
class SessionRepository:

    def create(self, data: dict) -> Session: ...

    def get(self, session_id: int) -> Session | None: ...

    def get_by_name(self, name: str) -> Session | None: ...

    def get_by_creation_request_key(self, request_key: str) -> Session | None: ...

    def due_scheduled(self, now: datetime) -> list[Session]: ...

    def try_claim_schedule(self, session_id: int, *, token: str, now: datetime, expires_at: datetime) -> bool: ...

    def release_schedule_claim(self, session_id: int, token: str) -> None: ...

    def peek_next_id(self) -> int: ...

    def count_by_source_template_id(self, template_id: str) -> int: ...

    def next_template_session_name(self, template_id: str, template_name: str, requested_name: str | None=None) -> str: ...

    def all(self) -> list[Session]: ...

    def public_all(self) -> list[Session]: ...

    def list_by_source_template_id(self, template_id: str) -> list[Session]: ...

    def run_history_by_source_template(self) -> dict[str, TemplateRunHistory]: ...

    def set_runtime_host_identity(self, session: Session, *, port: int, token: str | None) -> None: ...

    def clear_runtime_host_identity(self, session: Session) -> None: ...

    def try_acquire_in_flight_lock(self, session_id: int) -> bool: ...

    def get_by_dataflow_id(self, dataflow_id: str) -> Session | None: ...

    def mark_active_if_starting(self, dataflow_id: str) -> bool: ...

    def with_dataflow_id(self) -> list[Session]: ...

    def with_runtime_host_identity(self) -> list[Session]: ...

    def delete(self, session_id: int) -> None: ...
```

<a id="module-57"></a>

## `app/runtime_child/acknowledged_dataflow.py`

[Source](../app/runtime_child/acknowledged_dataflow.py) · 4 class definition(s)

### `ShutdownReporter`

> Pickle-compatible worker reporter backed by a parent-owned queue.

```python
# app/runtime_child/acknowledged_dataflow.py
class ShutdownReporter:

    def __init__(self, status_queue, shutdown_id: str, stream_index: int) -> None: ...

    def emit(self, phase: ShutdownPhase, action: str, *, outcome: ShutdownOutcome=ShutdownOutcome.ACKNOWLEDGED, reason: str | None=None, error_type: str | None=None, sink_id: str | None=None, output_id: str | None=None, worker_exitcode: int | None=None, actor: ShutdownActor=ShutdownActor.DATAFLOW_WORKER, actor_pid: int | None=None) -> ShutdownAction: ...

    def failed(self, action: str, exc: BaseException) -> ShutdownAction: ...
```

### `_SourceLifecycleProxy`

> Delegate a legacy pod while observing its existing context boundaries.

```python
# app/runtime_child/acknowledged_dataflow.py
class _SourceLifecycleProxy:

    def __init__(self, source, stop_event, reporter: ShutdownReporter | None) -> None: ...

    def __getattr__(self, name): ...

    def __enter__(self): ...

    def __exit__(self, exc_type, exc, traceback): ...

    def close_port(self): ...
```

### `_LifecycleSentinel`

> A no-op sink that brackets legacy ExitStack teardown in reverse order.

```python
# app/runtime_child/acknowledged_dataflow.py
class _LifecycleSentinel:
    observe_on_scheduler = None

    def __init__(self, reporter: ShutdownReporter, *, starts_finalization: bool) -> None: ...

    def __enter__(self): ...

    def __exit__(self, exc_type, exc, traceback): ...

    def flush(self, *_args, **_kwargs): ...
```

### `AcknowledgedDataFlow`

> Dashboard-only DataFlow subclass with worker evidence and strict stop results.

```python
# app/runtime_child/acknowledged_dataflow.py
class AcknowledgedDataFlow(LegacyDataFlow):
    supports_source_recovery_window = True

    def __init__(self, *args, source_recovery_window_sec=None, max_error_message_chars=500, source_error_emit_interval_sec=1.0, **kwargs) -> None: ...

    def make_worker(self, duration_sec, manual_stop_event, source, sinks, *, status_queue=None, shutdown_id=None, stream_index=0): ...

    def _start_collecting(self, duration_sec: float=float('inf')) -> None: ...

    def stop_collection(self, join_timeout_sec: float=15.0): ...

    def collect_for_seconds(self, duration_sec: float) -> None: ...
```

<a id="module-58"></a>

## `app/runtime_child/acknowledged_monitor.py`

[Source](../app/runtime_child/acknowledged_monitor.py) · 1 class definition(s)

### `AcknowledgedDataFlowMonitor`

> Keep dashboard shutdown policy out of the reusable Morelia watchdog.

```python
# app/runtime_child/acknowledged_monitor.py
class AcknowledgedDataFlowMonitor(DataFlowMonitor):

    def _stop_worker(self, worker, stop_event, stream_index, join_timeout_sec, *, deadline=None): ...

    def _start_worker(self, duration_sec, manual_stop_event, source, sinks, stream_index): ...

    def _make_worker(self, duration_sec, manual_stop_event, source, sinks, *, stream_index=0, status_queue=None, shutdown_id=None): ...

    def _clear_worker_state(self): ...
```

<a id="module-59"></a>

## `app/runtime_child/driver.py`

[Source](../app/runtime_child/driver.py) · 7 class definition(s)

### `RuntimePhase`

> Where a Dataflow is in its lifecycle (idle -> preflight -> running -> stopping -> stopped -> closed).

```python
# app/runtime_child/driver.py
class RuntimePhase(StrEnum):
    IDLE = 'idle'
    PREFLIGHT = 'preflight'
    RUNNING = 'running'
    STOPPING = 'stopping'
    STOPPED = 'stopped'
    CLOSED = 'closed'
```

### `DeviceReport`

> One device's stream health within a dataflow.

```python
# app/runtime_child/driver.py
@dataclass(frozen=True, slots=True)
class DeviceReport:
    device_id: str
    stream_status: StreamStatus
    _ALLOWED: ClassVar[frozenset[str]] = frozenset({'device_id', 'stream_status'})

    def __post_init__(self) -> None: ...

    def to_dict(self) -> dict[str, str]: ...

    @classmethod
    def from_dict(cls, values: Mapping[str, object]) -> DeviceReport: ...
```

### `SinkHealth`

> Per-sink health — a SEPARATE axis from source/stream health.

```python
# app/runtime_child/driver.py
class SinkHealth(StrEnum):
    HEALTHY = 'healthy'
    DEGRADED = 'degraded'
    FAILED = 'failed'
```

### `SinkDeliveryState`

> How far this sink's output has progressed toward its destination.

```python
# app/runtime_child/driver.py
class SinkDeliveryState(StrEnum):
    PENDING = 'pending'
    DELIVERING = 'delivering'
    DELIVERED = 'delivered'
    DEGRADED = 'degraded'
    FAILED = 'failed'
```

### `SinkFinalization`

> File-sink finalization stage (EDF/PVFS segment merge and publish).

```python
# app/runtime_child/driver.py
class SinkFinalization(StrEnum):
    NONE = 'none'
    PENDING = 'pending'
    FINALIZING = 'finalizing'
    MERGED = 'merged'
    FAILED = 'failed'
```

### `SinkReport`

> One sink's health and delivery state within a dataflow report.

```python
# app/runtime_child/driver.py
@dataclass(frozen=True, slots=True)
class SinkReport:
    sink_id: str
    source_id: str
    sink_class: str
    health: SinkHealth
    delivery: SinkDeliveryState
    sequence: int
    state_timestamp_ns: int
    buffered_samples: int = 0
    buffered_bytes: int = 0
    sample_loss: int = 0
    byte_loss: int = 0
    component: str | None = None
    finalization: SinkFinalization | None = None
    failure_kind: str | None = None
    exception_type: str | None = None
    message: str | None = None
    last_success_seq: int | None = None
    _REQUIRED: ClassVar[frozenset[str]] = frozenset({'sink_id', 'source_id', 'sink_class', 'health', 'delivery', 'sequence', 'state_timestamp_ns'})
    _OPTIONAL: ClassVar[frozenset[str]] = frozenset({'buffered_samples', 'buffered_bytes', 'sample_loss', 'byte_loss', 'component', 'finalization', 'failure_kind', 'exception_type', 'message', 'last_success_seq'})

    def __post_init__(self) -> None: ...

    def to_dict(self) -> dict[str, object]: ...

    @classmethod
    def from_dict(cls, values: Mapping[str, object]) -> SinkReport: ...
```

### `RuntimeReport`

> A Morelia-shaped observation emitted by a driver.

```python
# app/runtime_child/driver.py
@dataclass(frozen=True, slots=True)
class RuntimeReport:
    dataflow_id: str
    phase: RuntimePhase
    comms: CommsStatus
    devices: tuple[DeviceReport, ...]
    sequence: int
    recovery_id: str | None = None
    diagnostics: Mapping[str, object] | None = None
    sinks: tuple[SinkReport, ...] = ()
    _REQUIRED: ClassVar[frozenset[str]] = frozenset({'dataflow_id', 'phase', 'comms', 'devices', 'sequence'})
    _OPTIONAL: ClassVar[frozenset[str]] = frozenset({'recovery_id', 'diagnostics', 'sinks'})

    def __post_init__(self) -> None: ...

    def to_dict(self) -> dict[str, object]: ...

    @classmethod
    def from_dict(cls, values: Mapping[str, object]) -> RuntimeReport: ...
```

<a id="module-60"></a>

## `app/runtime_child/morelia.py`

[Source](../app/runtime_child/morelia.py) · 4 class definition(s)

### `WorkerStartupError`

> A stream worker failed before every stream produced its first packet.

```python
# app/runtime_child/morelia.py
class WorkerStartupError(RuntimeError):

    def __init__(self, *, device_id: str | None, sink_id: str | None, error_type: str, reason: str) -> None: ...
```

### `_SinkErrorSender`

> Enqueue a sink write failure for the parent to turn into a ``SinkReport``.

```python
# app/runtime_child/morelia.py
class _SinkErrorSender:
    __slots__ = ('_queue',)

    def __init__(self, sink_error_queue: Any) -> None: ...

    def __call__(self, event: object) -> None: ...
```

### `_SourceErrorSender`

> Enqueue a source-read status event for the parent to drain.

```python
# app/runtime_child/morelia.py
class _SourceErrorSender:
    __slots__ = ('_queue',)

    def __init__(self, source_error_queue: Any) -> None: ...

    def __call__(self, event: object) -> None: ...
```

### `MoreliaRuntime`

> Owns one Morelia DataFlow + Watchdog for a single dataflow.

```python
# app/runtime_child/morelia.py
class MoreliaRuntime:

    def __init__(self, *, manifest: Manifest, on_report: ReportCallback, failure_threshold: int=3, max_heartbeat_age_sec: float=10.0, first_packet_timeout_sec: float | None=None, report_interval_sec: float=3.0, stream_interval_sec: float=1.0, timeout_sec: float=5.0, shutdown_timeout_sec: float=15.0, importer: Callable[[], tuple[Callable, type, type, type, type, type, type, type]]=_import_morelia, sink_delivery_outbox_factory: Any | None=None, sink_error_queue_factory: Callable[[], Any]=_default_sink_error_queue, source_error_queue_factory: Callable[[], Any]=_default_source_error_queue) -> None: ...

    @property
    def phase(self) -> RuntimePhase: ...

    def preflight(self) -> None: ...

    def start(self) -> None: ...

    def recover(self, recovery_id: str, device_id: str) -> None: ...

    def stop(self) -> None: ...

    def close(self) -> None: ...

    def _emit_shutdown_transcript(self, result: object, *, elapsed_seconds: float) -> None: ...

    @staticmethod
    def _shutdown_failure_message(result: object) -> str: ...

    def _close_sink_error_queue(self) -> None: ...

    def _close_source_error_queue(self) -> None: ...

    def _build_stack(self) -> None: ...

    def _segment_resume(self, device_flow) -> dict[str, dict[str, object]]: ...

    def _track_device_port(self, device_id: str, port: str) -> None: ...

    def _resolve_stream_port(self, stream_index: int) -> str: ...

    def _reconstruct_stream(self, stream_index: int): ...

    def _rollback_stack_construction(self) -> None: ...

    def _runtime_context(self, CSVSink: type, device_flow, device_type: DeviceType, pod: Any, segment_resume: dict[str, dict[str, object]] | None=None) -> RuntimeContext: ...

    def _build_csv_sink(self, CSVSink: type, device_flow, sink_config, device_type: DeviceType, pod: Any) -> Any: ...

    def _build_pod(self, device_type: DeviceType, Pod8206HR: type, Pod8401HR: type, Preamp: type, PrimaryChannelMode: type, SecondaryChannelMode: type, device_flow) -> Any: ...

    @staticmethod
    def _manifest_sample_rate(device_flow) -> int: ...

    @staticmethod
    def _build_pod8206hr(Pod8206HR: type, device_flow) -> Any: ...

    @staticmethod
    def _build_pod8401hr(Pod8401HR: type, Preamp: type, PrimaryChannelMode: type, SecondaryChannelMode: type, device_flow) -> Any: ...

    @staticmethod
    def _device_type(device_flow) -> DeviceType: ...

    @staticmethod
    def _csv_fieldnames(device_type: DeviceType, pod: Any) -> list[str]: ...

    def _run_watchdog(self) -> None: ...

    def _run_watchdog_loop(self) -> None: ...

    def _emit_from_watchdog_report(self, report: dict[str, Any], recovery_id: str | None=None) -> None: ...

    def _observe_startup(self, diagnostics: Mapping[str, object]) -> None: ...

    def _log_watchdog_status(self, report: dict[str, Any], diagnostics: dict[str, object]) -> None: ...

    def _watchdog_diagnostics(self, stream_reports: list[object]) -> dict[str, object]: ...

    def _emit_all(self, stream_status: StreamStatus, *, phase: RuntimePhase, comms: CommsStatus=CommsStatus.CURRENT) -> None: ...

    def _emit_report(self, *, phase: RuntimePhase, comms: CommsStatus, devices: tuple[DeviceReport, ...], recovery_id: str | None=None, diagnostics: dict[str, object] | None=None) -> None: ...

    def _drain_sink_errors(self) -> None: ...

    def _current_source_read(self, device_id: str) -> dict[str, object] | None: ...

    def _drain_source_errors(self) -> None: ...

    def _sink_report_from_event(self, event: Mapping[str, object]) -> SinkReport: ...

    @staticmethod
    def _map_stream_status(value: object) -> StreamStatus: ...

    def _require(self, *allowed: RuntimePhase) -> None: ...

    @contextmanager
    def _hardware_boundary(self, step: str): ...

    def _close_sinks(self) -> None: ...
```

<a id="module-61"></a>

## `app/runtime_child/sink_factory.py`

[Source](../app/runtime_child/sink_factory.py) · 5 class definition(s)

### `RuntimeContext`

> Everything a sink builder may need that is not on the ``SinkConfig``.

```python
# app/runtime_child/sink_factory.py
@dataclass(frozen=True)
class RuntimeContext:
    dataflow_id: str
    device_id: str
    schema_hash: str | None = None
    session_id: int | None = None
    csv_sink_class: type | None = None
    csv_fieldnames: Sequence[str] | None = None
    allocator: Any | None = None
    secret_resolver: Any | None = None
    plot_transport: Any | None = None
    delivery_outbox: Any | None = None
    sink_delivery_outbox_factory: Any | None = None
    segment_resume: Mapping[str, Mapping[str, Any]] | None = None
```

### `SinkConstructionError`

> A runtime sink adapter could not be constructed from its descriptor.

```python
# app/runtime_child/sink_factory.py
class SinkConstructionError(Exception):

    def __init__(self, sink_id: str | None, sink_type: object, message: str) -> None: ...
```

### `SinkTypeNotImplemented`

> The sink type is approved but its runtime adapter is not built yet.

```python
# app/runtime_child/sink_factory.py
class SinkTypeNotImplemented(SinkConstructionError):

    def __init__(self, sink_id: str | None, sink_type: SinkType) -> None: ...
```

### `SinkDependencyMissing`

> A required optional/native dependency for this sink type is unavailable.

```python
# app/runtime_child/sink_factory.py
class SinkDependencyMissing(SinkConstructionError):

    def __init__(self, sink_id: str | None, sink_type: SinkType, *, reason: str, extra: str | None=None) -> None: ...
```

### `_Dependency`

```python
# app/runtime_child/sink_factory.py
@dataclass(frozen=True)
class _Dependency:
    imports: tuple[str, ...]
    extra: str | None
    platforms: tuple[str, ...] | None
```

<a id="module-62"></a>

## `app/runtime_host/lifecycle.py`

[Source](../app/runtime_host/lifecycle.py) · 3 class definition(s)

### `CommandInFlight`

> A lifecycle command is already running on this host.

```python
# app/runtime_host/lifecycle.py
class CommandInFlight(Exception):
    ...
```

### `ScopedLifecycleLocks`

> In-process mirror of the durable operation conflict domains.

```python
# app/runtime_host/lifecycle.py
class ScopedLifecycleLocks:

    def __init__(self) -> None: ...

    def acquire(self, blocking: bool=False) -> bool: ...

    def release(self) -> None: ...

    def acquire_stream(self, target_device_id: str) -> bool: ...

    def release_stream(self, target_device_id: str) -> None: ...

    @contextmanager
    def dataflow(self) -> Iterator[None]: ...

    @contextmanager
    def stream(self, target_device_id: str) -> Iterator[None]: ...
```

### `LifecycleSafetyGate`

> Dispatch validated commands to the runtime host's watchdog supervisor.

```python
# app/runtime_host/lifecycle.py
class LifecycleSafetyGate:

    def __init__(self, manifest: Manifest, driver: WatchdogProcessDriver) -> None: ...

    def handle(self, raw: Mapping[str, object]) -> CommandAcknowledgement: ...

    def accept(self, raw: Mapping[str, object]) -> tuple[CommandEnvelope, Callable[[], None]]: ...

    def _reject_stale_watchdog_target(self, envelope: CommandEnvelope) -> None: ...

    @staticmethod
    def acknowledgement(envelope: CommandEnvelope) -> CommandAcknowledgement: ...

    def _plan_dataflow(self, envelope: CommandEnvelope) -> Callable[[], None]: ...

    def _plan_recovery(self, recovery_id: str, device_id: str) -> Callable[[], None]: ...

    def _validated_stream_target(self, envelope: CommandEnvelope) -> str: ...
```

<a id="module-63"></a>

## `app/runtime_host/manifest.py`

[Source](../app/runtime_host/manifest.py) · 3 class definition(s)

### `SinkConfig`

> One fully-resolved sink descriptor for a source.

```python
# app/runtime_host/manifest.py
@dataclass(frozen=True, slots=True)
class SinkConfig:
    sink_id: str
    name: str
    type: SinkType
    parameters: dict[str, object]
    _REQUIRED: ClassVar[frozenset[str]] = frozenset({'sink_id', 'name', 'type', 'parameters'})

    def __hash__(self) -> int: ...

    def __post_init__(self) -> None: ...

    def to_dict(self) -> dict[str, object]: ...

    @classmethod
    def from_dict(cls, values: Mapping[str, object]) -> SinkConfig: ...
```

### `DeviceFlow`

> One device, its hardware binding, snapshotted parameters, and ordered sinks.

```python
# app/runtime_host/manifest.py
@dataclass(frozen=True, slots=True, init=False)
class DeviceFlow:
    device_id: str
    name: str
    nickname: str | None
    hardware_id: str
    port: str
    parameters: dict[str, object]
    sinks: tuple[SinkConfig, ...]
    _V2_KNOWN: ClassVar[frozenset[str]] = frozenset({'device_id', 'name', 'nickname', 'hardware_id', 'port', 'parameters', 'sinks'})
    _V2_REQUIRED: ClassVar[frozenset[str]] = frozenset({'device_id', 'name', 'hardware_id', 'port', 'parameters', 'sinks'})
    _V1_KNOWN: ClassVar[frozenset[str]] = frozenset({'device_id', 'name', 'nickname', 'hardware_id', 'port', 'parameters', 'sink_type', 'sink_location'})
    _V1_REQUIRED: ClassVar[frozenset[str]] = frozenset({'device_id', 'name', 'hardware_id', 'port', 'parameters', 'sink_type', 'sink_location'})

    def __init__(self, *, device_id: str, name: str, nickname: str | None=None, hardware_id: str, port: str, parameters: Mapping[str, object], sinks: tuple[SinkConfig, ...] | list[SinkConfig] | None=None, sink_type: object=None, sink_location: object=None) -> None: ...

    def __hash__(self) -> int: ...

    @property
    def sink_type(self) -> SinkType: ...

    @property
    def sink_location(self) -> str | None: ...

    def _validate(self) -> None: ...

    def to_dict(self) -> dict[str, object]: ...

    @classmethod
    def from_dict(cls, values: Mapping[str, object]) -> DeviceFlow: ...
```

### `Manifest`

> A frozen description of one Dataflow Runtime Host's dataflow and device→sink topology.

```python
# app/runtime_host/manifest.py
@dataclass(frozen=True, slots=True)
class Manifest:
    schema_version: str
    dataflow_id: str
    policy: PolicyMode
    device_flows: tuple[DeviceFlow, ...]
    session_id: int | None = None
    hash: str = field(init=False)
    _V2_KNOWN: ClassVar[frozenset[str]] = frozenset({'schema_version', 'dataflow_id', 'policy', 'device_flows', 'session_id', 'hash'})
    _V2_REQUIRED: ClassVar[frozenset[str]] = frozenset({'schema_version', 'dataflow_id', 'policy', 'device_flows'})
    _V1_KNOWN: ClassVar[frozenset[str]] = frozenset({'schema_version', 'dataflow_id', 'policy', 'device_flows', 'hash'})
    _V1_REQUIRED: ClassVar[frozenset[str]] = frozenset({'schema_version', 'dataflow_id', 'policy', 'device_flows'})

    def __hash__(self) -> int: ...

    def __post_init__(self) -> None: ...

    def to_dict(self) -> dict[str, object]: ...

    @classmethod
    def from_dict(cls, values: Mapping[str, object]) -> Manifest: ...

    @classmethod
    def _from_v2(cls, values: Mapping[str, object]) -> Manifest: ...

    @classmethod
    def _from_v1(cls, values: Mapping[str, object]) -> Manifest: ...

    @staticmethod
    def _resolve_policy(policy_raw: object) -> PolicyMode: ...
```

<a id="module-64"></a>

## `app/runtime_host/server.py`

[Source](../app/runtime_host/server.py) · 5 class definition(s)

### `_LoopbackRuntimeHTTPServer`

> Keep expected loopback disconnects out of the runtime failure signal.

```python
# app/runtime_host/server.py
class _LoopbackRuntimeHTTPServer(ThreadingHTTPServer):

    def handle_error(self, request, client_address) -> None: ...
```

### `RuntimeHostLease`

> Daemon liveness lease renewed by control-plane contact.

```python
# app/runtime_host/server.py
class RuntimeHostLease:

    def __init__(self, *, timeout_seconds: float, now: NowFn=monotonic) -> None: ...

    def renew(self) -> None: ...

    def expired(self) -> bool: ...
```

### `_RequestHandler`

> Route requests to the owning DataflowRuntimeHost.

```python
# app/runtime_host/server.py
class _RequestHandler(BaseHTTPRequestHandler):
    gate: LifecycleSafetyGate
    manifest: Manifest
    driver: WatchdogProcessDriver
    report_ring: deque[dict]
    lease: RuntimeHostLease | None
    token: str | None
    runtime_id: str
    execute: Callable[[CommandEnvelope, Callable[[], None]], None]
    last_command_error: Callable[[], dict | None]

    def log_message(self, format, *args): ...

    def do_POST(self): ...

    def do_GET(self): ...

    def _check_loopback(self) -> bool: ...

    def _check_token(self) -> bool: ...

    def _read_bounded_body(self) -> bytes | None: ...

    def _send_json(self, status: HTTPStatus, payload: dict) -> None: ...

    def _send_error(self, status: HTTPStatus, message: str) -> None: ...
```

### `DataflowRuntimeHost`

> Loopback-only HTTP server fronting one LifecycleSafetyGate.

```python
# app/runtime_host/server.py
class DataflowRuntimeHost:

    def __init__(self, *, gate: LifecycleSafetyGate, manifest: Manifest, driver: WatchdogProcessDriver, port: int=0, token: str | None=None, runtime_id: str='in-process', ingest_url: str | None=None, ingest_token: str | None=None, _push_fn: PushFn | None=None, lease: RuntimeHostLease | None=None) -> None: ...

    def _make_handler(self) -> type[_RequestHandler]: ...

    def _execute_command(self, envelope: CommandEnvelope, run: Callable[[], None]) -> None: ...

    def wait_for_idle(self, timeout: float=5.0) -> bool: ...

    def _record_command_error(self, envelope: CommandEnvelope, exc: Exception) -> None: ...

    def _clear_command_error(self) -> None: ...

    def _get_last_command_error(self) -> dict | None: ...

    @property
    def port(self) -> int: ...

    @property
    def report_ring(self) -> deque[dict]: ...

    @property
    def lease(self) -> RuntimeHostLease | None: ...

    def collect_report(self, report: RuntimeReport) -> None: ...

    def _flush_ring(self) -> None: ...

    def _http_push(self, entry: dict) -> bool: ...

    def start(self) -> None: ...

    def stop(self) -> None: ...

    def __enter__(self): ...

    def __exit__(self, *exc): ...
```

### `DataflowRuntimeHost._make_handler.Handler`

Declared within `DataflowRuntimeHost._make_handler`.

```python
# app/runtime_host/server.py
class Handler(_RequestHandler):
    gate = self._gate
    manifest = self._manifest
    driver = self._driver
    report_ring = self._report_ring
    lease = self._lease
    token = self._token
    runtime_id = self._runtime_id
    execute = self._execute_command
    last_command_error = self._get_last_command_error
```

<a id="module-65"></a>

## `app/runtime_host/watchdog_process_driver.py`

[Source](../app/runtime_host/watchdog_process_driver.py) · 2 class definition(s)

### `WatchdogStartupError`

> Structured failure reported before the watchdog child became ready.

```python
# app/runtime_host/watchdog_process_driver.py
class WatchdogStartupError(RuntimeError):

    def __init__(self, payload: dict[str, object], *, log_path: str) -> None: ...
```

### `WatchdogProcessDriver`

> Supervise one watchdog process on behalf of a runtime host.

```python
# app/runtime_host/watchdog_process_driver.py
class WatchdogProcessDriver:

    def __init__(self, *, manifest: Manifest, manifest_path: str, on_report: ReportCallback, runtime_id: str, ingest_url: str | None, ingest_token: str | None=None, outbox_dir: str | None=None, hardware_lock_dir: str | None=None, control_token: str | None=None, driver_name: str='morelia', adopt_watchdog_id: str | None=None, adopt_watchdog_pid: int | None=None, adopt_watchdog_control_port: int | None=None, respawn_max_attempts: int | None=None, respawn_retry_seconds: float | None=None, popen: PopenFn=subprocess.Popen, pid_alive: PidAliveFn=pid_is_alive, control_client_factory: ControlClientFactory=WatchdogControlClient, process_exit_waiter: ProcessExitWaiter=wait_for_process_exit) -> None: ...

    @property
    def phase(self) -> RuntimePhase: ...

    def preflight(self) -> None: ...

    def ensure_preflight_ready(self) -> None: ...

    def start(self) -> None: ...

    @property
    def watchdog_preflight_ready(self) -> bool: ...

    def stop(self) -> None: ...

    def close(self) -> None: ...

    def recover(self, recovery_id: str, device_id: str) -> None: ...

    @property
    def watchdog_id(self) -> str | None: ...

    @property
    def watchdog_pid(self) -> int | None: ...

    @property
    def watchdog_token_hash(self) -> str | None: ...

    @property
    def watchdog_control_port(self) -> int | None: ...

    @property
    def watchdog_state(self) -> WatchdogProcessState | None: ...

    @property
    def adopted(self) -> bool: ...

    @property
    def log_path(self) -> str | None: ...

    @property
    def watchdog_exit_details(self) -> dict[str, object] | None: ...

    @property
    def respawn_count(self) -> int: ...

    @property
    def respawn_exhausted(self) -> bool: ...

    def status_snapshot(self) -> dict[str, object]: ...

    def _ensure_supervision_started(self) -> None: ...

    def _supervise_watchdog_process(self) -> None: ...

    def _join_supervision_thread(self) -> None: ...

    def _handle_crash(self, exit_code: int | None) -> None: ...

    def _attempt_respawn(self) -> None: ...

    def _try_adopt(self, watchdog_id: str, pid: int, control_port: int | None) -> None: ...

    def _spawn_watchdog_process(self) -> None: ...

    def _terminate_watchdog_process(self) -> None: ...

    def _emit_all(self, *, phase: RuntimePhase, comms: CommsStatus=CommsStatus.CURRENT) -> None: ...

    def _require(self, *allowed: RuntimePhase) -> None: ...
```

<a id="module-66"></a>

## `app/services/device_list.py`

[Source](../app/services/device_list.py) · 1 class definition(s)

### `DevicePoolRow`

```python
# app/services/device_list.py
@dataclass(frozen=True, slots=True)
class DevicePoolRow:
    id: int | None
    type: str
    port: str
    hardware_id: str | None
    color: str | None
    availability: str
    status: str
    owner: int | None
    nickname: str | None
    label: str | None
    source_template: str | None
    source_template_hash: str | None
    configuration_hash: str | None

    def as_dict(self) -> dict[str, object | None]: ...
```

<a id="module-67"></a>

## `app/services/device_ports.py`

[Source](../app/services/device_ports.py) · 1 class definition(s)

### `PortResolutionError`

> The configured hardware cannot be located safely.

```python
# app/services/device_ports.py
class PortResolutionError(RuntimeError):
    ...
```

<a id="module-68"></a>

## `app/services/discovery.py`

[Source](../app/services/discovery.py) · 5 class definition(s)

### `DiscoveryProvider`

> Short-lived device discovery provider.

```python
# app/services/discovery.py
class DiscoveryProvider(Protocol):

    def scan(self) -> list[DiscoveredDevice]: ...
```

### `ScanResult`

```python
# app/services/discovery.py
@dataclass(frozen=True, slots=True)
class ScanResult:
    scan_id: str
    scanned_at: datetime
    devices: list[DiscoveredDevice]
```

### `FakeDiscoveryProvider`

> Deterministic discovery provider for tests and local CI.

```python
# app/services/discovery.py
class FakeDiscoveryProvider:

    def __init__(self, devices: Iterable[DiscoveredDevice] | None=None) -> None: ...

    def scan(self) -> list[DiscoveredDevice]: ...
```

### `SerialPodProvider`

> USB-serial POD discovery provider.

```python
# app/services/discovery.py
class SerialPodProvider:

    def __init__(self, *, port_lister: PortLister | None=None, prober: PodProber | None=None) -> None: ...

    def scan(self) -> list[DiscoveredDevice]: ...
```

### `DeviceDiscoveryService`

```python
# app/services/discovery.py
class DeviceDiscoveryService:

    def __init__(self, provider: DiscoveryProvider, configured_device_types: ConfiguredDeviceTypesProvider | None=None, device_seen_repository: DeviceSeenRepository | None=None) -> None: ...

    def scan(self) -> ScanResult: ...

    def _record_scan(self, scan_id: str, devices: list[DiscoveredDevice]) -> None: ...
```

<a id="module-69"></a>

## `app/services/experiments.py`

[Source](../app/services/experiments.py) · 5 class definition(s)

### `ExperimentError`

```python
# app/services/experiments.py
class ExperimentError(Exception):
    code = 'experiment_error'
```

### `ExperimentNotFound`

```python
# app/services/experiments.py
class ExperimentNotFound(ExperimentError):
    code = 'experiment_not_found'
```

### `ExperimentNameConflict`

```python
# app/services/experiments.py
class ExperimentNameConflict(ExperimentError):
    code = 'experiment_name_conflict'
```

### `ExperimentArchived`

```python
# app/services/experiments.py
class ExperimentArchived(ExperimentError):
    code = 'experiment_archived'
```

### `ExperimentHasSessions`

```python
# app/services/experiments.py
class ExperimentHasSessions(ExperimentError):
    code = 'experiment_has_sessions'
```

<a id="module-70"></a>

## `app/services/operations.py`

[Source](../app/services/operations.py) · 4 class definition(s)

### `OperationConflict`

> A new operation conflicts with active or unresolved work.

```python
# app/services/operations.py
class OperationConflict(Exception):

    def __init__(self, message: str, *, code: str='command_in_flight', blocking_operation: Operation | None=None) -> None: ...
```

### `RequestKeyConflict`

> A request key was reused with a different operation payload.

```python
# app/services/operations.py
class RequestKeyConflict(Exception):
    ...
```

### `OperationTransitionError`

> An operation state transition is not legal from the current state.

```python
# app/services/operations.py
class OperationTransitionError(Exception):
    ...
```

### `OperationClassification`

```python
# app/services/operations.py
@dataclass(frozen=True, slots=True)
class OperationClassification:
    scope: OperationScope
    requires_target: bool
```

<a id="module-71"></a>

## `app/services/output_finalization.py`

[Source](../app/services/output_finalization.py) · 6 class definition(s)

### `MergeRequest`

> Everything a merger needs to read the components and write a temp merge.

```python
# app/services/output_finalization.py
@dataclass(frozen=True)
class MergeRequest:
    logical_sink_id: str
    finalization_id: str
    fence_token: int
    sink_type: str
    base_path: str
    temp_dir: str
    components: tuple[ComponentRef, ...]
```

### `MergeResult`

> A merger's verification result and publish outcome.

```python
# app/services/output_finalization.py
@dataclass(frozen=True)
class MergeResult:
    ok: bool
    temp_path: str | None = None
    published_path: str | None = None
    final_output_id: str | None = None
    sample_count: int | None = None
    reason: str | None = None
    retryable: bool = True
    details: dict = field(default_factory=dict)
```

### `FinalizationOutcome`

> What one :meth:`FinalizationCoordinator.finalize_once` attempt did.

```python
# app/services/output_finalization.py
@dataclass(frozen=True)
class FinalizationOutcome:
    logical_sink_id: str
    action: str
    final_output_id: str | None = None
    published_path: str | None = None
    temp_path: str | None = None
    reason: str | None = None
```

### `FinalizationCoordinator`

> Orchestrates one fenced merge attempt without owning hardware.

```python
# app/services/output_finalization.py
class FinalizationCoordinator:

    def __init__(self, *, repository: OutputFilesRepository | None=None, temp_dir: str, lease_ttl_seconds: float, retention_seconds: float, heartbeat_interval_seconds: float=15.0, max_merge_attempts: int=5, retry_backoff_seconds: tuple[float, ...]=(5.0, 15.0, 60.0, 300.0), now_fn: Callable[[], datetime]=_now) -> None: ...

    @property
    def repository(self) -> OutputFilesRepository: ...

    def schedule(self, logical_sink_id: str): ...

    def finalize_once(self, merger: Merger, *, worker_id: str, logical_sink_id: str | None=None) -> FinalizationOutcome | None: ...

    def _run_attempt(self, merger: Merger, claim: FinalizationClaim) -> FinalizationOutcome: ...

    def _merge_with_heartbeats(self, merger: Merger, request: MergeRequest, claim: FinalizationClaim) -> MergeResult: ...

    def _verify(self, result: MergeResult) -> str | None: ...

    def _fail(self, claim: FinalizationClaim, *, reason: str, temp_path: str | None, retryable: bool) -> FinalizationOutcome: ...

    def cleanup_inactive_partials(self) -> int: ...

    @staticmethod
    def _discard_managed_partials(base_path: str) -> int: ...

    @classmethod
    def _discard_attempt_partial(cls, claim: FinalizationClaim, reported_temp_path: str | None) -> None: ...

    def cleanup_eligibility(self, logical_sink_id: str) -> bool: ...
```

### `AcquisitionCompletion`

> What completing + scheduling one logical output at a stop boundary did.

```python
# app/services/output_finalization.py
@dataclass(frozen=True)
class AcquisitionCompletion:
    logical_sink_id: str
    completion_cause: str
    termination_reason: str
    artifact_state: str
    finalization_scheduled: bool
    already_complete: bool
```

### `OutputReconciliationRefused`

> A completed-session output repair failed its ownership safety gates.

```python
# app/services/output_finalization.py
class OutputReconciliationRefused(RuntimeError):
    ...
```

<a id="module-72"></a>

## `app/services/reconciliation.py`

[Source](../app/services/reconciliation.py) · 2 class definition(s)

### `ReconciliationSummary`

```python
# app/services/reconciliation.py
@dataclass(frozen=True, slots=True)
class ReconciliationSummary:
    succeeded_operations: int = 0
    failed_operations: int = 0
    uncertain_operations: int = 0
    adopted_runtimes: int = 0
    stopped_runtimes: int = 0
    uncertain_runtimes: int = 0
    deferred_runtimes: int = 0
    released_orphan_sessions: int = 0
```

### `_RuntimeEvidence`

```python
# app/services/reconciliation.py
@dataclass(frozen=True, slots=True)
class _RuntimeEvidence:
    ownership: RuntimeOwnership
    status: Mapping[str, Any] | None
    matches: bool
    error: str | None = None
    mismatch: str | None = None
```

<a id="module-73"></a>

## `app/services/registry.py`

[Source](../app/services/registry.py) · 2 class definition(s)

### `DeviceSpec`

> Canonical, validated parameter set for one device template.

```python
# app/services/registry.py
@dataclass(frozen=True, slots=True)
class DeviceSpec:
    type: DeviceType
    parameters: tuple[tuple[str, object], ...]
    _MORELIA_TYPES: ClassVar[dict[DeviceType, MoreliaType]] = _DEVICE_MORELIA_TYPES

    @classmethod
    def from_dict(cls, type_key: str, values: Mapping[str, object]) -> DeviceSpec: ...

    def as_dict(self) -> dict[str, object]: ...
```

### `SinkSpec`

> Canonical, validated spec for a data sink.

```python
# app/services/registry.py
@dataclass(frozen=True, slots=True)
class SinkSpec:
    type: SinkType
    category: SinkCategory
    parameters: tuple[tuple[str, object], ...]
    _MORELIA_TYPES: ClassVar[dict[SinkType, MoreliaType]] = _SINK_MORELIA_TYPES
    _CATEGORY: ClassVar[dict[SinkType, SinkCategory]] = _SINK_CATEGORY

    @classmethod
    def from_dict(cls, type_key: str, values: Mapping[str, object]) -> SinkSpec: ...

    def as_dict(self) -> dict[str, object]: ...
```

<a id="module-74"></a>

## `app/services/session_diagnostics.py`

[Source](../app/services/session_diagnostics.py) · 1 class definition(s)

### `_AliasRegistry`

```python
# app/services/session_diagnostics.py
class _AliasRegistry:

    def __init__(self, records: list[dict[str, Any]]) -> None: ...

    def _register(self, key: str, value: str, *, command: str | None) -> None: ...

    def get(self, value: object) -> str | None: ...

    def replace(self, text: object) -> str: ...

    def render_map(self) -> list[str]: ...
```

<a id="module-75"></a>

## `app/services/session_templates.py`

[Source](../app/services/session_templates.py) · 4 class definition(s)

### `_FileObservation`

```python
# app/services/session_templates.py
@dataclass(frozen=True)
class _FileObservation:
    path: Path
    relative_path: str
    content: dict[str, Any] | None
    observed_hash: str | None
    filesystem_identity: str | None
    warnings: tuple[str, ...]
```

### `SessionTemplateFile`

```python
# app/services/session_templates.py
@dataclass
class SessionTemplateFile:
    metadata: SessionTemplate | None
    content: dict[str, Any] | None
    reference_warnings: list[str]
    observation: _FileObservation | None = None
    derived_state: str | None = None
    derived_lineage_parent_id: str | None = None
    derived_duplicate_of_template_id: str | None = None
    derived_allowed_actions: list[str] | None = None
    run_history: TemplateRunHistory | None = None

    @property
    def template_id(self) -> str | None: ...

    @property
    def id(self) -> str | None: ...

    @property
    def relative_path(self) -> str: ...

    @property
    def name(self) -> str: ...

    @property
    def registered_hash(self) -> str | None: ...

    @property
    def observed_hash(self) -> str | None: ...

    @property
    def content_hash(self) -> str: ...

    @property
    def filesystem_identity(self) -> str | None: ...

    @property
    def state(self) -> str: ...

    @property
    def lifecycle_state(self) -> str | None: ...

    @property
    def integrity_state(self) -> str | None: ...

    @property
    def allowed_actions(self) -> list[str]: ...

    @property
    def lineage_parent_id(self) -> str | None: ...

    @property
    def duplicate_of_template_id(self) -> str | None: ...

    @property
    def run_count(self) -> int | None: ...

    @property
    def latest_session(self) -> SessionRunRef | None: ...

    @property
    def created_at(self): ...

    @property
    def updated_at(self): ...

    @property
    def reference(self) -> str: ...

    @property
    def source(self) -> str: ...

    @property
    def warnings(self) -> list[str]: ...

    @property
    def run_blockers(self) -> list[dict[str, Any]]: ...

    @property
    def runnable(self) -> bool: ...
```

### `RunTemplateResolution`

> One registered revision, freshly reread, ready to freeze into a session.

```python
# app/services/session_templates.py
@dataclass(frozen=True)
class RunTemplateResolution:
    template: SessionTemplateFile
    content: dict[str, Any]
    content_hash: str
```

### `_PlanTemplate`

```python
# app/services/session_templates.py
class _PlanTemplate:
    __slots__ = ('name', 'content', 'reference')

    def __init__(self, *, name: str, content: Mapping[str, Any], reference: str): ...
```

<a id="module-76"></a>

## `app/services/sink_paths.py`

[Source](../app/services/sink_paths.py) · 1 class definition(s)

### `InvalidFolderName`

> A "New folder" name was a path rather than a single segment.

```python
# app/services/sink_paths.py
class InvalidFolderName(ValueError):
    ...
```

<a id="module-77"></a>

## `app/watchdog/adapters.py`

[Source](../app/watchdog/adapters.py) · 10 class definition(s)

### `WatchdogAdapterError`

> Base class for safe failures at the Watchdog boundary.

```python
# app/watchdog/adapters.py
class WatchdogAdapterError(RuntimeError):
    ...
```

### `WatchdogTimeoutError`

> The Watchdog did not respond before the configured deadline.

```python
# app/watchdog/adapters.py
class WatchdogTimeoutError(WatchdogAdapterError):
    ...
```

### `WatchdogUnavailableError`

> The Watchdog could not be reached or returned a non-success status.

```python
# app/watchdog/adapters.py
class WatchdogUnavailableError(WatchdogAdapterError):
    ...
```

### `WatchdogInvalidResponseError`

> The Watchdog returned data outside the declared response schema.

```python
# app/watchdog/adapters.py
class WatchdogInvalidResponseError(WatchdogAdapterError):
    ...
```

### `WatchdogUnsupportedProtocolError`

> The Watchdog spoke a protocol version this backend does not support.

```python
# app/watchdog/adapters.py
class WatchdogUnsupportedProtocolError(WatchdogInvalidResponseError):
    ...
```

### `CommandAcknowledgement`

> Strict response schema for an accepted Watchdog command.

```python
# app/watchdog/adapters.py
@dataclass(frozen=True, slots=True)
class CommandAcknowledgement:
    status: str
    command_id: str
    watchdog_id: str

    @classmethod
    def from_dict(cls, values: Mapping[str, object]) -> CommandAcknowledgement: ...

    def to_dict(self) -> dict[str, str]: ...
```

### `WatchdogHttpResponse`

> Transport-neutral HTTP response used by the adapter and its tests.

```python
# app/watchdog/adapters.py
@dataclass(frozen=True, slots=True)
class WatchdogHttpResponse:
    status_code: int
    content_type: str
    body: bytes

    @classmethod
    def json(cls, *, status_code: int, payload: Mapping[str, object]): ...
```

### `WatchdogTransport`

```python
# app/watchdog/adapters.py
class WatchdogTransport(Protocol):

    def post_json(self, *, url: str, payload: Mapping[str, object], timeout_seconds: float, max_response_bytes: int) -> WatchdogHttpResponse: ...
```

### `UrllibWatchdogTransport`

> Small standard-library HTTP transport with bounded response reads.

```python
# app/watchdog/adapters.py
class UrllibWatchdogTransport:

    def __init__(self, *, token: str | None=None) -> None: ...

    def post_json(self, *, url: str, payload: Mapping[str, object], timeout_seconds: float, max_response_bytes: int) -> WatchdogHttpResponse: ...

    @staticmethod
    def _read_response(response, max_response_bytes: int) -> WatchdogHttpResponse: ...
```

### `ControlPlaneCommandSender`

> Send control-plane commands to one fixed local runtime-host endpoint.

```python
# app/watchdog/adapters.py
class ControlPlaneCommandSender:

    def __init__(self, *, base_url: str, timeout_seconds: float=DEFAULT_TIMEOUT_SECONDS, max_response_bytes: int=DEFAULT_MAX_RESPONSE_BYTES, token: str | None=None, transport: WatchdogTransport | None=None) -> None: ...

    def dispatch(self, envelope: CommandEnvelope) -> CommandAcknowledgement: ...
```

<a id="module-78"></a>

## `app/watchdog/messages.py`

[Source](../app/watchdog/messages.py) · 2 class definition(s)

### `CorrelationEnvelope`

> Identifiers required to correlate work across the process boundary.

```python
# app/watchdog/messages.py
@dataclass(frozen=True, slots=True)
class CorrelationEnvelope:
    request_id: str
    dataflow_id: str
    command_id: str
    watchdog_id: str
    recovery_id: str | None = None
    runtime_id: str | None = None
    _REQUIRED_FIELDS: ClassVar[frozenset[str]] = frozenset({'request_id', 'dataflow_id', 'command_id', 'watchdog_id'})
    _OPTIONAL_FIELDS: ClassVar[frozenset[str]] = frozenset({'recovery_id', 'runtime_id'})

    def __post_init__(self) -> None: ...

    def to_dict(self) -> dict[str, str]: ...

    @classmethod
    def from_dict(cls, values: Mapping[str, object]) -> 'CorrelationEnvelope': ...

    def bind(self) -> None: ...
```

### `CommandEnvelope`

> A guarded watchdog command plus its correlation identifiers.

```python
# app/watchdog/messages.py
@dataclass(frozen=True, slots=True)
class CommandEnvelope:
    command: str
    correlation: CorrelationEnvelope
    target_device_id: str | None = None

    def __post_init__(self) -> None: ...

    def to_dict(self) -> dict[str, object]: ...

    @classmethod
    def from_dict(cls, values: Mapping[str, object]) -> 'CommandEnvelope': ...
```

<a id="module-79"></a>

## `app/watchdog_process/control.py`

[Source](../app/watchdog_process/control.py) · 9 class definition(s)

### `WatchdogControlError`

```python
# app/watchdog_process/control.py
class WatchdogControlError(RuntimeError):
    ...
```

### `WatchdogControlAuthenticationError`

```python
# app/watchdog_process/control.py
class WatchdogControlAuthenticationError(WatchdogControlError):
    ...
```

### `_Identity`

```python
# app/watchdog_process/control.py
class _Identity(Protocol):
    runtime_id: str
    watchdog_id: str
```

### `_Manifest`

```python
# app/watchdog_process/control.py
class _Manifest(Protocol):
    dataflow_id: str
    hash: str
```

### `ControllableWatchdog`

```python
# app/watchdog_process/control.py
class ControllableWatchdog(Protocol):
    identity: _Identity
    manifest: _Manifest

    def rebind_runtime(self, runtime_id: str) -> None: ...

    def recover(self, recovery_id: str, device_id: str) -> None: ...
```

### `_Server`

```python
# app/watchdog_process/control.py
class _Server(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, *, process: ControllableWatchdog, token: str, hardware_lease_keys: tuple[str, ...], request_stop: Callable[[], None], port: int) -> None: ...
```

### `_Handler`

```python
# app/watchdog_process/control.py
class _Handler(BaseHTTPRequestHandler):
    server: _Server

    def log_message(self, _format: str, *args: object) -> None: ...

    def _authorized(self) -> bool: ...

    def _send(self, status: HTTPStatus, payload: dict[str, object]) -> None: ...

    def _require_auth(self) -> bool: ...

    def _read_json(self) -> dict[str, object] | None: ...

    @staticmethod
    def _required_id(payload: dict[str, object], key: str) -> str | None: ...

    @staticmethod
    def _optional_id(payload: dict[str, object], key: str) -> str | None: ...

    def do_GET(self) -> None: ...

    def do_POST(self) -> None: ...
```

### `WatchdogControlServer`

```python
# app/watchdog_process/control.py
class WatchdogControlServer:

    def __init__(self, *, process: ControllableWatchdog, token: str, hardware_lease_keys: tuple[str, ...], request_stop: Callable[[], None], port: int=0) -> None: ...

    @property
    def port(self) -> int: ...

    @property
    def stop_context(self) -> dict[str, str]: ...

    def start(self) -> None: ...

    def stop(self) -> None: ...
```

### `WatchdogControlClient`

```python
# app/watchdog_process/control.py
class WatchdogControlClient:

    def __init__(self, *, port: int, token: str, timeout_seconds: float | None=None) -> None: ...

    def probe(self) -> dict[str, object]: ...

    def adopt(self, *, new_runtime_id: str, recovery_id: str) -> dict[str, object]: ...

    def stop_watchdog(self, *, recovery_id: str, command_id: str | None=None, request_id: str | None=None) -> dict[str, object]: ...

    def recover(self, *, recovery_id: str, device_id: str) -> dict[str, object]: ...

    def _request(self, method: str, path: str, payload: dict[str, object] | None=None) -> dict[str, object]: ...
```

<a id="module-80"></a>

## `app/watchdog_process/hardware_lease.py`

[Source](../app/watchdog_process/hardware_lease.py) · 2 class definition(s)

### `HardwareLeaseBusy`

> Another live process still owns one of the requested devices.

```python
# app/watchdog_process/hardware_lease.py
class HardwareLeaseBusy(RuntimeError):
    ...
```

### `HardwareLeaseSet`

> Acquire all device leases atomically from the caller's perspective.

```python
# app/watchdog_process/hardware_lease.py
class HardwareLeaseSet:

    def __init__(self, manifest: Manifest, *, directory: str | Path) -> None: ...

    @property
    def acquired(self) -> bool: ...

    @property
    def keys(self) -> tuple[str, ...]: ...

    def acquire(self) -> None: ...

    def release(self) -> None: ...

    def __enter__(self) -> HardwareLeaseSet: ...

    def __exit__(self, *_exc_info: object) -> None: ...
```

<a id="module-81"></a>

## `app/watchdog_process/outbox.py`

[Source](../app/watchdog_process/outbox.py) · 2 class definition(s)

### `OutboxReport`

> One outbox row, decoded back into its telemetry envelope.

```python
# app/watchdog_process/outbox.py
@dataclass(frozen=True, slots=True)
class OutboxReport:
    outbox_id: int
    envelope: WatchdogTelemetryEnvelope
    enqueued_at: str
```

### `WatchdogOutbox`

> Durable local outbox for one watchdog-process instance.

```python
# app/watchdog_process/outbox.py
class WatchdogOutbox:

    def __init__(self, path: str | Path): ...

    def close(self) -> None: ...

    def __enter__(self) -> WatchdogOutbox: ...

    def __exit__(self, *_exc_info: object) -> None: ...

    def enqueue(self, envelope: WatchdogTelemetryEnvelope) -> bool: ...

    def pending(self, limit: int | None=None) -> list[OutboxReport]: ...

    def mark_delivered(self, report_id: str) -> None: ...

    def mark_delivered_many(self, report_ids: Iterable[str]) -> None: ...

    def count_pending(self) -> int: ...

    def rebind_pending_runtime(self, *, watchdog_id: str, runtime_id: str) -> None: ...
```

<a id="module-82"></a>

## `app/watchdog_process/process.py`

[Source](../app/watchdog_process/process.py) · 2 class definition(s)

### `WatchdogIdentity`

> Who is running the manifest, as reported to the control plane.

```python
# app/watchdog_process/process.py
@dataclass(frozen=True, slots=True)
class WatchdogIdentity:
    runtime_id: str
    watchdog_id: str

    def __post_init__(self) -> None: ...
```

### `WatchdogProcess`

> Owns the runtime driver, the outbox, and the direct-ingest flush path.

```python
# app/watchdog_process/process.py
class WatchdogProcess:

    def __init__(self, *, manifest: Manifest, identity: WatchdogIdentity, outbox: WatchdogOutbox, telemetry_client: TelemetryClient, build_driver: DriverFactory, stale_grace_attempts: int=STALE_GRACE_ATTEMPTS) -> None: ...

    @property
    def outbox(self) -> WatchdogOutbox: ...

    @property
    def manifest(self) -> Manifest: ...

    @property
    def identity(self) -> WatchdogIdentity: ...

    def rebind_runtime(self, runtime_id: str) -> None: ...

    def recover(self, recovery_id: str, device_id: str) -> None: ...

    @property
    def stopped(self) -> bool: ...

    @property
    def stop_reason(self) -> str | None: ...

    def _on_report(self, report: RuntimeReport) -> None: ...

    def to_envelope(self, report: RuntimeReport) -> WatchdogTelemetryEnvelope: ...

    def flush(self) -> None: ...

    def _handle_fatal(self, result: DeliveryResult) -> None: ...

    def shutdown(self) -> None: ...
```

<a id="module-83"></a>

## `app/watchdog_process/process_tree.py`

[Source](../app/watchdog_process/process_tree.py) · 4 class definition(s)

### `_IoCounters`

```python
# app/watchdog_process/process_tree.py
class _IoCounters(ctypes.Structure):
    _fields_ = [('ReadOperationCount', ctypes.c_ulonglong), ('WriteOperationCount', ctypes.c_ulonglong), ('OtherOperationCount', ctypes.c_ulonglong), ('ReadTransferCount', ctypes.c_ulonglong), ('WriteTransferCount', ctypes.c_ulonglong), ('OtherTransferCount', ctypes.c_ulonglong)]
```

### `_BasicLimitInformation`

```python
# app/watchdog_process/process_tree.py
class _BasicLimitInformation(ctypes.Structure):
    _fields_ = [('PerProcessUserTimeLimit', ctypes.c_longlong), ('PerJobUserTimeLimit', ctypes.c_longlong), ('LimitFlags', wintypes.DWORD), ('MinimumWorkingSetSize', ctypes.c_size_t), ('MaximumWorkingSetSize', ctypes.c_size_t), ('ActiveProcessLimit', wintypes.DWORD), ('Affinity', ctypes.c_size_t), ('PriorityClass', wintypes.DWORD), ('SchedulingClass', wintypes.DWORD)]
```

### `_ExtendedLimitInformation`

```python
# app/watchdog_process/process_tree.py
class _ExtendedLimitInformation(ctypes.Structure):
    _fields_ = [('BasicLimitInformation', _BasicLimitInformation), ('IoInfo', _IoCounters), ('ProcessMemoryLimit', ctypes.c_size_t), ('JobMemoryLimit', ctypes.c_size_t), ('PeakProcessMemoryUsed', ctypes.c_size_t), ('PeakJobMemoryUsed', ctypes.c_size_t)]
```

### `ProcessTreeGuard`

> Own a kill-on-close Job Object handle for this process's lifetime.

```python
# app/watchdog_process/process_tree.py
class ProcessTreeGuard:
    __slots__ = ('_handle',)

    def __init__(self, handle: int) -> None: ...
```

<a id="module-84"></a>

## `app/watchdog_process/sink_delivery_outbox.py`

[Source](../app/watchdog_process/sink_delivery_outbox.py) · 3 class definition(s)

### `SinkDeliveryRecord`

> One buffered raw service-sink write, decoded from the outbox.

```python
# app/watchdog_process/sink_delivery_outbox.py
@dataclass(frozen=True, slots=True)
class SinkDeliveryRecord:
    record_id: int
    sink_key: str
    idempotency_key: str
    payload: bytes
    byte_size: int
    sample_count: int
    record_time: float
    enqueued_at: str
```

### `SinkLossReport`

> Durable, permanent-loss evidence for one sink key.

```python
# app/watchdog_process/sink_delivery_outbox.py
@dataclass(frozen=True, slots=True)
class SinkLossReport:
    sink_key: str
    lost_records: int
    lost_bytes: int
    lost_samples: int
    lost_time_start: float | None
    lost_time_end: float | None

    @property
    def degraded(self) -> bool: ...
```

### `SinkDeliveryOutbox`

> Durable, bounded buffer of raw service-sink writes for one watchdog.

```python
# app/watchdog_process/sink_delivery_outbox.py
class SinkDeliveryOutbox:

    def __init__(self, path: str | Path, *, max_age_seconds: float | None=None, max_bytes_per_sink: int | None=None, max_total_bytes: int | None=None, busy_timeout_ms: int | None=None): ...

    def close(self) -> None: ...

    def __enter__(self) -> SinkDeliveryOutbox: ...

    def __exit__(self, *_exc_info: object) -> None: ...

    def enqueue(self, sink_key: str, payload: bytes | str, *, idempotency_key: str, sample_count: int=1, record_time: float | None=None, now: float | None=None) -> bool: ...

    def enqueue_new(self, sink_key: str, payload: bytes | str, *, sample_count: int=1, record_time: float | None=None, now: float | None=None) -> SinkDeliveryRecord | None: ...

    def pending(self, sink_key: str | None=None, limit: int | None=None) -> list[SinkDeliveryRecord]: ...

    def ack(self, idempotency_key: str) -> None: ...

    def ack_many(self, idempotency_keys: Iterable[str]) -> None: ...

    def evict(self, now: float | None=None) -> int: ...

    def _enforce_bounds(self, now: float) -> int: ...

    def _evict_expired(self, now: float) -> int: ...

    def _evict_per_sink_bytes(self) -> int: ...

    def _evict_global_bytes(self) -> int: ...

    def _drop(self, rows: list[tuple]) -> int: ...

    def count_pending(self, sink_key: str | None=None) -> int: ...

    def total_bytes(self, sink_key: str | None=None) -> int: ...

    def loss_report(self, sink_key: str) -> SinkLossReport: ...

    def is_degraded(self, sink_key: str) -> bool: ...
```

<a id="module-85"></a>

## `app/watchdog_process/telemetry_client.py`

[Source](../app/watchdog_process/telemetry_client.py) · 3 class definition(s)

### `DeliveryOutcome`

> What happened to one envelope's delivery attempt.

```python
# app/watchdog_process/telemetry_client.py
class DeliveryOutcome(Enum):
    DELIVERED = 'delivered'
    RETRYABLE = 'retryable'
    STALE = 'stale'
    UNAUTHORIZED = 'unauthorized'
    REJECTED = 'rejected'
```

### `DeliveryResult`

```python
# app/watchdog_process/telemetry_client.py
@dataclass(frozen=True, slots=True)
class DeliveryResult:
    outcome: DeliveryOutcome
    status_code: int | None = None
    message: str | None = None

    @property
    def is_fatal(self) -> bool: ...
```

### `TelemetryClient`

> Sends one telemetry envelope at a time to the control plane's direct-ingest endpoint.

```python
# app/watchdog_process/telemetry_client.py
class TelemetryClient:

    def __init__(self, *, base_url: str, token: str | None=None, timeout_seconds: float=DEFAULT_TIMEOUT_SECONDS, transport: TransportFn | None=None) -> None: ...

    def send(self, envelope: WatchdogTelemetryEnvelope) -> DeliveryResult: ...

    def _http_transport(self, envelope: dict, headers: dict[str, str]) -> tuple[int, dict | None]: ...
```
