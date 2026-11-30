# Run now for X minutes — implementation plan

> Superseded timing rule, 2026-09-28: the countdown now starts at the first real
> HealthSink arrival. Recording bounds remain separate. See
> [Arrival timing for timed runs](arrival-timing.md) for the current contract.
> The first-recorded-data rules below describe the earlier implementation.

- Status: implemented and integrated; final scenario-level verification passed. The complete acceptance matrix remains partially qualified; see the evidence and remaining gaps below.
- Grounding: working tree at `73639ee7fd2e52dff6c4b3762934b54b3ac33691`, including existing uncommitted runtime/shutdown changes, inspected 2026-09-21.
- Design revision, 2026-09-23: reuse existing runtime, shutdown, outbox and operation classes; extend their fields and propagation instead of introducing a separate lifecycle store or stop-outcome class.
- Timing decision, 2026-09-23: start the duration window on the first successfully recorded data; measure the recorded span from first to last recorded sample. This supersedes the earlier pre-spawn execution-time definition.

## Product contract

- The user confirmed that the timer starts when the first data is successfully recorded by a sink.
- After that start, elapsed time includes device outages; recovery and process replacement never pause or reset the timer.
- Session start/end timestamps describe recorded data, not process lifetime. The recorded span is `ended_at - started_at`; it includes gaps and is not a count of seconds containing samples.

### Initial scope

- Add **Run now for [30] minutes** alongside the existing unlimited immediate run.
- Keep the existing schedule-for-later behavior.
- Reject a duration on a scheduled request in this release instead of ignoring it.
- Manual Stop includes stopping a pending scheduled run before its start; recurrence, broader schedule management, duration editing, and the separate Stop/Complete lifecycle redesign are outside this feature.
- Confirmed start definition: the first successful sink recording acknowledges the first sample's timestamp and fixes the session start once.
- Form editing, validation, scheduling waits, runtime startup and waiting for the first recorded data do not start the duration timer.
- A packet received by a source or queued for a sink does not by itself establish a recorded-data start.
- One session has one immutable window: `deadline_at = started_at + duration_seconds`.
- Manual Stop is allowed at any time without a timing/state-conflict error, including before scheduled start, before data, during recording/recovery, at or after expiry, and while already stopping or stopped. The duration limit (for example, 60 seconds) constrains automatic duration stopping only; it is not a restriction on when the user may stop.
- Reaching the deadline initiates graceful termination; final sink draining and artifact merging can finish afterward.
- A deadline never certifies successful cleanup.
- Confirmed stop uses the current terminal `COMPLETED` lifecycle; unproven stop remains visibly `STOPPING` with an uncertain/failed operation and an incident until reconciled.
- A proven forced teardown may terminalize with an explicit unclean outcome, without claiming complete output integrity.

- Plan completion predicate: contracts, timing authority, offline termination, recovery gates, compatibility, owned implementation packets, and independent acceptance checks are specified.
- Implementation completion requires the verification gate below, not merely passing builder-authored tests.

## Caller contract

- Existing template revision, assignments, output destinations and idempotency key remain required.

```javascript
// Timed immediate run.
await createTemplateRun({
  ...templateRun,
  execution: { mode: "immediate", duration_seconds: 1800 },
}, { idempotencyKey });

// Existing unlimited immediate run.
await createTemplateRun({
  ...templateRun,
  execution: { mode: "immediate" },
}, { idempotencyKey });

// Existing scheduling remains unchanged.
await createTemplateRun({
  ...templateRun,
  execution: { mode: "scheduled", start_at: futureUtcTimestamp },
}, { idempotencyKey });
```

### Duration input

- `duration_seconds` is optional; omission means unlimited.
- Validate it as a strict positive integer, rejecting booleans, strings, fractions, null, zero and negative values.
- Use an explicit storage-safe upper bound of 2,147,483,647 seconds and check timestamp arithmetic.
- The UI accepts whole minutes >= 1 and validates the converted seconds against that bound.
- Default the newly selected timed option to 30 minutes; retain unlimited as the existing form default.

### Retries

- Include duration in the existing request fingerprint.
- Identical retries return the original session/window; changing duration while reusing the key is a conflict.
- No request is allowed to reset an existing window.

### Session fields

- Add only three nullable session columns and response fields:

| Field | Purpose |
| --- | --- |
| `duration_seconds` | Requested elapsed-time limit from the first recorded data; null means unlimited |
| `started_at` | Timestamp of the first successfully recorded sample; fixed once and preserved across recovery |
| `ended_at` | Latest confirmed recorded sample timestamp; final last-sample time after recording ends |

- Existing rows retain null values rather than invented timing.
- With no successfully recorded samples, both `started_at` and `ended_at` remain null, including after a startup failure or manual stop before data.
- While recording, `ended_at` advances with confirmed recorded samples; its presence does not mean the session has stopped. Session status and operation/shutdown evidence determine that.
- `ended_at` is neither process teardown nor artifact-merge completion. Final drain may record later samples, so the recorded span can exceed the requested duration; do not clamp it to the deadline or substitute a shutdown timestamp.
- Once started, `started_at` and `duration_seconds` are immutable.
- Derive `deadline_at = started_at + duration_seconds` only when both values are known. It is a calculated value, not a separate session column or additional session response field.
- Before the first recording, the UI shows waiting for data rather than an elapsed timer. Show recorded span from the data timestamps; a separate remaining-time display counts down to the derived deadline even during a data gap.

### Recorded-data timestamp contract

- Prefer sample timestamps over the wall-clock time of a buffered file write. Use the acquisition-assigned UTC sample timestamp when hardware has no usable absolute clock; never fabricate timing from file modification time.
- Report first/last timestamps only for samples whose write is acknowledged by the sink. A batch reports the timestamps of its recorded samples, not when the batch was flushed. Each sink adapter must define its acknowledgement boundary; enqueueing for future delivery does not prove recording.
- For multiple devices/sinks, the first successful recording acknowledgement establishes one shared session start; do not wait for every sink. Preserve per-sink first/last timestamps in existing output/runtime metadata. The session end is the latest confirmed sample timestamp across its sinks.
- Later acknowledgements, out-of-order samples and recovery replay must not move the fixed session start or decrease its last-recorded timestamp. Retain any earlier sample timestamps in the per-sink metadata instead of silently resetting the timer.
- Start enforcement as soon as the first recording is acknowledged, using the remaining interval to `started_at + duration_seconds`. If buffering delayed the acknowledgement past that deadline, request stop immediately instead of granting a fresh full duration.
- A timed run with no data has no duration deadline yet. Extend existing bounded startup/first-data failure handling to detect failure to obtain a successful recording acknowledgement; source packets alone cannot satisfy that check. Manual Stop remains available, and lack of a first recording is not successful duration completion.

### Stop-operation history

- Keep stop information in the existing stop-operation history.

- **Request time:** use the operation's request/queue timestamp instead of adding session `stop_requested_at`.
- When reconciling an offline stop, retain the original outbox event's request time rather than substituting the later reconciliation time.
- **Reason:** store `stop_reason` in the stop operation's `details`, using the choices below.
- More specific context belongs in those details as well.
- **Outcome:** reuse `Operation.state`, error information and shutdown evidence in `Operation.details`.
- Do not add a session `stop_outcome` column or boolean.
- Pending, failed, uncertain, clean and forced shutdown cannot be represented faithfully by one boolean; forced termination must remain explicit in the evidence even when process teardown is proven.

| `stop_reason` | Meaning |
| --- | --- |
| `user_stop` | User pressed Stop |
| `duration_ended` | Requested run duration ended |
| `application_shutdown` | Application/control-plane shutdown requested termination |
| `runtime_failure` | An unrecoverable runtime failure ended execution |

- For example, control-plane contact lease expiry can be recorded as `application_shutdown` with the lease-expiry trigger in operation details.
- These are stop triggers, not success/failure outcomes.
- Reconciliation preserves the original trigger rather than replacing it with a new reason.

- The existing session `status` continues to represent starting, active, stopping and completed.
- The UI obtains stop explanations from operation history.
- Local durable shutdown evidence is still required for offline termination, but it does not introduce additional session fields.

### Stop priority and one shutdown decision

- User-directed priority: user Stop, duration deadline, application shutdown or unrecoverable runtime failure, then retries of an existing request. Priority chooses the trigger when shutdown has not already begun; it does not postpone an actual shutdown/failure until the duration expires.
- A user Stop requests cancellation immediately regardless of whether data has started, the run is recovering, or the duration has expired. Do not wait for the deadline, healthy devices or recovery completion. A previously completed stop returns its result; a stop already underway is joined rather than started again.
- Accept manual Stop without an error merely because it is early, late, repeated, or races with automatic expiry. Return the existing stop progress/result when applicable; actual shutdown failures remain visible in that result.
- If the user stops a pending scheduled run before its scheduled start, durably prevent its later dispatch, record `stop_reason="user_stop"` and the request time in operation history, and display "Stopped by user before scheduled start." No watchdog needs to be launched to perform that stop; recording timestamps remain null when no data was recorded. Serialize this cancellation with scheduled dispatch so a concurrent launch is either prevented or stopped through the same manual-stop path.
- If the user ends a timed run before its duration expires, record `user_stop` and display "Stopped by user before duration ended," rather than claiming duration completion.
- If the watchdog has already committed to a deadline stop before the user request arrives, honor that stop and preserve `duration_ended`. A later manual request must not restart cleanup or rewrite that original cause.
- If no stop is underway and a user request is available at the decision point, choose `user_stop`, including when expiry is also pending. Merely observing that the clock is past the deadline must not override that available user request.
- If no user request is available, stop when the deadline is reached. Before that time, continue normal acquisition/recovery unless an actual application shutdown or unrecoverable failure requires termination. An undelivered request cannot prevent the local deadline from firing.
- For a launched runtime, the single shutdown decision point is the existing watchdog lifecycle owner's serialized transition from no stop in progress to stopping. It fixes the reason, request timestamp and shutdown correlation and enqueues `runtime.stop_requested`; API receipt or creation of a database operation alone is not that runtime decision. Pending scheduled runs use the durable cancellation/dispatch decision described above. Persistence failure still triggers stopping and is recorded as uncertainty.
- Retrying means delivering the same logical request again after a timeout/lost response. It is not a new stop reason or a second shutdown. Reuse its identity and return/attach to the existing progress or result, preserving any failures. A retry whose original request never arrived is still actionable when first received.
- If a manual-stop operation already exists when the watchdog's deadline stop wins, reconciliation must link that operation to the actual shutdown evidence instead of launching another stop or leaving it pending forever. Exact request-key generation and correlation fields remain implementation-contract work; request priority alone does not define them.

### Application shutdown and runtime failure context

- `application_shutdown` means the acquisition runtime is being asked to exit, for example through backend shutdown or an OS termination signal. Closing a browser is not application shutdown. The current backend has a `pinnacle shutdown` cascade and watchdog SIGINT/SIGTERM handling; these are separate from a user's per-run Stop.
- `runtime_failure` is reserved for a failure that makes continued acquisition impossible or unsafe after applicable recovery, rather than every warning, missing sample or disconnected device. A temporary device outage follows the existing recovery policy while the duration clock continues.
- A process crash may prevent graceful shutdown evidence from being written. Supervision/reconciliation must retain the failure and any uncertainty; it cannot invent a clean stop or replace the last recorded sample time with the crash time.
- If shutdown/failure occurs after a user/deadline stop has already begun, preserve the original stop reason and attach the failure to the shutdown result. A `user_stop` reason does not imply a successful outcome.
- The exact set of fatal conditions, including contact-lease expiry and whether a particular sink failure ends a whole run, still needs an explicit policy decision. This priority clarification does not turn every recoverable error into a session stop.

## Current code and integration points

- Paths below are relative to `vue-dashboard/backend/`, except explicitly named frontend/shared-library paths.

| Boundary | Existing code | Required change |
| --- | --- | --- |
| Form and request | `../frontend/src/components/StartRunDialog.vue`, `../frontend/src/session-api.js` | Input, conversion, validation, stable retry identity |
| API/persistence | `app/api/schemas.py`, `app/models/session.py`, `app/repositories/sessions.py` | Duration/timing fields and guarded writes |
| Session start | `app/services/sessions.py:start_managed` | Persist requested duration and stable identity before spawn; leave sample timing unset |
| Runtime configuration | `app/services/manifests.py`, `app/runtime_host/manifest.py` | Immutable requested duration, version compatibility and recovery of established timing |
| Recorded data | Existing managed sink adapters, dashboard worker/monitor reporting and event ingest | Acknowledged first/last sample timestamps; one fixed start across sinks and worker generations |
| Acquisition owner | `app/watchdog_process/process.py`, `__main__.py`, `app/runtime_child/morelia.py` | First-recording notification, local deadline signal, interruptible startup, stop evidence |
| Shutdown evidence | Existing `Morelia.shutdown` protocol and dashboard monitor results | Preserve acknowledged shutdown results and add stop context without another outcome enum |
| Offline delivery | `app/watchdog_process/outbox.py`, `app/models/runtime_ownership.py` and its repository | Persist explicit stop events; retain predecessor outbox references and replay after process exit |
| Replacement/recovery | `app/runtime_host/watchdog_process_driver.py`, `app/control/supervisor.py` | No acquisition restart after deadline or stop intent |
| Terminal projection | `app/services/event_ingest.py`, `app/services/sessions.py`, `app/services/output_finalization.py` | Reconcile proven stop and finalize idempotently |
| Display | `../frontend/src/components/ActiveSessionCard.vue`, `../frontend/src/pages/SessionDetailPage.vue` | Use session timing instead of earliest runtime creation |

### Pre-implementation observations

These observations describe the inspected starting tree. The implementation evidence below records the subsequent changes.

1. `start_managed()` currently persists the manifest and creates an operation containing its hash before device claims. First-recorded timing is unknown then; include the requested duration in the initial manifest, and persist timing evidence separately without mutating that manifest.
2. The watchdog starts collection before runtime-host READY. `MoreliaRuntime.start()` then waits for first packets. Wire successful-recording notifications before collection; a source's first packet is not proof of a successful sink write, and waiting for startup to return can arm the timer too late.
3. Host supervision currently treats watchdog exits during PREFLIGHT/RUNNING as crashes and may respawn them.
4. Direct watchdog `runtime.report` conversion omits phase, and ingest reconstructs it as running. A generic runtime report cannot serve as timed completion evidence.
5. `WatchdogProcess.shutdown()` catches shutdown failures; `close()` can still set CLOSED. Exit zero/CLOSED alone cannot certify clean drain.
6. The telemetry outbox is per-watchdog, and replacements intentionally do not reopen a predecessor's outbox. No daemon replay path sufficient for offline terminal completion was found.
7. Preserve the current acknowledged shutdown separation described in `docs/sinks/34-watchdog-shutdown-separation.md`. Standalone Morelia callers must not acquire dashboard persistence dependencies.

## Selected architecture and interfaces

- The control-plane database owns the requested `duration_seconds` and projects the recorded-data timestamps for API/UI use.
- The watchdog lifecycle owner accepts the first successful-recording acknowledgement once, persists the start through the existing outbox and derives/enforces the deadline locally without waiting for the daemon.
- That durable recording event is the origin of timing; the database is its idempotent projection, not an independently assigned start clock.
- Extend existing shutdown results and persist explicit stop events in `WatchdogOutbox`.
- The host and daemon reconcile recording events into session sample timestamps and stop events into existing `Operation`, `RuntimeOwnership` and session lifecycle state. A stop event must never manufacture a sample timestamp.

### Existing classes and data structures

| Existing owner | Add or propagate |
| --- | --- |
| `Session` | Only the three timing fields defined above |
| `Manifest` | Requested `duration_seconds` in its versioned immutable payload/hash; initial sample start is unknown. Replacement launch/adoption restores the established start from authenticated durable recording evidence associated with that identity; never change a published manifest to insert it |
| `ShutdownAction`, `ShutdownSnapshot`, `ShutdownOutcome` and aggregate monitor result | Existing per-stream phases, outcomes, acknowledgements, forced-termination flags and transcripts; preserve them through runtime/process shutdown |
| `WatchdogProcess` | Fixed first-recorded start, derived deadline, latest recorded sample evidence, stop reason, original request timestamp, command correlation and cached shutdown result; serialize start acceptance and stop requests with existing lifecycle ownership |
| `WatchdogTelemetryEnvelope` / `WatchdogOutbox` | Explicit recording-started, recording-progress, stop-requested and stop-finished event payloads; reuse envelope identity fields, durable enqueue and delivery deduplication |
| `Operation` | Existing state/timestamps/errors; stop reason and structured shutdown result in `details` |
| `RuntimeOwnership` | Existing state, `watchdog_exit_details` and outbox path; retain references to undelivered predecessor outboxes in `details` before replacing a watchdog identity |

- No separate lifecycle database, `RunLifecycleStore`, `StopOutcome` class, or new outcome enum is part of this design.
- The duration window uses the existing manifest's requested duration plus recorded start evidence in existing outbox/runtime records, rather than a separate `ExecutionWindow` class.
- `LifecycleSafetyGate` remains responsible for command validation/conflicts; it does not become a persistence layer.

### Interface extensions

- Extend existing interfaces; bodies are intentionally omitted below.

```python
StopReason = Literal["user_stop", "duration_ended", "application_shutdown", "runtime_failure"]

# app/runtime_child/morelia.py — preserve the existing aggregate shutdown result
def stop(self) -> Mapping[str, object]: ...

# app/watchdog_process/process.py — extend the existing owner
def request_stop(
    self, *, reason: StopReason, requested_at: datetime, command_id: str
) -> None: ...
def shutdown(self) -> Mapping[str, object]: ...

# Existing outbox API carries the explicit event; no second storage abstraction.
outbox.enqueue(WatchdogTelemetryEnvelope(
    **identity_fields,
    event_type="runtime.stop_finished",
    payload={**stop_context, "shutdown_result": shutdown_result},
))

# app/services/sessions.py — consumes a validated existing envelope
def reconcile_terminal_run(
    session_id: int, event: WatchdogTelemetryEnvelope, supervisor
) -> Session: ...
```

- The envelope example is illustrative pseudocode.
- Validate payload fields at the existing event-ingest boundary.
- `runtime.recording_started` carries the acknowledged first sample timestamp and source/sink identity. Accept it once per logical session; retain its original timestamp across delivery retries and watchdog generations.
- `runtime.recording_progress` carries confirmed per-sink last sample timestamps. Coalesce/checkpoint updates through existing reporting so timing does not add an event or database write for every sample.
- `runtime.stop_requested` carries `command_id`, `stop_reason` and `requested_at`.
- `runtime.stop_finished` adds the existing aggregate `shutdown_result`, final confirmed per-sink recording bounds when available, and error details when shutdown failed. Request/teardown times stay in operation/shutdown evidence; session `ended_at` comes only from recorded samples.
- Runtime/dataflow/watchdog/manifest identity stays in the existing envelope.
- The command ID correlates the whole stop; retain each stream's existing shutdown ID inside its result instead of replacing it with one global stream ID.

- Reuse `ShutdownOutcome` for individual shutdown actions and `OperationState` for the overall command.
- Do not conflate these scopes or introduce another `requested/clean/forced/uncertain` enum.
- Preserve partial results on errors and cache the result so repeated cleanup calls cannot replace a known failure with a later CLOSED state.
- The existing shutdown protocol's `DEADLINE_EXPIRED` describes a shutdown timeout; normal completion of the user's duration is instead `stop_reason="duration_ended"` and can have a successful shutdown outcome.

- Merge any new class into one, including anything related to Alembic version since this repo is not deployed yet.
- Do a DB reset in that case

### Start transaction and crash boundaries

```text
validate template/config/output requirements
  -> serialize start and claim devices
  -> commit requested duration + immutable manifest + start operation/identity
  -> launch runtime host/watchdog
  -> install sink-recording notifications before collection
  -> first successful recording fixes started_at once in the existing outbox
  -> derive deadline = started_at + duration and arm its independent signal
  -> project recorded timestamps and observe runtime lifecycle reports

if template has hardware_id:
  try to claim that device
else:
  find the first compatible device in the list
  if not found:
    raise
claim device & reconfig if needed
commit requested duration + immutable manifest + start operation/identity
launch runtime host/watchdog
restore any established recording start before replacement acquisition
install sink-recording notifications; first recording starts an unstarted run
enforce the original derived deadline independently of subsequent data
project recording bounds and observe runtime lifecycle reports

```

- Separate side-effect-free manifest preparation from final persistence so the requested duration participates in the final hash. Actual sample timing is not available before launch.
- Never mutate an already published manifest.
- Legacy manifests without a duration remain unlimited. Version the new duration contract and reject a finite run on runtimes that cannot enforce first-recorded timing; do not silently treat an unsupported timed manifest as unlimited.
- Reuse the existing operation/conflict machinery: reserve the operation/command domain before claims, then stamp the final manifest hash under that ownership before dispatch.
- Existing manifest caching must not select a prepared untimed snapshot for a finite run.

- Commit stable session/dataflow identity and requested duration before spawn so reconciliation can find a crash after commit but before launch.
- Retried starts reuse an established window, or remain unstarted if no successful recording has occurred. API retries cannot assign a new first-recorded time.
- A failed pre-dispatch start retains current safe rollback behavior; delete a provisional run only when teardown/non-launch is proven.
- A startup failure is not reported as successful duration completion.
- A fresh run waiting for its first recording has not consumed its duration. A replacement whose established window has expired must not begin collection.
- Exercise the crash between first sink recording and durable start-event persistence. Preserve/recover the original recording evidence through existing sink/output records; if it cannot be established, report uncertainty and block a fresh timer rather than treating the replacement as a new run.

### Deadline enforcement and recovery

- Install first-recording notification and cancellation handling before preflight/start work. Arm a fresh run's watchdog-owned deadline signal when the first successful recording establishes its start.
- For an already-started run, restore and check the derived deadline before opening/starting hardware, between startup stages and before every new/replacement worker starts.
- Once armed, enforce the deadline without needing more samples or sink writes; a data gap cannot prevent expiry.
- Make the first-packet startup wait interruptible.
- Deadline signaling must remain independent of synchronous HTTP telemetry delivery and lifecycle locks held by recovery.
- The deadline signal sets terminal intent and cancellation signals; the lifecycle owner performs shutdown.
- Do not call blocking shutdown on the driver's report callback or timer thread and risk joining that same thread.
- Cooperatively fence all internal automatic recovery, including the shared monitor's worker-replacement boundary.
- A plain host/API guard cannot stop recovery already running inside the watchdog.
- Pass a narrow optional cancellation/deadline capability through the dashboard adapter; preserve unlimited standalone Morelia behavior.
- At expiry, block further recovery, request worker stop, run acknowledged drain/close, and record the actual outcome.
- Keep a bounded escalation path for a blocked native call; do not promise an exact physical cutoff if the process/OS cannot execute.
- Host exit classification and every local respawn path check both the window and durable stop intent before replacement.
- Daemon reconciliation performs the same check before spawn/adoption; adoption of an expired live process is for teardown only.
- A delayed RUNNING report cannot reopen STOPPING/COMPLETED.
- Apply the stop-priority rules above at the watchdog's single shutdown decision point: an available user Stop wins a pending decision; a deadline stop already underway is honored. Do not reject/delay user Stop because the run is starting, recovering or past its deadline.
- Preserve the original reason and idempotent shutdown identity.

### Clock behavior

- For storage and recovery, retain the acknowledged UTC sample start in the existing outbox and project `started_at` plus `duration_seconds` onto the session. Derive the UTC deadline for display and across-reboot reconstruction; do not add a session deadline column or rewrite the initial manifest.
- During a running watchdog, map the remaining interval to an elapsed-time clock deadline once when the recording acknowledgement arrives. Changes to Windows calendar time and later writes must not extend or reset that timer.
- Preserve that protection across replacement within the same machine boot: persist the elapsed-clock deadline, clock kind/units and machine-boot identity with the recording-start evidence in the existing outbox. Use a clock reference comparable across watchdog processes in that boot, not a counter relative to one process's launch. These are runtime evidence fields, not additional session columns or another timing store.
- Before a replacement resumes acquisition, recover and validate that evidence against the run identity and current boot. Within the same boot, calculate remaining time from the saved elapsed-clock deadline and the current elapsed clock, never from a newly calculated `UTC deadline - UTC now` or `now + duration`. An expired deadline permits teardown only. Missing or incompatible required elapsed-clock evidence blocks acquisition and leaves visible uncertainty rather than silently granting extra time through a UTC fallback.
- Total elapsed time includes machine sleep: qualify the Windows clock used for both live and replacement enforcement, including cross-process comparability and suspend/resume behavior. Any resume correction must preserve elapsed time without depending on an adjustable calendar clock, and run before work can restart.
- After a confirmed full reboot, the prior boot's elapsed-clock reference is invalid. UTC reconstruction uses the original UTC window and assumes a trustworthy host clock; arbitrary clock rollback across reboot remains an explicit limitation. Do not treat missing boot evidence as proof of a reboot.
- The existing control-plane-contact safety lease remains separate and may cause an earlier stop.

- Target normal-operation tolerance with timely recording acknowledgement: deadline signal/stop request within 1 second of the elapsed deadline. If the initial acknowledgement arrives after expiry, request stop immediately on receipt and preserve the lateness in operation evidence; do not claim the original deadline was met.
- Draining uses the existing bounded shutdown budgets afterward.
- Record request and teardown timestamps in existing operation/shutdown evidence, separately from the session's recorded-data bounds.
- This is an engineering acceptance target, not a hard real-time guarantee.

### Offline terminal evidence and cleanup

- Use the existing per-watchdog SQLite outbox to persist the fixed recording-start event, checkpoint recording progress, and persist stop-requested and stop-finished events before attempting HTTP delivery.
- Keep the existing per-watchdog file naming and producer separation.
- A replacement watchdog must not append its own events to its predecessor's file.

- Repository context (read-only inspection, 2026-09-23; paths relative to `vue-dashboard/backend/`):
  - `app/models/runtime_ownership.py` already defines `RuntimeOwnership.details` as a nullable JSON column and `watchdog_outbox_path` as the active watchdog's nullable path field.
  - `RuntimeOwnershipRepository.set_watchdog()` in `app/repositories/runtime_ownership.py` overwrites the active watchdog identity/path and clears prior exit details; it does not preserve a predecessor outbox reference.
  - `RuntimeOwnershipRepository.clear_watchdog()` clears the active watchdog identity/path and exit details without archiving those references.
  - No implemented predecessor-outbox history schema was found in the searched backend code. The existing storage location is available, but the history entry shape and preservation/replay rules below are a proposed extension, not existing behavior. Define them from the repository context during contract implementation.

- Extend `RuntimeOwnership.details` to retain predecessor outbox references, with watchdog identity and manifest association, before updating the active watchdog/path.
- The host retains the same references in its existing supervision state until persisted.
- Register the expected outbox path as part of startup identity tracking; account for crashes before READY by reconciling only files whose embedded identities match known ownership.
- These are additional fields on existing records, not another registry or lifecycle store.
- Retain outboxes until recording timing and terminal events are durably reconciled. Replacement must recover any established start before acquiring data, even if the daemon has not yet received it.

- Serialize requests within the existing watchdog lifecycle owner using the explicit priority rules above. The transition into stopping fixes its reason, original timestamp and command correlation, and enqueues `runtime.stop_requested`; later requests join that stop.
- Repeated requests reuse that context/result.
- Control-plane manual stops retain their existing durable operation before dispatch; interrupted dispatch is reconciled through that operation.
- Autonomous duration stops use a stable per-dataflow request key so event replay creates or updates one operation.
- An undelivered manual request must not prevent the watchdog's independent deadline from firing.

- Return the monitor's existing structured shutdown result through `MoreliaRuntime.stop()` and `WatchdogProcess.shutdown()`, including failure/forced evidence.
- Persist it as `runtime.stop_finished` and expose the same result in authenticated status.
- Do not route these explicit events through the current generic runtime-report interpretation that reconstructs phase as running.
- If outbox persistence fails, still signal shutdown, retain/log the failure where possible, and report uncertainty; disk failure must never block stopping or reset the deadline.

- Extend existing host/daemon reconciliation to inspect known current and predecessor outboxes after a producer exits.
- The host checks persisted stop intent plus the deadline derived from established recording evidence and manifest duration before classifying an exit as recoverable; the daemon consumes pending recording and terminal events on startup and later reconciliation passes even when both child processes are gone.
- Reading evidence does not transfer producer ownership of an old outbox.
- Mark an event delivered only after its database projection commits, so replay after a crash is safe.

- Validate replay against recorded manifest/ownership history, watchdog identity and live process evidence.
- Preserve ordinary stale-report fencing.
- A historical terminal event may record the predecessor's outcome but cannot complete or terminate a newer active producer.
- Missing/corrupt required evidence leaves an uncertain result and blocks unsafe replacement; it does not justify inventing a clean stop.
- The fixed derived deadline independently forbids new acquisition after expiry. Missing timing evidence for a possibly started run must not be interpreted as permission to start a fresh timer.

### Completion updates

- Use one idempotent terminal reducer for timed completion and the successful manual-stop cleanup path.
- Update the existing operation state/details/errors and runtime ownership state/exit details.
- Project `started_at` from the accepted first recording and advance `ended_at` only from confirmed recorded samples. At completion, incorporate final drain evidence; never set `ended_at` to teardown time, the deadline or reconciliation time.
- If a crash prevents proof of final recording bounds, preserve the latest confirmed value and record the uncertainty in existing operation/output evidence; do not present it as a proven complete span. No recorded data leaves both timestamps null.
- Release device/runtime ownership only when teardown is proven.
- Complete acquisitions when integrity is proven.
- Enqueue output finalization once per logical output.
- Reconcile offline events into that same operation history without duplicating operations on replay.
- Add `duration_ended` as a completion cause.
- Expired time or missing processes alone do not prove data integrity.
- Preserve shutdown failure/forced evidence and recovery incidents where evidence is incomplete.

## Resolved decisions and remaining policy

Implementation decisions, 2026-09-23:

1. **Retry identity retained.** Public create-run requests retain their session and idempotency key as a terminal tombstone after proven startup rollback. A retry returns that same run. Recorded timing and runtime evidence are never deleted by this path. Legacy internal provisional records may still be deleted before dispatch when teardown is proven.
2. **Shutdown evidence controls finalization.** Clean acknowledged teardown completes the session and stop operation and permits output finalization. Proven unclean teardown completes the session, fails the operation, and retains interrupted output without automatic clean promotion/merge. Missing teardown proof leaves the session stopping, the operation uncertain, and device claims retained. Later stronger teardown proof can resolve ownership, but cannot erase a previously reported integrity failure. Duplicate receipts release only claims still owned by that session.
3. **One baseline and reset.** The user explicitly chose “merge into 1 version and reset.” This development release uses consolidated Alembic revision `0001`; it does not promise upgrades from old schema revisions. The existing database was backed up before replacement. Validate a fresh baseline upgrade and its columns; existing-database upgrade requirements elsewhere in this plan are superseded by this decision.

The fatal-condition policy in “Application shutdown and runtime failure context” remains a product decision: whether one permanently failed sink ends the whole run or permits healthy sinks to continue, and which contact-lease conditions are fatal. Existing failure behavior is preserved pending that decision; a recoverable device outage does not become a fatal stop merely because it is a gap.

## Implementation packets and ownership

- One integration owner owns the session/manifest timing fields, manifest version/hash rules, and additive stop-event/result fields on the existing contracts.
- Freeze these before parallel edits.
- Packet owners must not concurrently edit the same files or database.

| Packet | Owner / edit scope | Deliverable and check | Dependencies |
| --- | --- | --- | --- |
| 1. Contract and independent harness | Verification owner; dedicated new test fixtures/scenarios | Freeze start semantics/tolerance and scenarios before feature code; build real-process serial-boundary harness or use designated physical devices | None |
| 2. API, storage, manifest | Backend contract owner; existing schemas/model/repository, migration, manifest resolver/serializer, start service | Three session fields, manifest duration, recorded-timestamp projection, derived deadline, strict validation, idempotency, old-manifest golden compatibility, consolidated baseline migration and reset checks | Contract frozen |
| 3. Watchdog deadline and proof | Runtime owner; existing process/main/outbox, managed sink adapters, Morelia runtime and dashboard monitor adapter | Successful-recording timestamps, one durable start, startup cancellation, fixed deadline, recovery cancellation, existing shutdown results and explicit recording/stop events | 2 |
| 4. Supervision and terminal reconciliation | Integration owner; host driver, supervisor, runtime ownership repository, ingest, session/output services | Expired/intent gates; retained predecessor outbox references and terminal replay into existing operation/runtime history; idempotent cleanup and honest failures | 3; serial ownership of shared services |
| 5. Form and timing display | Frontend owner; run dialog/payload/normalization, active card/detail | Whole-minute input, waiting-for-data state, recorded span, remaining time to derived deadline, stopping and completion reason, unlimited regression | 2 contract; may run alongside 3/4 in disjoint files |
| 6. Independent acceptance and release gate | Verifier separate from builder | Real UI/API/process runs, faults, negative controls, evidence ledger | 1–5 |

- Do not enable the timed UI until packets 2–4 are integrated.
- Duration omitted stays the compatibility path.
- CLI duration flags and scheduled durations can be separate work after this feature.

- Every behavior-changing packet inherits this oracle contract; each handoff must copy these fields and narrow its real components/scenarios without weakening the final gate:

```text
ORACLE_SOURCE: User: first successful recording starts the duration window;
               first/last recorded samples measure span; gaps never reset time.
REAL_COMPONENTS: API, durable DB/migration, real host/watchdog/worker processes,
                 recovery, acknowledged sink shutdown, reconciliation/finalizer, UI.
ALLOWED_MOCKS: Physical serial transport only for the automated full-stack gate.
               Fake clocks allowed in focused tests, not real-time certification.
NEGATIVE_CONTROL: Anchor at spawn instead of first recording; use teardown as
                  ended_at; disable expiry; reset deadline on recovery;
                  allow post-expiry respawn; suppress shutdown acknowledgement.
REQUIRED_EVIDENCE_GRADE: LIVE_VERIFIED for the software stack against independent
                         scenarios and negative controls; physical qualification
                         before claiming actual device-stop behavior.
```

## Acceptance gate

- Use independent observations of successful sink writes and sample timestamps, durable timing events, process/worker identities, actual output readback, and final API/UI state. Compare process timing separately from recording bounds.
- Passing tests that stub `stop()` or supervisor spawning do not satisfy this gate.

1. Delay startup, then record data: a healthy one-minute run requests stop at first-recorded `started_at + 60 seconds` within the normal 1-second tolerance, then drains and terminalizes with readable output. Verify `started_at`/`ended_at` against recorded samples, not process creation/exit.
2. Disconnect at 15 seconds, restore at 40: stop at the original minute, not after another full minute or 25 extra seconds.
3. Disconnect at 45 seconds through expiry: terminate during the gap; reconnect later does not resume acquisition.
4. Two devices and multiple sinks with different startup/write delays: the first recording establishes one shared window, both devices obey it, and per-sink bounds remain available. Later arrivals/replayed older samples never shift the established start; session end reflects the latest confirmed sample.
5. Replace watchdog near expiry; separately crash runtime host and adopt surviving watchdog: start/deadline unchanged, no acquisition after terminalization.
6. Stop/restart the control plane across expiry, and separately lose host plus control plane: watchdog stops locally; restoring the daemon reconciles durable outcome without restarting work.
7. Before any recording, duration remains unarmed and timestamps null; bounded startup failure/manual stop still work. After one sink records, expire while another worker is still starting and during recovery; no deadlock, late worker start, or fresh timer. Exercise crashes before first data and after recording but before its start event is persisted/projected.
8. Manual Stop before first data, during recovery, and with expiry pending must initiate cancellation immediately. Requests before, at, or after the duration deadline, including repeated requests while stopping or stopped, return progress/result without a timing/state-conflict error. If deadline shutdown already began before the user request arrived, preserve its cause and join it. A pending user request wins a new shutdown decision. Stop a scheduled run before its start: record/display user cancellation, keep recording timestamps null, and verify it never launches at the scheduled time; also exercise cancellation racing with dispatch. Stop a timed run early: record/display user stop rather than duration completion. Retry lost-response requests and replay terminal events: one stable cause/window, existing manual-stop operations resolve against the actual stop, and no duplicate finalization or claims release.
9. Induce sink shutdown failure/force-kill, missing/corrupt outbox evidence, and disk-write failure: stop attempted, unclean/uncertain outcome visible, no false clean completion or revival.
10. Reload/close browser: backend stopping unaffected; timing restored from API on reconnect. Invalid durations produce no run; unlimited and existing one-shot scheduling regressions pass.
11. Legacy manifest golden fixtures and a fresh consolidated baseline migration (the user-selected reset supersedes existing-database upgrades); same-process wall-clock adjustment and machine suspend/resume follow documented clock rules. Also move Windows calendar time backward during a timed run and replace the watchdog without rebooting: remaining time must come from the persisted elapsed-clock deadline and the original real elapsed limit must not be extended. Exercise missing/incompatible clock evidence and confirm acquisition stays blocked; verify a confirmed reboot follows the separate UTC reconstruction policy.
12. Run each negative control separately in an isolated checkout/harness. The independent assertions must fail for the intended defect; remove mutations afterward.
13. Buffered writes, failed writes, sink replay and a long final merge: only acknowledged recorded samples update bounds. Flush/merge/teardown wall-clock times do not extend the recorded span. A late first acknowledgement whose sample-derived deadline has already passed requests stop immediately.
14. Stop manually before first data and after some data; verify null bounds in the first case and the true final sample timestamp in the second. With no new data after an outage, `ended_at` remains at the last sample while the timer independently reaches its deadline.
15. Exercise application shutdown and an unrecoverable failure before expiry: neither waits for the timer. During an existing user/deadline stop, retain that original cause and attach shutdown/failure evidence without a second cleanup or a false successful outcome. A recoverable device outage alone must not become `runtime_failure`.

- Also inject crashes at these boundaries: spawn before ownership registration finishes; first recording before start-event persistence; start event persisted before daemon projection; stop intent persisted before teardown; teardown finished before outcome persistence; outcome persisted before daemon projection.
- A missing clean receipt leaves uncertainty, not an assumption of clean completion.
- A remaining live process is stopped under its exact identity before claims can be released.

- Exercise predecessor-outbox replay after watchdog replacement, duplicate replay after database commit but before delivery marking, and historical terminal evidence arriving while a newer watchdog is active.
- Assert that operation history preserves the result once, active ownership is not overwritten by a stale producer, and replay never creates a new duration or a new acquisition.
- Confirm that existing shutdown phases/outcomes survive serialization without being replaced by process exit status.

- Existing infrastructure is insufficient for the full gate: API tests often use a real DB but substituted runtime supervision; process tests include synthetic sources/sinks; frontend dialog tests include source-string assertions.
- No reusable protocol-valid fake serial fixture spanning Windows child processes was found.
- Build an importable test-only serial transport emulator/bootstrap, a virtual COM setup, or use designated hardware.
- Do not add a production fake-driver mode or weaken the gate by replacing the runtime under test.

- Useful regression commands (repository root unless noted; actual captured results are linked in the implementation evidence below):

```powershell
& .\vue-dashboard\backend\.venv\Scripts\python.exe -m pytest -q -p no:cacheprovider tests/vue-dashboard/backend/test_sessions.py tests/vue-dashboard/backend/test_runtime_manifest.py tests/vue-dashboard/backend/test_runtime_host_supervision.py tests/vue-dashboard/backend/test_watchdog_plain_shutdown_spawn.py tests/vue-dashboard/backend/test_output_finalization.py
# Working directory: vue-dashboard/frontend
npm.cmd test -- src/components/StartRunDialog.test.js src/session-api.test.js src/pages/SessionDetailPage.test.js
npm.cmd run build
```

- Add the new timed-run integration tests explicitly to these commands.
- Run real browser interaction as a separate acceptance step; a successful Vite build does not verify the form.
- Validate the consolidated Alembic baseline separately because existing fixtures use `db.create_all()`. Old revision upgrades are not supported by the selected reset policy.

## Design comparison and evidence ledger

- Two read-only alternatives were produced independently:

- **A — control-plane anchor (previously selected, now superseded):** persist the window before spawn; watchdog enforces it. This counts startup time and no longer matches the user's first-recorded-data decision.
- **B — pre-collection watchdog anchor (not selected):** provision a separate local timing database and arm immediately before collection. This also predates successful recording and adds a storage abstraction the user rejected.
- **Current user-directed design:** the first successful recording fixes the start through the existing watchdog/outbox contracts; its sample timestamp plus the requested duration determines the deadline. The session end tracks recorded samples, and operation evidence independently tracks shutdown.
- Per-watchdog outboxes require explicit retention/replay across generations to preserve this anchor; that work is part of the implementation packets, not existing behavior.

- Compatible ideas adopted from B: arm cancellation before the blocking first-packet wait, fail closed when required evidence is missing, and make terminal evidence recoverable after its producer exits.
- The 2026-09-23 user decision simplifies persistence to the existing watchdog outbox plus existing runtime/operation records and reconciliation; a separate lifecycle store and stop-outcome class are not part of the selected plan.
- The later 2026-09-23 timing decision supersedes the pre-spawn start and teardown-based end. Keep one start event and its database projection; do not add a separate timing database or assign another start when the event arrives at the daemon.
- Also rejected: browser timers, daemon-only termination, and using per-worker `collect_for_seconds()` as session authority.

- Frozen selection criteria: fixed duration across recovery; enforcement without daemon/host; crash-safe timing authority and startup fit; graceful cleanup/no resurrection; small compatible contract and executable packets.
- Candidate comparison is architectural evidence only.

- The original independent read-only review selected A as the timing design.
- That review preceded both the user's persistence simplification and first-recorded-data decision; it does not certify the revised timing/outbox-replay design.
- The requirements it identified—start boundary, crash windows, producer identity checks, honest terminal outcomes, interruptible startup and clock policy—remain in the plan and acceptance gate.
- No candidates dropped out.

```text
REVISION: 73639ee7fd2e52dff6c4b3762934b54b3ac33691 + inspected dirty working tree
CLAIM: A grounded implementation plan exists; feature behavior is not certified.
ORACLE_SOURCE: Explicit user first-recorded start, derived deadline and last-recorded
               end; elapsed time after start includes data gaps.
EVIDENCE_GRADE: NOT_RUN (planning artifact, not a runtime verification grade)
CHECKS_RUN: Read-only source/harness inspection and original design comparison;
            document consistency checks after reuse and recorded-timing revisions.
REAL_COMPONENTS_EXECUTED: None for this feature.
MOCKS_AND_LOST_COVERAGE: No tests run; full transport-only integration harness absent.
NEGATIVE_CONTROL_RESULT: Planned, not executed.
CONTRADICTORY_EVIDENCE: Existing CLOSED/exit-zero paths cannot prove clean shutdown;
                        existing runtime reports cannot alone express terminal cause.
RESIDUAL_RISKS: Blocking native calls, across-reboot clock correctness, Windows
                suspend semantics, physical hardware availability and native PVFS
                durability gate documented in shutdown-separation work.
VERDICT: Implementation and runtime acceptance pending.
```

## Implementation evidence, 2026-09-23

The planning-only ledger above is historical. The user subsequently authorized implementation and chose a single baseline plus database reset.

- Packets 2–5 are integrated and the timed option is enabled. Unlimited remains the initial selection; choosing duration starts at 30 whole minutes.
- Public requests preserve their retry identity; immutable manifest v3 carries finite duration, while legacy v2 hashes remain compatible.
- Review fixes cover concurrent startup/Stop, repeated Stop delivery, ownership-qualified claim release, immutable report replay (with authenticated host adoption), reboot-anchor checkpointing, and EDF flush/close failures.
- The independent transport timestamp oracle also exposed pre-existing sample backdating during startup. Acquisition timestamp initialization now waits for the first real packet; leading missing-sample placeholders cannot manufacture recording. [Before/after regression evidence](../../../.audit/source-first-sample-after.txt). Worker diagnostic output now survives host loss, and final shutdown retains worker receipts collected earlier during outage handling.
- [Browser interaction evidence](../../../.audit/duration-browser-verification.md) covers a one-minute run, page reload, invalid input, automatic expiry and early manual Stop with distinct completion explanations. [59 final reducer/service regressions](../../../.audit/duration-focused-f.txt) include lost responses after a committed receipt and adoption replay.
- Final captured local regressions: [228 backend/runtime checks, 2 PVFS cases excluded for the separately diagnosed native prerequisite](../../../.audit/duration-final-regressions.txt), [341 frontend checks](../../../.audit/duration-frontend-final.txt), and [production frontend build](../../../.audit/duration-frontend-build-final.txt). These are SELF_CHECKED evidence, not physical-device qualification. Earlier focused results remain in the audit trail.
- [Fresh Alembic upgrade](../../../.audit/duration-baseline-upgrade.txt) executes the consolidated `0001` migration on a separate empty database. [Reset schema snapshot](../../../.audit/duration-reset-schema.json) verifies `0001`, all three session fields, device connection configuration, and an empty development session table. The old database remains at `instance/database-backup-20260923T173726Z/guarded-experiment.sqlite3`.
- [Independent review](../../../.audit/duration-final-review.md) and [append-only decisions](../../../.audit/run-now-duration.tsv) retain the review and integration evidence. The [independent verification ledger](../../../.audit/duration-verification/VERIFICATION.md) distinguishes source-frozen, isolated passing scenarios from superseded intermediate runs and failed negative controls. Its transport-boundary harness is `tests/vue-dashboard/backend/test_timed_run_independent_stack.py`. Each fixture uses unique fictional ports because SDK control queues are external to the application database; native hardware enumeration/open is isolated too.
- Final independent verification passed **20 live scenario executions** on the unchanged production snapshot. All **four separate negative controls** failed for their intended defect, and all 24 accepted execution snapshots matched. Real API/database/process/CSV checks cover normal expiry, recovery, offline enforcement, replacement/adoption, cancellation races, sample bounds and replay. Cleanup found no remaining fixture processes. This is LIVE_VERIFIED evidence for those enumerated paths, not the entire acceptance matrix.
- Native PVFS failures were reproduced independently of this feature: the installed Microsoft C++ runtime is obsolete. The same unchanged PVFS binaries pass native acknowledgement and shutdown tests with an isolated newer runtime preload. [Diagnosis and commands](../../../.audit/pvfs-diagnosis/findings.md). The normal application still needs that prerequisite updated; no global runtime installation was performed.
- Physical hardware, actual OS sleep/reboot/calendar changes, and any unexecuted crash-window/fault combinations remain explicit qualification gaps. Scenario-level live evidence does not certify every acceptance-matrix row.
