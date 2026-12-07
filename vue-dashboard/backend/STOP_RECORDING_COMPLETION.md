# Stop and recording completion

Stop completes the recording workflow after device ownership is released and every required output has its published files. PVFS defaults to catalog attachment with separate continuation files; it does not audit sample payloads in that mode. Earlier acquisition errors and known data loss remain in the history. They produce warnings when usable output is recovered. Missing required output or failed verification prevents completion.

## State and ownership

`app/models/session.py` owns completion through five fields: `completion_id`, `completion_operation_id`, `recording_released_at`, `expected_recordings`, and `recording_inventory`. A null inventory means it has not been frozen. An empty list means capture finished with no required components. Only accepted non-launch evidence can excuse configured recordings that were never started. The linked Stop operation owns teardown evidence and historical warnings. The singleton `RecordingAdmission` row serializes Start admission with Stop enrollment and finalization retry.

`app/models/output_file.py` keeps the original component paths and acquisition state. Its additional fields track finalization independently: `finalization_required`, `finalization_phase`, `finalization_details`, `canonical_path`, and `verification_sha256`.

`artifact_state` owns the terminal result. `finalization_phase` stores progress while work is queued, active, or waiting for retry; publication and terminal blocking clear it. The API derives `ready` or `attention` after checking the artifact. The verification hash is stored once in its typed column. Worker messages and immutable receipts can carry hashes, but mutable `finalization_details` does not retain another copy.

The original Stop operation still reports teardown. A session's `completed` state alone does not prove that recording files are ready. The separate `completion` object is authoritative for recording readiness.

## Backend flow

| File and function | Responsibility |
| --- | --- |
| `app/services/sessions.py:accept_manual_stop` | Enrolls the workflow before Stop proceeds. |
| `app/services/sessions.py:_complete_proven_stop` | Records authenticated teardown evidence and releases device claims. Historical integrity errors remain recorded. |
| `app/services/sessions.py:reconcile_terminal_run` | Enrolls terminal runtime completion in the same workflow. |
| `app/models/session.py:request_finalization` | Captures expected file sinks, validates the Stop operation, and makes repeated enrollment idempotent. |
| `app/models/session.py:accept_recording_release` | Stores accepted evidence with the Stop operation, freezes the released component inventory, and queues required outputs, including single components. |
| `app/services/session_completion.py:output_is_released` | Compares current component identities, producer, schema, and offsets with the frozen inventory before work or publication. |
| `app/services/output_finalization.py:FinalizationCoordinator` | Claims work with a lease and monotonic fence token, persists progress, and applies retry limits. |
| `app/finalizer_process/__main__.py:run_cycle` | Admits independent PVFS catalog jobs up to the configured limit and keeps heavy merges exclusive. |
| `app/finalizer_process/attempt.py:RunningAttempt` | Runs file work in a separate process, services progress and deadlines without blocking sibling jobs, and cleans up descendants. |
| `app/output/pvfs_finalization.py:finalize_pvfs_output` | Verifies originals in place, copies segments that need catalog repair, and combines multiple segments when the saved preference is `merge`. |
| `app/finalizer_process/attempt.py:_validate_result` | Checks PVFS component identities and staged file versions. CSV/EDF retain receipt and content verification. |
| `app/repositories/output_files.py:publish_under_fence` | Rechecks the active lease and frozen inventory under the database write fence before publishing. |
| `app/models/session.py:recording_completion` | Uses the completion projection to aggregate every required output into progress, warnings, blockers, and readiness. |
| `app/services/sessions.py:start_managed` | Checks recording admission again within Start reservation. Forced Start cannot bypass it. |

The PVFS finalizer checks the channel members, rates, and start times against the embedded catalogs. If both catalogs pass, it uses the primary, preserves the recording byte for byte, and reports a warning when the backup differs. Stream labels such as EEG are accepted during catalog inspection. If neither embedded catalog is usable, the finalizer snapshots nearby `.db3` candidates, including SQLite sidecars. Distinct matching detached catalogs cause Attention. After attachment it checks both embedded copies and opens the result to verify channel metadata. Catalog inspection does not audit individual samples.

The session freezes its PVFS finalization mode when it releases the recordings. In `separate` mode, a healthy segment's published path is its original path. A repaired segment is a new sibling file. In `merge` mode, two or more segments produce one new sibling file. A single segment follows the same catalog checks as separate mode. The coordinator checks the attempt's lease before publishing any paths. Earlier sessions can keep their existing published paths.

## API and frontend

Session detail, catalog, and status responses expose `completion`. Each completion output and sink output now includes `files` and `validation_scope`. A file entry has `path`, `output_ids`, `sha256`, and `artifact_version`. `canonical_path` is populated only for a single result; clients must use `files` for separate multi-segment results. `components_finalized` is the preferred progress count; `components_verified` remains a compatibility alias. Catalog scope means attachment checks, not sample integrity certification. Its phases are `stopping`, `recovering`, `merging`, `verifying`, `ready`, and `attention`. It includes output and component counts, release and inventory proof, warnings, blockers, `retryable`, and `start_blocked`.

The status API uses one readiness check per output for the session summary, the nested session, and the sink details. A recording can need attention after the devices have been released. In that case the operator can start another experiment. The dashboard offers **Retry recovery** when at least one blocked output has file work the finalizer can retry.

Each completion output exposes `retryable`. After device release, the dashboard offers Retry when at least one output matches the frozen inventory, its registered source files are present, and finalization has stopped with an error or its published file needs manual recovery. A required recording that was never registered appears in the diagnostics. Restoring a missing source to its registered path makes it available for reprocessing on the next check.

`POST /api/v1/sessions/<id>/commands/finalize` checks the same rule for each output. It queues eligible outputs with a fresh attempt budget and preserves their fence sequence. Outputs already queued, running, or awaiting an automatic retry or recheck keep their existing progress.

The dashboard closes the Stop dialog when the backend confirms device release. The session detail page lets the operator reopen recording progress, inspect issues, or retry eligible file work.

The next run can start as soon as all enrolled Stops have confirmed device release. Recording recovery, merging, and verification continue on the server even after the browser closes. A missing or changed file affects the previous session’s recording status. Start checks the stored release evidence across browsers and restarts.

## Parallel file finalization

`FINALIZER_MAX_IN_FLIGHT` defaults to `2`; set it to `1` to serialize attempts. The finalizer accepts only these two limits. For isolated diagnostics, `python -m app.finalizer_process --worker-id <id> --once --max-in-flight 1` overrides the setting for that process. Restart the backend after changing the environment or code.

Only required PVFS catalog jobs can overlap. This includes separate mode and a single component in merge mode. CSV, EDF, legacy finalization, and multi-component PVFS combining run alone. Components within one logical output remain ordered. Source paths that resolve to the same file, including hard links, cannot run concurrently.

The coordinator claims jobs, polls their messages, renews leases, records progress, and publishes verified results on its own thread. Child processes do file work and return results. A slot becomes available only after its child tree has been released. Unconfirmed cleanup stops admission and exits that coordinator. One child's failure does not cancel a healthy sibling.

The backend supervises one finalizer. Before replacing it, the driver releases its owned process tree. On Windows the finalizer also watches the backend process handle, so abrupt backend exit releases the finalizer and its file workers. Restart cancels active attempts; durable leases and retry rules govern their later recovery. Device shutdown, frozen inventory checks, publication fencing, and Start admission remain required. Parallelism changes no database schema or frontend response fields.

## Verification and limits

The PVFS worker checks catalog attachment before publication and fingerprints files with bounded reads. Optional combining retains the merger's content checks. Publication checks the staged file versions and exposes all results in one fenced database transaction. A failed partial publication cannot make the output Ready. Later recording status checks compare device, inode, size, and modification time for every published file. Equal-size edits with restored timestamps and storage bit rot are outside this freshness check.

For separately published PVFS files, a timestamp or file identity change with the same size triggers a background SHA-256 check. If the bytes match, the worker records the new file version and the output returns to Ready. A changed original stays in Attention on retry. Restoring the verified bytes allows a retry to succeed. Read-only viewers can stay open during catalog checks. A writable handle can delay verification until the writer closes the file.

PVFS catalog attachment leaves sample members unchanged. It preserves existing acquisition and loss warnings but does not discover new sample gaps or corruption. Optional PVFS combining checks sample values, NaNs, and time gaps. CSV verification checks the header, rows, and component counts. EDF verification reads digital samples back; supported contiguous chains can merge. EDF gaps, overlaps, or continuation annotations that cannot be preserved cause attention.

CSV continuation chains and PVFS metadata layouts without a preserving merger also cause attention. Retaining a source is not enough to label its final artifact verified.

Normal PVFS catalog finalization has no 128 MiB, two-million-sample, or index-block ceiling. Copying and fingerprinting use 1 MiB buffers. Its default 300-second budget measures inactivity: completed copy, hash, catalog, or SQLite work extends it; UI updates and lease heartbeats do not. Native calls that produce no observable progress can still time out. The optional segment merger retains its own existing resource behavior and timeout. CSV/EDF keep their existing attempt budgets.

PVFS finalization uses the catalog attachment path directly. The obsolete standalone forensic recovery CLI, sample decoder, and recovery workers have been removed. Component results travel with the worker result and are saved in the application database; PVFS no longer writes duplicate component receipt files or an unused attempt manifest. Source matching, output fingerprints, publication fencing, and failure checks remain.

The new workflow enrolls new Stop and terminal-run events. It does not automatically declare historical sessions recovered or complete.

## Deployment prerequisites

Migration `0002_recording_completion.py` establishes the original completion schema. Migration `0003_session_field_ownership.py` folds completion into `Session`, removes the separate completion table and duplicated session runtime/command columns, and normalizes scheduling and output metadata. Existing completion IDs, paths, loss counters, child rows, and historical evidence remain intact.

Migration 0003 validates conflicting copies before changing schema or data. It rejects a runtime endpoint without a durable owner, conflicting credentials or hashes, and inconsistent release or required-inventory evidence. Errors name the affected record without displaying credentials. SQLite must be version 3.35 or newer. Native column removal avoids rebuilding `sessions` and cascading deletion of its child records. The normal backend deployment command is `flask --app app db upgrade`, using the backend environment and intended `DATABASE_URL`.

Migration `0004_pvfs_finalization_mode.py` adds the saved session preference, defaulting existing sessions to `separate`. Upgrade the application database before running this code.

Older PVFS completion records can point to copies in a `.final-<id>` directory. If a copy is missing, the finalizer can recheck the retained originals against their saved hashes. A historical single-file `recording.pvfs` can use the original when its verification record shows that the published file and the original had identical bytes. The finalizer retains earlier recording warnings. A historical combined output needs separate evidence for the combined file.

The backend and finalizer must run the same code and schema. `FINALIZER_PROCESS_ENABLED` must be enabled for background progress. Existing lease, heartbeat, retry, and polling settings still apply. The implementation was checked on disposable databases; no live database migration or hardware Stop was performed during development.

## Session field ownership

`RuntimeOwnership` supplies runtime ports, credentials, and actual watchdog identity. `Session` no longer mirrors them. Command dispatch selects the appropriate owner, while release checks still consider every unresolved owner. The session API derives its command ID from the most recent persisted `Operation`, ordered by row ID.

`scheduled_for` retains the original planned time, including after cancellation. Session status determines whether the scheduler can claim it. The stored `schedule` JSON contains requirements and fallback policy, without another start time or cancellation object. `cancelled_at` and `cancellation_details` own cancellation. API serialization derives the older nested response fields for clients and emits UTC timestamps.

Atomic command and schedule reservations remain. Template snapshots, materialized configuration, and the immutable runtime manifest remain separate because they describe different stages of the run. Original acquisition history and frozen recording evidence are not replaced by current status.
