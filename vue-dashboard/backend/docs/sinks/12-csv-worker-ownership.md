# Packet 12 — Enforce worker-only CSV ownership

Status: ready  
Size: M  
Depends on: 07, 11

## Purpose

Remove eager parent-process CSV side effects and guarantee that live CSV handles exist only in the runtime worker.

## Prior state

`ManagedCsvSink` performs eager construction/database work, and manifest/runtime boundaries allow parent and worker ownership to blur during start and recovery.

## Exact read set

- `docs/all-sink-support-design-and-gap-audit.md` — “CSV”, “Process and ownership boundary map”, and gap SINK-21.
- `app/output/managed_csv_sink.py` — construction, writes, close, and `get_dict`.
- `app/runtime_child/morelia.py` — `_build_stack` and `_close_sinks`.
- `app/output/managed_file.py` — worker-side allocation/reopen API.
- `C:/Users/ahoang/Morelia/src/Morelia/Stream/data_flow.py` — sink attachment and lifecycle.
- `tests/test_managed_sink_append_on_recovery.py` — CSV recovery behavior.
- `tests/test_morelia_runtime_pod8401.py` — runtime ownership fixtures.

## Exact edit set

- `app/output/managed_csv_sink.py`
- `app/runtime_child/morelia.py`
- `tests/test_managed_sink_append_on_recovery.py`
- `tests/test_sink_worker_ownership.py`

## Scope boundaries

Do not add other sink types, redesign manifests, or implement service outboxes. Parent-side code may pass descriptors but may not create a CSV writer.

## Contract / invariant

Exactly one worker owns each live CSV handle. Construction is explicit, close is idempotent, error recovery appends/reopens only when safe, and user stop completes the current file.

## Acceptance criteria

1. Building/resolving a manifest in the parent creates no file, output row, database handle, or CSV writer.
2. Worker construction opens one CSV handle, writes once per delivered sample, and closes it exactly once across normal/error paths.
3. Existing CSV append-on-error recovery and stop completion tests remain valid under the new ownership boundary.

## Verification

```powershell
.\venv\Scripts\python.exe -m pytest -q tests/test_managed_sink_append_on_recovery.py tests/test_morelia_runtime_pod8401.py tests/test_sink_worker_ownership.py
```

## Failure handling

If worker construction fails after allocation, close the handle and mark the component failed without pretending the acquisition started successfully.

## Handoff note

Document the sink lifecycle protocol (`open/write/report/close/recover`) for packet 13.

## CSV checkpoints and validated append (September 2026)

The worker still owns one file across recovery. Actual device packets delegate
serialization to the unmodified Morelia `CSVSink.flush()` through the dashboard's
`_CsvRecoveryAdapter`. The adapter supplies the private `_csv_writer` with a
counting proxy over a borrowed UTF-8 target; the managed sink owns the handle
and database lifecycle. Each successful writerow increments the proxy count,
including every expanded 8274 sample and missing-sample marker. Counts survive
partial-packet failures. The adapter never calls Morelia's file-opening or
file-closing context methods. No new Morelia APIs are required.

The shared dashboard `csv_schema` module supplies headers for runtime construction
and adapter validation. Dashboard 8206 headers include all four TTL columns;
the original library's standalone header behavior is unchanged. The 8401 preamp
channel names correspond to ch0, ch1, ch2, ch3 in order (including Bio and EMG).

The private integration contract lives in `_CsvRecoveryAdapter` inside `managed_csv_sink.py`:
the original CSV constructor stores the pod without I/O and flush emits rows via
`_csv_writer.writerow`. Compatibility tests must exercise that contract when
upgrading Morelia; private attributes are not a guaranteed upstream public API.

Writes touch only the buffered file and ordinary in-memory counters. Once one
second has elapsed, the next write flushes the buffer and commits byte_offset
and row_offset together. An explicit no-argument `flush()` checkpoints
immediately; close flushes and commits exact final counts and closed status.
`checkpoint_interval_sec` is preserved in `get_dict()`. No background queue or
cross-thread Flask session is introduced. Other managed file consumers retain
their existing immediate-offset methods.

Live dashboard counts can lag by approximately one second while data is flowing.
There is no idle timer: an idle stream checkpoints on its next write, explicit
flush, or close. These are buffer-flush checkpoints, not fsync guarantees. A
process crash can lose an unflushed buffer tail; power loss has weaker guarantees.
SQLite/file I/O still blocks the reader at each checkpoint, so severe contention
can still affect acquisition.

Reopen first checks output/dataflow/session/device/sink identity, path, format,
acquisition state and schema fingerprint. It opens the existing file without
O_CREAT, validates through that same handle, and keeps O_APPEND for all writes.
Validation checks the exact header, complete trailing newline, strict CSV syntax
and field counts in the tail after the last committed checkpoint, and recounts
that tail before updating metadata. The header and checkpoint boundary are also
validated; an offset beyond EOF is refused. Work is proportional to the unchecked
tail, with bounded memory, so reopening long recordings does not require scanning
their full history within the watchdog restart deadline. The checkpointed prefix
is trusted under the single-writer contract; this is not an integrity audit for
external edits to historical rows. It preserves complete rows beyond the last
database checkpoint. Malformed
or incomplete data, a missing file, or incompatible identity causes an error;
the sink does not truncate, repair, or recreate that recording. The prior worker
must be stopped before reopening, as required by the existing runtime ownership
contract.

Recordings now fingerprint the CSV serializer/checkpoint version along with the
manifest hash and columns. Legacy recordings lack this fingerprint and
are deliberately refused for append: the old 8401 mapping produced different
column values despite an identical header, and old generic CSV checkpoints could
commit byte and row offsets separately. Existing recordings remain readable
and unchanged. Start a new recording after upgrading rather than recovering an
old recording through the changed serializer. No database migration is
required; `get_dict()` continues carrying the original manifest schema hash.
The dashboard-only adapter preserves the improved `morelia-csv-v1` format and
paired-checkpoint fingerprint: recordings from the earlier patched-library
implementation can resume through this adapter after byte-equivalence checks.
The legacy rejection above refers to pre-checkpoint/incorrect-mapping recordings,
not recordings made by the already improved append implementation.
