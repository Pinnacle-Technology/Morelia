# October 21: third VCP run and downstream failure

Reviewed October 21, 2026. Times are America/Chicago, CDT. The graph explains this incident; earlier experiments below are historical comparisons.

## Capture scope

ETL: pool-3rdvcprun-20261021-143938.etl, 14:36:14.4076776–14:39:45.8811152, zero lost events. PML: BIG_GAP.PML, 14:36:44.645200–14:39:28.646872, 72,584 records, no parser failures. The application log belongs to the session started at 14:33:32.

## Registry and pool evidence

Both branches run in System PID 4, thread 20344. The recorded allocation stack includes ftdibus.sys+0x13dd4. PML and ETL match on thread, helper branch and page-rounded size.

| Branch | Registry query length | ETL allocation | Allocation timestamp | Matched free interval |
| --- | ---: | ---: | --- | ---: |
| Device-specific IgnoreHWSerNum | 51,687,504 bytes | 51,691,520 bytes | 14:36:56.3017531 | 379.8 µs |
| Fallback IgnoreHWSerNum04036001 | 3,489,887,232 bytes | 3,489,890,304 bytes | 14:36:57.9256448 | 4,912.6 µs |

The first amount is about 51.7 MB, not 51 GB. Both registry lookups report NAME NOT FOUND. The fallback first query starts at 14:36:56.310310 and its second query is logged at 14:36:57.924443. That interval includes driver/system work and does not isolate allocator-call duration. An unchecked or stale length remains a candidate, not a proven runtime variable value. Missing an optional registry value does not by itself prove incorrect configuration.

These allocation/free intervals do not establish the total duration of allocation calls, sustained resident footprint, a leak, or a complete resource-pressure curve. VCP still uses ftdibus.sys, so a VCP run can encounter bus-driver behavior.

## Exact downstream matches

All four commands contain kind=frame and are 156 serialized bytes. The queue reports stage=pipe_write and WinError 1450.

| Stream | Acquisition PID | Failed sequence | Writer PID | Next received | Confirmed samples at writer stop |
| --- | ---: | ---: | ---: | ---: | ---: |
| ACA | 10912 | 338844 | 33376 | 338845 | 338000 |
| AVA | 28824 | 333955 | 4976 | 333956 | 332000 |
| ANA | 12924 | 334904 | 22916 | 334905 | 334000 |
| BJLA | 26216 | 337844 | 24448 | 337845 | 336000 |

Sends fail at 14:36:57.0949448, .1173870, .2074075 and .5148778. Writer gaps appear at .5297154 and .5455067. **These timestamps precede the 3.490 GB allocation event at .9256448.** The same run supplies both driver and application evidence, but does not prove which resource Windows exhausted or exactly when the allocator call began.

## What exits, and why

1. ManagedPvfsSink.write_frame accepts commands into the local queue. QueueFeederThread later sends them. Its diagnostic writes to stderr; it does not inject an error into the sample queue. The failed frame is not retried. Delivery of N+1 shows that this error alone did not immediately stop all feeder delivery.
2. _pvfs_writer_target detects the missing sequence and raises before appending N+1. Its exception handler closes the native writer, emits a failed receipt and returns. The four stop summaries record exit code 0 and forced_termination=false. This is a handled recording failure, not proof of recording success or a native crash.
3. The receipt relay runs inside the acquisition process. _validate_receipt calls _fail, storing _terminal_error and notifying waiters. The receipt is expected on its separate writer-to-parent channel.
4. There is an intermediate source-code path before cleanup: the next sink.flush checks the terminal error, and _SinkDispatch.send catches a sink exception, disables that sink and skips further deliveries to it. This can leave acquisition running while recording has stopped. It is not a claim about the exact timestamp of every dispatch transition in the capture. When acquisition leaves its context, cleanup goes through ExitStack, close_pvfs, sink.__exit__, close and _finalize_segment. The captured process traceback ends with the stored ManagedPvfsSinkError escaping cleanup. Cleanup releases resources and records failure; it is not itself a stream reset. This is a Python exception path, not evidence of Windows forcibly killing the process for memory usage.
5. The watchdog remains alive and reports later worker/heartbeat failures. ACA reaches waiting_for_heartbeat after a failed PING. A live watchdog permits recovery attempts; it cannot restore lost frames or guarantee restart.

ACA's stop summary reports 340,762 attempted commands and 338,000 confirmed samples. This does not mean the full difference consists of pipe-lost frames: it includes accepted/buffered work around termination. Confirmed progress is a persistence lower bound, not a forensic verification of all file content.

A second 1450 wave at 14:45:20–21 is outside the ETL. Final session exit codes can include recovery workers and this later incident. Do not assign all final failures to the captured allocation.

## Local records

- [Registry/pool correlation](../../../.audit/pool-analysis/20261021-vcp3rd-143938/findings.json)
- [Application incident and writer exits](../../../.audit/pool-analysis/20261021-vcp3rd-143938/application-incident.json)
- [Application log snapshot](../../../.audit/pool-analysis/20261021-vcp3rd-143938/watchdog-log-snapshot.txt)

Current implementation inspected in managed_pvfs_sink.py at _pvfs_writer_target, write_frame, _relay_recording, _validate_receipt, _fail and _finalize_segment, plus runtime_child/pvfs_acquisition.py close_pvfs. The graph's function cards link those source locations.

## Remaining evidence

Synchronize resident pool, available memory and commit counters with allocation-call timing, PnP device-instance events and queue diagnostics. Verify replacement worker identity, fresh heartbeat, confirmed recording receipts, segment continuity and clean finalization independently. The graph uses dashed amber causal arrows where evidence remains incomplete.

---

# Earlier experiments: USB surge evidence

This view separates the October 14 kernel trace from the October 16 queue diagnostics. Times below are America/Chicago. The graph is a saved incident explanation, not a live status display.

## October 14: the FTDI allocation stack

Session 35 used 13 devices: 12 D2XX streams and one COM stream. The trace `13devices-2ndrun-20261014-163421.etl` covers 16:34:07.893 through 16:37:16.440. Its header reports 992,766 lost events.

| Time | Recorded Ftdi allocation | Process |
| --- | ---: | --- |
| 16:34:29.1786296 | 2,318,458,880 bytes | System, PID 4 |
| 16:34:56.9800183 | 2,012,454,912 bytes | System, PID 4 |
| 16:34:58.0549136 | 4,023,025,664 bytes | System, PID 4 |

The resolved stack includes `PiProcessReenumeration`, `PnpStartDevice`, `ftdibus.sys`, and `ExAllocatePoolWithTag`. The tag is `Ftdi`, and the recorded pool type is nonpaged. Matched frees occur about 20–25 microseconds after the allocation events. This interval is not time spent inside the allocation call. These events do not establish a sustained 4 GB footprint, a complete memory curve, or a restart of every attached device.

The presence cache was already present for this run. The trace therefore establishes that caching did not eliminate the large allocations. It does not identify a particular inventory call as the cause. The earlier comparison showed lower background allocation volume, not a proven reduction in resident memory or a guarantee of safety.

Two 1450 errors occurred in this October 14 run, but those older diagnostics could not identify the failed messages precisely. They must not be confused with the three identified failures below. Shutdown also had separate problems: 12 of the 13 streams required forced termination. Continued recording before stop did not prove clean shutdown.

Sources: [verified ETL findings](../../../.audit/pool-analysis/13devices-2ndrun-163421/verified-findings.json), [before/after comparison](../../../.audit/pool-analysis/before-after-presence-cache.json).

### Before unplug and system memory counters

The same 16:34 trace includes a pre-interruption window at trace seconds 1 through 15, approximately 16:34:08.894 through 16:34:23.894. It recorded 56,948,928 bytes allocated and 56,949,104 bytes freed under the Ftdi tag, with 273,704 allocation events. Average recorded allocation traffic was 3.80 MB/s. This is a measured activity baseline; it is not the amount of memory held at an instant. Event loss and allocations predating the trace prevent complete outstanding-pool accounting.

A separate October 14 experiment captured system-wide memory counters around the 14:29 unplug:

| Local time | Nonpaged kernel pool | Available physical memory |
| --- | ---: | ---: |
| 14:29:24.816, before unplug | 442.49 MiB | 1,140.76 MiB |
| 14:29:36.273, after unplug | 2,583.41 MiB | 84.55 MiB |

These are sampled system memory values. They establish pressure in the earlier experiment but cannot be joined to the later 16:34 allocation events as one continuous memory curve. The card shows the two runs in separate sections. All times are America/Chicago; the raw samples use UTC.

Sources: [per-second ETL tag exports](../../../.audit/pool-analysis/13devices-2ndrun-163421/tags.csv), [system counter samples](../../../.audit/usb-capture-20261014-142353/samples.jsonl).

## October 16: sample delivery failed

Session 36 began at 10:37:20. Around 10:38:52.045–10:38:52.055, three acquisition workers logged `ipc_queue_feeder_error`. Every failed payload was a serialized, 120-byte `pvfs_samples` message. Every error was at `stage=pipe_write`, with WinError 1450.

| Device | Transport | Failed frame | Writer expected | Writer received | Producer / writer PID |
| --- | --- | ---: | ---: | ---: | --- |
| AB0MZ1B3A | D2XX | 179943 | 179943 | 179944 | 22508 / 8120 |
| AB0MZ1ADA | D2XX | 180817 | 180817 | 180818 | 14304 / 21912 |
| AB0MZ4ZYA | COM | 117318 | 117318 | 117319 | 18048 / 23092 |

The matching writer gap events arrived around 10:38:54. These establish three missing sample frames between producers and writers. Each frame carries one sample per recorded channel. The diagnostics do not establish whole-file corruption or attribute every recording gap to these three errors.

At the saved 10:52:35 snapshot, 12 devices still had advancing saved-sample acknowledgements. B2A remained at 10:41:31. Later watchdog checks reported unknown presence because native inventory contained unidentified interfaces. This stalled stream is separate from the three failed sample messages at 10:38:52.

The backend session API and the same API through the dashboard proxy both returned HTTP 200 with status `active`. The user reported a blank dashboard, but its console was unavailable. No evidence established why the page went blank. No synchronized kernel trace establishes which allocation caused these October 16 pipe failures.

Source: [saved session 36 incident](../../../.audit/queue-diagnostics/session36-incident.json). Producer events are lines 416, 417, and 419 of `ged-watchdog-qancpzwe.log`; receiver events are lines 439, 452, and 465.

## What the code establishes

`MoreliaRuntime._stream_port_present()` passes the runtime's `EndpointInventoryCache` to presence checks. Each transport has a separate lock and a one-second snapshot. A hit avoids enumeration. A miss scans that transport. Failed scans propagate, and they do not become empty inventories. The legacy unbound COM address path still uses `refresh_port`. Recovery address resolution calls `current_connection_address()` without this cache.

`ManagedPvfsSink.write_frame()` enqueues sample dictionaries locally. The multiprocessing feeder serializes them and writes them to a pipe asynchronously. `DiagnosticQueue` observes failures in that feeder. Its error handler writes diagnostics directly to stderr and preserves the standard queue error behavior. It does not send error messages into the sample queue or retry the lost frame.

`buffer_item()` in the PVFS writer compares the next frame sequence with the expected sequence. It logs a gap and continues buffering the received frame. `write_buf()` writes later samples and acknowledges their time bounds. Advancing bounds are evidence of continued writes, not proof that no samples were lost.

Source locations are attached to the corresponding graph nodes and arrows. Dashed amber arrows explicitly identify the two unresolved causal questions: whether inventory scans cause the observed PnP allocations, and whether those allocations caused a particular pipe failure. The browser connection is also unproven.
