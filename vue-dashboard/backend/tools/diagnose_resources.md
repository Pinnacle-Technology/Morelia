# Capture recording resource failures

Use this opt-in probe to investigate Windows error 1450, stalled recording, and
unexpected worker exits. It runs separately from the backend and keeps collecting
when a recording worker exits. It does not open devices or update the session database.

## Install the diagnostic dependency

From the Morelia repository root, run:

```powershell
vue-dashboard\backend\.venv\Scripts\python.exe -m pip install -e ".\vue-dashboard\backend[diagnostics]"
```

Use the backend Python environment. The probe requires `psutil>=6.0,<8.0`.
Windows provides the system-memory and disk counters. Run from an ordinary
PowerShell window under the same Windows account as the backend. Restricted
sandboxes can hide processes. Access failures appear in the capture as errors.

## Enable recording snapshots for the next run

In the PowerShell window that launches the backend, set an absolute path before
starting the backend:

```powershell
$env:MORELIA_DIAGNOSTICS_DIR = Join-Path (Get-Location) '.audit\resource-snapshots'
```

Then start the backend with your usual command and start a recording session.
An already-running backend does not inherit an environment change in another
terminal. Restart the backend only after existing recordings have stopped.

The PVFS adapter writes one atomic JSON snapshot per sink every second from a
background thread. The snapshot identifies the session, device, output segment,
acquisition process, and writer process. Diagnostic file errors do not fail
recording. A missing or stale snapshot means that the counters are unavailable.
The final snapshot is best effort because shutdown does not wait for diagnostic
disk writes. A process that exits immediately can leave its last snapshot open;
the resulting probe trigger is evidence to inspect, not proof of a failed recording.

Without this environment variable, the adapter starts no diagnostic thread and
writes no diagnostic files. To disable snapshots for subsequent backend launches:

```powershell
Remove-Item Env:MORELIA_DIAGNOSTICS_DIR
```

## Start the independent collector

In another PowerShell window, from the repository root, replace `14` with the
session you want to observe:

```powershell
$capture = Join-Path (Get-Location) ('.audit\resources-' + (Get-Date -Format 'yyyyMMdd-HHmmss'))
vue-dashboard\backend\.venv\Scripts\python.exe vue-dashboard\backend\tools\diagnose_resources.py --output $capture --snapshots .audit\resource-snapshots --session-id 14 --duration 0
```

The collector prints its destination. Press **Ctrl+C** to stop only the collector.
You can start it before the recording. It reports missing snapshots until the first
matching snapshot arrives. Use a new output directory for each capture.

To collect Windows resources without restarting the backend or enabling snapshots:

```powershell
vue-dashboard\backend\.venv\Scripts\python.exe vue-dashboard\backend\tools\diagnose_resources.py --output .audit\resources-system-only --duration 60
```

To follow a worker's stderr log, add `--log` with its path. The session's
`runtime-host.jsonl` contains that path in the watchdog-spawn event. Session IDs
automatically select the existing control-plane, runtime-host, and watchdog logs.
The collector reads new log entries after attachment, not historical failures.

## Inspect a capture

Open `incident.jsonl` first if it exists. It preserves the first trigger and its
preceding sample history. `samples.jsonl` is the newest rolling log. Numbered
files contain older samples, with `.1` the next newest. Collection continues
after the incident, so the rolling files can contain recovery evidence.

Each JSON line contains:

- Windows committed memory, its limit, available physical memory, kernel paged
  and nonpaged memory, and system handle and thread counts.
- Process names, PIDs, creation times, parent PIDs, private committed bytes,
  resident bytes, handle and thread counts, cumulative CPU time, and I/O bytes.
  Command lines and environment variables are not collected.
  Protected processes can deny access even though their names and PIDs are visible.
- Aggregate disk write latency, write rate, disk queue length, and free space on
  the capture drive. Recording on another drive requires a separate disk-space
  check. Disk counters can be unavailable or warming up, represented by an error
  or `null`, not zero.
- Recording snapshots, their age, and process identity matches. A reused PID is
  not attributed to the old worker. Inaccessible creation times remain unknown.
- Trigger reasons, log excerpts, and sampling time. Logs may contain device
  identifiers and local paths.

Recording counters have distinct meanings:

| Counter | Meaning |
|---|---|
| `accepted_frames` | Frames admitted to the adapter's writer queue, or processed locally |
| `consumed_frames_reported` | Child-consumed count in the latest validated receipt; it can lag actual consumption |
| `confirmed_frames` | Frames confirmed through the existing PVFS persistence receipt |
| `pending_confirmation_frames` | Accepted minus confirmed; includes queued work, writer work, and receipt delay |
| `pending_sample_seconds` | Pending frames divided by the configured sample rate; not the age of the oldest frame |
| `confirmation_unchanged_seconds` | How long the collector has observed no confirmation progress |

These counters do not measure exact queue occupancy or allocated queue bytes.
The probe does not strengthen the existing PVFS durability guarantee or measure
individual native flush calls. It does not change buffering or recovery policy.

## Adjust capture limits

Defaults are one sample per second, ten minutes of collection, and up to ten
minutes of pre-trigger history. Use `--duration 0` for a manual stop.

`--max-mb` defaults to 64 MiB per file and for the in-memory history. History ends
at the time or byte limit, whichever comes first. Four backups plus the active log
and one incident file use at most 384 MiB with the defaults. The history buffer
uses at most 64 MiB of encoded sample data, plus Python object overhead.

Use `--interval`, `--max-mb`, `--backups`, and `--history-seconds` to adjust those
limits. Each sample is also capped at 2 MiB. Oversized samples or output disk
errors stop the collector visibly without stopping acquisition. The snapshot
directory keeps only the latest file per sink and producer PID. Use a fresh
snapshot directory for a new investigation; the collector reads at most 512 files
per poll and reports when that limit is reached.

The first incident capture is triggered by:

- System memory commitment at or above 90 percent of its limit.
- A matching new error-1450, stale-heartbeat, or PVFS-failure log entry.
- An explicit recording failure, stale snapshot, or missing/reused worker PID.
- A growing pending confirmation count above ten seconds of samples.
- Pending frames with no confirmation progress for ten seconds.
- Previously observed snapshots disappearing for more than five seconds.
- A failed process-census query, preserved as a collector error with worker states unknown.

The 90-percent and time thresholds are initial diagnostic heuristics, not proven
failure limits. Adjust `--stale-seconds` and `--backlog-seconds` for the workload.
Only the first incident is preserved separately, so use a new capture directory
if an expected startup or shutdown transition has already triggered it.

If ordinary counters do not identify the resource, collect a targeted Windows
Performance Recorder trace during a controlled follow-up. Detailed allocation
tracing is not automatically enabled by this tool.

## Run diagnostic checks

```powershell
vue-dashboard\backend\.venv\Scripts\python.exe -m pytest vue-dashboard\backend\tools\test_diagnose_resources.py -q
```

Windows counter definitions are documented in
[GetPerformanceInfo](https://learn.microsoft.com/en-us/windows/win32/api/psapi/nf-psapi-getperformanceinfo)
and [PERFORMANCE_INFORMATION](https://learn.microsoft.com/en-us/windows/win32/api/psapi/ns-psapi-performance_information).
