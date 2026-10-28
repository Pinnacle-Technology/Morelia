# FTDI diagnostic and stuck-session troubleshooting

Run these commands in PowerShell from the repository root:

```powershell
Set-Location C:\Users\ahoang\Morelia
$backendPython = '.\vue-dashboard\backend\.venv\Scripts\python.exe'
$pinnacleCli = '.\vue-dashboard\backend\.venv\Scripts\pinnacle.exe'
```

## Print the FTDI inventory

```powershell
& $backendPython .\vue-dashboard\backend\tools\diagnose_ftdi.py --serial AB0MZ1AV
```

To check every native serial in session 2's saved runtime manifest while you
reproduce the problem in the dashboard, use a separate terminal:

```powershell
& $backendPython .\vue-dashboard\backend\tools\diagnose_ftdi.py --session 2 --count 0 --interval 1 --log .\ftdi-diagnostic.jsonl
```

Ctrl+C stops the diagnostic. `--count 10` takes ten snapshots instead.
`--serial` can be repeated; omit both selectors to print inventory only.
`--database PATH` selects a different dashboard database. The default is
`vue-dashboard/backend/instance/guarded-experiment.sqlite3`, opened read-only.
The log is appended to and flushed after every snapshot.

Each snapshot prints the UTC timestamp, diagnostic PID, requested exact serials,
match counts, raw serial bytes and hex, description, driver flags, USB location,
duplicates, enumeration errors, and Windows COM-port serials.

- `unique`: exactly one native inventory entry matches the requested string.
- `absent`: no exact match in a complete native snapshot.
- `ambiguous`: more than one match.
- `unknown`: native enumeration was incomplete; do not treat this as absence.
- `reported_open`: the driver's open flag, not the identity of the owning process.

Native serials and Windows COM aliases can differ. For this installation,
`AB0MZ1AV` is a native selector; `AB0MZ1AVA` is a saved Windows identity. The
`--session` option reads the resolved native address rather than guessing by
removing a character.

The script does not open devices, start streaming, change settings, or modify
the database. It samples independently of the backend: it may miss a brief
failure between samples and cannot prove that an open will succeed. Exact
failure-point evidence would require logging inside the backend's failing call.

Exit status is 0 for complete inventories with unique requested selectors, 1 if
any snapshot has an absent/ambiguous selector or duplicate serial, 2 for an
error/incomplete inventory, and 130 for Ctrl+C. With no selectors, status 0 only
describes enumeration. Inspect `$LASTEXITCODE` after the command.

## Stop a session

Stop now retries a failed shutdown receipt instead of returning the cached
failure. Failed startup cleanup also runs automatically with bounded backoff;
manual Stop or `runtime reconcile` can retry after that budget is exhausted.
Runs without a host port remain eligible for evidence-based cleanup.

Cleanup distinguishes process teardown from recording integrity. A crashed
worker can release ownership once its exit and any child-process/resource
cleanup are proven; its output remains interrupted. Expired claims and old
`STOPPED` labels alone do not release hardware. Unknown process queries retain
the claim. Historical runs lacking complete process evidence may still require
an evidence-backed administrative repair.

First identify the session and request the normal acknowledged shutdown:

```powershell
& $pinnacleCli session list
& $pinnacleCli session status 2 --json
& $pinnacleCli session stop 2 --wait --wait-timeout 60
```

Replace `2` with the intended session ID. A client timeout does not prove the
server stopped processing the request; inspect status before retrying.

In the current checkout, `session stop 2 --force` is **not a guaranteed hard
kill**. Despite its CLI help text, `stop_managed()` still requires shutdown
evidence. On failure it records `force_requested` and leaves the session
`STOPPING` with an uncertain operation. Repeating it cannot manufacture a
missing teardown acknowledgement.

To inspect the latest recorded process identities without changing the database:

```powershell
@'
import json, sqlite3
from pathlib import Path
p = Path('vue-dashboard/backend/instance/guarded-experiment.sqlite3')
c = sqlite3.connect(p.resolve().as_uri() + '?mode=ro', uri=True)
c.row_factory = sqlite3.Row
row = c.execute('''SELECT session_id, runtime_id, pid, watchdog_pid,
    state, watchdog_state, started_at FROM runtime_ownerships
    WHERE session_id = ? ORDER BY id DESC LIMIT 1''', (2,)).fetchone()
print(json.dumps(dict(row) if row else None, indent=2))
c.close()
'@ | & $backendPython -
```

If a producer really is still running, inspect its current Windows identity
before terminating it. In an elevated PowerShell if access is denied:

```powershell
$watchdogPid = [int](Read-Host 'Current watchdog PID from the selected session')
Get-CimInstance Win32_Process -Filter "ProcessId = $watchdogPid" |
    Select-Object ProcessId, ParentProcessId, CreationDate, CommandLine |
    Format-List
```

Verify the command line belongs to this project's watchdog and the creation
time agrees with the session. PIDs can be reused. If there is no process, there
is nothing to kill at that PID. If it is the verified stuck watchdog, this
terminates it and its current descendant processes:

```powershell
taskkill /PID $watchdogPid /T /F
```

Forced termination can lose buffered samples and leave output files unfinished.
Do not kill all Python processes. Killing only a runtime host can leave its
watchdog alive; identify the producer separately. A dead parent can also leave
orphaned workers, which require their own identity checks.

If you intentionally want to shut down the entire dashboard backend, including
its other sessions, the provided command is:

```powershell
& $pinnacleCli shutdown --force
```

This may report that runtime teardown was not verified. It is not a guarantee
that orphaned workers exited or that a stale session record was repaired.

After termination, inspect session status. `runtime reconcile` can replay
persisted shutdown reports, but is not a force-clear command and can also
recover other sessions. A session with no runtime port and no successful
teardown receipt can remain `STOPPING`; clearing that state needs a backend
reconciliation repair with evidence that all producers exited, preserving
uncertain output integrity. Do not delete lock files or change the database
status to pretend a clean stop occurred.

## Observed session 2 on 2026-09-25

The database said `STOPPING`, with no runtime-host PID and watchdog PID 34768.
That watchdog PID was absent during inspection. Its persisted
`runtime.stop_finished` report had `teardown_confirmed=false` and
`output_integrity_confirmed=false`. This explains why the UI can stay stuck
after the watchdog exits. These are historical observations, not PIDs to kill.
