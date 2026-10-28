# Morelia examples

This folder contains scripts that demonstrate the **Morelia** acquisition API (POD devices, streaming, sinks).

## Two-device Watchdog monitor (8401HR)

[`8401_two_devices_watchdog.py`](device_examples/8401HR_scripts/8401_two_devices_watchdog.py)
streams two 8401HR devices and prints one table row per stream: index, health,
heartbeat status/age, measured rate, packet count, failure count/threshold, and
rule. Missing values appear as `-`; heartbeat reasons and errors print below
the table when present. A rate shown for a stale heartbeat is the last recorded rate.
Edit the settings at the top of the file, then run it
directly. The preamp configuration matches `8401_multiple.py`: 8406-SE4,
four EEG/EMG channels, preamp gains of 100, and second-stage gains of 5.

From the repository root, with Morelia installed in the active Python environment
(`python -m pip install -e .`):

```powershell
python examples/device_examples/8401HR_scripts/8401_two_devices_watchdog.py
```

Set `PORTS` to your two COM ports. Defaults are COM4/COM5, 2000 Hz, baudrate
115200, and one-second reports and stream checks. Set `DURATION_SEC` to 0 to
run until Ctrl+C, or keep 300 for five minutes. The duration limit is checked
on each combined report before cleanup. There are no command-line arguments.

Both streams use the Watchdog's injected HealthSink without sample-file sinks.
The selected signals include measured sample rate; startup fields can initially be
unknown. `signals.heartbeat.measured_sample_rate` is an observed arrival rate
over the last completed five-second window. It is initially `None` and may
retain an old value when the heartbeat is stale. It does not measure the device's
hardware sampling clock or resolve brief USB delivery interruptions.

`RECOVERY_POLICY = "recommend"` reports recovery needs and can stop a
failed stream; it does not automatically rebuild it.
`RECOVERY_POLICY = "automate"` allows automatic recovery. The script does not
schedule deliberate restarts, print raw samples, or save sample files.

`TRACE_SERIAL_CONNECTIONS = True` additionally prints timestamped serial open,
close, first streaming-read failure, and read-resumed records. Open records include the process name/PID and
pySerial's Windows handle in decimal and hexadecimal. `open_id` is an application-
generated correlation marker for each successful open, not a Windows identifier.
The same handle number may be reused, even within one process. Both parent-process
preflight opens and worker opens are logged. This observes existing handles and
does not open a second connection. Set the flag to `False` for the compact table only.

### Windows USB connection markers

Run [`watch_serial_connections.ps1`](device_examples/8401HR_scripts/watch_serial_connections.ps1)
in a separate PowerShell window alongside acquisition, with both devices connected:

```powershell
.\examples\device_examples\8401HR_scripts\watch_serial_connections.ps1
```

Edit `Ports` at the top if needed. The monitor reads PnP metadata without opening
the COM ports. It records each serial device and three parent levels (for these
FTDI devices: USB converter, hub, root hub), sharing one entry for common ancestors.
Baseline and changed snapshots print to the console and a timestamped JSONL file
beside the script. Each contains the device instance ID, PDO name, presence,
arrival/removal timestamps, parent, location paths, and driver information.
The `Native` fields also show the numeric Configuration Manager `DEVINST` and the
COM name's current NT device target from `QueryDosDeviceW`. `DEVINST` identifies
a local PnP node; it is not the worker's serial handle and is not a durable identity.
Native query failures retain their error codes rather than being treated as removal.

If COM4's USB parent gets a new PDO name or arrival timestamp when only COM5 was
unplugged, that supports a Windows device-lifecycle change affecting COM4 as well.
Compare the hub's markers to determine whether its node also changed. This does
not alone identify the initiating hardware/driver fault. Device instance IDs can
remain identical across reconnection; application handle numbers are process-local
and reusable. Unchanged properties cannot exclude a USB reset or a brief event
between polls. Missing timestamps are unknown, and query failures are reported
separately from absence. Restart the monitor after moving devices to other ports.

## PVFS file utilities (EDF, WebM, synthetic PVFS)

Stand-alone PVFS converters and CLI tools have moved to the **`pypvfs`** package repository:

- **PyPI:** [pypvfs](https://pypi.org/project/pypvfs/)
- **Examples there:** `pvfs_to_edf_converter.py`, `pvfs_to_video_converter.py`, `pvfs_create_cli.py`

Install with `pip install pypvfs` (and optional extras as documented in that project), then run scripts from the `pypvfs` checkout or follow its README.

## Morelia + PVFS streaming

- **`pvfs_sink_demo.py`** — synthetic 8206HR-style stream to a `.pvfs` file (no hardware).
- **`device_examples/8206HR_scripts/8206_pvfs_stream.py`** — real hardware stream to PVFS.
- **`device_examples/8401HR_scripts/8401_plot_and_save_stream.py`** — plot + optional PVFS save.

These require `pip install ptech-morelia` (which installs **`pypvfs`** for PVFS support).
