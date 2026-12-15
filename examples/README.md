# Morelia examples

This folder contains scripts that demonstrate the **Morelia** acquisition API (POD devices, streaming, sinks).

## PVFS file utilities (EDF, WebM, synthetic PVFS)

Stand-alone PVFS converters and CLI tools have moved to the **`pypvfs`** package repository:

- **PyPI:** [pypvfs](https://pypi.org/project/pypvfs/)
- **Examples there:** `pvfs_to_edf_converter.py`, `pvfs_to_video_converter.py`, `pvfs_create_cli.py`

Install with `pip install pypvfs` (and optional extras as documented in that project), then run scripts from the `pypvfs` checkout or follow its README.

## Morelia + PVFS streaming

- **`pvfs_sink_demo.py`** — synthetic 8206HR-style stream to a `.pvfs` file (no hardware).
- **`device_examples/8206HR_scripts/8206_pvfs_stream.py`** — real hardware stream to PVFS.
- **`device_examples/8401HR_scripts/8401_plot_and_save_stream.py`** — live plot and PVFS recording.
- **`device_examples/8401HS_scripts/8401_HS_pvfs_stream.py`** — PVFS recording with an optional live plot.

These require `pip install ptech-morelia` (which installs **`pypvfs`** for PVFS support).

### Recording from an 8206HR

The plot and PVFS scripts use `--sample-rate`, then the TOML setting, then 1,000 sps per channel. They read the device rate back before creating sinks. If the device reports a different rate, the scripts warn and use the reported rate for timing, plotting and PVFS metadata. A failed or invalid readback stops startup.

The UDP and D2XX EDF examples read the existing rate without changing it. For D2XX, the parent releases the port before the acquisition worker starts. See the [acquisition review](../docs/acquisition-review.md) for device-specific findings.

### Recording from an 8401HS

With no arguments, `8401_HS_pvfs_stream.py` records 30 seconds from COM3 at 2000 sps per channel to `8401HS_data.pvfs`. It uses the 8406-SE4 preamp settings. To record at 1000 sps and see the same averaged data live, install `ptech-morelia[plot]` and run the following command.

```powershell
python examples/device_examples/8401HS_scripts/8401_HS_pvfs_stream.py --com-port COM3 --sample-rate 1000 --plot --output hs-averaged.pvfs
```

For direct USB with D2XX, replace `--com-port COM3` with `--device 0` for the first device. Add `--debug` to trace connection and calibration, then check the packet rate, read count, bytes received, discarded bytes and counter summary. A single buffered read can contain multiple Binary2 or Binary3 packets.

### 8401HR and 8401HS sample rates

In `8401_plot_stream.py`, `8401_plot_and_save_stream.py` and `8401_HS_pvfs_stream.py`, **`--sample-rate` sets the desired output in samples per second (sps) per channel**. The separate `--baudrate` option controls communication speed.

For output rates of **1, 10, 25, 125, 250, 500 or 1000 sps**, the examples request a system rate of 2000 sps. Following Sirenia's oversampling approach, Morelia averages consecutive samples on each of the four analog channels. The plot and PVFS file receive the same averages. At 1000 sps, each pair becomes one output sample. At 500 sps, each group of four becomes one output sample. An incomplete group at shutdown is discarded.

For example, to plot and record at 1000 sps for 60 seconds, run this from the repository root.

```powershell
python examples/device_examples/8401HR_scripts/8401_plot_and_save_stream.py --sample-rate 1000 --duration 60 --output averaged.pvfs
```

The PVFS channel rate and each channel's `DesiredSampleRate` reflect the reduced output. The device preference `SampleRate` retains the system rate. For requests of **2000, 5000, 10000 or 20000 sps**, the examples use the verified device rate directly. The plot may draw fewer points for responsiveness.

### Checking a high-rate 8401HR recording

The [ten-minute 8401HR hardware test](../docs/source/8401hr_hardware.rst) recorded 11,997,101 samples per channel at a configured 20,000 sps with the live plot open. It includes the earlier 60-second runs and instructions for checking a new recording.

Use a new output filename and add `--debug` to see acquisition and writer statistics.

```powershell
python examples/device_examples/8401HR_scripts/8401_plot_and_save_stream.py --sample-rate 20000 --duration 60 --output HR20k-test.pvfs --debug
```

At 20,000 sps, expect about 1,200,000 samples per channel in 60 seconds. The acquisition log shows the cumulative packet rate, read timeouts, framing errors, discarded bytes and the most recent D2XX receive queue size. The PVFS log reports pending batches and the peak queue depth. A rising queue means the writer is falling behind. The final confirmation counts samples per channel after file close, including any NaNs inserted for missing packets. The plot displays 2,000 points per second at this setting.

The PVFS experiment and channels start at the first recorded sample's timestamp. With `--debug`, a pause followed by a consecutive verified counter may appear as a likely buffered delay. Check the counter summary at shutdown for totals, including repeated events that were left out of the live log. A probable packet loss warning indicates a gap in the counter sequence. If the pause could span a whole counter cycle, the number of missing packets is uncertain.
