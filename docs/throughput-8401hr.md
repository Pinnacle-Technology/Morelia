# 8401-HR throughput investigation — 2026-12-07

For the subsequent Windows D2XX recordings with pypvfs 1.1.0, see the
[December 15 hardware test](source/8401hr_hardware.rst). This earlier
investigation used simulated input.

**Scope clarification:** this is an investigation, not an approved implementation
change. The temporary Morelia channel-handle change and its two regression tests
were reverted after the measurements at the user's request to defer code changes.
The exact measured source delta is retained only as
[an experimental patch](benchmarks/pvfs-channel-handles-experiment.patch).
References below to the fix and its passing tests describe the measured state,
not the current production code. The 1.0.9 full-pipeline results and reproduction
commands require that experimental delta; running against unchanged Morelia can
reproduce the empty-output issue instead. The isolated PVFS block benchmark does
not require the delta. No pypvfs source or native library was modified on disk.

The channel dictionary observation concerns a Python API integration, not proof
of old/new PVFS file-format incompatibility. Likewise, a missing DLL export is
a wrapper ABI mismatch, not a test of the C++ library's ability to read old/new
files. UUID and soft-delete format compatibility was not established or refuted
by these throughput measurements.

This investigation uses ordinary CPython and the baseline of acquisition,
real-time plotting, and PVFS recording. Rates throughout are samples per second
**per channel**: 12,000 sps means 48,000 scalar values/s across four channels.
This is the simulation convention; the user's observed 12,000-sps figure has
not yet been confirmed as per-channel versus aggregate.
The user's transport is D2XX. No physical device was accessed in these tests.

## Scope and reproducibility

The replay uses the production 31-byte `Pod8401HR.read_pod_packet_streaming`,
`DataPacket8401HR`, counter timestamping, Rx publish/subscriber pipeline,
`PlotSink`, `PlotDisplay`, and `PvfsSink`, including its real writer subprocess.
Deterministic, prebuilt wire frames replace the device/driver. Hardware setup,
control-queue server traffic, USB transfers, and D2XX native-call costs are
excluded. Checksum validation remains configured as in the production stream
(disabled for 8401-HR). The simulated receive buffer is unbounded: falling
behind is reported as backlog rather than silently dropping simulated packets.
Consequently, a complete saved file alone does not establish real-time success.

Plotting uses the actual Qt event loop, four pyqtgraph traces, a configured
60-second history, the current 2,000 sps display decimation, and the 40 ms refresh
timer. The existing 100,000-point cap limits retained history to 50 seconds at
that display rate.
Qt renders offscreen, so these results do not certify physical display/GPU
performance. `--visible` exercises the desktop window instead.

Each PVFS output is reopened and checked for four channel sample counts,
NaNs, and expected float32 values in order, using a deterministic repeating
256-frame waveform. This is stronger than trusting enqueue counts; it does not
prove detection of arbitrary rearrangements of whole waveform periods.

Machine: Intel Core i7-6700K, four physical/eight logical CPUs, Windows 11,
CPython 3.12.9; NumPy 2.5.3, pyqtgraph 0.14.0, PyQt6 6.11.0, ReactiveX 5.1.0.
Runs are sequential, not concurrent benchmarks. No thread/process affinities
or real-time scheduling were imposed.
Queue sizes are sampled diagnostics, not exact peak measurements or durable
write acknowledgements. Redraw frequency can exceed the arrival rate of fresh
plot data because the GUI redraws unchanged history between messages.

The existing Morelia venv has pypvfs **1.0.6**. Early exploratory results use
that version. After the user identified the current library, the key tests use
the published **1.0.9 Windows wheel**, isolated in `working/throughput/pvfs109`.
The source repository at `E:\newPython\pypvfs` also declares 1.0.9 but its
source-tree native wrapper fails that version's `pvfs_file_uuid` compatibility
check. No files in that repository or the installed venv package were edited.

## Correctness findings that affect throughput measurement

1. **Morelia/pypvfs 1.0.9 handle incompatibility.** Morelia looked up channel
   names in the private `_indexed_data_files` dictionary, which 1.0.9 keys by
   channel ID. The untouched writer counted 120,000 samples while the resulting
   file contained zero samples in every channel. Morelia now retains the handles
   returned by `create_channel()` in both writer modes and uses them for writes
   and flushing. Two focused regression tests model an ID-keyed library.
2. **Writer shutdown can discard queued samples.** Setting the stop event and
   draining with `get_nowait()` can see a temporary empty pipe while the producer
   queue's feeder still holds samples. In a 200,000-frame 1.0.9 replay after the
   handle fix, only 69,253 samples/channel were saved; the writer reported a clean
   exit. That run is a failure, not a valid performance result. The acquisition
   worker also hung waiting for its feeder and the benchmark terminated it.
3. **The production queues are unbounded and errors can be hidden.** Enqueue
   success is not write completion. `PvfsSink.flush()` catches enqueue errors;
   the writer ignores append return codes, and shutdown can terminate a writer
   after 15 seconds. A durable pipeline needs sequence/count acknowledgement,
   explicit worker failure reporting, and bounded buffering with a defined
   overload policy.

Except for the channel-handle compatibility fix, production behavior is
unchanged. Performance and shutdown experiments are confined to the scripts.
The benchmark's `--drain-before-stop` closes and joins the queue feeder before
setting the existing writer stop event. It is a test barrier, not a complete
production failure/shutdown protocol; its wait is bounded by the supervisor.

## Where time and bandwidth go

Read/write distinction confirmed in the separate pypvfs source: Python's sample
writer chooses four-byte native calls; `PVFS_write` accepts a buffer and length,
copies with `memcpy` into internal blocks, and flushes/allocates at block
boundaries. Those calls are not necessarily individual operating-system disk
writes. The Python read path instead requests a whole sample block, although
the C++ `PVFS_read` implementation copies its buffered contents with a byte loop.
That native read loop is a separate profiling candidate; the recording tests
did not establish it as a throughput bottleneck. Readback verification was
excluded from the reported recording timings. Python also computes payload
CRC with its own byte loop. Bulk-payload experiments used the same native DLL,
so they demonstrate an avoidable caller-side granularity/CRC cost, not a need
to change the file format or proof that all native costs are negligible.

- **Wire volume:** every 8401-HR frame is 31 bytes regardless of selecting four
  analog channels for storage. 12,000 frames/s is 372,000 bytes/s; 20,000 is
  620,000 bytes/s. Four float32 output channels require 192,000 or 320,000 bytes/s
  before PVFS overhead. These payload sizes do not, by themselves, explain a
  disk-bandwidth limit near 12,000 sps.
- **Driver-call frequency:** the aligned reader calls D2XX `read(31)` once per
  frame. That is 12,000–20,000 native reads/s, followed by one packet object,
  timing operation, and callback chain per frame. Larger reads with a persistent
  framing buffer can amortize driver costs. Actual FTDI read timings and receive
  queue occupancy still need hardware measurement.
- **PVFS IPC:** the writer subprocess receives one tuple of four values per
  queue message. This incurs pickling, synchronization, pipe traffic, and
  unpickling once per frame even though storage writes nominal one-second blocks.
- **PVFS payload writes:** in both examined library versions, `append_block()`
  ultimately packs each float individually, calculates CRC in Python, allocates
  a ctypes buffer, and calls the native writer for each four-byte value. At
  20,000 sps/channel that is 80,000 payload write calls/s.
- **Plotting:** sending is decimated, but `PlotSink` expands every packet before
  deciding whether to display it. `PlotDisplay._redraw()` constructs two complete
  Python lists per channel from the history before reducing to 3,000 points.
  With four 100,000-point buffers, it traverses up to 800,000 tuple entries per
  refresh. Default plot chunk sizing uses the acquisition rate instead of the
  decimated rate: 12,000 sps sends about every 120 ms, and 20,000 about every
  200 ms, despite a 40 ms GUI timer.

Pinnacle's four-channel product specification lists 200–20,000 Hz. Morelia's
8401 class still sets its general maximum-rate property to 10,000, while the
example's direct command path allows 20,000. That is an API/configuration
inconsistency, not evidence of a physical 12,000 sps limit. Software tests above
20,000 sps are stress tests, not claims about supported hardware rates.

Sources: [Pinnacle four-channel specifications](https://www.pinnaclet.com/EEG_EMG_Systems_4_Channel.html),
[FTDI throughput guidance](https://www.ftdichip.com/Support/Knowledgebase/an232b_03optimizingperformance.htm),
[FTDI USB transfer sizes](https://www.ftdichip.com/Support/Knowledgebase/an232b_04adjusbtrans.htm).
Do not interpret a configured baud value as a verified FIFO/USB throughput
ceiling without identifying the actual device transport mode.

## Initial full-pipeline measurements with pypvfs 1.0.9

All rows below include the channel-handle compatibility fix. The 20,000-sps
comparison rows also use the same feeder drain barrier so all data are saved.
These are 10 seconds of generated data, including writer startup effects after
the first sample; source acquisition time and final drain are measured separately.

| Configuration | Target sps/channel | Source time | Time through final storage close | Writer queue at stop | Readback |
|---|---:|---:|---:|---:|---|
| Existing per-sample IPC, drain barrier | 20,000 | 10.00 s | 18.68 s | 169,025 samples | 200,000/channel, valid |
| 256-sample IPC batches, drain barrier | 20,000 | 10.00 s | 11.18 s | 1 batch | 200,000/channel, valid |
| IPC batches + bulk PVFS payloads | 20,000 | 10.36 s | 11.13 s | 1 batch | 200,000/channel, valid |
| IPC batches + bulk PVFS payloads | 40,000 | 15.00 s | 15.76 s | See raw result | 400,000/channel, valid but not real-time |

The 40,000-sps stress test reached about 26,665 source frames/s and accumulated
3.25 seconds of simulated input backlog. Once IPC/storage overhead is reduced,
the acquisition-side per-frame processing becomes the next limit. Conversely,
the original pipeline can consume 20,000 frames/s while its storage queue grows;
that is not sustained recording at 20,000 sps.

## Sustained full-pipeline measurements with pypvfs 1.0.9

These runs replay 60 seconds of data after a six-second startup allowance.
All include plotting, real native PVFS storage, the channel-handle fix, and the
same test-only feeder drain barrier. Every channel passed readback verification.
Final storage close excludes subsequent readback verification time.

| Configuration | Target sps/channel | Acquisition time | Time through final storage close | Queue at acquisition stop | Maximum simulated input backlog |
|---|---:|---:|---:|---:|---:|
| Existing per-sample IPC | 12,000 | 60.000 s | 61.263 s | 1 frame | 60.7 ms |
| Existing per-sample IPC | 20,000 | 60.002 s | 104.662 s | 929,727 frames | 301.7 ms |
| 256-frame IPC batches | 20,000 | 60.000 s | 61.326 s | 1 batch | 370.6 ms |
| IPC batches + bulk PVFS payloads | 20,000 | 60.000 s | 60.837 s | 1 batch | 156.0 ms |

The unbatched 20k run required **44.66 seconds** to finish storage after input
stopped, averaging **11,466 frames/s** over acquisition plus final close. This
is consistent with the reported approximate 12k ceiling, but does not prove the
same bottleneck on the user's physical device. The 12k run saved 720,000 samples
per channel; each 20k run saved 1,200,000 per channel.

Both batched variants kept up on average at 20k. However, the simulated input
buffer absorbed transient stalls of 156–371 ms: finite device/driver buffering
must be measured before calling either variant lossless on hardware. The bulk
variant reduced sampled peak writer backlog from 77 batches to six; batching
alone was sufficient to remove the large accumulated storage backlog here.

The GUI's final-five-second redraw rate was **10.6 Hz in all four runs**, with
mean callback costs of 62–67 ms, exceeding the requested 40 ms refresh period.
At 20k, fresh plot data arrived in approximately 200 ms chunks (5 Hz), so redraw
rate alone overstates plot freshness. Storage batching does not fix this plot
history/latency problem.

An additional profiled 60,000-frame run recorded 120,000 calls to the 8401 analog
expansion function: plotting and recording independently expand each packet.
It also traversed eight Rx observer calls per frame. These counts support a
batch/decode-once API; profiling timings are not used as capacity estimates.

## Isolated PVFS payload experiment

Three blocks of 20,000 samples on each of four channels were written with
profiling enabled. Header/index logic, timestamp intervals, reopen/EOF handling,
and native flushes were retained. Only the payload loop was replaced in memory
with contiguous little-endian float32 packing, `zlib.crc32`, and one native write
per payload block. The prototype refuses unfamiliar source structure.

| Metric | Existing payload loop | Bulk prototype |
|---|---:|---:|
| Profiled wall time, including final synchronous flush | 2.849 s | 0.814 s |
| Profiled CPU time | 2.250 s | 0.156 s |
| Python function calls | 2,434,091 | 34,199 |

All four `.index` and `.idat` streams were SHA-256 compared and were byte-for-byte
identical, including CRCs. This validates the fixture's format compatibility,
not all recovery/reopen/partial-write cases. Profiling overhead especially
affects the scalar path; these are diagnostic timings, not an unprofiled speedup
promise. Final native/database flush costs remain after payload optimization.

## Reproduce and inspect

Run from the Morelia root; each output directory must be new:

```powershell
.\venv\Scripts\python.exe -m pip install --no-deps --only-binary=:all: --target working/throughput/pvfs109 pypvfs==1.0.9
.\venv\Scripts\python.exe scripts/benchmark_8401hr.py --pvfs-source working/throughput/pvfs109 --rates 12000 20000 --seconds 10 --drain-before-stop --output working/throughput/new-baseline
.\venv\Scripts\python.exe scripts/benchmark_8401hr.py --pvfs-source working/throughput/pvfs109 --rates 20000 --seconds 60 --warmup 6 --ipc-batch 256 --bulk-pvfs --drain-before-stop --output working/throughput/new-prototype
.\venv\Scripts\python.exe scripts/benchmark_pvfs_blocks.py --pvfs-source working/throughput/pvfs109 --output working/throughput/new-block-check
```

`--storage none`, `--storage inline`, `--no-plot`, and `--unpaced` allow stage
isolation. `--profile` records acquisition-side cProfile data. `--call-us` and
`--read-frames` provide an explicitly synthetic read-cost/coalescing experiment;
they must not be presented as measured D2XX performance. All output JSON, logs,
profiles, and PVFS files live under the ignored `working/throughput` directory.
Selected results, environment metadata, and byte-comparison hashes are also
retained in [the result summary](benchmarks/8401hr-throughput-2026-12-07.json)
so the evidence does not depend on retaining those large temporary files.

## Regression validation

The following selection passed with both the existing pypvfs 1.0.6 installation
and the isolated published 1.0.9 wheel: **30 tests and 12 subtests per version**.
It covers the two new channel-handle regressions, 8401-HR packet decoding,
counter timing, channel layouts, missing-data sinks/plotting, and a native PVFS
replay with skipped packets. These checks supplement the throughput file
readbacks; they do not certify the unimplemented shutdown protocol.

```powershell
.\venv\Scripts\python.exe -m pytest -q tests/Stream/sink/test_pvfs_channel_handles.py tests/packet/data/test_data_packet_8401hr.py tests/Stream/test_counter_timing.py tests/Stream/test_device_layout.py tests/Stream/sink/test_nan_sinks.py tests/Stream/test_8206hr_skipped_samples.py
```

Pytest was absent from the venv, so this investigation installed it under
`working/throughput/testdeps` and added that directory to `PYTHONPATH` for the
test processes. The 1.0.9 pass additionally prepended
`working/throughput/pvfs109`; the installed venv packages were not changed.

## Recommended implementation order

1. Keep the channel-handle compatibility fix, and establish reliable completion
   first: writer-ready notification, ordered end-of-stream marker, acknowledged
   saved count/sequence, explicit error propagation, and bounded queues.
2. Batch IPC in Morelia (for example 128–512 frames or a 5–20 ms latency budget).
   Keep full-rate recording separate from intentionally reduced plot data.
3. Implement contiguous payload writes and native CRC in the **pypvfs repository**,
   preserving all 1.0.9 append/reopen/recovery semantics and short-write checks.
4. Buffer D2XX reads and parse multiple complete frames per read. Retain partial
   frames across timeouts and correctly handle mixed control/data traffic.
5. Give sinks a batch API, decode once into channel arrays, and use a bounded
   numeric plot ring buffer. Downsample before creating full-history Python
   lists; use peak-preserving display reduction where waveform fidelity matters.
   Size plot messages from desired display latency, not the raw acquisition rate.
6. Validate with actual D2XX hardware at 12k and 20k for extended runs, recording
   USB/RX backlog, read latency, sequence gaps, writer backlog, memory growth,
   plot freshness/FPS, and saved-file sample counts. Include forced stalls and
   shutdown under backlog. The 8-bit counter alone cannot identify every loss
   after whole wraps (21.3 ms at 12k; 12.8 ms at 20k).

Free-threaded Python would not eliminate these per-sample driver calls, IPC
messages, ctypes allocations, or missing shutdown acknowledgements. The measured
batching opportunity should be addressed before an interpreter migration.
