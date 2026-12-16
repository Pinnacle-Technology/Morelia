# Acquisition device review, December 15, 2026

The [8401HR hardware test](source/8401hr_hardware.rst) supports using the
updated path at 20,000 sps on the tested Windows D2XX setup. The other
devices below were reviewed in source and with simulated replies and packets.
Their throughput and firmware behavior still need hardware verification.

## Sample rate findings

The audit covered the Python scripts under `examples/`, their TOML settings
and the active documentation examples. Two different problems can produce
incorrect startup behavior.

### 1. Resolved 8206HR startup timeout

[d2xx_example.py](../examples/d2xx_example.py) and
[8206_udp_stream.py](../examples/device_examples/8206HR_scripts/8206_udp_stream.py)
used to construct sinks with a closed port and an empty rate cache.
[Layout resolution](../src/Morelia/Stream/device_layout.py) queued
`GET SAMPLE RATE` before a worker existed to process it, causing a timeout.
Both examples now call `Pod8206HR.prepare_sample_rate()` to verify the
existing rate before constructing sinks. The parent releases the D2XX
port before the worker starts. See the [D2XX setup example](D2XX_SETUP.md#usage-example)
and [startup regression tests](../tests/Stream/test_8206hr_startup.py).

### 2. The rate passed to sinks can differ from the device reply

| Path | Evidence | Resolution or recommendation |
| --- | --- | --- |
| 8206HR [plot](../examples/device_examples/8206HR_scripts/8206_plot_stream.py) and [PVFS](../examples/device_examples/8206HR_scripts/8206_pvfs_stream.py) | With 1,000 requested and 2,000 returned, the old code passed 1,000 to the worker. A read timeout also left 1,000 in the cache. | Fixed. Both scripts now use `prepare_sample_rate(requested)`, warn on mismatch, and pass the verified rate to the worker and sinks. Missing or invalid replies stop startup. |
| [8274D CSV, EDF, InfluxDB, plot and PVFS](../examples/device_examples/8274D_scripts) | All five request 1,024 sps. [Pod8274D](../src/Morelia/Devices/PodDevice_8274D.py) checks the set acknowledgement, then caches the request. Its explicit GET reads the second reply but returns the cache. A simulated HR reply encoding 512 sps returned the cached 1,024. | Decode the second reply using the standard rate index or the HR/M2 multiplier of eight. Verify after connection in each process, before building layouts. Test matching, different, invalid and missing replies. |
| [Synthetic PVFS demo](../examples/pvfs_sink_demo.py) | A fractional `--rate` drives sample generation but is truncated to an integer for the mock device. | Accept positive integer rates or use one supported rate consistently for generation and metadata. |

The [8401HR and 8401HS helper](../examples/device_examples/stream_8401.py)
already reads the system rate and distinguishes it from the output rate.
Only the 8401 examples implement the 2,000 sps floor and averaging. There is
no evidence here for imposing that floor on the 8206 or 8274 families.
Both [legacy 8206 scripts](../examples/device_examples/8206_scripts) check
the returned configuration and stop on a mismatch.

The 8206HR single and multiple examples use the existing device rate.
The tuple workaround in [morelia-test.py](../examples/morelia-test.py)
is obsolete because the getter returns an integer. For 8206HR,
the second constructor argument is preamp gain. The baud rate controls
transport speed. Neither sets the sample rate.

## Which improvements to extend

The shared streaming code already opens deferred ports in the worker before
sink construction, reports acquisition statistics and exposes worker exit
codes. Counter-aware devices share the high-resolution timing and end-of-run
summary. PlotSink reduces display work and handles individual samples in
batches. Both PVFS modes use channel handles, one-second blocks, a final
partial block and the first emitted sample time. The optional writer process
also bounds the queue and checks the final sample count.

The following items distinguish implemented improvements from remaining work.

1. **8274D timing correctness.** [Counter timing](../src/Morelia/Stream/timing.py)
   assumes 40 samples per packet. The [HR/M2 decoder](../src/Morelia/packet/data/data_packet_8274HR.py)
   reads 120 tagged words. Balanced test packets produced 40 samples on three
   channels and 30 on four. The HR/M2 layout also raised `AttributeError`
   on a synthetic gap because it expects `packet.channels` and the gap packet
   only supplies the standard batched fields. Validate the model's batch
   length and generate matching NaN rows. Test three and four channels,
   counter wrap, a missing packet and uneven channel counts.
2. **8401HS buffered reads implemented.** The [shared 8401 reader](../src/Morelia/Devices/_buffered_8401.py)
   retains fragments across timeouts, handles interleaved control replies
   and reports read, byte and discard counts. The HS path keeps its own
   calibration and Binary2/Binary3 lengths. In [simulated serial and D2XX tests](../tests/Devices/test_8401hs_stream_reader.py),
   three reads handled 500 mixed frames and two control replies. Compare
   record-only and simultaneous plot/record runs on hardware next.
3. **8206HR diagnostics.** [The Binary4 reader](../src/Morelia/Devices/PodDevice_8206HR.py)
   already buffers reads and retains partial frames. Preserve checksum
   validation. Add the same read statistics and expose debug summaries
   and worker failures in the examples. Test D2XX and serial at 2,000 sps.
4. **Legacy 8206.** Keep variable batch lengths and configured-rate timing.
   There is no sequence counter for gap inference. Test counts by summing
   samples in received batches and profile before changing the reader.

Keep inline PVFS writing as the baseline for lower-rate devices. Compare
writer modes if queue growth, read errors or sample counts indicate a
throughput problem. For each hardware run, save the verified system and
output rates, duration, counter summary where available, final writer status
and reopened counts per channel. Account for batch length, backfill and
averaging before comparing packet counts with recorded samples.
