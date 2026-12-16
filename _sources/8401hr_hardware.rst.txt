8401HR hardware test at 20,000 sps
==================================

On December 15, 2026, an 8401HR plotted live and recorded **11,997,101 samples
per channel in 600 seconds** over D2XX on Windows. Acquisition, the PVFS
writer and an independent read of the closed file agreed on the count.
The measured average was **19,995.2 samples per second (sps) per channel**.

Recording comparison
--------------------

Each row comes from a hardware recording. The rate column is the configured
PVFS rate. The last column divides the on-disk sample count by the requested
run duration. Each 8401HR data packet carries one sample for each channel.

.. list-table::
   :header-rows: 1

   * - Recording
     - Rate (sps)
     - Run (s)
     - Samples per channel
     - Average (sps)
   * - ``Debug10000.pvfs``
     - 10,000
     - 60
     - 599,807
     - 9,996.8
   * - ``Debug20000.pvfs``
     - 20,000
     - 60
     - 798,843
     - 13,314.1
   * - ``Debug20000_v2.pvfs``
     - 20,000
     - 60
     - 1,199,616
     - 19,993.6
   * - ``Debug20000_10min.pvfs``
     - 20,000
     - 600
     - 11,997,101
     - 19,995.2

The first two recordings used the earlier acquisition path. The original
20,000 sps file contained only 39.94 seconds of samples at its declared rate.
The last two runs used buffered USB reads, faster packet decoding, less work
per plotted sample and batched transfers to a separate PVFS writer. Several
changes landed together, so the measurements cannot isolate the contribution
of any one optimization or establish a maximum device rate.

Ten-minute run
--------------

* **Acquisition.** The worker read 371,912,704 bytes in 93,695 reads.
  It reported zero timeouts, read errors and discarded bytes. The last
  receive queue snapshot contained 3,967 bytes.
* **Timing.** All 50 resynchronizations were classified as likely buffered
  delays. The counter summary reported zero probable losses, ambiguous
  interruptions, large jumps, recoverable gaps or backfilled packets.
* **Writer.** The queue peaked at 320 of 1,024 batches and returned to one
  pending batch at the final report. Each batch held up to 256 samples per
  channel. The writer confirmed the full count after close in 0.842 seconds.
  The queue drained during the run, with no evidence of sustained writer
  backlog.
* **File.** The 193,264,100-byte recording contains Bio, EEG1, EMG and EEG2
  at 20,000 sps. Read-only inspection found 600 data blocks per channel.
  All 2,400 payload CRC32 checks passed, block timestamps matched their
  index entries, and all 47,988,404 values were finite.

At exactly 20,000 sps, 600 seconds would yield 12,000,000 samples per channel.
The difference of 2,899 samples (0.0242 percent) corresponds to 144.95 ms.
The file stores 599.85505 seconds of samples at the configured rate. Its
first and last sample timestamps are 599.85500 seconds apart because the
interval between them spans one fewer sample period.

The logs show **no detected packet loss**. The 8-bit counter wraps every
12.8 ms at this rate. A consecutive counter after a pause is consistent
with buffered data, but a whole missing counter cycle can look identical.
The count alone cannot distinguish clock differences, acquisition boundaries
or undetected loss. PVFS timestamps follow the configured rate and cannot
serve as an independent clock reference.

Repeating the test
------------------

Use the plot and D2XX dependencies and pypvfs 1.1.0 to match this setup.
From the repository root, choose a new output filename and leave the plot
open for the full run.

.. code-block:: powershell

   python examples/device_examples/8401HR_scripts/8401_plot_and_save_stream.py --sample-rate 20000 --duration 600 --output HR20k-repeat.pvfs --debug

Check the reported system rate before streaming. At 20,000 sps the plot
receives a reduced display stream of 2,000 points per second per channel.
The file receives the full stream. The test did not measure GUI refresh
latency. Below 2,000 sps the 8401 examples instead average groups of
system samples for both outputs.

Compare the final acquisition count, counter summary, writer confirmation
and reopened channel counts. For this one-sample-per-packet run with no
backfill or averaging, all counts should agree. Inspect the queue over time
and keep the summary along with the recording. See :doc:`streaming` for
counter recovery and timing details.
