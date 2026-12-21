"""Stream data to a PVFS (Pinnacle Virtual File System) file."""

__author__      = 'James Hurd'
__maintainer__  = 'Thresa Kelly'
__credits__     = ['James Hurd', 'Sam Groth', 'Thresa Kelly', 'Seth Gabbert', 'Sean Gupta']
__license__     = 'New BSD License'
__copyright__   = 'Copyright (c) 2024, Thresa Kelly'
__email__       = 'sales@pinnaclet.com'

import logging
import multiprocessing as mp
import os
import signal
import time
from contextlib import contextmanager
from queue import Empty, Full

from Morelia.ParamSchema.ParamSchema import ParamSchema
from functools import partial

_log = logging.getLogger(__name__)


def _pvfs_debug(msg: str, *args) -> None:
    """Debug logging for PVFS sink (visible without logging config)."""
    text = msg % args if args else msg
    if _log.isEnabledFor(logging.INFO):
        _log.info("[PvfsSink] %s", text)
    else:
        print(f"[PvfsSink] {text}", flush=True)


try:
    from typing import Self
except ImportError:
    from typing_extensions import Self

from Morelia.Stream.sink import SinkInterface
from Morelia.Stream.device_layout import resolve_layout
from Morelia.Stream.timing import is_disconnect_sample
from Morelia.packet.data import DataPacket
from Morelia.Devices import Pod8401HR, AcquisitionDevice, Preamp


def pvfs_8401_channel_names(preamp: Preamp | None) -> tuple[str, ...]:
    positions = ("A", "B", "C", "D")
    if preamp is None:
        return positions
    mapping = Pod8401HR.get_channel_map_for_preamp_device(preamp)
    if mapping is None or any(position not in mapping for position in positions):
        raise ValueError(f"PVFS cannot resolve 8401HR preamp {preamp!r}")
    labels = tuple(mapping[position] for position in positions)
    # PVFS needs distinct names even when several physical positions say NC.
    return tuple(
        f"{label}_{position}" if labels.count(label) > 1 else label
        for label, position in zip(labels, positions)
    )

_PVFS_IMPORT_ERROR = None
try:
    from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
    from pvfs_tools.Core.pvfs_binding import HighTime
    _PVFS_AVAILABLE = True
except (ImportError, RuntimeError) as e:
    _PVFS_AVAILABLE = False
    _PVFS_IMPORT_ERROR = e
    PvfsDataFile = None  # type: ignore
    HighTime = None  # type: ignore


# One message per ~13 ms at 20 kHz. The file still uses one-second blocks.
_WRITER_BATCH_SIZE = 256
_WRITER_QUEUE_BATCHES = 1024


def _high_time(timestamp_ns):
    seconds, nanoseconds = divmod(int(timestamp_ns), 1_000_000_000)
    return HighTime(seconds, nanoseconds / 1_000_000_000)


@contextmanager
def _recording(file_path, channels, units, sample_rate, device_preferences):
    """Use identical channel handles, block boundaries and errors in both modes."""
    recording = PvfsDataFile()
    if not recording.create(file_path):
        raise RuntimeError(f"Cannot create PVFS file {file_path}: {recording.last_error}")
    try:
        opened_ns = time.time_ns()
        start_ns = None

        def set_start(timestamp_ns):
            nonlocal start_ns
            start_ns = int(timestamp_ns)
            if not recording.set_experiment_info(
                name="Morelia PVFS recording",
                description="Streamed data from Morelia data collection",
                start_time=_high_time(start_ns),
            ):
                raise RuntimeError(f"Cannot set PVFS recording start time for {file_path}")

        handles = []
        for name, unit in zip(channels, units):
            channel = recording.create_channel(name, data_rate=sample_rate, unit=unit or "uV")
            if channel is None:
                raise RuntimeError(f"Cannot create PVFS channel {name}")
            channel._delta_time = HighTime(0, 1.0 / sample_rate)
            handles.append(channel)
        if device_preferences:
            recording.set_device_preferences(device_preferences)

        block_size = max(1, int(sample_rate))
        buffers = [[] for _ in channels]
        written = 0

        def write_block():
            nonlocal written, buffers
            count = len(buffers[0])
            if not count:
                return
            # If a later channel fails, __exit__ must not submit the same
            # block again to channels that already accepted it.
            block, buffers = buffers, [[] for _ in channels]
            # PVFS uses a fixed sample grid. Anchor all blocks to the first
            # emitted sample, independent of queue delays and writer startup.
            stamp = _high_time(start_ns + round(written * 1_000_000_000 / sample_rate))
            for name, handle, values in zip(channels, handles, block):
                if handle.append_block(stamp, values) != 0:
                    raise RuntimeError(f"PVFS append failed for {name} at sample {written}")
            written += count

        def append(row, timestamp_ns):
            if start_ns is None:
                set_start(timestamp_ns)
            for values, value in zip(buffers, row, strict=True):
                values.append(value)
            if len(buffers[0]) >= block_size:
                write_block()

        yield append
        if start_ns is None:
            set_start(opened_ns)  # No samples arrived before shutdown.
        write_block()
        recording.flush(synchronous=True)
    finally:
        if not recording.close():
            raise RuntimeError(f"Failed to close PVFS file {file_path}")


def _pvfs_writer_target(queue, file_path, channels, units, sample_rate, device_preferences=None):
    """Consume timestamped batches until the producer sends its final sample count."""
    parent = mp.parent_process()
    if parent is not None:
        # Ctrl+C is handled by the acquisition supervisor. Finish queued data.
        signal.signal(signal.SIGINT, signal.SIG_IGN)
    received = 0
    with _recording(file_path, channels, units, sample_rate, device_preferences) as append:
        while True:
            try:
                batch = queue.get(timeout=1)
            except Empty:
                if parent is not None and not parent.is_alive():
                    raise RuntimeError("PVFS producer exited without completing the recording")
                continue
            if isinstance(batch, int):
                # The count travels in the same FIFO after the final partial batch.
                if received != batch:
                    raise RuntimeError(f"PVFS received {received} samples, expected {batch}")
                break
            batch_start_ns, rows = batch
            for row in rows:
                append(row, batch_start_ns)
            received += len(rows)
    _pvfs_debug("Writer process finished: %s (%d samples)", file_path, received)


class PvfsSink(SinkInterface):
    """Stream data to a PVFS file compatible with Sirenia data format.

    Creates a PVFS file with experiment.db3 and indexed channel files (.index / .idat).
    The first expanded sample's Unix timestamp in nanoseconds sets the
    experiment and channel start times. Later samples use the configured rate.
    Supports Pod8206, Pod8206HR, Pod8401HR, Pod8401HS and Pod8274D via the shared stream layout.

    :param file_path: Path to the .pvfs file to create.
    :param pod: POD device data is being streamed from.
    :param observe_on_scheduler: If set (e.g. "thread_pool"), run flush() on that scheduler so the stream is not blocked by PVFS I/O. Use with multi-sink flows to avoid slowing other sinks. Queue is unbounded; slow sinks can increase memory use.
    :param use_writer_process: If True, all PVFS I/O runs in a dedicated child process, receiving batches of up to 256 samples. Recommended at sample rates >= 5000 sps when used alongside PlotSink.
    """

    supports_missing_samples = True

    def __init__(
        self,
        file_path: str,
        pod: AcquisitionDevice,
        observe_on_scheduler: str | None = None,
        use_writer_process: bool = False,
        device_preferences: list[dict] | None = None,
    ) -> None:
        if not _PVFS_AVAILABLE:
            msg = (
                "PVFS support is not available, or the PVFS native library failed to load for this platform. "
                "Install the `pypvfs` package (`pip install pypvfs`) and ensure you are on Windows or Linux with the correct binaries."
            )
            if _PVFS_IMPORT_ERROR is not None:
                msg += f" Reason: {_PVFS_IMPORT_ERROR}"
            raise RuntimeError(msg) from _PVFS_IMPORT_ERROR
        self._file_path = file_path
        self._pod = pod
        self._layout = resolve_layout(pod, profile="analog")
        self._channels = self._layout.channel_names
        self._units = self._layout.units

        if isinstance(self._pod, Pod8401HR) and self._pod.preamp is not None:
            # PVFS channel names must be unique; preamp maps can repeat "NC".
            self._channels = pvfs_8401_channel_names(self._pod.preamp)
        self._use_writer_process = use_writer_process
        self.observe_on_scheduler = None if use_writer_process else observe_on_scheduler
        self._device_preferences = device_preferences
        self._writer_queue = None
        self._writer_proc = None
        self._batch_size = _WRITER_BATCH_SIZE
        self._pending = []
        self._batch_start_ns = None
        self._samples_sent = 0
        self._append = None

    @property
    def pod(self) -> AcquisitionDevice:
        return self._pod

    @pod.setter
    def pod(self, device: AcquisitionDevice) -> None:
        self._pod = device

    @property
    def file_path(self) -> str:
        return self._file_path

    def __enter__(self) -> Self:
        sample_rate = float(self._pod.sample_rate or 400.0)
        args = (self._file_path, self._channels, self._units, sample_rate, self._device_preferences)
        if self._use_writer_process:
            self._samples_sent = 0
            self._pending = []
            self._batch_size = min(self._batch_size, max(1, int(sample_rate)))
            self._debug = _log.isEnabledFor(logging.DEBUG)
            self._next_report = time.perf_counter() + 5
            self._peak_batches = 0
            self._writer_queue = mp.Queue(maxsize=_WRITER_QUEUE_BATCHES)
            self._writer_proc = mp.Process(target=_pvfs_writer_target, args=(self._writer_queue, *args))
            self._writer_proc.start()
        else:
            self._recording = _recording(*args)
            self._append = self._recording.__enter__()
        return self

    def _send_batch(self):
        # Queue serialization runs on a feeder thread. Never mutate a submitted list.
        if self._writer_proc.exitcode is not None:
            raise RuntimeError(f"PVFS writer exited early (code {self._writer_proc.exitcode})")
        try:
            self._writer_queue.put_nowait((self._batch_start_ns, self._pending))
        except Full as exc:
            raise RuntimeError("PVFS writer queue full, recording cannot keep up") from exc
        self._samples_sent += len(self._pending)
        self._pending = []
        if self._debug:
            try:
                depth = self._writer_queue.qsize()
            except NotImplementedError:  # macOS
                depth = None
            self._peak_batches = max(self._peak_batches, depth or 0)
            now = time.perf_counter()
            if now >= self._next_report:
                _log.debug("PVFS sent=%d samples/channel, queue=%s batches, peak=%d, batch_size=%d",
                           self._samples_sent, depth, self._peak_batches, self._batch_size)
                self._next_report = now + 5

    def __exit__(self, *args) -> bool:
        if not self._use_writer_process:
            try:
                # Flush already acquired samples even if the device failed.
                self._recording.__exit__(None, None, None)
            finally:
                self._append = None
            return False

        queue, writer = self._writer_queue, self._writer_proc
        started = time.perf_counter()
        complete = False
        try:
            if self._pending:
                self._send_batch()
            try:
                queue.put(self._samples_sent, timeout=2)
            except Full as exc:
                raise RuntimeError("PVFS writer stalled before completion") from exc
            writer.join(timeout=15)
            if writer.is_alive():
                raise RuntimeError("PVFS writer timed out before confirming file close")
            if writer.exitcode != 0:
                raise RuntimeError(f"PVFS writer failed (exit code {writer.exitcode})")
            complete = True
        finally:
            if not complete:
                # A failed reader can leave the feeder blocked on a full pipe.
                queue.cancel_join_thread()
                if writer.is_alive():
                    writer.terminate()
                    writer.join(timeout=2)
            queue.close()
            if complete:
                queue.join_thread()
            self._writer_queue = self._writer_proc = None
        _pvfs_debug("Writer confirmed %d samples per channel, shutdown %.3f s: %s",
                    self._samples_sent, time.perf_counter() - started, self._file_path)
        return False

    def flush(self, timestamp: int, packet: DataPacket) -> None:
        if is_disconnect_sample(packet):
            # Gap marker from the source: keep the sample grid with NaN values.
            rows = [(timestamp, (float("nan"),) * len(self._channels))]
        else:
            rows = self._layout.expand(timestamp, packet)
        for sample_ns, values in rows:
            if self._use_writer_process:
                if not self._pending:
                    self._batch_start_ns = sample_ns
                self._pending.append(values)
                if len(self._pending) >= self._batch_size:
                    self._send_batch()
            elif self._append is not None:
                self._append(values, sample_ns)

    def get_dict(self) -> dict:
        # Use absolute path so the worker process (DataFlow runs sinks in a subprocess)
        # writes to the same file regardless of its current working directory.
        file_path = self._file_path
        if file_path and not os.path.isabs(file_path):
            file_path = os.path.abspath(file_path)
        return {
            "file_path": file_path,
            "observe_on_scheduler": self.observe_on_scheduler,
            "use_writer_process": self._use_writer_process,
            "device_preferences": self._device_preferences,
        }

    @property
    def param_schema(self) -> ParamSchema:
        return ParamSchema(
            required=frozenset(),
            optional=frozenset(
                {"file_path", "observe_on_scheduler", "use_writer_process", "device_preferences"}
            ),
            validators={
                "observe_on_scheduler": self._check_observe_on_scheduler,
                "use_writer_process": partial(self._check_bool, key="use_writer_process"),
                "device_preferences": self._check_device_preferences,
            },
        )
