"""Send data to CSV file."""

__author__      = 'James Hurd'
__maintainer__  = 'Thresa Kelly'
__credits__     = ['James Hurd', 'Sam Groth', 'Thresa Kelly', 'Seth Gabbert', 'Sean Gupta']
__license__     = 'New BSD License'
__copyright__   = 'Copyright (c) 2024, Thresa Kelly'
__email__       = 'sales@pinnaclet.com'

import csv
from itertools import count
from pathlib import Path
try:
    from typing import Self
except ImportError:
    from typing_extensions import Self

from Morelia.Stream.sink import SinkInterface
from Morelia.Stream.device_layout import resolve_layout
from Morelia.Stream.timing import is_disconnect_sample
from Morelia.Devices import AcquisitionDevice
from Morelia.packet.data import DataPacket

from Morelia.ParamSchema.ParamSchema import ParamSchema

class CSVSink(SinkInterface):
    """Write samples to CSV with a header at the start of each file.

    A new recording replaces any file at ``file_path``. When Watchdog
    rebuilds this sink, it enables :ref:`numbered files <watchdog-csv-recovery>`
    so that the replacement worker preserves earlier data.
    
    :param file_path: Path to CSV file to write to.
    :param pod: POD device data is being streamed from.
    :param recovery_segment: If true, each open creates a new file beside
        ``file_path`` using the first free name, such as
        ``recording-recovery-001.csv``. Defaults to false.
    :param observe_on_scheduler: If set (e.g. "thread_pool"), run flush() on that scheduler so the stream is not blocked by CSV I/O. Optional; queue is unbounded.
    """

    supports_missing_samples = True

    def __init__(self, file_path: str, pod: AcquisitionDevice, observe_on_scheduler: str | None = None,
                 *, recovery_segment: bool = False) -> None:
        """Class constructor."""
        self._file_path = file_path
        self._recovery_segment = recovery_segment
        self._pod = pod
        self.observe_on_scheduler = observe_on_scheduler
        self._layout = resolve_layout(pod, profile="with_digital")

    @property
    def file_path(self):
        return getattr(self, "_segment_path", self._file_path)

    def _open_file(self):
        if not self._recovery_segment:
            return open(self._file_path, "w", newline="")

        # Allocate in the worker. Exclusive creation also protects segments
        # from previous sessions and concurrent restarts of other streams.
        base = Path(self._file_path)
        for number in count(1):
            path = base.with_name(f"{base.stem}-recovery-{number:03d}{base.suffix}")
            try:
                handle = path.open("x", newline="")
            except FileExistsError:
                continue
            self._segment_path = str(path)
            return handle
   
    def __enter__(self) -> Self:
        self._file_handle = self._open_file()
        self._csv_writer = csv.writer(self._file_handle)
        self._csv_writer.writerow(('time',) + self._layout.channel_names)
        return self

    def __exit__(self, *args, **kwargs) -> bool:
        self._file_handle.close()
        del self._csv_writer
        del self._file_handle
        return False

    #TODO: check that sink is open
    def flush(self, timestamp: int, packet: DataPacket) -> None:
        """
        :meta private:
        """
        if is_disconnect_sample(packet):
            # Gap marker from the source: one blank row keeps the timeline honest.
            self._csv_writer.writerow((timestamp,) + (None,) * len(self._layout.channel_names))
            return
        for ts, values in self._layout.expand(timestamp, packet):
            self._csv_writer.writerow((ts,) + values)

    def get_dict(self):
        return {
            'file_path': self._file_path,
            'recovery_segment': self._recovery_segment,
            'observe_on_scheduler': self.observe_on_scheduler,
        }

    @property
    def param_schema(self) -> ParamSchema:
        return ParamSchema(
            required=frozenset(),
            optional=frozenset({"file_path", "observe_on_scheduler", "recovery_segment"}),
            validators={"observe_on_scheduler": self._check_observe_on_scheduler},
        )
