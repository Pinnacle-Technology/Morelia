"""Shared streaming framing for the 8401HR and 8401HS."""

import time

from Morelia.Devices.acquisition_device import AcquisitionDevice
from Morelia.packet import PodPacket


class _Buffered8401(AcquisitionDevice):
    """Read ahead without splitting binary payloads at embedded STX or ETX."""

    _stream_frame_lengths: dict[int, int]

    def _reset_stream_reader(self):
        self._stream_receive_buffer = bytearray()
        self.stream_reads = self.stream_bytes = self.stream_discarded_bytes = 0

    def __enter__(self):
        self._reset_stream_reader()
        return super().__enter__()

    def read_pod_packet_streaming(self, timeout_sec: float = 0.1, validate_checksum: bool = True):
        """Return one data or control packet, retaining fragments across timeouts."""
        if self._port is None:
            raise TypeError("PortIO object does not exist!")
        if not hasattr(self, "_stream_receive_buffer"):
            self._reset_stream_reader()
        buf = self._stream_receive_buffer
        deadline = time.perf_counter() + timeout_sec
        while True:
            if buf and buf[0] != 2:
                start = buf.find(PodPacket.STX)
                skip = len(buf) if start < 0 else start
                del buf[:skip]
                self.stream_discarded_bytes += skip

            size = 5
            if len(buf) >= size:
                try:
                    command = int(buf[1:5], 16)
                except ValueError:
                    del buf[0]
                    self.stream_discarded_bytes += 1
                    continue
                size = self._stream_frame_lengths.get(command)
                binary = size is not None
                if not binary:
                    # Only ASCII control replies can be delimited by ETX.
                    end = buf.find(PodPacket.ETX, 5)
                    restart = buf.find(PodPacket.STX, 1, end if end >= 0 else len(buf))
                    if restart >= 0:
                        del buf[:restart]
                        self.stream_discarded_bytes += restart
                        continue
                    if end >= 4096 or (end < 0 and len(buf) >= 4096):
                        del buf[0]
                        self.stream_discarded_bytes += 1
                        raise ValueError(f"Oversized {type(self).__name__} control packet")
                    size = end + 1 if end >= 0 else len(buf) + 1
                if len(buf) >= size:
                    if buf[size - 1] != 3:
                        del buf[0]
                        self.stream_discarded_bytes += 1
                        raise ValueError(f"Invalid {type(self).__name__} binary terminator")
                    raw = bytes(buf[:size])
                    if validate_checksum and not self._validate_checksum(raw):
                        # A false start may overlap a good packet. Rescan the suffix.
                        del buf[0]
                        self.stream_discarded_bytes += 1
                        raise ValueError(f"Bad checksum for {type(self).__name__} streaming packet")
                    del buf[:size]
                    if binary:
                        return self._stream_packet_factory(raw)
                    return self._stream_control_packet(command, raw)

            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                raise TimeoutError(f"Incomplete {type(self).__name__} streaming packet")
            read_available = getattr(self._port, "read_available", None)
            self.stream_reads += 1
            if callable(read_available):
                chunk = read_available(4096, remaining)
            else:
                # Never wait for a full data frame when the reply is a short ACK.
                read = getattr(self._port, "read_partial", None) or self._port.read
                chunk = read(size - len(buf), remaining)
            if not chunk:
                raise TimeoutError(f"No data received from {type(self).__name__} (streaming read)")
            self.stream_bytes += len(chunk)
            buf.extend(chunk)

    def _stream_control_packet(self, command, raw):
        return self._control_packet_factory(raw)
