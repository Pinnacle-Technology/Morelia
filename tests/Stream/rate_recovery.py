"""Device profiles and passive command tracing shared with the USB bench tests."""

from contextlib import contextmanager
from dataclasses import dataclass, field
from unittest.mock import patch

from Morelia.Devices import Pod8206, Pod8206HR, Pod8274D, Pod8401HR, Pod8401HS


@dataclass(frozen=True)
class Profile:
    name: str
    model: type
    rate: int
    reset_rate: int
    batch: int = 1
    hr_transmitter: bool = False


PROFILES = (
    Profile("8206", Pod8206, 2_000, 400, batch=8),
    Profile("8206HR", Pod8206HR, 2_000, 1_000),
    Profile("8401HR", Pod8401HR, 20_000, 2_000),
    Profile("8401HS", Pod8401HS, 20_000, 2_000),
    Profile("8274D", Pod8274D, 1_024, 512, batch=40),
    Profile("8274D-HR", Pod8274D, 2_000, 1_024, batch=40, hr_transmitter=True),
)


@dataclass
class RateTrace:
    opens: int = 0
    queries: int = 0
    commands: list[str] = field(default_factory=list)
    verified_hz: int | None = None
    restarts: list = field(default_factory=list)
    late_commands: list = field(default_factory=list)


@contextmanager
def trace_reopens(device, profile):
    """Observe replies after a reopen without sending extra commands during recovery."""
    trace = RateTrace()
    original_open = device.open_port
    original_write = device.write_packet
    original_read = device.read_pod_packet
    pending = streaming = False
    if profile.model is Pod8206:
        queries, reply, settings = ("STATUS", 5), 5, ("SET CONFIG", 101)
    elif profile.model is Pod8274D:
        queries, reply, settings = ("GET SAMPLE RATE", 208), 209, ("SET SAMPLE RATE", 210)
    else:
        queries, reply, settings = ("GET SAMPLE RATE", 100), 100, ("SET SAMPLE RATE", 101)

    def opened(*args, **kwargs):
        nonlocal pending, streaming
        result = original_open(*args, **kwargs)
        trace.opens += 1
        trace.verified_hz = None
        pending = streaming = False
        return result

    def write(cmd, payload=None, **kwargs):
        nonlocal pending, streaming
        result = original_write(cmd, payload, **kwargs)
        if trace.opens:
            if cmd in ("STREAM", 6):
                streaming = payload in (1, (1,))
                if streaming:
                    trace.commands.append("start")
                    trace.restarts.append(trace.verified_hz)
            elif cmd in queries or cmd in settings:
                if streaming:
                    trace.late_commands.append(cmd)
                trace.verified_hz = None
                pending = cmd in queries
                trace.commands.append("get" if pending else "set")
                trace.queries += int(pending)
        return result

    def read(*args, **kwargs):
        nonlocal pending
        packet = original_read(*args, **kwargs)
        if pending and packet.command_number == reply:
            pending = False
            if profile.model is Pod8206:
                trace.verified_hz = packet.payload[10]
            elif profile.model is Pod8274D:
                code = packet.payload[0]
                trace.verified_hz = code * 8 if profile.hr_transmitter else (1024, 512, 256, 128)[code]
            else:
                trace.verified_hz = packet.payload[0]
        return packet

    with (patch.object(device, "open_port", opened),
          patch.object(device, "write_packet", write),
          patch.object(device, "read_pod_packet", read)):
        yield trace
