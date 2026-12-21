"""Shared test helpers for counter timing and end-to-end stream replays."""

from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import reactivex as rx

from Morelia.Devices import AcquisitionDevice, Pod8206HR, Pod8274D
from Morelia.Stream import source, timing


def pod(cls, rate=1000):
    device = MagicMock(spec=cls)
    device.sample_rate = rate
    device.channel_labels = ("A", "B", "C", "D")
    return device


def packet(counter, batched=False):
    return SimpleNamespace(packet_counter=counter, ch0=1, ch1=2, ch2=3, ch3=4,
                           ext0=0, ext1=1, ttl1=0, ttl2=1, ttl3=0, ttl4=1,
                           ch5=[1] * 40, ch6=[2] * 40, ch7=[3] * 40)


def replay(device, counters, arrivals=None, wall_jump=0, operator=None, prime_hr=True):
    batched = isinstance(device, Pod8274D)
    rate = device.sample_rate
    if arrivals is None:
        arrivals = [round(i * (40 if batched else 1) * 1e9 / rate) for i in range(len(counters))]
    # Gap tests exercise an already-confirmed HR counter. Probe behavior has
    # separate tests using prime_hr=False.
    prefix = 0
    if isinstance(device, Pod8206HR) and prime_hr:
        prefix = 201
        first = counters[0]
        counters = [(first - prefix + i) % 256 for i in range(prefix)] + list(counters)
        arrivals = [arrivals[0] - round((prefix - i) * 1e9 / rate) for i in range(prefix)] + list(arrivals)
    clock = SimpleNamespace(mono=0, wall=1_800_000_000_000_000_000)
    result, errors = [], []
    def emit(observer, scheduler=None):
        for i, (counter, arrival) in enumerate(zip(counters, arrivals)):
            clock.mono = arrival
            clock.wall = 1_800_000_000_000_000_000 + arrival + (wall_jump if i else 0)
            observer.on_next(packet(counter, batched))
        observer.on_completed()
    with patch("Morelia.Stream.timing.time.perf_counter_ns", side_effect=lambda: clock.mono), \
         patch("Morelia.Stream.timing.time.time_ns", side_effect=lambda: clock.wall):
        rx.create(emit).pipe(operator or timing.timestamp_with_counters(device)).subscribe(result.append, errors.append)
    if errors:
        raise errors[0]
    return result[prefix:]


class Clock:
    ns = 0
    wall_offset = 0

    def monotonic(self):
        return self.ns / 1_000_000_000

    perf_counter = monotonic

    def perf_counter_ns(self):
        return self.ns

    def time_ns(self):
        return 1_700_000_000_000_000_000 + self.ns + self.wall_offset


class Recorder:
    supports_missing_samples = True

    def __init__(self):
        self.rows = []
        self.closed = False

    def __enter__(self):
        return self

    def flush(self, timestamp, packet):
        self.rows.append((timestamp, packet))

    def __exit__(self, *args):
        self.closed = True


def sample(counter, count=1):
    return SimpleNamespace(packet_counter=counter, sample_count=count)


def run_stream(reads, model=AcquisitionDevice, *, rate=1000, window=2.0,
               present=False, wall_jump_ns=0, sinks=(), collect_events=True):
    """Each read is (elapsed ns since start, packet or exception).

    Stop on the final read, even on error. An absent port plus a read error
    exercises source recovery. No device, background writer or sleep is needed.
    """
    clock = Clock()
    stop = Event()
    device = MagicMock(spec=model)
    device._port = object()
    device.port = "simulated"
    device.sample_rate = rate
    device._source_recovery_window_sec = window
    record = Recorder()
    events = []
    reads = list(reads)
    if not reads:
        raise ValueError("The replay requires at least one read")
    steps = iter(enumerate(reads, 1))

    def read(**kwargs):
        index, (clock.ns, value) = next(steps)
        if index == len(reads):
            stop.set()
        if isinstance(value, Exception):
            clock.wall_offset = wall_jump_ns
            raise value
        return value

    device.read_pod_packet_streaming = read
    with (patch.object(source, "time", clock),
          patch.object(timing, "time", clock),
          patch.object(source, "threading"),
          patch.object(source, "_source_port_is_present", return_value=present)):
        source.get_data(float("inf"), stop, device, [record, *sinks],
                        on_source_error=events.append if collect_events else None)
    failures = [event for event in events if event["state"] == "failed"]
    assert not failures, [(e["exception_type"], e["message"]) for e in failures]
    return record, events


def disconnect_marker():
    """Capture one missing position from a 200 ms outage at 5 Hz."""
    record, _ = run_stream([(0, sample(1)), (200_000_000, TimeoutError())], rate=5)
    assert len(record.rows) == 2
    return record.rows[1][1]
