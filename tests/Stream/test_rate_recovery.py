"""Offline recovery through get_data with the real model-specific rate properties."""

from collections import deque
from dataclasses import replace
from queue import Queue
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from Morelia.Devices import Pod8206, Pod8206HR, Pod8274D
from Morelia.packet import ControlPacket
from Morelia.Stream import source, timing
from Morelia.Stream.timing import MissingDataPacket
from tests.Stream.missing_data_replay import Clock, Recorder, run_stream, sample
from tests.Stream.rate_recovery import PROFILES, trace_reopens


SECOND = 1_000_000_000
profiles = pytest.mark.parametrize("profile", PROFILES, ids=lambda p: p.name)
timing_only = tuple(replace(p, name=f"{p.name}-synthetic-20k", rate=20_000)
                    for p in PROFILES if p.model in (Pod8206, Pod8206HR))


@pytest.mark.parametrize("profile", PROFILES + timing_only, ids=lambda p: p.name)
def test_one_second_gap_and_resumed_batch_spacing(profile):
    """Exercise the timing layer independently of firmware rate validation."""
    count = profile.batch
    batch_ns = round(SECOND * count / profile.rate)
    reads = [(0, sample(42, count)), (SECOND, TimeoutError()),
             (SECOND + batch_ns, sample(0, count)),
             (SECOND + 2 * batch_ns, sample(1, count))]
    record, events = run_stream(reads, profile.model, rate=profile.rate)
    gaps = record.rows[1:-2]
    assert all(isinstance(p, MissingDataPacket) for _, p in gaps)
    assert sum(p.sample_count for _, p in gaps) == profile.rate
    assert [p.packet_counter for _, p in record.rows[-2:]] == [0, 1]
    # A counter device rounds the period before multiplying by the batch size.
    assert abs(record.rows[-1][0] - record.rows[-2][0] - batch_ns) <= count / 2
    assert sum(e["state"] == "recovered" for e in events) == 1


def simulated_device(profile, fault, clock, stop):
    """Emulate firmware separately from the driver cache. No serial port or thread."""
    class SimulatedPod(profile.model):
        def __init__(self):
            self._port = object()
            self._port_value = self._device_name = "simulated"
            self._source_recovery_window_sec = 0.25
            self._is_hr = profile.hr_transmitter
            self._transmitter_name = None
            self._max_sample_rate = profile.rate
            self._sample_rate = profile.rate if profile.model is Pod8274D else (profile.rate,)
            self.hardware_hz = profile.rate
            self.replies = deque()
            self.starts = []
            self.set_attempted = False
            self.waiting_reads = 0

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def obtain_read_queue(self):
            return Queue()

        def close_port(self):
            self._port = None

        def open_port(self):
            self._port = object()
            self.hardware_hz = profile.rate if fault == "retained" else profile.reset_rate
            self.replies.clear()

        def flush_port(self):
            self.replies.clear()

        def write_packet(self, cmd, payload=None, **kwargs):
            if cmd == "STREAM":
                if payload == 1:
                    self.starts.append(self.hardware_hz)
                return
            if cmd in ("STATUS", "GET SAMPLE RATE"):
                if fault == "read_timeout" or (fault == "verify_timeout" and self.set_attempted):
                    return
                if fault == "slow_query":
                    clock.ns += SECOND
                if cmd == "STATUS" and profile.model is Pod8206:
                    self.replies.append((5, (0,) * 6 + (100, 1, 100, 1, self.hardware_hz)))
                elif profile.model is Pod8274D:
                    code = (self.hardware_hz // 8 if self._is_hr
                            else (1024, 512, 256, 128).index(self.hardware_hz))
                    self.replies.extend([(208, (0,)), (209, (code,))])
                elif profile.model is not Pod8206:
                    self.replies.append((100, (self.hardware_hz,)))
            elif cmd in ("SET CONFIG", "SET SAMPLE RATE"):
                self.set_attempted = True
                if profile.model is Pod8274D:
                    requested = payload * 8 if self._is_hr else (1024, 512, 256, 128)[payload]
                    self.replies.append((211, (0,)))
                else:
                    if profile.model is Pod8206:
                        assert payload[:4] == (100, 1, 100, 1)
                    requested = payload[-1]
                    self.replies.append((101, ()))
                if fault != "ignored_set":
                    self.hardware_hz = requested
            else:
                pytest.fail(f"Unhandled command {cmd!r}")

        def write_read(self, cmd, payload=None, **kwargs):
            self.write_packet(cmd, payload)
            return self.read_pod_packet()

        def read_pod_packet(self, *args, **kwargs):
            if not self.replies:
                raise TimeoutError("no rate reply")
            number, payload = self.replies.popleft()
            return SimpleNamespace(command_number=number, payload=payload)

        def read_pod_packet_streaming(self, **kwargs):
            if clock.ns == SECOND:
                clock.ns += 1_000_000
                return sample(10, profile.batch)
            if self.starts:
                if fault == "ack_only":
                    clock.ns += 100_000_000
                    ack = Mock(spec=ControlPacket)
                    ack._raw_packet = b"ack"
                    return ack
                if fault == "delayed" and self.waiting_reads < 2:
                    self.waiting_reads += 1
                    if self.waiting_reads == 1:
                        ack = Mock(spec=ControlPacket)
                        ack._raw_packet = b"ack"
                        return ack
                    clock.ns += 600_000_000
                    raise TimeoutError("first data delayed after ACK")
                clock.ns += round(SECOND * profile.batch / self.hardware_hz)
                stop.set()
                return sample(0, profile.batch)
            clock.ns += 10_000_000
            raise TimeoutError("no data")

    return SimulatedPod()


def replay_reopen(profile, fault):
    clock, stop, record, events = Clock(), Event(), Recorder(), []
    clock.ns = SECOND
    device = simulated_device(profile, fault, clock, stop)
    if fault == "delayed":
        device._source_recovery_window_sec = 2
    # Port disappears on the first failed read and returns on the next poll.
    with (patch.object(source, "time", clock),
          patch.object(timing, "time", clock),
          patch.object(source, "threading"),
          patch.object(source, "_source_port_is_present",
                       lambda *_: clock.ns >= SECOND + 20_000_000),
          trace_reopens(device, profile) as trace):
        source.get_data(1, stop, device, [record], on_source_error=events.append)
    assert trace.opens and not trace.late_commands
    return trace, device.starts, [e["state"] for e in events], record.rows


@profiles
def test_replay_distinguishes_cached_rate_from_fresh_readback(profile):
    device = simulated_device(profile, "reset", Clock(), Event())
    with trace_reopens(device, profile) as trace:
        device.open_port()
        assert device.sample_rate == profile.rate
        assert trace.verified_hz is None
        device._sample_rate = None
        assert device.sample_rate == trace.verified_hz == profile.reset_rate
        device.sample_rate = profile.rate
        assert trace.verified_hz is None
        device._sample_rate = None
        assert device.sample_rate == profile.rate
        device.write_packet("STREAM", 1)
        assert trace.restarts == [profile.rate]


@profiles
@pytest.mark.parametrize("fault", ["retained", "reset"])
def test_restart_requires_fresh_rate_readback(profile, fault):
    trace, starts, states, rows = replay_reopen(profile, fault)
    assert (starts, trace.restarts) == ([profile.rate], [profile.rate]), (
        f"hardware Hz={starts}, verified Hz={trace.restarts}, states={states}")
    if fault == "retained":
        assert trace.commands == ["get", "start"]
    else:
        # The legacy SET CONFIG setter may re-read gains and filters first.
        assert trace.commands[0] == "get"
        assert trace.commands[-3:] == ["set", "get", "start"]
    assert states.count("recovered") == 1
    assert rows[-1][1].packet_counter == 0
    if profile.model is not Pod8206:
        assert rows[-1][1].sample_period_ns == round(SECOND / profile.rate)


@profiles
@pytest.mark.parametrize("fault", ["ignored_set", "read_timeout", "verify_timeout"])
def test_unverified_rate_cannot_restart_or_report_recovered(profile, fault):
    trace, starts, states, rows = replay_reopen(profile, fault)
    assert not starts, f"hardware Hz={starts}, verified Hz={trace.restarts}, states={states}"
    assert trace.queries > 0
    assert "recovered" not in states
    assert states[-1] in ("failed", "recovery_window_expired")
    assert [p.packet_counter for _, p in rows if not isinstance(p, MissingDataPacket)] == [10]


@profiles
def test_ack_and_timeout_wait_for_data_without_another_restart(profile):
    trace, starts, states, rows = replay_reopen(profile, "delayed")
    assert trace.opens == 1
    assert starts == [profile.rate]
    assert states.count("recovered") == 1
    assert rows[-1][1].packet_counter == 0


@profiles
@pytest.mark.parametrize("fault", ["ack_only", "slow_query"])
def test_recovery_deadline_includes_control_replies_and_rate_verification(profile, fault):
    trace, starts, states, rows = replay_reopen(profile, fault)
    assert trace.opens == 1
    assert starts == ([profile.rate] if fault == "ack_only" else [])
    assert states[-1] == "recovery_window_expired"
    assert "recovered" not in states
    assert sum(p.sample_count for _, p in rows if isinstance(p, MissingDataPacket)) == profile.rate // 4


@pytest.mark.parametrize("profile", [p for p in PROFILES if p.model is Pod8274D], ids=lambda p: p.name)
def test_8274_receiver_reconnects_its_transmitter_before_rate_query(profile):
    device = simulated_device(profile, "retained", Clock(), Event())
    device._transmitter_name = "paired-device"
    device._scan_timeout_sec = 5
    with trace_reopens(device, profile) as trace:
        device.open_port()

        def connect(transmitter_name, timeout_sec):
            assert transmitter_name == "paired-device" and timeout_sec == 5
            assert trace.commands == []
            # connect_to_device would otherwise write the cached rate blindly.
            assert device._sample_rate is None

        device.connect_to_device = Mock(side_effect=connect)
        device._prepare_stream_reconnect(profile.rate)
        device.connect_to_device.assert_called_once()
        assert trace.commands == ["get"]


def test_8274_rejects_unrelated_reply_even_if_payload_matches_rate_index():
    profile = next(p for p in PROFILES if p.name == "8274D")
    device = simulated_device(profile, "retained", Clock(), Event())
    device.read_pod_packet = Mock(side_effect=[
        SimpleNamespace(command_number=208, payload=(0,)),
        SimpleNamespace(command_number=211, payload=(0,)),
    ])
    with pytest.raises(RuntimeError, match="sample rate response"):
        device._prepare_stream_reconnect(profile.rate)
    assert not device.set_attempted
