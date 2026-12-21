"""Exercise HS framing through the real stream reader, including calibration."""

from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from Morelia.Devices import Pod8401HS
from Morelia.Devices.SerialPorts.D2XXComm import D2XXPortIO
from Morelia.Devices.SerialPorts.SerialComm import PortIO
from Morelia.Stream.source import _stream_from_pod_device
from Morelia.packet import ControlPacket, PrimaryChannelMode, SecondaryChannelMode
from Morelia.packet.data.data_packet_8401hs import DataPacket8401HS
from tests.mocks.packet.MockControlPacket import MockControlPacket
from tests.mocks.packet.data.MockDataPacket8401HS import MockDataPacket8401HS


class Driver:
    def __init__(self, data):
        self.data = bytearray(data)
        self.requests = []
        self.is_open = True
        self.timeout = None

    def getQueueStatus(self):
        return len(self.data)

    in_waiting = property(getQueueStatus)

    def close(self):
        self.is_open = False

    def read(self, size):
        self.requests.append(size)
        chunk = bytes(self.data[:size])
        del self.data[:size]
        return chunk


def device(data, d2xx=True):
    driver = Driver(data)
    if d2xx:
        port = D2XXPortIO.__new__(D2XXPortIO)
        port._use_ftd2xx = True
        port._cached_timeouts = None
        port._ftd2xx_handle = driver
    else:
        port = PortIO.__new__(PortIO)
        port._serial_inst = driver
    pod = Pod8401HS.__new__(Pod8401HS)
    pod._port = port
    pod._commands = Mock()
    pod._commands.does_command_exist.side_effect = lambda cmd: cmd == 6
    pod._control_packet_factory = lambda raw: ControlPacket(lambda *_: (), raw)
    pod._preamp_gain = (10,) * 4
    pod._ss_gain = (5,) * 4
    pod._high_pass = dict.fromkeys(range(4), 0)
    pod._adc_offsets = [[32768] * 4 for _ in range(4)]
    pod._channel_invert = (False,) * 4
    pod._primary_channel_modes = (PrimaryChannelMode.EEG_EMG,) * 4
    pod._secondary_channel_modes = (SecondaryChannelMode.DIGITAL,) * 6
    pod._stream_packet_factory = pod._make_stream_packet
    return pod, driver


def frame(cmd, counter=7):
    return MockDataPacket8401HS(command_number=cmd, packet_number=counter, seed=1,
                                ch0=32769, ch1=0x0203, ch2=0x0302, status=3).to_bytes()


@pytest.mark.parametrize("d2xx", [False, True])
def test_mixed_binary_and_control_packets_in_bulk_reads(d2xx):
    ack = MockControlPacket(6).to_bytes()
    frames = [frame(0xBB if i % 2 else 0xB3, i) for i in range(500)]
    data = ack + b"".join(frames[:200]) + ack + b"".join(frames[200:])
    pod, driver = device(data, d2xx)
    for group in (frames[:200], frames[200:]):
        assert pod.read_pod_packet_streaming().raw_packet == ack
        for raw in group:
            packet = pod.read_pod_packet_streaming()
            assert isinstance(packet, DataPacket8401HS)
            assert packet.raw_packet == raw
            assert packet.packet_counter == raw[5]
            assert packet.ch0 == pytest.approx((4.096 / 65536) / (10 * 10.090909e-6 * 4.984))
    assert driver.requests == [4096, 4096, len(data) - 8192]
    assert (pod.stream_reads, pod.stream_bytes, pod.stream_discarded_bytes) == (3, len(data), 0)


@pytest.mark.parametrize("raw", [frame(0xBB), frame(0xB3), MockControlPacket(6).to_bytes()])
def test_partial_frame_survives_timeout_at_every_split(raw):
    for split in range(1, len(raw)):
        pod, driver = device(raw[:split])
        with pytest.raises(TimeoutError):
            pod.read_pod_packet_streaming()
        driver.data.extend(raw[split:])
        assert pod.read_pod_packet_streaming().raw_packet == raw
        assert (pod.stream_reads, pod.stream_bytes, pod.stream_discarded_bytes) == (3, len(raw), 0)


def test_reconnect_drops_partial_hs_frame_before_new_stream():
    pod, driver = device(frame(0xBB)[:9])
    with pytest.raises(TimeoutError):
        pod.read_pod_packet_streaming()
    pod.write_read = Mock(return_value=SimpleNamespace(payload=(2000,)))
    pod._prepare_stream_reconnect(2000)
    fresh = frame(0xB3)
    driver.data.extend(fresh)
    assert pod.read_pod_packet_streaming().raw_packet == fresh
    assert pod.stream_discarded_bytes == 0


@pytest.mark.parametrize("tail,error", [(b"ZZ\x03", "checksum"), (b"00\x04", "terminator")])
def test_damaged_packet_retains_following_frame(tail, error):
    bad = frame(0xBB)[:-3] + tail
    good = frame(0xB3)
    pod, _ = device(b"junk" + bad + good)
    with pytest.raises(ValueError, match=error):
        pod.read_pod_packet_streaming()
    assert pod.read_pod_packet_streaming().raw_packet == good
    assert pod.stream_discarded_bytes == len(bad) + 4
    assert pod.stream_reads == 1


def test_short_control_reply_on_exact_read_port():
    ack = MockControlPacket(6).to_bytes()
    pod, driver = device(ack)
    pod._port = SimpleNamespace(read=lambda n, timeout: driver.read(n))
    assert pod.read_pod_packet_streaming().raw_packet == ack
    assert sum(driver.requests) == len(ack)


def test_single_deadline_across_partial_reads(monkeypatch):
    pod, driver = device(frame(0xBB))
    pod._port = SimpleNamespace(read_partial=lambda n, timeout: driver.read(1))
    clock = iter((0, 0.05, 0.15, 0.25))
    monkeypatch.setattr("Morelia.Devices._buffered_8401.time.perf_counter", lambda: next(clock))
    with pytest.raises(TimeoutError, match="Incomplete"):
        pod.read_pod_packet_streaming(timeout_sec=0.2)
    assert pod.stream_reads == 2
    assert pod._stream_receive_buffer == frame(0xBB)[:2]


def test_unknown_control_command_does_not_consume_following_data():
    bad = MockControlPacket(1234).to_bytes()
    good = frame(0xBB)
    pod, _ = device(bad + good)
    with pytest.raises(ValueError, match="Unknown HS command"):
        pod.read_pod_packet_streaming()
    assert pod.read_pod_packet_streaming().raw_packet == good
    assert pod.stream_discarded_bytes == len(bad)


def test_restart_resets_fragment_and_logs_new_stream_only(caplog):
    pod, driver = device(frame(0xBB)[:9])
    with pytest.raises(TimeoutError):
        pod.read_pod_packet_streaming()
    raw = frame(0xB3)
    driver.data.extend(b"junk" + raw)
    pod.write_packet = Mock()
    pod.read_pod_packet = Mock(side_effect=TimeoutError)
    pod.refresh_adc_offsets = Mock()
    pod.write_read = Mock(return_value=SimpleNamespace(payload=(0,)))
    pod.get_second_stage_gain = Mock(return_value=5)
    pod.close_port = Mock()
    stop = Event()
    observer = Mock()
    observer.on_next.side_effect = lambda packet: stop.set()
    caplog.set_level("DEBUG", logger="Morelia.Stream.source")
    _stream_from_pod_device(pod, 1, stop)(observer, None)
    pod.refresh_adc_offsets.assert_called_once()
    assert observer.on_next.call_args.args[0].raw_packet == raw
    assert "reads=1 bytes=28 discarded_bytes=4 last_rx_queue_bytes=28" in caplog.text
