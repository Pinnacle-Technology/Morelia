"""Hardware-free coverage of the FTDI queue and 8401HR stream framing."""

from unittest.mock import Mock

import pytest

from Morelia.Devices import Pod8401HR
from Morelia.Devices.SerialPorts.D2XXComm import D2XXPortIO
from Morelia.packet import ControlPacket
from tests.mocks.packet.MockControlPacket import MockControlPacket
from tests.mocks.packet.data.MockDataPacket8401HR import MockDataPacket8401HR


class Ftdi:
    def __init__(self, data):
        self.data = bytearray(data)
        self.requests = []

    def getQueueStatus(self):
        return len(self.data)

    def read(self, count):
        self.requests.append(count)
        result = bytes(self.data[:count])
        del self.data[:count]
        return result


def device(data):
    port = D2XXPortIO.__new__(D2XXPortIO)
    port._use_ftd2xx = True
    port._cached_timeouts = None
    port._ftd2xx_handle = Ftdi(data)
    pod = Pod8401HR.__new__(Pod8401HR)
    pod._port = port
    pod._stream_packet_factory = bytes
    pod._control_packet_factory = lambda raw: ControlPacket(lambda *_: (), raw)
    return pod, port._ftd2xx_handle


def frame(counter):
    return MockDataPacket8401HR(packet_number=counter % 256, status=3,
                                ch0=0x0203, ch1=0x0302, seed=1).to_bytes()


def test_bulk_read_keeps_control_packets_and_binary_payloads_separate():
    ack = MockControlPacket(6).to_bytes()
    frames = [frame(i) for i in range(500)]
    pod, driver = device(ack + b"".join(frames[:130]) + ack + b"".join(frames[130:]))
    for group in (frames[:130], frames[130:]):
        assert pod.read_pod_packet_streaming().raw_packet == ack
        for raw in group:
            assert pod.read_pod_packet_streaming() == raw
    assert len(driver.requests) == 4
    assert max(driver.requests) == 4096
    assert pod.stream_reads == 4
    assert pod.stream_bytes == 500 * 31 + 2 * len(ack)
    assert pod.stream_discarded_bytes == 0


def test_partial_frames_survive_timeouts_at_every_split():
    raw = frame(7)
    for split in range(1, len(raw)):
        pod, driver = device(raw[:split])
        with pytest.raises(TimeoutError):
            pod.read_pod_packet_streaming()
        assert driver.requests == [split, 1]
        driver.data.extend(raw[split:])
        assert pod.read_pod_packet_streaming() == raw


def test_empty_queue_waits_for_one_byte_then_drains_available_bytes():
    pod, driver = device(frame(1))
    driver.getQueueStatus = Mock(side_effect=[0, 30])
    assert pod.read_pod_packet_streaming() == frame(1)
    assert driver.requests == [1, 30]


def test_bad_frame_recovers_and_retains_next_packet():
    bad = frame(19)[:-3] + b"ZZ\x03"
    pod, _ = device(b"junk" + bad + frame(20))
    with pytest.raises(ValueError, match="checksum"):
        pod.read_pod_packet_streaming()
    assert pod.read_pod_packet_streaming() == frame(20)
    assert pod.stream_discarded_bytes == 4 + len(bad)


def test_restart_discards_previous_fragment():
    pod, driver = device(frame(1)[:10])
    with pytest.raises(TimeoutError):
        pod.read_pod_packet_streaming()
    driver.data.extend(frame(2))
    pod.write_packet = Mock()
    pod.__enter__()
    assert pod.read_pod_packet_streaming() == frame(2)
