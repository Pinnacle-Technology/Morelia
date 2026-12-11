"""
Unit tests for the Pod8401HS device.

These tests verify the behavior of the mock 8401HS acquisition device,
including:

- Sample rate configuration.
- Default sample rate behavior.
- Device name.
- Streaming data packet generation.
- Context manager cleanup.
"""

import pytest

from Morelia.Devices import Preamp
from Morelia.packet import PrimaryChannelMode, SecondaryChannelMode
from Morelia.packet.data.data_packet_8401hs import DataPacket8401HS

from tests.mocks.device.pod_8401HS.MockPodDevice_8401HS import MockPod8401HS


@pytest.fixture(scope='function')
def pod():
    # set preamp gain and ss gain for all channels
    preamp_gain = (10, 10, 10, 10)
    ss_gain = (5, 5, 5, 5)

    # set the primary channel modes to EEG/EMG or BIOSENSOR
    primary_channel_modes = (
        PrimaryChannelMode.EEG_EMG,
        PrimaryChannelMode.EEG_EMG,
        PrimaryChannelMode.EEG_EMG,
        PrimaryChannelMode.EEG_EMG,
    )

    # set the secondary channel modes to DIGITAL or ANALOG
    secondary_channel_modes = (
        SecondaryChannelMode.DIGITAL,
        SecondaryChannelMode.DIGITAL,
        SecondaryChannelMode.DIGITAL,
        SecondaryChannelMode.DIGITAL,
        SecondaryChannelMode.DIGITAL,
        SecondaryChannelMode.DIGITAL,
    )

    # create pod
    pod = MockPod8401HS(
        preamp=Preamp.Preamp8406_SE4,
        primary_channel_modes=primary_channel_modes,
        secondary_channel_modes=secondary_channel_modes,
        ss_gain=ss_gain,
        preamp_gain=preamp_gain,
        sample_rate=2_000,
    )

    yield pod
    pod._stop_streaming()


def test_sample_rate_set_and_get_success(pod):
    sample_rates = [
        2_000,
        5_000,
        10_000,
        20_000,
    ]

    for sample_rate in sample_rates:
        pod.sample_rate = sample_rate

        assert pod.sample_rate == sample_rate

        r =  pod.write_read("GET SAMPLE RATE")
        assert r.payload[0] == sample_rate

def test_set_sample_rate_fail_invalid_sample_rate(pod):
    original_sample_rate = pod.sample_rate

    with pytest.raises(ValueError):
        pod.sample_rate = 21_000

    assert pod.sample_rate == original_sample_rate


def test_get_sample_rate_without_initializing():
    # set preamp gain and ss gain for all channels
    preamp_gain = (10, 10, 10, 10)
    ss_gain = (5, 5, 5, 5)

    # set the primary channel modes to EEG/EMG or BIOSENSOR
    primary_channel_modes = (
        PrimaryChannelMode.EEG_EMG,
        PrimaryChannelMode.EEG_EMG,
        PrimaryChannelMode.EEG_EMG,
        PrimaryChannelMode.EEG_EMG,
    )

    # set the secondary channel modes to DIGITAL or ANALOG
    secondary_channel_modes = (
        SecondaryChannelMode.DIGITAL,
        SecondaryChannelMode.DIGITAL,
        SecondaryChannelMode.DIGITAL,
        SecondaryChannelMode.DIGITAL,
        SecondaryChannelMode.DIGITAL,
        SecondaryChannelMode.DIGITAL,
    )

    # create pod
    pod = MockPod8401HS(
        preamp=Preamp.Preamp8406_SE4,
        primary_channel_modes=primary_channel_modes,
        secondary_channel_modes=secondary_channel_modes,
        ss_gain=ss_gain,
        preamp_gain=preamp_gain,
    )

    assert pod.sample_rate == pod._device_default_sample_rate


def test_get_name_success(pod):
    assert pod.device_name == "MOCK_PORT"


def test_streaming_and_cleanup(pod):
    with pod:
        for _ in range(10):
            packet = pod.read_pod_packet_streaming(timeout_sec=1)
            if isinstance(packet, DataPacket8401HS):
                break
        else:
            pytest.fail("No HS data packet received")
        assert isinstance(packet.ch0, float)
    assert pod._stream_thread is None


def test_hs_calibration_and_channel_order(pod):
    from tests.mocks.packet.data.MockDataPacket8401HS import MockDataPacket8401HS
    pod._mock_highpass[:] = [0, 1, 2, 3]
    offsets = (32000, 32100, 32200, 32300)
    for ch, offset in enumerate(offsets):
        pod._mock_offsets[ch][ch] = offset
    with pod:
        raw = MockDataPacket8401HS(
            ch0=32001, ch1=32102, ch2=32203, ch3=32304,
            command_number=pod._mock_binary_cmd,
        ).to_bytes()
        packet = pod._stream_packet_factory(raw)
        expected = [delta * (4.096 / 65536) / (10 * gain * 4.984)
                    for delta, gain in zip((1, 2, 3, 4),
                        (10.090909e-6, 10.090909e-6, 10.090909e-6, 1.577287e-6))]
        assert (packet.ch0, packet.ch1, packet.ch2, packet.ch3) == pytest.approx(expected)


def test_hs_ss_config(pod):
    pod.set_ss_config(0, {"Gain": 1, "High-pass": 0.0})
    assert pod.ss_config_0 == {"Gain": 1, "High-pass": 0.0}
    with pytest.raises(ValueError):
        pod.set_ss_config(0, {"Gain": 5, "High-pass": 0.0})


def test_hs_ttl_config(pod):
    pod.ttl_config = {"output": {"TTL1": 1, "EXT0": 1}}
    assert pod._mock_ttl_config == 0x81
    assert pod.ttl_config["output"]["TTL1"] == 1
    assert pod.ttl_config["output"]["EXT0"] == 1


@pytest.mark.parametrize("command,length", [(187, 18), (179, 24)])
def test_hs_packet_formats(pod, command, length):
    from tests.mocks.packet.data.MockDataPacket8401HS import MockDataPacket8401HS
    from Morelia.signal import DigitalSignal
    raw = MockDataPacket8401HS(command_number=command, ch0=32768,
                               packet_number=3, status=0x81, ext0=42).to_bytes()
    assert len(raw) == length
    packet = pod._stream_packet_factory(raw)
    assert packet.command_number == command
    assert packet.packet_counter == 3
    assert packet.ch0 == 0
    assert packet.ext0 == DigitalSignal.HIGH
    assert packet.ttl1 == DigitalSignal.HIGH
    pod._secondary_channel_modes = (SecondaryChannelMode.ANALOG,) * 6
    packet = pod._stream_packet_factory(raw)
    if command == 187:
        with pytest.raises(ValueError):
            _ = packet.ext0
    else:
        assert packet.ext0 == pytest.approx(42 * 3.3 / 4096 * 1e6)
    with pytest.raises(ValueError):
        pod._stream_packet_factory(raw[:-1])
