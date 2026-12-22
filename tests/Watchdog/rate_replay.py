"""Simulated 8401HR input for Watchdog rate tests."""

from Morelia.Devices import Preamp
from Morelia.packet import PrimaryChannelMode, SecondaryChannelMode
from tests.mocks.device.pod_8401HR.MockPodDevice_8401HR import MockPod8401HR


def make_8401hr(rate):
    return MockPod8401HR(
        sample_rate=rate,
        preamp=Preamp.Preamp8406_SE4,
        primary_channel_modes=(PrimaryChannelMode.EEG_EMG,) * 4,
        secondary_channel_modes=(SecondaryChannelMode.DIGITAL,) * 6,
        preamp_gain=(100,) * 4,
        ss_gain=(5,) * 4,
    )


def deliver_samples(stream, rate, count):
    """Advance the test clock one sample at a time, starting after the last packet."""
    sink = stream.monitor._find_health_sink(0)
    start = stream.clock.now
    packet = object()
    for i in range(1, count + 1):
        stream.clock.now = start + i / rate
        sink.flush(round(stream.clock.now * 1e9), packet)
