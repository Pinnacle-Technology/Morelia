"""Opt-in tests on an idle, dedicated USB pod. See README.md for the procedure."""

from dataclasses import replace
from importlib import import_module
from threading import Event
from time import perf_counter
from unittest.mock import patch

import pytest

from Morelia.Devices import Pod8206, Pod8206HR, Pod8274D, Pod8401HR
from Morelia.Devices.SerialPorts import PortIO
from Morelia.Stream import source
from Morelia.Stream.timing import MissingDataPacket, MissingReason
from tests.Stream.rate_recovery import PROFILES, trace_reopens


HIGH_RATE_PROFILES = {
    p.name: tuple(replace(p, rate=hz) for hz in (10_000, 20_000))
    for p in PROFILES if p.name in ("8401HR", "8401HS")
}


def build_device(profile, config):
    port = config.getoption("--morelia-port")
    if not port:
        pytest.fail("Select a dedicated idle pod with --morelia-port")
    direct = port.startswith("d2xx:")
    if direct:
        port = port.removeprefix("d2xx:")
        if not port or port.isdigit() or profile.model is Pod8274D:
            pytest.fail("D2XX requires a stable serial number and a supported wired device")
    elif PortIO.is_port_in_use(port):
        pytest.fail(f"Port {port} is unavailable or already in use")
    baud = config.getoption("--morelia-baud")
    if profile.model is Pod8274D:
        name = config.getoption("--morelia-transmitter")
        if not name:
            pytest.fail("8274D requires --morelia-transmitter with the advertised name")
        return Pod8274D(port, baudrate=baud or 921600, transmitter_name=name)
    if profile.model in (Pod8206, Pod8206HR):
        return profile.model(port, preamp_gain=100, baudrate=baud or 9600, use_d2xx=direct)
    if profile.model is Pod8401HR:
        example = import_module("examples.device_examples.8401HR_scripts.8401_plot_and_save_stream")
        return example._build_default_8401_pod(port, direct, baud or 115200)
    example = import_module("examples.device_examples.8401HS_scripts.8401_HS_pvfs_stream")
    return example._build_pod(port, baud or 9600, direct)


def idle_rate(device):
    """Read hardware even if the driver has cached the previous experiment rate."""
    if isinstance(device, Pod8206):
        # Show what STATUS actually returned even if driver validation rejects it.
        return device.write_read("STATUS").payload[10]
    if isinstance(device, Pod8274D):
        device._sample_rate = None
        return device.sample_rate
    return device.write_read("GET SAMPLE RATE").payload[0]


def pytest_generate_tests(metafunc):
    if "bench" not in metafunc.fixturenames:
        return
    sweep = metafunc.config.getoption("--morelia-rate-sweep")
    if sweep:
        model = metafunc.config.getoption("--morelia-bench")
        if model not in HIGH_RATE_PROFILES:
            raise pytest.UsageError("--morelia-rate-sweep requires --morelia-bench 8401HR or 8401HS")
        if metafunc.config.getoption("--morelia-expected-hz") is not None:
            raise pytest.UsageError("Choose a rate sweep or a preconfigured rate, not both")
        profiles = HIGH_RATE_PROFILES[model]
    else:
        profiles = PROFILES
    metafunc.parametrize("bench", profiles, indirect=True, scope="module",
                         ids=lambda p: f"{p.name}-{p.rate}Hz" if sweep else p.name)


def set_idle_rate(device, hz):
    if device.port_inst is None:
        device.open_port()
    device.sample_rate = hz
    actual = idle_rate(device)
    print(f"Requested {hz} Hz, hardware reports {actual} Hz", flush=True)
    assert actual == hz, "Device did not accept the requested rate"


@pytest.fixture(scope="module")
def bench(request):
    profile = request.param
    if request.config.getoption("--morelia-bench") != profile.name:
        pytest.skip("Physical USB test requires an explicit --morelia-bench selection")
    expected = request.config.getoption("--morelia-expected-hz")
    if expected is None:
        expected = profile.rate
    if expected <= 0:
        pytest.fail("Expected sample rate must be positive")
    device = build_device(profile, request.config)
    try:
        if device.port_inst is None:
            if not device._use_d2xx:
                pytest.fail("Cannot run a bench test through another process's command queue")
            device.open_port()
        if isinstance(device, Pod8274D):
            assert device._is_hr == profile.hr_transmitter, "Wrong 8274D transmitter profile"
        if not request.config.getoption("--morelia-rate-sweep"):
            yield profile, device, expected
            return

        assert device.pod_type == profile.model.__name__, "Wrong pod for the selected bench"
        original = idle_rate(device)
        assert 0 < original <= device.max_sample_rate
        print(f"{profile.name} original rate {original} Hz", flush=True)
        try:
            set_idle_rate(device, expected)
            yield profile, device, expected
        finally:
            print(f"Restoring {original} Hz", flush=True)
            set_idle_rate(device, original)
    finally:
        device.cleanup()


def test_idle_device_reports_expected_rate(bench):
    profile, device, expected = bench
    actual = idle_rate(device)
    print(f"{profile.name} idle hardware reports {actual} Hz", flush=True)
    assert actual == expected


class Throughput:
    """Measure real samples per host second, excluding gaps and USB warmup."""

    supports_missing_samples = True

    def __init__(self, device, stop):
        self.device = device
        self.stop = stop
        self.rates = []
        self.missing = 0
        self.first_period = None
        self.last_timestamp = None
        self.warmup = self.start = None
        self.count = 0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def flush(self, timestamp, packet):
        if self.last_timestamp is not None:
            assert timestamp > self.last_timestamp, "Non-increasing timestamp"
        self.last_timestamp = timestamp
        if isinstance(packet, MissingDataPacket):
            if packet.reason == MissingReason.DEVICE_DISCONNECT:
                assert self.rates, "Device disconnected before baseline measurement finished"
                assert self.warmup is None, "Unexpected second disconnect"
                if not self.missing:
                    print("Disconnect detected. Reconnect the same pod within 30 s.", flush=True)
                self.missing += packet.sample_count
            return
        if self.rates and not self.missing:
            return  # Waiting for the operator to disconnect the device.
        now = perf_counter()
        if self.warmup is None:
            self.warmup = now
            if self.missing:
                self.first_period = getattr(packet, "sample_period_ns", None)
                print("Samples resumed. Measuring recovered throughput.", flush=True)
        if now - self.warmup < 1:
            return
        if self.start is None:
            self.start = now
            return
        self.count += getattr(packet, "sample_count", self.device.SAMPLES_PER_PACKET)
        elapsed = now - self.start
        if elapsed >= 5:
            self.rates.append(self.count / elapsed)
            print(f"Measured {self.rates[-1]:.1f} real samples/s", flush=True)
            self.warmup = self.start = None
            self.count = 0
            if len(self.rates) == 1:
                print("Power-cycle the USB pod now. Leave it unplugged for 5 s, then reconnect.",
                      flush=True)
            else:
                self.stop.set()


def test_usb_power_cycle_preserves_rate(bench, pytestconfig):
    profile, device, expected = bench
    assert idle_rate(device) == expected, "Set the requested rate while idle before the test"
    device._sample_rate = None
    assert device.sample_rate == expected
    device._source_recovery_window_sec = 30
    stop = Event()
    sink = Throughput(device, stop)
    events = []
    print(f"Recording {expected} Hz baseline. Wait for the power-cycle prompt.", flush=True)
    # This test owns the port directly. Suppress the unrelated daemon that
    # would poll the write queue after pytest has released the device.
    # Allow time to coordinate the manual unplug without extending the outage budget.
    duration = 300 if pytestconfig.getoption("--morelia-rate-sweep") else 90
    with trace_reopens(device, profile) as trace, patch.object(source, "threading"):
        source.get_data(duration, stop, device, [sink], on_source_error=events.append)
    states = [e["state"] for e in events]
    print(f"{states=} {trace=} missing={sink.missing} rates={sink.rates}", flush=True)
    assert not {"failed", "recovery_window_expired"}.intersection(states), events[-1:]
    assert sink.missing and trace.opens, "No confirmed port loss and reopen"
    assert "recovered" in states and len(sink.rates) == 2
    # get_data closes the port after STREAM 0. Query only once stopped.
    if device.port_inst is None:
        device.open_port()
    actual = idle_rate(device)
    baseline, recovered = sink.rates
    print(f"{profile.name} target={expected} Hz, baseline={baseline:.1f} Hz, "
          f"recovered={recovered:.1f} Hz ({(recovered / baseline - 1):+.2%}), "
          f"hardware={actual} Hz, first period={sink.first_period} ns", flush=True)
    # Check both windows against the target and against each other. Comparing
    # only with the target could hide nearly 6% drift across the disconnect.
    assert baseline == pytest.approx(expected, rel=0.03), "Baseline missed the target rate"
    assert recovered == pytest.approx(expected, rel=0.03), "Recovered throughput missed the target"
    assert recovered == pytest.approx(baseline, rel=0.03), "Throughput changed after recovery"
    assert actual == expected, "Hardware rate changed after recovery"
    if profile.model is not Pod8206:
        assert sink.first_period == round(1_000_000_000 / expected)
    assert trace.restarts == [expected], "Expected fresh rate reply before STREAM 1"
    assert not trace.late_commands
