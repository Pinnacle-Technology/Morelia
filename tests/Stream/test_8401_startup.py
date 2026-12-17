"""8401HR and HS streaming tests without a USB device or a Qt event loop."""

from importlib import import_module
import math
from queue import Queue
from threading import Event
from unittest.mock import Mock, patch

import pytest
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile

from Morelia.Stream import source
from Morelia.Stream.sink import PlotSink, PvfsSink
from Morelia.Stream.timing import MissingDataPacket
from tests.mocks.device.pod_8401HR.MockPodDevice_8401HR import MockPod8401HR
from tests.mocks.device.pod_8401HS.MockPodDevice_8401HS import MockPod8401HS
from tests.mocks.packet.data.MockDataPacket8401HS import MockDataPacket8401HS


example = import_module("examples.device_examples.8401HR_scripts.8401_plot_and_save_stream")
hs = import_module("examples.device_examples.8401HS_scripts.8401_HS_pvfs_stream")
sampling = import_module("examples.device_examples.stream_8401")


@pytest.fixture
def hs_pod(monkeypatch):
    monkeypatch.setattr(hs, "Pod8401HS", MockPod8401HS)
    return hs._build_pod("mock", 9600, False)


@pytest.fixture(params=["HR", "HS"])
def pod(request, monkeypatch):
    if request.param == "HS":
        return request.getfixturevalue("hs_pod")
    monkeypatch.setattr(example, "Pod8401HR", MockPod8401HR)
    return example._build_default_8401_pod("mock", True, 115200)


@pytest.mark.parametrize("deferred", [True, False])
def test_worker_has_port_before_sinks_request_rate(pod, deferred, caplog):
    port = pod._port
    if deferred:
        pod._port = None
    pod.open_port = Mock(side_effect=lambda: setattr(pod, "_port", port))
    caplog.set_level("DEBUG", logger="Morelia")
    sinks = [(PlotSink, {"queue": Queue()}), (PvfsSink, {"file_path": "unused.pvfs"})]
    with patch.object(source.signal, "signal"), patch.object(source, "get_data") as collect:
        source.get_data_wrapper(60, Event(), lambda: pod, {}, sinks)
    assert pod.open_port.call_count == int(deferred)
    assert collect.call_args.args[2] is pod
    assert pod._sample_rate == (2000,)
    assert "GET SAMPLE RATE via MockPort" in caplog.text
    assert "response command=100 expected=100" in caplog.text


def test_worker_closes_port_if_rate_query_fails(pod):
    pod.write_read = Mock(side_effect=TimeoutError("GET SAMPLE RATE"))
    with patch.object(source.signal, "signal"), pytest.raises(TimeoutError, match="GET SAMPLE RATE"):
        source.get_data_wrapper(60, Event(), lambda: pod, {}, [(PlotSink, {"queue": Queue()})])
    assert pod._port is None


@pytest.mark.parametrize("output", [1, 10, 25, 125, 250, 500, 1000])
def test_oversampling_rates_and_plot_timestamps(pod, output, capsys):
    pod.write_read = Mock(wraps=pod.write_read)
    rates = sampling.configure_sample_rate(pod, output, use_d2xx=True)
    pod.write_read.assert_any_call("SET SAMPLE RATE", (2000,), timeout_sec=5)
    assert rates == (2000, output)
    assert f"produce {output} sps" in capsys.readouterr().out
    factor = 2000 // output
    queue = Queue()
    sink, = sampling.output_sinks(pod, rates, queue)
    # Rebuild from DataFlow's serialized arguments.
    with type(sink)(pod=pod, **sink.get_dict()) as worker:
        for i in range(2 * factor + 1):
            worker.flush(i * 500_000, sampling.AnalogSample(i, 2 * i, -i, 1))
        assert pod.sample_rate == 2000
    assert queue.get_nowait()[2] == output
    rows = []
    while (msg := queue.get_nowait())[0] == "data":
        assert msg[2] == output
        rows.extend(msg[4])
    assert len(rows) == 2  # Discard the incomplete final group.
    for group, (timestamp, values) in enumerate(rows):
        mean = group * factor + (factor - 1) / 2
        assert timestamp == ((group + 1) * factor - 1) * 500_000
        assert values == (mean, 2 * mean, -mean, 1)


@pytest.mark.parametrize("rate", [2000, 5000, 10000, 20000])
def test_native_rates_bypass_averaging(pod, rate):
    rates = sampling.configure_sample_rate(pod, rate, use_d2xx=True)
    assert rates == (rate, rate)
    plot, pvfs = sampling.output_sinks(pod, rates, Queue(), "unused.pvfs")
    assert isinstance(plot, PlotSink) and isinstance(pvfs, PvfsSink)


def test_unexpected_rate_is_not_silently_rounded(pod):
    pod.write_read = Mock(side_effect=[None, Mock(payload=(1500,))])
    with pytest.raises(ValueError, match="Cannot average"):
        sampling.configure_sample_rate(pod, 1000, use_d2xx=True)


def test_averaging_preserves_sirenia_gap_phase(pod):
    queue = Queue()
    sink, = sampling.output_sinks(pod, sampling.SampleRates(2000, 1000), queue)
    real = sampling.AnalogSample(8, 8, 8, 8)
    gap = MissingDataPacket(1, 1, False)
    with sink:
        for i, packet in enumerate([real, gap, gap, real, real, real]):
            sink.flush(i * 500_000, packet)
    queue.get_nowait()  # Plot registration
    rows = queue.get_nowait()[4]
    assert [ts for ts, _ in rows] == [500_000, 1_500_000, 2_500_000]
    assert all(math.isnan(v) for v in rows[0][1])
    assert rows[1][1] == (4,) * 4  # One post-gap contribution divided by two.
    assert rows[2][1] == (8,) * 4


@pytest.mark.parametrize("output", [1, 500, 1000])
def test_averaged_plot_and_pvfs_match(pod, output, tmp_path):
    rates = sampling.SampleRates(2000, output)
    queue = Queue()
    path = str(tmp_path / "averaged.pvfs")
    if isinstance(pod, MockPod8401HS):
        prefs = rates.preferences(35, 123)
    else:
        with patch.object(type(pod), "type", 49), patch.object(type(pod), "id", 123):
            prefs = example._collect_device_preferences(pod, rates)
    metadata = {p["name"]: p["value"] for p in prefs}
    assert metadata["SampleRate"] == "2000"
    for ch in range(4):
        assert metadata[f"Channel_{ch}_DesiredSampleRate"] == ("1 kHz" if output == 1000 else f"{output} Hz")
    sink, = sampling.output_sinks(pod, rates, queue, path, prefs)
    with sink:
        for i in range(3 * (2000 // output)):
            sink.flush(i * 500_000, sampling.AnalogSample(i, i + 1, 2 * i, -i))
    _, _, plot_rate, names = queue.get_nowait()
    assert plot_rate == output
    rows = []
    while (msg := queue.get_nowait())[0] == "data":
        rows.extend(msg[4])
    assert len(rows) == 3
    with PvfsDataFile(read_only=True) as saved:
        assert saved.open(path), saved.last_error
        for index, name in enumerate(names):
            channel = saved.open_channel(name)
            assert channel.get_data_rate() == output
            times, values = channel.get_data(channel.get_start_time(), channel.get_end_time())
            assert list(values) == [row[1][index] for row in rows]
            assert times[0].to_seconds() == pytest.approx(rows[0][0] / 1e9, abs=1e-6)
            assert times[-1].to_seconds() - times[0].to_seconds() == pytest.approx(2 / output, abs=1e-6)


@pytest.mark.parametrize("command", [0xBB, 0xB3], ids=["Binary2", "Binary3"])
def test_hs_calibrated_averages_and_gap_in_plot_and_pvfs(hs_pod, command, tmp_path):
    path = str(tmp_path / "hs-gap.pvfs")
    queue = Queue()
    sinks = sampling.output_sinks(hs_pod, sampling.SampleRates(2000, 1000), queue, path)
    # Confirm 200 counter transitions, then lose the last sample of a pair.
    packets = []
    for i in [*range(201), 202, 203]:
        raw = MockDataPacket8401HS(command_number=command, packet_number=i,
                                   ch0=32768 + i, ch1=32800, ch2=32700, ch3=32900).to_bytes()
        packets.append(hs_pod._stream_packet_factory(raw))

    def emit(observer, scheduler=None):
        for packet in packets:
            observer.on_next(packet)
        observer.on_completed()

    with patch.object(source, "_stream_from_pod_device", return_value=emit), patch.object(source, "threading"):
        source.get_data(1, Event(), hs_pod, sinks)
    _, _, rate, names = queue.get_nowait()
    assert rate == 1000
    rows = []
    while (msg := queue.get_nowait())[0] == "data":
        rows.extend(msg[4])
    assert len(rows) == 102
    assert all(math.isnan(v) for v in rows[-2][1])
    assert rows[-1][1][0] == pytest.approx((packets[-2].ch0 + packets[-1].ch0) / 2)
    with PvfsDataFile(read_only=True) as saved:
        assert saved.open(path), saved.last_error
        for i, name in enumerate(names):
            channel = saved.open_channel(name)
            _, values = channel.get_data(channel.get_start_time(), channel.get_end_time())
            assert list(values) == pytest.approx([row[1][i] for row in rows], nan_ok=True)


@pytest.fixture
def hs_example(monkeypatch):
    monkeypatch.setattr(hs, "Pod8401HS", MockPod8401HS)
    monkeypatch.setattr(MockPod8401HS, "type", 35)
    monkeypatch.setattr(MockPod8401HS, "id", 123)
    monkeypatch.setattr(MockPod8401HS, "cleanup", MockPod8401HS.close_port)
    return hs


def test_hs_original_defaults(hs_example):
    with patch.object(hs_example, "_build_pod", wraps=hs_example._build_pod) as build, \
         patch.object(hs_example, "run_collection") as collect:
        hs_example.main([])
    build.assert_called_once_with("COM3", 9600, False)
    flow, device, queue, duration, _ = collect.call_args.args
    assert queue is None and duration == 30
    assert device.sample_rate == 2000
    sink, = flow._network[0][1]
    assert isinstance(sink, PvfsSink)
    assert sink.file_path == "8401HS_data.pvfs"


def test_hs_usb_selection_uses_serial_number():
    devices = [{"index": 0, "serial": b"1234"}, {"index": 1, "serial": b"5678 "}]
    with patch.object(hs, "list_d2xx_devices", return_value=devices):
        assert hs._d2xx_port(1) == "5678"
        with pytest.raises(ValueError, match="index 2 not found"):
            hs._d2xx_port(2)


def test_hs_example_records_without_plot(hs_example, tmp_path):
    path = str(tmp_path / "hs.pvfs")
    hs_example.main(["--sample-rate", "500", "--duration", "0.5", "--output", path])
    with PvfsDataFile(read_only=True) as saved:
        assert saved.open(path), saved.last_error
        for name in ("EEG4", "EEG1", "EEG3", "EEG2"):
            channel = saved.open_channel(name)
            assert channel.get_data_rate() == 500
            _, values = channel.get_data(channel.get_start_time(), channel.get_end_time())
            assert len(values) > 0


def test_hs_calibration_timeout_fails_acquisition(hs_pod):
    hs_pod.refresh_adc_offsets = Mock(side_effect=TimeoutError("GET OFFSET"))
    with patch.object(source, "threading"), pytest.raises(TimeoutError, match="GET OFFSET"):
        source.get_data(1, Event(), hs_pod, [PlotSink(Queue(), hs_pod)])


def test_source_failure_goes_to_callback_when_caller_owns_it(hs_pod):
    hs_pod.refresh_adc_offsets = Mock(side_effect=TimeoutError("GET OFFSET"))
    events = []
    with patch.object(source, "threading"):
        source.get_data(1, Event(), hs_pod, [PlotSink(Queue(), hs_pod)], on_source_error=events.append)
    event, = events
    assert event["failure_kind"] == "source_stream" and event["state"] == "failed"
    assert event["exception_type"] == "TimeoutError" and "GET OFFSET" in event["message"]
    assert hs_pod._port is not None  # The caller closes the port.


def test_20k_plot_decimates_before_expanding_and_sends_every_25_ms(pod):
    pod._sample_rate = (20000,)
    queue = Queue()
    sink = PlotSink(queue, pod, skip_initial_samples=0)
    with PlotSink(pod=pod, **sink.get_dict()) as worker:
        assert queue.get_nowait()[2] == 2000
        for i in range(500):
            # Accessing any channel on a skipped packet would fail.
            sample = sampling.AnalogSample(i, i, i, i) if i % 10 == 9 else object()
            worker.flush(i * 50000, sample)
        rows = queue.get_nowait()[4]
        assert len(rows) == 50
        assert rows[-1] == (499 * 50000, (499,) * 4)


def test_plot_history_keeps_latest_point_without_full_copy():
    from Morelia.Stream.sink.plot_sink import _ChannelState
    state = _ChannelState("test", 2000, ("A",), 30)
    for i in range(100000):
        state.append_rel(i, (-i,))
    times, values = state.display_points(3000)
    assert len(times) == 3000
    assert times[0] == 40000
    assert all(a < b for a, b in zip(times, times[1:]))
    assert (times[-1], values[-1]) == (99999, -99999)


def test_source_propagates_failed_sink_instead_of_dropping_packet(pod):
    pod._sample_rate = (20000,)
    with patch.object(type(pod), "__enter__", return_value=pod), \
         patch.object(type(pod), "__exit__", return_value=False), \
         patch.object(pod, "read_pod_packet_streaming", return_value=Mock(packet_counter=0)), \
         patch.object(source, "threading"):
        sink = PlotSink(Queue(), pod)
        sink.flush = Mock(side_effect=RuntimeError("PVFS writer exited early"))
        with pytest.raises(RuntimeError, match="writer exited early"):
            source.get_data(0.1, Event(), pod, [sink])


def test_blocking_collection_reports_child_failure_and_retains_status():
    from Morelia.Stream.data_flow import DataFlow
    flow = DataFlow([])
    worker = Mock(exitcode=1)
    worker.is_alive.return_value = False
    flow._workers = [worker]
    with patch.object(flow, "_start_collecting"), pytest.raises(RuntimeError, match="exit codes"):
        flow.collect_for_seconds(1)
    assert flow.worker_exitcodes == (1,)
    worker.close.assert_called_once()
