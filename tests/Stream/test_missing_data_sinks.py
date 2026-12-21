"""Exercise real dispatch and sink formatting with local or in-memory writers."""

import csv
import math
from contextlib import nullcontext
from queue import Queue
from unittest.mock import Mock, patch

import pytest

from examples.device_examples.stream_8401 import AnalogSample, AveragingSink, SampleRates
from Morelia.Devices import Pod8206HR, Pod8274D, Pod8401HR
from Morelia.Stream.sink import CSVSink, InfluxSink, PlotSink, PvfsSink, QuestSink
from Morelia.Stream.source import _SinkDispatch
from Morelia.Stream.timing import MissingDataPacket
from tests.Stream.missing_data_replay import disconnect_marker, pod, sample


@pytest.fixture
def disconnect():
    return disconnect_marker()


def dispatch(sink):
    return _SinkDispatch(sink, "simulated", on_sink_error=None)


def test_csv_preserves_existing_gap_formats(tmp_path, disconnect):
    path = tmp_path / "gaps.csv"
    with CSVSink(str(path), pod(Pod8206HR)) as sink:
        dispatch(sink).send_batch([(10, MissingDataPacket(1, 2, False)), (20, disconnect)])
    with path.open(newline="") as data:
        header, loss, unplugged = csv.reader(data)
    assert len(header) == 8  # time, three analog channels, four TTL bits
    assert loss == ["10"] + ["nan"] * 7
    assert unplugged == ["20"] + [""] * 7


def test_csv_8274_preserves_all_40_gap_timestamps(tmp_path):
    path = tmp_path / "batch.csv"
    device = pod(Pod8274D, 1024)
    device._is_hr = False
    gap = MissingDataPacket(40, 12, True)
    gap.sample_period_ns = 976_563
    with CSVSink(str(path), device) as sink:
        dispatch(sink).send((100, gap))
    with path.open(newline="") as data:
        _, *rows = csv.reader(data)
    assert [int(row[0]) for row in rows] == [100 + i * 976_563 for i in range(40)]
    assert all(row[1:] == ["nan"] * 3 for row in rows)


def test_pvfs_appends_nan_for_both_gap_sources(disconnect):
    rows = []

    def append(values, ns):
        rows.append((ns, values))

    with patch("Morelia.Stream.sink.pvfs_sink._PVFS_AVAILABLE", True), \
         patch("Morelia.Stream.sink.pvfs_sink._recording", return_value=nullcontext(append)), \
         PvfsSink("unused.pvfs", pod(Pod8206HR)) as sink:
        dispatch(sink).send_batch([(10, MissingDataPacket(1, 2, False)), (20, disconnect)])
    assert [ts for ts, _ in rows] == [10, 20]
    assert all(len(values) == 3 and all(map(math.isnan, values)) for _, values in rows)


@pytest.mark.parametrize("sink_type", [InfluxSink, QuestSink])
def test_database_counter_gap_has_missing_flag_and_no_numeric_value(sink_type):
    device = pod(Pod8206HR, 2)  # One packet per outgoing batch.
    device.SAMPLES_PER_PACKET = 1
    device.device_name = "simulated"
    device.port_inst = object()
    batches = []
    with patch("Morelia.Stream.sink.influx_sink.InfluxDBClient"), \
         patch("Morelia.Stream.sink.quest_sink.socket.create_connection"), \
         sink_type(device) as sink:
        sink._data.subscribe(batches.append)
        dispatch(sink).send((123, MissingDataPacket(1, 7, False)))
    assert len(batches) == 1
    lines = batches[0].splitlines()
    assert len(lines) == 7
    assert all(line.endswith(b" missing=true 123") and b"value=" not in line for line in lines)


def test_edf_counter_gap_preserves_position_and_annotation(tmp_path):
    pytest.importorskip("pyedflib")
    from Morelia.Stream.sink import EDFSink

    with patch("Morelia.Stream.sink.edf_sink.EdfWriter") as writer, \
         EDFSink(str(tmp_path / "gap.edf"), pod(Pod8206HR, 1)) as sink:
        dispatch(sink).send((10, MissingDataPacket(1, 8, False)))
    channels, = writer.return_value.writeSamples.call_args.args
    assert len(channels) == 7
    assert all(channel.tolist() == [0.0] for channel in channels)
    writer.return_value.writeAnnotation.assert_called_once()


def test_plot_and_averaging_preserve_counter_gap_phase():
    queue = Queue()
    targets = [(PlotSink, dict(queue=queue, skip_initial_samples=0))]
    device = pod(Pod8401HR, 2000)
    real = AnalogSample(8, 8, 8, 8)
    gap = MissingDataPacket(1, 1, False)
    with AveragingSink(device, SampleRates(2000, 1000), targets) as sink:
        dispatch(sink).send_batch([(i * 500_000, packet)
                                   for i, packet in enumerate([real, gap, gap, real, real, real])])
    queue.get_nowait()  # Plot registration.
    rows = queue.get_nowait()[4]
    assert [ts for ts, _ in rows] == [500_000, 1_500_000, 2_500_000]
    assert all(map(math.isnan, rows[0][1]))
    assert [values for _, values in rows[1:]] == [(4,) * 4, (8,) * 4]


@pytest.mark.parametrize("batched", [False, True])
@pytest.mark.parametrize("opt_in", [False, True])
def test_custom_sink_disconnect_opt_in_keeps_counter_gaps(disconnect, batched, opt_in):
    sink = Mock(supports_missing_samples=opt_in)
    output = dispatch(sink)
    loss = MissingDataPacket(1, 2, False)
    items = [(10, loss), (20, disconnect), (30, sample(3))]
    if batched:
        output.send_batch(items)
    else:
        for item in items:
            output.send(item)
    assert [call.args for call in sink.flush.call_args_list] == (items if opt_in else items[::2])
