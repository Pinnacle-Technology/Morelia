"""Exercise PVFS batch writes without hardware or a running DataFlow."""

from queue import Queue
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pvfs_tools.Core.indexed_data_file import IndexedDataFile
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile

from Morelia.Devices import Pod8206HR
from Morelia.Stream.sink import PvfsSink
from Morelia.Stream.sink.pvfs_sink import _pvfs_writer_target


CHANNELS = ("EEG1", "EEG2", "EEG3/EMG")
START_NS = 1_700_000_000_987_654_321


def assert_start_time(stamp, expected_ns):
    # Some pypvfs read paths convert epoch seconds through a double.
    actual_ns = stamp.seconds * 1_000_000_000 + round(stamp.subseconds * 1_000_000_000)
    assert abs(actual_ns - expected_ns) <= 500


@pytest.mark.parametrize("use_writer_process", [False, True], ids=["inline", "process"])
def test_pvfs_round_trip_full_and_partial_batches(tmp_path, use_writer_process):
    pod = Mock(spec=Pod8206HR)
    pod.sample_rate = 32
    path = str(tmp_path / "batches.pvfs")
    # Two seconds plus a partial batch that must be written on close.
    expected = {
        "EEG1": list(range(72)),
        "EEG2": [100 + i for i in range(72)],
        "EEG3/EMG": [-200 - i for i in range(72)],
    }
    with PvfsSink(path, pod, use_writer_process=use_writer_process) as sink:
        for i, (ch0, ch1, ch2) in enumerate(zip(*expected.values())):
            # Inject a later source clock adjustment. The block grid must
            # still start at the original sample, including after queueing.
            timestamp = START_NS + i * 31_250_000 + (2_000_000 if i >= 32 else 0)
            sink.flush(timestamp, SimpleNamespace(ch0=ch0, ch1=ch1, ch2=ch2))

    recording = PvfsDataFile(read_only=True)
    assert recording.open(path), recording.last_error
    try:
        assert set(recording.get_channel_names()) == set(expected)
        assert_start_time(recording.get_experiment_info().start_time, START_NS)
        for name, values in expected.items():
            channel = recording.open_channel(name)
            assert_start_time(channel.get_start_time(), START_NS)
            times, samples = channel.get_data(channel.get_start_time(), channel.get_end_time())
            assert list(samples) == values, name
            for i in (0, 32, 64, 71):
                assert_start_time(times[i], START_NS + i * 31_250_000)
    finally:
        recording.close()


@pytest.fixture
def block_sizes(monkeypatch):
    """Record calls while still writing the actual pypvfs payloads."""
    blocks = {}
    append_block = IndexedDataFile.append_block

    def record_block(channel, start_time, values):
        blocks.setdefault(channel.get_channel_name(), []).append(len(values))
        return append_block(channel, start_time, values)

    monkeypatch.setattr(IndexedDataFile, "append_block", record_block)
    return blocks


def test_pvfs_appends_one_block_per_channel_per_second(tmp_path, block_sizes):
    pod = Mock(spec=Pod8206HR)
    pod.sample_rate = 400
    packet = SimpleNamespace(ch0=1, ch1=2, ch2=3)
    with PvfsSink(str(tmp_path / "blocks.pvfs"), pod) as sink:
        for i in range(900):
            sink.flush(i, packet)
        assert block_sizes == {name: [400, 400] for name in CHANNELS}
    assert block_sizes == {name: [400, 400, 100] for name in CHANNELS}


def test_pvfs_writer_drains_queued_samples_in_blocks(tmp_path, block_sizes):
    # Run the worker locally so the spy sees its calls even on Windows spawn.
    queue = Queue()
    for start in range(0, 900, 256):
        rows = [(i, i + 1, i + 2) for i in range(start, min(start + 256, 900))]
        queue.put((START_NS + start * 2_500_000, rows))
    queue.put(900)
    _pvfs_writer_target(
        queue, str(tmp_path / "drain.pvfs"), CHANNELS, ("uV",) * 3, 400
    )
    assert block_sizes == {name: [400, 400, 100] for name in CHANNELS}


def test_writer_rejects_incomplete_transfer(tmp_path):
    queue = Queue()
    queue.put((START_NS, [(1, 2, 3)]))
    queue.put(2)
    with pytest.raises(RuntimeError, match="received 1 samples, expected 2"):
        _pvfs_writer_target(queue, str(tmp_path / "short.pvfs"), CHANNELS, ("uV",) * 3, 400)


def test_writer_batches_and_flushes_backlog_at_20k(tmp_path):
    pod = Mock(spec=Pod8206HR)
    pod.sample_rate = 20000
    path = str(tmp_path / "backlog.pvfs")
    with PvfsSink(path, pod, use_writer_process=True) as sink:
        for i in range(40003):
            sink.flush(i, SimpleNamespace(ch0=i, ch1=-i, ch2=i + 5))
            if i == 254:
                assert sink._samples_sent == 0
            if i == 255:
                assert sink._samples_sent == 256
                assert not sink._pending
    with PvfsDataFile(read_only=True) as recording:
        assert recording.open(path)
        channel = recording.open_channel("EEG1")
        assert_start_time(channel.get_start_time(), 0)
        _, samples = channel.get_data(channel.get_start_time(), channel.get_end_time())
        assert list(samples) == list(range(40003))


@pytest.mark.parametrize("use_writer_process", [False, True], ids=["inline", "process"])
def test_single_partial_batch_uses_first_expanded_sample(tmp_path, use_writer_process):
    from Morelia.Devices import Pod8274D

    pod = Mock(spec=Pod8274D)
    pod.sample_rate = 1000
    path = str(tmp_path / "partial.pvfs")
    with PvfsSink(path, pod, use_writer_process=use_writer_process) as sink:
        sink.flush(START_NS, SimpleNamespace(ch5=[], ch6=[], ch7=[]))
        sink.flush(START_NS + 10_000_000, SimpleNamespace(ch5=[1, 2], ch6=[3, 4], ch7=[5, 6]))
    with PvfsDataFile(read_only=True) as recording:
        assert recording.open(path), recording.last_error
        first = START_NS + 10_000_000
        assert_start_time(recording.get_experiment_info().start_time, first)
        for name in ("Ch5", "Ch6", "Ch7"):
            channel = recording.open_channel(name)
            assert_start_time(channel.get_start_time(), first)
            assert_start_time(channel.get_end_time(), first + 1_000_000)


def test_empty_recording_retains_open_time(tmp_path, monkeypatch):
    pod = Mock(spec=Pod8206HR)
    pod.sample_rate = 400
    path = str(tmp_path / "empty.pvfs")
    monkeypatch.setattr("Morelia.Stream.sink.pvfs_sink.time.time_ns", lambda: START_NS)
    with PvfsSink(path, pod):
        pass
    with PvfsDataFile(read_only=True) as recording:
        assert recording.open(path), recording.last_error
        assert_start_time(recording.get_experiment_info().start_time, START_NS)


def test_child_create_failure_reaches_producer(tmp_path):
    pod = Mock(spec=Pod8206HR)
    pod.sample_rate = 20000
    with pytest.raises(RuntimeError, match="PVFS writer"):
        with PvfsSink(str(tmp_path / "missing" / "bad.pvfs"), pod, use_writer_process=True):
            pass


def test_append_error_fails_recording(tmp_path, monkeypatch):
    pod = Mock(spec=Pod8206HR)
    pod.sample_rate = 1
    append = Mock(side_effect=[0, -1])
    monkeypatch.setattr(IndexedDataFile, "append_block", append)
    with pytest.raises(RuntimeError, match="append failed"):
        with PvfsSink(str(tmp_path / "failed.pvfs"), pod) as sink:
            sink.flush(1, SimpleNamespace(ch0=1, ch1=2, ch2=3))
    assert append.call_count == 2
