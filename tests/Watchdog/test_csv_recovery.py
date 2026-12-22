"""Check the actual file contents when Watchdog reconstructs a CSV sink."""

import csv
from unittest.mock import patch

import pytest

from Morelia.Stream.data_flow import DataFlow
from Morelia.Stream.sink import CSVSink
from Morelia.Watchdog.dataflowMonitor import DataFlowMonitor
from tests.Stream.missing_data_replay import packet
from tests.mocks.device.pod_8206HR.MockPodDevice_8206HR import MockPod8206HR


@pytest.mark.parametrize("use_hook", [False, True], ids=["default", "custom-segment"])
def test_watchdog_rebuild_preserves_csv_recording(tmp_path, use_hook):
    original = tmp_path / "recording.csv"
    existing = tmp_path / "recording-recovery-001.csv"
    existing.write_bytes(b"earlier session")
    segments = [tmp_path / "custom.csv"] if use_hook else [
        tmp_path / "recording-recovery-002.csv",
        tmp_path / "recording-recovery-003.csv",
    ]

    def recording(path):
        pod = MockPod8206HR(preamp_gain=10, sample_rate=1000)
        return pod, [CSVSink(str(path), pod)]

    pod, sinks = recording(original)
    flow = DataFlow([(pod, sinks)])
    hook = (lambda index: recording(segments[0])) if use_hook else None
    with patch("Morelia.Watchdog.dataflowMonitor.mp.Manager") as manager:
        manager.return_value.dict.return_value = {}
        monitor = DataFlowMonitor(flow, reconstruction_hook=hook)
    try:
        with sinks[0] as sink:
            sink.flush(100, packet(1))
        before = original.read_bytes()
        with original.open(newline="") as data:
            header, first = csv.reader(data)
        assert header[0] == "time" and first[0] == "100"
        for i in range(2, len(segments) + 2):
            rebuilt, outputs = monitor._rebuild_dataflow(0)
            try:
                # DataFlow reconstructs the sink again in the acquisition worker.
                output = next(s for s in outputs if isinstance(s, CSVSink))
                with CSVSink(pod=rebuilt, **output.get_dict()) as sink:
                    sink.flush(100 * i, packet(i))
            finally:
                rebuilt.close_port()
    finally:
        monitor.close()
        pod.close_port()

    assert original.read_bytes() == before
    assert existing.read_bytes() == b"earlier session"
    assert set(tmp_path.glob("*.csv")) == {original, existing, *segments}
    for i, segment in enumerate(segments, start=2):
        with segment.open(newline="") as data:
            recovered_header, row = csv.reader(data)
        assert recovered_header == header
        assert row[0] == str(100 * i)
        assert len(row) == len(header)
