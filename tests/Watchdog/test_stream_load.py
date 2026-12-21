"""Opt-in 20 kHz acquisition and stall test using a mock 8401HR.

Set MORELIA_WATCHDOG_LOAD_SECONDS to 30 for a short run or 7200 for a
two-hour soak, then run pytest -s tests/Watchdog/test_stream_load.py.
The worker decodes raw frames without USB, plotting or recording sinks.
"""

import multiprocessing as mp
import os
import time

import pytest

from Morelia.Stream.data_flow import DataFlow
from Morelia.Stream.source import get_data
from Morelia.Watchdog.dataflowMonitor import DataFlowMonitor
from Morelia.Watchdog.watchdog import StreamWatcher
from tests.mocks.packet.data.MockDataPacket8401HR import MockDataPacket8401HR
from tests.Watchdog.rate_replay import make_8401hr


RATE = 20_000
POLL_SECONDS = 0.1


class PacketCounter:
    """Check every decoded packet independently of the throttled heartbeat."""

    supports_missing_samples = True

    def __init__(self):
        self.count = 0
        self.sequence_errors = 0
        self.gaps = 0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def flush(self, timestamp, packet):
        if getattr(packet, "is_missing", False):
            self.gaps += 1
            return
        if packet.packet_counter != self.count % 256:
            self.sequence_errors += 1
        self.count += 1


def collect_then_stall(seconds, health, stop, output):
    pod = make_8401hr(RATE)
    # Precompute a full counter cycle so random packet generation doesn't
    # compete with decoding. Deliver up to 5 ms of frames per buffered read.
    frames = [MockDataPacket8401HR(packet_number=i, seed=i).to_bytes() for i in range(256)]
    counter = PacketCounter()
    sent = 0
    start = None

    def read_available(size, timeout):
        nonlocal sent, start
        if start is None:
            start = time.perf_counter()
        if sent == RATE * seconds:
            # Keep the process alive without feeding any more samples.
            output.send((counter, pod.stream_discarded_bytes, time.perf_counter() - start))
            if not stop.wait(10):
                stop.set()
                raise RuntimeError("Watchdog did not stop the stalled worker")
            # Complete the pending read with the mock's queued STREAM reply.
            return pod._port_read_queue.popleft()

        n = min(RATE // 200, size // len(frames[0]), RATE * seconds - sent)
        due = start + (sent + n) / RATE
        delay = due - time.perf_counter()
        if delay > 0:
            time.sleep(delay)
        block = b"".join(frames[i % 256] for i in range(sent, sent + n))
        sent += n
        return block

    # Replace only the mock producer. Keep the 8401HR reader, timing and sink dispatch.
    pod._stream_worker = lambda: None
    pod._port.read_available = read_available
    get_data(float("inf"), stop, pod, [counter, health])


@pytest.mark.skipif("MORELIA_WATCHDOG_LOAD_SECONDS" not in os.environ,
                    reason="Set MORELIA_WATCHDOG_LOAD_SECONDS to run the real-time test")
def test_20khz_delivery_and_stall():
    seconds = int(os.environ["MORELIA_WATCHDOG_LOAD_SECONDS"])
    assert seconds >= 6, "Allow at least one full five-second rate window"
    pod = make_8401hr(RATE)
    flow = DataFlow([(pod, [])])
    monitor = DataFlowMonitor(flow, port_presence_checker=lambda index: True)
    pod.close_port()
    ctx = mp.get_context("spawn")
    stop = ctx.Event()
    reader, writer = ctx.Pipe(duplex=False)
    worker = ctx.Process(target=collect_then_stall,
                         args=(seconds, monitor._find_health_sink(0), stop, writer))
    flow._workers = [worker]
    flow._manual_stop_events = [stop]
    watcher = StreamWatcher(
        0, monitor, failure_threshold=3, max_heartbeat_age_sec=2,
        first_packet_timeout_sec=10, interval_sec=POLL_SECONDS, timeout_sec=1,
        recovery_policy="automate", publish=lambda *args: None,
    )
    try:
        worker.start()
        writer.close()
        deadline = time.monotonic() + seconds * 1.02 + 12
        healthy = 0
        measured = None
        while not reader.poll(POLL_SECONDS):
            assert time.monotonic() < deadline, "Acquisition exceeded the time budget"
            assert worker.is_alive(), worker.exitcode
            result = watcher._watch_stream()
            if not healthy and result["failure_reason"] == "first_packet_pending":
                continue
            assert result["ok"], result
            healthy += 1
            measured = result["heartbeat"]["measured_sample_rate"]
            if measured is not None:
                assert measured == pytest.approx(RATE, rel=0.02)

        counter, discarded, elapsed = reader.recv()
        print(f"{counter.count} samples in {elapsed:.3f}s, {healthy} healthy polls, "
              f"last measured rate {measured} Hz")
        assert measured is not None
        assert counter.count == RATE * seconds
        assert counter.sequence_errors == counter.gaps == discarded == 0
        assert elapsed == pytest.approx(seconds, rel=0.02)

        failures = []
        deadline = time.monotonic() + 6
        while not stop.is_set():
            assert time.monotonic() < deadline, "No stop after the simulated stall"
            assert worker.is_alive(), worker.exitcode
            result = watcher._watch_stream()
            if not result["ok"]:
                assert result["failure_reason"] == "heartbeat_stale", result
                failures.append(result["action"])
            time.sleep(POLL_SECONDS)
        assert failures == ["none", "none", "stopped_stream_waiting_for_reconnect"]
        assert flow._workers[0] is None
    finally:
        stop.set()
        if flow._workers[0] is not None and worker.pid is not None:
            monitor.stop_stream(0)
        reader.close()
        writer.close()
        monitor.close()
