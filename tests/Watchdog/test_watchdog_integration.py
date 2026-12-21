"""Exercise Watchdog through Morelia's streaming pipeline."""

from unittest import TestCase

from Morelia.Watchdog.healthSink import HealthSink
from tests.Stream.missing_data_replay import run_stream, sample


class TestWatchdogIntegration(TestCase):
    def test_manual_stop_during_gap_keeps_last_real_heartbeat(self):
        shared = {}
        sink = HealthSink(shared, "device", min_interval_sec=0)
        record, _ = run_stream([(0, sample(1)), (200_000_000, TimeoutError())], sinks=[sink])
        self.assertGreater(len(record.rows), 1)
        self.assertEqual(shared["device.packet_count"], 1)
        self.assertEqual(shared["device.last_stream_timestamp"], record.rows[0][0])
