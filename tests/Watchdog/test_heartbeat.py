"""Heartbeat freshness and gap handling for independent streams."""

from unittest import TestCase
from unittest.mock import patch

from Morelia.Stream.timing import MissingDataPacket
from Morelia.Watchdog.healthSink import HealthSink
from tests.Stream.missing_data_replay import disconnect_marker, sample


class TestHealthSink(TestCase):
    def test_gap_markers_do_not_refresh_heartbeat(self):
        status = {}
        sink = HealthSink(status, "stream0")
        sink.flush(1, disconnect_marker())
        sink.flush(2, MissingDataPacket(1, 1, False))
        self.assertEqual(status, {})
        sink.flush(3, object())
        self.assertEqual(status["stream0.packet_count"], 1)

    def test_gap_on_one_stream_does_not_refresh_it_or_block_another(self):
        shared = {}
        a = HealthSink(shared, "a", min_interval_sec=0)
        b = HealthSink(shared, "b", min_interval_sec=0)
        disconnect = disconnect_marker()
        with patch("Morelia.Watchdog.healthSink.time") as clock:
            clock.time.return_value = 100
            a.flush(1, sample(1))
            clock.time.return_value = 110
            a.flush(2, disconnect)
            a.flush(3, MissingDataPacket(1, 2, False))
            b.flush(2, sample(2))
            self.assertEqual(shared["a.last_data_time"], 100)
            self.assertEqual(shared["a.packet_count"], 1)
            self.assertEqual(shared["b.last_data_time"], 110)
            a.flush(4, sample(3))
            self.assertEqual(shared["a.last_data_time"], 110)
            self.assertEqual(shared["a.packet_count"], 2)
