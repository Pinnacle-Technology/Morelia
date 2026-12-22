"""Automatic stream recovery and replacement-worker verification."""

from contextlib import nullcontext
from unittest import TestCase
from unittest.mock import Mock

from Morelia.Watchdog.dataflowMonitor import DataFlowMonitor
from Morelia.Watchdog.healthSink import HealthSink
from Morelia.Watchdog.watchdog import StreamWatcher


class TestStreamRecovery(TestCase):
    def setUp(self):
        self.monitor = Mock(spec=DataFlowMonitor)
        self.monitor.stream_lifecycle_guard.return_value = nullcontext()
        self.monitor.get_lifecycle_state.return_value = {"state": "running"}
        self.monitor.get_stream_status.return_value = {"worker_status": "alive"}
        self.monitor.is_stream_port_present.return_value = True
        self.monitor.is_stream_port_openable.return_value = True
        self.monitor.restart_one_stream.return_value = {"ok": True}
        self.monitor.poll_stream_queue_roundtrip.return_value = {"ok": True}
        self.monitor.get_stream_heartbeat.return_value = {"state": "missing"}
        self.monitor.stop_stream.return_value = {"ok": True}
        self.watcher = StreamWatcher(
            0, self.monitor, failure_threshold=3, max_heartbeat_age_sec=2,
            interval_sec=1, timeout_sec=1, recovery_policy="automate", publish=Mock(),
        )
        self.watcher._disconnected = True

    def test_waits_for_fresh_data_without_pinging(self):
        tick = self.watcher._watch_stream
        self.assertEqual(tick()["action"], "waiting_for_heartbeat")
        self.monitor.get_stream_heartbeat.return_value = {"state": "stale"}
        self.assertEqual(tick()["action"], "waiting_for_heartbeat")
        self.monitor.get_stream_heartbeat.return_value = {"state": "fresh", "packet_count": 1}
        result = tick()
        self.assertEqual(result["action"], "connection_restored")
        self.assertTrue(result["heartbeat_verify"]["ok"])
        self.assertEqual(self.watcher._recovery_progress["verification"], "data")
        self.assertEqual(self.watcher._recovery_progress["ping_status"], "skipped")
        report = self.watcher._build_verbose_stream_report(0, result)
        self.assertEqual(report["signals"]["heartbeat"]["status"], "fresh")
        self.assertEqual(report["stream_health"], "healthy")
        self.monitor.poll_stream_queue_roundtrip.assert_not_called()
        self.monitor.restart_one_stream.assert_called_once_with(0)

    def test_fresh_heartbeat_from_previous_worker_is_cleared(self):
        monitor = DataFlowMonitor()
        sink = HealthSink({}, "stream0")
        monitor.flowgraph = Mock(_network=[(object(), [sink])])
        monitor.snapshot_config = [{}]
        sink.flush(1, object())
        self.assertEqual(monitor.get_stream_heartbeat(0)["state"], "fresh")
        monitor._stop_stream_unlocked = Mock()
        monitor.reset_stream_device = Mock(return_value={"ok": True})
        monitor._start_stream_unlocked = Mock(return_value={"ok": True})
        monitor.update_dataflow_status_from_workers = Mock()
        self.monitor.restart_one_stream.side_effect = monitor.restart_one_stream
        self.monitor.get_stream_heartbeat.side_effect = monitor.get_stream_heartbeat
        tick = self.watcher._watch_stream
        self.assertEqual(tick()["action"], "waiting_for_heartbeat")
        self.assertEqual(tick()["action"], "waiting_for_heartbeat")
        replacement = HealthSink(**sink.get_dict())
        replacement.flush(2, object())
        self.assertEqual(tick()["action"], "connection_restored")

    def test_no_samples_exhausts_grace_and_stops_worker(self):
        tick = self.watcher._watch_stream
        self.assertEqual(tick()["action"], "waiting_for_heartbeat")
        self.assertEqual(tick()["action"], "waiting_for_heartbeat")
        self.assertEqual(tick()["action"], "reconnect_failed_stop_stream_completed")
        self.monitor.stop_stream.assert_called_once_with(0)

    def test_crashed_worker_cannot_recover_with_recent_heartbeat(self):
        self.watcher._watch_stream()
        self.monitor.get_stream_status.return_value = {"worker_status": "dead", "worker_exitcode": 1}
        self.monitor.get_stream_heartbeat.return_value = {"state": "fresh", "packet_count": 1}
        result = self.watcher._watch_stream()
        self.assertEqual(result["failure_reason"], "worker_cold_open_failed")
        self.monitor.stop_stream.assert_called_once_with(0)

    def test_failed_heartbeat_reset_blocks_restart(self):
        monitor = DataFlowMonitor()
        monitor._stop_stream_unlocked = Mock()
        monitor.reset_stream_device = Mock(return_value={"ok": True})
        monitor._clear_stream_heartbeat_unlocked = Mock(return_value={"ok": False, "reason": "busy"})
        monitor._start_stream_unlocked = Mock(return_value={"ok": True})
        monitor.update_dataflow_status_from_workers = Mock()
        result = monitor._restart_one_stream_reserved(0, 1)
        self.assertFalse(result["ok"])
        self.assertIn("busy", result["error"])
        monitor._start_stream_unlocked.assert_not_called()
