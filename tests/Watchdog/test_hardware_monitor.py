"""Standalone device polling through simulated device handles."""

from unittest import TestCase
from unittest.mock import Mock, patch

from Morelia.Watchdog.hardwareMonitor import HardwareMonitor


class TestHardwareMonitor(TestCase):
    def setUp(self):
        self.monitor = HardwareMonitor(failure_threshold=3)
        self.device = Mock(port="COM1")
        self.device.get_dict.return_value = {"port": "COM1"}
        self.monitor.watch(self.device)

    def poll(self):
        return self.monitor.poll_device_health_once(timeout_sec=0.25)["COM1"]

    def test_healthy_device_answers_ping_without_reopening(self):
        result = self.poll()
        self.assertEqual(result["status"], "connected")
        self.assertEqual(result["consecutive_failures"], 0)
        self.device.write_read.assert_called_once_with("PING", timeout_sec=0.25)
        self.device.close_port.assert_not_called()

    def test_failed_ping_is_retried_on_a_new_handle_in_the_same_poll(self):
        self.device.write_read.side_effect = TimeoutError("no reply")
        replacement = Mock()
        with patch.object(self.monitor, "_create_device", return_value=replacement):
            result = self.poll()

        self.device.close_port.assert_called_once_with()
        replacement.write_read.assert_called_once_with("PING", timeout_sec=0.25)
        self.assertEqual(result["status"], "reconnected")
        self.assertEqual(result["consecutive_failures"], 0)
        self.assertEqual(self.monitor.get_devices(), [("COM1", replacement)])
        self.assertEqual(self.poll()["status"], "connected")

    def test_success_breaks_a_run_of_failed_polls(self):
        self.device.write_read.side_effect = TimeoutError()
        replacement = Mock()
        replacement.write_read.side_effect = [None, TimeoutError()]
        attempts = [OSError(), OSError(), replacement, OSError()]
        with patch.object(self.monitor, "_create_device", side_effect=attempts):
            results = [self.poll() for _ in range(4)]

        self.assertEqual([r["consecutive_failures"] for r in results], [1, 2, 0, 1])
        self.assertEqual([r["status"] for r in results],
                         ["ping failed", "ping failed", "reconnected", "ping failed"])
        self.assertIsNone(results[2]["last_error"])

    def test_single_failure_threshold_only_disconnects_the_failed_device(self):
        monitor = HardwareMonitor(failure_threshold=1)
        monitor.watch(self.device)
        other = Mock(port="COM2")
        other.get_dict.return_value = {"port": "COM2"}
        monitor.watch(other)
        self.device.write_read.side_effect = TimeoutError()

        with patch.object(monitor, "_create_device", side_effect=OSError("port unavailable")):
            result = monitor.poll_device_health_once()

        self.assertEqual(result["COM1"]["status"], "disconnected")
        self.assertIn("port unavailable", result["COM1"]["last_error"])
        self.assertEqual(result["COM2"]["status"], "connected")
        self.assertEqual(dict(monitor.get_devices()), {"COM1": None, "COM2": other})
        other.close_port.assert_not_called()

    def test_three_failed_polls_disconnect_then_monitor_keeps_retrying(self):
        self.device.write_read.side_effect = TimeoutError("no reply")
        failed_handles = [Mock(spec=["write_read", "close_port"]) for _ in range(3)]
        for handle in failed_handles:
            handle.write_read.side_effect = TimeoutError("still offline")
        recovered = Mock()
        with patch.object(self.monitor, "_create_device", side_effect=[*failed_handles, recovered]):
            for count, status in enumerate(("ping failed", "ping failed", "disconnected"), 1):
                result = self.poll()
                self.assertEqual(result["status"], status)
                self.assertEqual(result["consecutive_failures"], count)
            self.assertEqual(self.monitor.get_devices(), [("COM1", None)])
            result = self.poll()

        for handle in failed_handles:
            handle.write_read.assert_called_once_with("PING", timeout_sec=0.25)
            handle.close_port.assert_called_once_with()
        self.assertEqual(result["status"], "reconnected")
        self.assertEqual(result["consecutive_failures"], 0)
        self.assertIsNone(result["last_error"])
        self.assertEqual(self.monitor.get_devices(), [("COM1", recovered)])

    def test_replacements_are_cleaned_on_retry_failed_ping_and_shutdown(self):
        self.device.write_read.side_effect = TimeoutError()
        first, rejected, last = Mock(), Mock(), Mock()
        first.write_read.side_effect = [None, TimeoutError()]
        rejected.write_read.side_effect = TimeoutError()
        with patch.object(self.monitor, "_create_device", side_effect=[first, rejected, last]):
            self.assertEqual(self.poll()["status"], "reconnected")
            self.assertEqual(self.poll()["status"], "ping failed")
            first.cleanup.assert_called_once_with()
            rejected.cleanup.assert_called_once_with()
            self.assertEqual(self.poll()["status"], "reconnected")
        last.cleanup.assert_not_called()
        self.monitor.close_replacements()
        self.monitor.close_replacements()
        last.cleanup.assert_called_once_with()
        self.device.cleanup.assert_not_called()
