"""Watchdog lifecycle and reporting without processes or device I/O."""

from unittest import TestCase
from unittest.mock import Mock, patch

from Morelia.Watchdog.watchdog import Watchdog


class TestWatchdogContracts(TestCase):
    def test_close_only_stops_attached_streams(self):
        unrelated = Mock()
        source = Mock()
        flow = Mock(_network=[(source, [])])
        monitor = Mock(flowgraph=flow)
        monitor.get_all_stream_status.return_value = []
        monitor.get_all_streams_index.return_value = [0]
        watchdog = Watchdog(flow, dataflow_monitor_factory=Mock(return_value=monitor))

        with patch("multiprocessing.active_children", return_value=[unrelated]):
            watchdog.close()

        monitor.stop_stream.assert_called_once_with(0)
        monitor.close.assert_called_once_with()
        source.cleanup.assert_called_once_with()
        unrelated.terminate.assert_not_called()
        unrelated.join.assert_not_called()
