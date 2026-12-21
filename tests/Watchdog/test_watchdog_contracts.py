"""Watchdog lifecycle and reporting without processes or device I/O."""

from unittest import TestCase
from unittest.mock import Mock, patch

from Morelia.ParamSchema.ParamSchema import ParamSchema
from Morelia.Watchdog.healthSink import HealthSink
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

    def test_combined_callback_failure_is_logged_and_reporting_continues(self):
        watchdog = Watchdog(devices=[Mock(port="simulated")])
        combined = Mock(side_effect=[RuntimeError("report failed"), None])
        stream, device = Mock(), Mock()

        def tick(timeout):
            watchdog._publish_stream(0, {"stream_health": "healthy"})
            watchdog._publish_device("simulated", {"status": "connected"})

        with (patch("Morelia.Watchdog.watchdog.DeviceWatcher.start"),
              patch.object(watchdog._stop_event, "is_set", side_effect=[False, False, True]),
              patch.object(watchdog._urgent_report_event, "wait", side_effect=tick),
              self.assertLogs("Morelia.Watchdog.watchdog", level="ERROR") as logs):
            watchdog.run(on_result=combined, on_stream_result=stream,
                         on_device_result=device, verbose=True)

        self.assertEqual(combined.call_count, 2)
        self.assertEqual(stream.call_count, 2)
        self.assertEqual(device.call_count, 2)
        self.assertEqual(combined.call_args.args[0]["streams"][0]["stream_health"], "healthy")
        self.assertIn("on_result", logs.output[0])
        self.assertIn("report failed", logs.output[0])

    def test_health_sink_schema_matches_rebuild_parameters(self):
        sink = HealthSink({}, "stream0")
        self.assertIsInstance(sink.param_schema, ParamSchema)
        self.assertEqual(sink.param_schema.known, sink.get_dict().keys())
