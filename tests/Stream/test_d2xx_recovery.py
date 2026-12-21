"""D2XX port matching and stream restart with Windows FTDI identifiers."""

from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from Morelia.Devices import Pod8401HR
from Morelia.Devices.SerialPorts import d2xx_helpers
from Morelia.Stream import source, timing
from tests.Stream.missing_data_replay import Clock, Recorder, pod, sample


@pytest.mark.parametrize(("port", "expected"), [
    ("FT123", True),
    ("ft123", True),
    ("FT245R USB FIFO", True),
    ("2", True),
    ("FT12", False),
    ("FT999", False),
])
@pytest.mark.parametrize("as_bytes", [True, False], ids=["bytes", "text"])
def test_d2xx_port_matches_complete_identifier(monkeypatch, port, expected, as_bytes):
    entry = {"index": 2, "serial": "FT123", "description": "FT245R USB FIFO"}
    if as_bytes:
        entry["serial"] = entry["serial"].encode()
        entry["description"] = entry["description"].encode()
    monkeypatch.setattr(d2xx_helpers, "list_d2xx_devices", lambda: [entry])
    assert source._source_port_is_present(SimpleNamespace(_use_d2xx=True), port) is expected


def test_stream_reopens_when_byte_serial_returns_at_another_index():
    device = pod(Pod8401HR, 2000)
    device._port = object()
    device._use_d2xx = True
    device.port = "FT123"
    device._source_recovery_window_sec = 2
    clock, stop, record, events = Clock(), Event(), Recorder(), []
    other = {"index": 0, "serial": b"FT456"}
    returned = {"index": 1, "serial": b"FT123"}
    inventories = [[other], [other, returned]]
    poll_ns = 250_000_000

    def read(**kwargs):
        clock.ns += poll_ns
        if clock.ns == poll_ns:
            return sample(10)
        if device.open_port.called:
            stop.set()
            return sample(0)
        raise TimeoutError("USB disconnected")

    device.read_pod_packet_streaming = read
    with (patch.object(source, "time", clock),
          patch.object(timing, "time", clock),
          patch.object(source, "threading"),
          patch.object(d2xx_helpers, "list_d2xx_devices", side_effect=inventories) as inventory):
        source.get_data(3, stop, device, [record], on_source_error=events.append)

    assert inventory.call_count == 2
    device.open_port.assert_called_once_with()
    device.write_packet.assert_any_call("STREAM", 1)
    assert events[-1]["state"] == "recovered"
    assert record.rows[-1][1].packet_counter == 0
