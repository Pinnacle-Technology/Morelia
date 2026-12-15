"""Exercise the real 8206HR startup and sink constructors without a device."""

from importlib import import_module
import runpy
import sys
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile

from Morelia.Devices import Pod8206HR
from Morelia.Stream.sink import EDFSink, PlotSink, PvfsSink, UDPSink


@pytest.fixture
def pod(monkeypatch):
    pod = Pod8206HR.__new__(Pod8206HR)
    pod._port = pod._manager = pod._sample_rate = None
    pod._port_value = pod._device_name = "mock"
    pod._use_d2xx = True
    pod._baudrate = 115200
    pod._preamp_gain = 100
    pod._max_sample_rate = 2000
    pod.open_port = Mock(side_effect=lambda: setattr(pod, "_port", Mock()))
    pod.write_packet = Mock()
    pod.read_pod_packet = Mock(side_effect=TimeoutError)
    pod.apply_config = Mock()

    def reply(command, payload=None, **kwargs):
        assert pod.port_inst is not None, "command queued before worker startup"
        return SimpleNamespace(payload={"TYPE": (48,), "SET SAMPLE RATE": (),
                                        "GET SAMPLE RATE": (2000,)}[command])

    pod.write_read = Mock(side_effect=reply)
    monkeypatch.setattr("Morelia.Devices.PodDevice_8206HR.time.sleep", lambda _: None)
    return pod


def test_serial_port_stays_open_and_stale_cache_is_refreshed(pod):
    pod._use_d2xx = False
    port = pod._port = Mock()
    pod._sample_rate = (400,)
    assert pod.prepare_sample_rate(2000) == 2000
    assert pod.port_inst is port
    pod.open_port.assert_not_called()
    assert pod.write_read.call_args_list == [call("SET SAMPLE RATE", (2000,)), call("GET SAMPLE RATE")]


def test_rate_mismatch_writes_verified_pvfs_metadata(pod, tmp_path):
    path = str(tmp_path / "verified.pvfs")
    pod.prepare_sample_rate(1000)
    with PvfsSink(path, pod) as sink:
        for i in range(10):
            sink.flush(1_700_000_000_000_000_000 + i * 500_000, SimpleNamespace(ch0=i, ch1=i, ch2=i))
    with PvfsDataFile(read_only=True) as recording:
        assert recording.open(path)
        assert [channel.data_rate for channel in recording.get_channels()] == [2000] * 3


@pytest.mark.parametrize("reply", [(), (0,), (99,), (2001,), ("1000",), (None,), (1000, 2000)])
def test_invalid_readback_clears_cache_and_releases_deferred_port(pod, reply):
    pod._sample_rate = (400,)
    pod.write_read.side_effect = [SimpleNamespace(payload=reply)]
    with pytest.raises(ValueError, match="sample rate response"):
        pod.prepare_sample_rate()
    assert pod.port_inst is None
    assert "sample_rate" not in pod.get_dict()


@pytest.fixture
def example(monkeypatch, pod):
    def load(kind, *args):
        module = import_module(f"examples.device_examples.8206HR_scripts.8206_{kind}_stream")
        monkeypatch.setattr(sys, "argv", [module.__file__, *args])
        monkeypatch.setattr(module, "list_d2xx_devices", lambda: [{"serial": b"mock"}])
        monkeypatch.setattr(module, "Pod8206HR", Mock(return_value=pod))
        monkeypatch.setattr(module, "DataFlow", Mock())
        if kind == "plot":
            monkeypatch.setattr(module, "PlotDisplay", Mock())
            monkeypatch.setattr(module, "mp", Mock())
        return module
    return load


@pytest.mark.parametrize("kind", ["plot", "pvfs"])
@pytest.mark.parametrize("override", [False, True])
def test_verified_rate_reaches_sinks_worker_and_status(example, pod, kind, override, tmp_path, capsys, caplog):
    config = tmp_path / "config.toml"
    config.write_text("[sample_rate]\nsample_rate = 400\n")
    args = ["--load-config", str(config)]
    if override:
        args.extend(["--sample-rate", "1000"])
    if kind == "pvfs":
        args.extend(["--duration", "1"])
    module = example(kind, *args)
    module.main()
    requested = 1000 if override else 400
    assert call("SET SAMPLE RATE", (requested,)) in pod.write_read.call_args_list
    assert f"Requested {requested} sps" in caplog.text
    assert "2000 Hz" in capsys.readouterr().out
    [(device, [sink])] = module.DataFlow.call_args.args[0]
    assert isinstance(sink, PlotSink if kind == "plot" else PvfsSink)
    assert device.port_inst is None
    assert device.get_dict()["sample_rate"] == device.sample_rate == 2000


@pytest.mark.parametrize("kind", ["plot", "pvfs", "udp"])
def test_missing_readback_aborts_before_collection(example, pod, kind):
    reply = pod.write_read.side_effect

    def timeout(command, *args, **kwargs):
        if command == "GET SAMPLE RATE":
            raise TimeoutError(command)
        return reply(command, *args, **kwargs)

    pod.write_read.side_effect = timeout
    module = example(kind)
    with pytest.raises(SystemExit) as error:
        module.main()
    assert error.value.code
    module.DataFlow.assert_not_called()
    assert pod.port_inst is None
    assert "sample_rate" not in pod.get_dict()


def test_udp_reads_current_rate_during_type_check(example, pod):
    module = example("udp", "--duration", "1")
    module.main()
    pod.open_port.assert_called_once()
    assert pod.write_read.call_args_list == [call("TYPE", timeout_sec=5), call("GET SAMPLE RATE")]
    [(device, [sink])] = module.DataFlow.call_args.args[0]
    assert isinstance(sink, UDPSink)
    assert device.port_inst is None
    assert device.get_dict()["sample_rate"] == 2000


def test_d2xx_edf_reads_current_rate_before_sink(monkeypatch, pod):
    flow = Mock()
    monkeypatch.setattr("Morelia.Devices.SerialPorts.d2xx_helpers.list_d2xx_devices",
                        lambda: [dict(index=0, serial=b"mock", description=b"8206HR")])
    monkeypatch.setattr("Morelia.Devices.Pod8206HR", Mock(return_value=pod))
    monkeypatch.setattr("Morelia.Stream.data_flow.DataFlow", flow)
    runpy.run_module("examples.d2xx_example", run_name="__main__")
    pod.write_read.assert_called_once_with("GET SAMPLE RATE")
    [(device, [sink])] = flow.call_args.args[0]
    assert isinstance(sink, EDFSink)
    assert device.port_inst is None
    assert device.get_dict()["sample_rate"] == 2000
