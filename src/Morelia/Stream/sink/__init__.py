from importlib import import_module as _import_module

from Morelia.Stream.sink.sink_interface import SinkInterface

_SINK_MODULES = {
    "InfluxSink": "influx_sink",
    "CSVSink": "csv_sink",
    "EDFSink": "edf_sink",
    "PvfsSink": "pvfs_sink",
    "QuestSink": "quest_sink",
    "BufferSink": "buffer_sink",
    "UDPSink": "udp_sink",
    "OSCSink": "osc_sink",
    "PlotSink": "plot_sink",
    "PlotDisplay": "plot_sink",
}

# Keep wildcard imports compatible without loading the optional Qt plotting backend.
__all__ = [
    "SinkInterface", "InfluxSink", "CSVSink", "EDFSink", "PvfsSink",
    "QuestSink", "BufferSink", "UDPSink", "OSCSink",
]


def __getattr__(name: str):
    """Load a sink's dependencies only when a caller requests that sink."""
    module_name = _SINK_MODULES.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    sink = getattr(_import_module(f".{module_name}", __name__), name)
    globals()[name] = sink
    return sink


def __dir__():
    return sorted(set(globals()) | _SINK_MODULES.keys())
