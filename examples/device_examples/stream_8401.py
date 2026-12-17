"""Shared startup and analog averaging for the 8401HR and 8401HS examples."""

from contextlib import ExitStack
from copy import copy
import logging
import math
import sys
import time
from typing import NamedTuple

from Morelia.Devices import Pod8401HS
from Morelia.Stream.sink import PvfsSink, SinkInterface
from Morelia.ParamSchema.ParamSchema import ParamSchema


_log = logging.getLogger("Morelia.8401")
SYSTEM_MIN = 2000
# Sirenia's shared 8401 HS/HR DesiredSampleRates and SampleRateFactorTable.
OUTPUT_RATES = (1, 10, 25, 125, 250, 500, 1000, 2000, 5000, 10000, 20000)


def enable_debug():
    logging.basicConfig(format="%(asctime)s %(processName)s[%(process)d] %(name)s %(message)s")
    for name in (_log.name, "Morelia.8401HR", "Morelia.8401HS",
                 "Morelia.Stream.source", "Morelia.Stream.sink.pvfs_sink",
                 "Morelia.Stream.timing", "Morelia.Devices.BasicPodProtocol"):
        logging.getLogger(name).setLevel(logging.DEBUG)


def model_name(pod):
    return "8401HS" if isinstance(pod, Pod8401HS) else "8401HR"


def device_identity(pod):
    """Query the product and serial numbers for PVFS after stopping streaming."""
    opened_here = pod.port_inst is None
    if opened_here:
        pod.open_port()
    try:
        try:
            product = pod.type
        except Exception as exc:
            _log.debug("Device type query failed: %r", exc)
            product = 35 if isinstance(pod, Pod8401HS) else 49
        try:
            serial = pod.id
        except Exception as exc:
            _log.debug("Device ID query failed: %r", exc)
            serial = 0
        return product, serial
    finally:
        if opened_here:
            pod.close_port()


class SampleRates(NamedTuple):
    system: int
    output: int

    def preferences(self, product_number, serial_number):
        """Sirenia stores the system rate separately from the per-channel rate."""
        label = f"{self.output // 1000} kHz" if self.output % 1000 == 0 else f"{self.output} Hz"
        device = {"ProductNumber": product_number, "SerialNumber": serial_number}
        return [
            dict(device, name="SampleRate", type="uint16", value=str(self.system)),
            *(dict(device, name=f"Channel_{i}_DesiredSampleRate", type="string", value=label)
              for i in range(4)),
        ]


def configure_sample_rate(pod, requested: int, use_d2xx: bool) -> SampleRates:
    """Leave the device and counter timing at the verified system rate."""
    if requested not in OUTPUT_RATES:
        raise ValueError(f"Choose a {model_name(pod)} output rate from {OUTPUT_RATES}, got {requested!r}")
    requested = int(requested)
    target = max(SYSTEM_MIN, requested)
    port_was_open = pod.port_inst is not None
    _log.debug("Requested output=%s sps, setting system=%s sps", requested, target)
    try:
        if not port_was_open:
            pod.open_port()
        try:
            pod.write_packet("STREAM", 0)
            time.sleep(0.1)
            while True:
                try:
                    pod.read_pod_packet(timeout_sec=0.1)
                except TimeoutError:
                    break  # The input buffer is empty.
        except Exception as exc:
            print(f"Warning: Could not stop streaming before setting the rate: {exc}", file=sys.stderr)

        try:
            pod.write_read("SET SAMPLE RATE", (target,), timeout_sec=5)
        except Exception as exc:
            print(f"Warning: Could not set system rate to {target} sps: {exc}", file=sys.stderr)
        system = pod.write_read("GET SAMPLE RATE", timeout_sec=5).payload[0]
        if not isinstance(system, int) or system <= 0:
            raise ValueError(f"Invalid system rate from device: {system!r}")
        if system != target:
            print(f"Warning: Requested system rate {target} sps but the device reports "
                  f"{system} sps.", file=sys.stderr)
        output = requested if requested < SYSTEM_MIN else system
        if system % output:
            raise ValueError(f"Cannot average {system} sps into whole groups for {output} sps")
        pod._sample_rate = (system,)
        _log.debug("Verified system=%s sps, output=%s sps", system, output)
        if output < system:
            print(f"{model_name(pod)} oversampling at {system} sps per channel. Averaging every "
                  f"{system // output} samples to produce {output} sps per channel.", flush=True)
        return SampleRates(system, output)
    finally:
        if not port_was_open and use_d2xx and pod.port_inst is not None:
            pod.close_port()
            _log.debug("Closed D2XX port after sample rate setup")


def output_sinks(pod, rates: SampleRates, queue=None, file_path=None, device_preferences=None):
    """Share one averaging step between the live plot and optional recording."""
    reduce_rate = rates.output < rates.system
    sinks = []
    if queue is not None:
        from Morelia.Stream.sink import PlotSink
        # At 1 sps the default startup skip and queue chunk would hide a short run.
        plot_options = {}
        if reduce_rate:
            plot_options = {"chunk_samples": max(1, rates.output // 20), "skip_initial_samples": 0}
        sinks.append(PlotSink(queue, pod, **plot_options))
    if file_path is not None:
        sinks.append(PvfsSink(file_path, pod, use_writer_process=queue is not None,
                              device_preferences=device_preferences))
    if not sinks:
        raise ValueError("Select a live plot or a PVFS output file.")
    if not reduce_rate:
        return sinks
    targets = [(type(sink), sink.get_dict()) for sink in sinks]
    return [AveragingSink(pod, rates, targets)]


class AnalogSample(NamedTuple):
    ch0: float
    ch1: float
    ch2: float
    ch3: float


class AveragingSink(SinkInterface):
    """Average complete, non-overlapping groups after raw packet gap detection."""

    def __init__(self, pod, rates, targets):
        if pod.sample_rate != rates.system:
            raise ValueError(f"{model_name(pod)} system rate changed from {rates.system} to "
                             f"{pod.sample_rate} sps during startup")
        self.pod = pod
        self.rates = rates
        self.targets = targets
        self.factor = rates.system // rates.output

    def get_dict(self):
        # DataFlow supplies the worker's newly opened device separately.
        return {"rates": self.rates, "targets": self.targets}

    @property
    def param_schema(self) -> ParamSchema:
        return ParamSchema(required=frozenset({"rates", "targets"}), optional=frozenset(), validators={})

    def __enter__(self):
        # Only the downstream sinks see the output rate. Never change the
        # acquisition device's rate or send another hardware command.
        output_pod = copy(self.pod)
        output_pod._sample_rate = (self.rates.output,)
        self.count = 0
        self.sums = [0.0] * 4
        with ExitStack() as stack:
            self.sinks = [stack.enter_context(cls(pod=output_pod, **kwargs))
                          for cls, kwargs in self.targets]
            self.stack = stack.pop_all()
        return self

    def flush(self, timestamp, packet):
        self.count += 1
        missing = getattr(packet, "is_missing", False)
        if missing:
            # Sirenia resets the partial sum across a gap but keeps its phase.
            self.sums = [0.0] * 4
        else:
            for i, value in enumerate((packet.ch0, packet.ch1, packet.ch2, packet.ch3)):
                self.sums[i] += value
        if self.count < self.factor:
            return

        if missing:
            sample = AnalogSample(math.nan, math.nan, math.nan, math.nan)
        else:
            sample = AnalogSample(*(total / self.factor for total in self.sums))
        self.count = 0
        self.sums = [0.0] * 4
        # Sirenia timestamps a completed average at its last input sample.
        for sink in self.sinks:
            sink.flush(timestamp, sample)

    def __exit__(self, *args):
        # A trailing incomplete group has no output timestamp.
        return self.stack.__exit__(*args)


def run_collection(flow, pod, queue, duration, span):
    """Measure duration in the acquisition worker and report failed startup."""
    try:
        if queue is not None:
            from Morelia.Stream.sink import PlotDisplay
            display = PlotDisplay(queue, window_sec=span, refresh_ms=40)
            from pyqtgraph.Qt import QtCore, QtWidgets
            app = QtWidgets.QApplication.instance() or QtWidgets.QApplication([])
            timer = QtCore.QTimer()

            def check_worker():
                code, = flow.worker_exitcodes
                if code is None:
                    return
                timer.stop()
                if code:
                    app.quit()
                else:
                    print("Recording stopped. Close the plot window to exit.", flush=True)

            timer.timeout.connect(check_worker)

        _log.debug("Starting acquisition worker, duration=%s s", duration)
        flow.collect(duration_sec=duration)
        if queue is None:
            while flow.worker_exitcodes[0] is None:
                time.sleep(0.1)
        else:
            timer.start(250)
            display.run()
            timer.stop()
    finally:
        # Allow time for the device to stop and the writer to finish its own join.
        flow.stop_collection(join_timeout_sec=20)

    code, = flow.worker_exitcodes
    _log.debug("Acquisition worker exited with code %s", code)
    if code != 0:
        raise RuntimeError(f"{model_name(pod)} acquisition failed (exit code {code}). "
                           "Check the worker error above.")
