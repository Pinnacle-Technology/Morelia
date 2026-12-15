"""Hardware-free 8401-HR throughput experiments (ordinary CPython).

Exercises the real 31-byte reader, packet decoder, Rx pipeline, PlotSink,
Qt/pyqtgraph display and native PVFS storage. Only the device/driver is simulated.
Rates are frames/s = samples/s PER CHANNEL. Results are not hardware limits.

Run from the repository root with its virtualenv. Default Qt platform is offscreen;
use --visible for on-screen rendering. Prototype switches affect this process and
its children only, never installed packages or production source files.
"""
from __future__ import annotations

import argparse
import cProfile
import importlib.metadata
import inspect
import io
import json
import logging
import math
import multiprocessing as mp
import os
from pathlib import Path
import platform
import pstats
import queue
import struct
import sys
import time
import textwrap
import traceback
import zlib

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT))
# Resolve before importing Morelia, which eagerly imports PvfsSink. Spawned
# processes inherit the environment override. Never modify the external repo.
if "--pvfs-source" in sys.argv:
    os.environ["MORELIA_BENCH_PVFS_SOURCE"] = sys.argv[sys.argv.index("--pvfs-source")+1]
if os.environ.get("MORELIA_BENCH_PVFS_SOURCE"):
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(Path(os.environ["MORELIA_BENCH_PVFS_SOURCE"]).resolve()))

from Morelia.Devices import Pod8401HR
from Morelia.packet import PrimaryChannelMode, SecondaryChannelMode
from Morelia.packet.data import DataPacket8401HR
from Morelia.Stream.source import get_data
from Morelia.Stream.sink.pvfs_sink import PvfsSink, _pvfs_writer_target
from tests.mocks.packet.data.MockDataPacket8401HR import MockDataPacket8401HR


def frames():
    return [MockDataPacket8401HR(
        ch0=120000+i, ch1=125000+2*i, ch2=130000+3*i, ch3=135000+4*i,
        packet_number=i, seed=0).to_bytes() for i in range(256)]


def packet(raw):
    return DataPacket8401HR((10,)*4, (5,)*4, (PrimaryChannelMode.EEG_EMG,)*4,
                            (SecondaryChannelMode.DIGITAL,)*6, raw)


class ReplayPort:
    """Clock-paced source with an UNBOUNDED simulated receive buffer.

    Backlog records what finite hardware buffers might lose. Synthetic call cost
    is a sensitivity experiment, not a measured FTDI latency. Prebuilt frames
    exclude waveform generation from the timing. Optional reads coalesce complete
    frames at this boundary, not real D2XX calls.
    """
    def __init__(self, rate, count, stop, paced, call_us=0, block_frames=1):
        self.rate, self.count, self.stop = rate, count, stop
        self.paced, self.call_us, self.block_frames = paced, call_us, block_frames
        self.data = frames()
        self.index = self.calls = self.max_backlog = 0
        self.start = self.end = None


    def read_available(self, max_bytes, timeout_sec=0.2):
        now = time.perf_counter()
        if self.start is None:
            self.start = now
        amount = min(max_bytes // 31, self.block_frames, self.count-self.index)
        if self.paced:
            due = self.start + (self.index+amount)/self.rate
            delay = due-now
            if delay > 0:
                time.sleep(delay)
            now = time.perf_counter()
            available = min(self.count, int((now-self.start)*self.rate))
            self.max_backlog = max(self.max_backlog, available-self.index)
        self.calls += 1
        if self.call_us:
            until = time.perf_counter() + self.call_us/1e6
            while time.perf_counter() < until:
                pass
        raw = b"".join(self.data[i % 256] for i in range(self.index, self.index + amount))
        self.index += amount
        return raw


class ReplayPod(Pod8401HR):
    def __init__(self, port, rate, warmup=0):
        # Intentionally bypass hardware configuration and control-queue servers.
        self._port = port
        self._sample_rate = (rate,)
        self._device_name = "8401HR-replay"
        self._channel_labels = ("A", "B", "C", "D")
        self._preamp = None
        self.decoded = 0
        self._stream_packet_factory = self._decode
        self.warmup = warmup

    def _decode(self, raw):
        # End after decoding the last frame, not after fetching the final batch.
        self.decoded += 1
        if self.decoded == self._port.count:
            self._port.end = time.perf_counter()
            self._port.stop.set()
        return packet(raw)

    def __enter__(self):
        if self.warmup:
            time.sleep(self.warmup)
        return self

    def __exit__(self, *args):
        return False

    def close_port(self):
        pass

    def obtain_read_queue(self):
        return queue.Queue()

    def check_write_queue(self):
        pass


def install_bulk_pvfs():
    """Replace ONLY the scalar payload loop in the loaded PVFS implementation.

    Preserves version-specific reopen, EOF, header and error handling logic.
    This intentionally narrow source transformation is experimental and refuses
    an unfamiliar implementation. It edits no source files.
    """
    import numpy as np
    from pvfs_tools.Core.indexed_data_file import IndexedDataFile
    from pvfs_tools.Core.CRC32 import CRC32
    for b in (b"", b"123456789", bytes(range(256)), struct.pack("<4f", 1, -2, math.nan, 0)):
        assert CRC32.calculate_crc32(b) == zlib.crc32(b)
    original = IndexedDataFile._write_block_to_idat
    if getattr(original, "_benchmark_bulk", False):
        return
    source = textwrap.dedent(inspect.getsource(original))
    if "zlib.crc32(payload)" in source:
        return  # pypvfs 1.1.0 already writes contiguous payloads
    start = "        crc_calc = CRC32()\n"
    end = "        self._pending_block_crc = crc_calc.get_crc()\n"
    assert source.count(start) == source.count(end) == 1, "Unrecognized PVFS implementation"
    lo, hi = source.index(start), source.index(end)+len(end)
    replacement = '''        payload = np.asarray(float_list, dtype="<f4").tobytes()
        if payload and self._data_file.write(payload, len(payload)) != len(payload):
            raise RuntimeError("Failed to write sample block")
        self._pending_block_crc = zlib.crc32(payload)
'''
    namespace = dict(original.__globals__, np=np, zlib=zlib)
    exec(compile(source[:lo]+replacement+source[hi:], "<benchmark PVFS bulk payload>", "exec"), namespace)
    updated = namespace[original.__name__]
    updated._benchmark_bulk = True
    IndexedDataFile._write_block_to_idat = updated


def prototype_writer(*args):
    install_bulk_pvfs()
    _pvfs_writer_target(*args)


class MeasuredPvfsSink(PvfsSink):
    def __init__(self, path, pod, writer, batch, bulk):
        super().__init__(path, pod, use_writer_process=writer)
        self._batch_size = batch
        self.max_queue = self.accepted = 0
        self.bulk = bulk
        self.queue_history = []
        self.last_observation = 0
        self.queue_at_stop = self.writer_exitcode = None

    def __enter__(self):
        import Morelia.Stream.sink.pvfs_sink as mod
        if self.bulk:
            install_bulk_pvfs()
        if self._use_writer_process and self.bulk:
            mod._pvfs_writer_target = prototype_writer
        return super().__enter__()

    def flush(self, ts, pkt):
        super().flush(ts, pkt)
        self.accepted += 1
        if self._writer_queue is not None and self.accepted % 1024 == 0:
            size = self._writer_queue.qsize()
            self.max_queue = max(self.max_queue, size)
            now = time.perf_counter()
            if now-self.last_observation >= 1:
                self.queue_history.append([now-self.pod._port.start, size])
                self.last_observation = now

    def __exit__(self, *args):
        writer = self._writer_proc
        if self._writer_queue is not None:
            self.queue_at_stop = self._writer_queue.qsize()
        result = super().__exit__(*args)
        self.writer_exitcode = writer.exitcode if writer else None
        return result


def verify_file(path, expected_count):
    import numpy as np
    from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
    ref = np.array([[getattr(packet(raw), f"ch{c}") for c in range(4)]
                    for raw in frames()], dtype=np.float32)
    channels = []
    with PvfsDataFile(read_only=True) as saved:
        if not saved.open(str(path)):
            raise RuntimeError(f"Cannot reopen PVFS output: {saved.last_error}")
        for c, info in enumerate(saved.get_channels()):
            ch = saved.open_channel_by_id(info.id)
            _, values = ch.get_data(ch.get_start_time(), ch.get_end_time())
            actual = np.asarray(values, dtype=np.float32)
            expected = ref[np.arange(len(actual)) % 256, c]
            channels.append({"samples": len(actual), "nan": int(np.isnan(actual).sum()),
                             "values_and_order_ok": bool(np.array_equal(actual, expected))})
    return {"channels": channels, "ok": len(channels) == 4 and all(
        c["samples"] == expected_count and c["values_and_order_ok"] for c in channels)}


def acquisition(config, plot_queue, results):
    class TimingWarnings(logging.Handler):
        resyncs = 0

        def emit(self, record):
            # Count events from the subscription summary even when individual
            # log messages were suppressed or classified as buffered delays.
            self.resyncs += getattr(record, "counter_resyncs", 0)

    warnings = TimingWarnings()
    logger = logging.getLogger("Morelia.Stream.timing")
    logger.setLevel(logging.INFO)
    logger.addHandler(warnings)
    logger.propagate = False
    try:
        rate, count = config["rate"], int(config["rate"]*config["seconds"])
        stop = mp.Event()
        port = ReplayPort(rate, count, stop, config["paced"],
                          config["call_us"], config["read_frames"])
        pod = ReplayPod(port, rate, config.get("warmup", 0))
        sinks = []
        if config["plot"]:
            from Morelia.Stream.sink.plot_sink import PlotSink
            sinks.append(PlotSink(plot_queue, pod))
        pvfs = None
        if config["storage"] != "none":
            pvfs = MeasuredPvfsSink(config["pvfs_path"], pod,
                                    config["storage"] == "process",
                                    config["ipc_batch"], config["bulk_pvfs"])
            sinks.append(pvfs)
        profile = cProfile.Profile() if config["profile"] else None
        cpu_start = time.process_time()
        if profile:
            profile.enable()
        get_data(float("inf"), stop, pod, sinks)
        if profile:
            profile.disable()
            profile.dump_stats(config["profile"])
        finished = time.perf_counter()
        result = {"resyncs": warnings.resyncs, "source_samples": pod.decoded, "source_seconds": port.end-port.start,
                  "end_to_end_seconds": finished-port.start,
                  "source_sps": port.index/(port.end-port.start),
                  "end_to_end_sps": port.index/(finished-port.start),
                  "acquisition_cpu_seconds": time.process_time()-cpu_start,
                  "driver_calls": port.calls, "max_source_backlog_samples": port.max_backlog,
                  "max_source_backlog_ms": port.max_backlog/rate*1000,
                  "shutdown_seconds": finished-port.end,
                  "source_clock_start": port.start, "source_clock_end": port.end,
                  "max_writer_queue_messages": pvfs.max_queue if pvfs else None}
        if pvfs:
            result["writer_queue_history"] = pvfs.queue_history
            result["writer_queue_at_stop"] = pvfs.queue_at_stop
            result["writer_exitcode"] = pvfs.writer_exitcode
            result["verification"] = verify_file(config["pvfs_path"], count)
            result["pvfs_bytes"] = Path(config["pvfs_path"]).stat().st_size
        results.put(result)
    except BaseException:
        results.put({"error": traceback.format_exc()})


class PlotQueueMeter:
    def __init__(self, wrapped):
        self.wrapped, self.samples, self.messages = wrapped, 0, 0

    def get_nowait(self):
        msg = self.wrapped.get_nowait()
        self.messages += 1
        if msg[0] == "data":
            self.samples += len(msg[4])
        return msg


def run_case(config):
    pq, rq = mp.Queue(maxsize=2048), mp.Queue()
    worker = mp.Process(target=acquisition, args=(config, pq, rq))
    worker.start()
    started = time.perf_counter()
    ticks, intervals, tick_records = [], [], []
    answer = None
    answer_time = None
    if config["plot"]:
        from Morelia.Stream.sink.plot_sink import PlotDisplay, QtCore, QtWidgets
        app = QtWidgets.QApplication.instance() or QtWidgets.QApplication([])
        meter = PlotQueueMeter(pq)
        display = PlotDisplay(meter, window_sec=config["span"], refresh_ms=40)
        original = display._process_queue
        last = None

        def tick():
            nonlocal last
            now = time.perf_counter()
            if last is not None and display._curves:
                intervals.append(now-last)
            original()
            if display._curves:
                ticks.append(time.perf_counter()-now)
                tick_records.append((now, ticks[-1]))
            last = now

        display._process_queue = tick
        monitor = QtCore.QTimer()

        def check():
            nonlocal answer, answer_time
            if answer is None:
                try:
                    answer = rq.get_nowait()
                    answer_time = time.perf_counter()
                except queue.Empty:
                    pass
            if (answer is not None and (not worker.is_alive() or time.perf_counter()-answer_time > 3)) or time.perf_counter()-started > config["timeout"]:
                display._process_queue()
                if display._timer:
                    display._timer.stop()
                app.quit()

        monitor.timeout.connect(check)
        monitor.start(100)
        display.run()
        monitor.stop()
        try:
            display._win.hide()
            display._win.deleteLater()
        except RuntimeError:
            pass  # Qt may already delete WA_DeleteOnClose windows on quit.
        app.processEvents()
        plot_result = {"samples_received": meter.samples, "messages_received": meter.messages,
                       "redraw_count": len(ticks), "mean_tick_ms": sum(ticks)/max(1,len(ticks))*1000,
                       "max_tick_ms": max(ticks, default=0)*1000,
                       "mean_frame_interval_ms": sum(intervals)/max(1,len(intervals))*1000,
                       "max_frame_interval_ms": max(intervals,default=0)*1000}
        if answer and "source_clock_start" in answer:
            active = [(t,d) for t,d in tick_records
                      if answer["source_clock_start"] <= t <= answer["source_clock_end"]]
            late = [d for t,d in active if t >= answer["source_clock_end"]-5]
            plot_result["active_redraw_count"] = len(active)
            plot_result["active_redraw_hz"] = len(active)/answer["source_seconds"]
            plot_result["last_5s_mean_tick_ms"] = sum(late)/max(1,len(late))*1000
            plot_result["last_5s_redraw_hz"] = len(late)/min(5,answer["source_seconds"])
    else:
        try:
            answer = rq.get(timeout=config["timeout"])
        except queue.Empty:
            pass
        plot_result = None
    worker.join(timeout=5)
    if worker.is_alive():
        worker.terminate()
        worker.join(timeout=5)
    if answer is None:
        answer = {"error": "Timed out; test not completed"}
    answer.update(config)
    answer["plot_metrics"] = plot_result
    answer["worker_exitcode"] = worker.exitcode
    worker.close()
    pq.close()
    rq.close()
    return answer


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rates", nargs="+", type=int, default=[8000,12000,20000])
    p.add_argument("--pvfs-source", help="Use an isolated PVFS package/source directory")
    p.add_argument("--seconds", type=float, default=10)
    p.add_argument("--storage", choices=["none","inline","process"], default="process")
    p.add_argument("--no-plot", action="store_true")
    p.add_argument("--unpaced", action="store_true", help="Maximum software capacity, not real-time")
    p.add_argument("--bulk-pvfs", action="store_true", help="Benchmark-only contiguous native write + C CRC")
    p.add_argument("--drain-before-stop", action="store_true", help="Legacy flag, production always drains the FIFO")
    p.add_argument("--ipc-batch", type=int, default=256, help="Samples per PVFS queue item (production default 256)")
    p.add_argument("--read-frames", type=int, default=1, help="Idealized complete-frame input coalescing")
    p.add_argument("--call-us", type=float, default=0, help="Synthetic CPU cost per driver read (not measured)")
    p.add_argument("--span", type=float, default=60)
    p.add_argument("--warmup", type=float, default=0, help="Let child startup finish before simulated emission")
    p.add_argument("--visible", action="store_true")
    p.add_argument("--profile", action="store_true")
    p.add_argument("--timeout", type=float, default=180)
    p.add_argument("--output", type=Path, required=True, help="New run directory (refuses overwrite)")
    args = p.parse_args()
    if args.seconds <= 0 or min(args.rates) <= 0 or min(args.ipc_batch,args.read_frames) < 1:
        p.error("Rates, duration and batch sizes must be positive")
    os.environ.setdefault("QT_QPA_PLATFORM", "windows" if args.visible else "offscreen")
    args.output.mkdir(parents=True, exist_ok=False)
    import psutil
    metadata = {"python": sys.version, "platform": platform.platform(),
                "logical_cpus": psutil.cpu_count(), "physical_cpus": psutil.cpu_count(logical=False),
                "qt_platform": os.environ["QT_QPA_PLATFORM"],
                "packages": {n: importlib.metadata.version(n) for n in
                             ["pypvfs","numpy","pyqtgraph","PyQt6","reactivex"]}}
    import pvfs_tools.Core.pvfs_binding as binding
    import pvfs_tools.Core.indexed_data_file as indexed
    metadata["pvfs_python_source"] = indexed.__file__
    metadata["pvfs_native_library"] = str(binding._get_lib()._name)
    metadata["pvfs_source_override"] = os.environ.get("MORELIA_BENCH_PVFS_SOURCE")
    if metadata["pvfs_source_override"]:
        metadata["version_note"] = "Version comes from distribution metadata; source-only overrides may differ."
    (args.output/"environment.json").write_text(json.dumps(metadata,indent=2))
    for rate in args.rates:
        config = {"rate": rate, "seconds": args.seconds, "paced": not args.unpaced,
                  "storage": args.storage, "plot": not args.no_plot,
                  "bulk_pvfs": args.bulk_pvfs, "ipc_batch": args.ipc_batch,
                  "drain_before_stop": args.drain_before_stop,
                  "call_us": args.call_us, "read_frames": args.read_frames,
                  "span": args.span, "timeout": args.timeout,
                  "warmup": args.warmup,
                  "profile": str((args.output/f"{rate}.prof").resolve()) if args.profile else None,
                  "pvfs_path": str((args.output/f"{rate}.pvfs").resolve())}
        print("START", json.dumps(config), flush=True)
        result = run_case(config)
        (args.output/f"{rate}.json").write_text(json.dumps(result, indent=2))
        print("RESULT", json.dumps(result), flush=True)
        if args.profile and Path(config["profile"]).exists():
            out = io.StringIO()
            pstats.Stats(config["profile"],stream=out).sort_stats("cumulative").print_stats(35)
            (args.output/f"{rate}-profile.txt").write_text(out.getvalue())
        if ("error" in result or result.get("verification",{}).get("ok") is False
                or result.get("worker_exitcode") != 0
                or result.get("writer_exitcode") not in (None, 0)):
            raise SystemExit(1)


if __name__ == "__main__":
    mp.freeze_support()
    main()
