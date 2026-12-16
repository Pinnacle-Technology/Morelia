"""Record four calibrated 8401HS channels to PVFS, optionally with a live plot.

Run without arguments for the original COM3, 2000 sps, 30-second recording.
Use --device 0 for D2XX or --com-port COM4 for a different serial port.
"""

import argparse
import logging
import math
import multiprocessing as mp
from pathlib import Path
import sys

_project_root = Path(__file__).resolve().parents[3]
for _path in (_project_root, _project_root / "src"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from Morelia.Devices import Pod8401HS, Preamp
from Morelia.Devices.SerialPorts.d2xx_helpers import list_d2xx_devices
from Morelia.packet import PrimaryChannelMode, SecondaryChannelMode
from Morelia.Stream.data_flow import DataFlow
from examples.device_examples.stream_8401 import (
    OUTPUT_RATES, configure_sample_rate, device_identity, enable_debug,
    output_sinks, run_collection,
)

_log = logging.getLogger("Morelia.8401HS")


def _build_pod(port, baudrate, use_d2xx):
    return Pod8401HS(
        port=port,
        baudrate=baudrate,
        use_d2xx=use_d2xx,
        preamp=Preamp.Preamp8406_SE4,
        primary_channel_modes=(PrimaryChannelMode.EEG_EMG,) * 4,
        secondary_channel_modes=(SecondaryChannelMode.DIGITAL,) * 6,
        ss_gain=(5,) * 4,
        preamp_gain=(10,) * 4,
    )


def _d2xx_port(index):
    # Prefer the stable serial number when the acquisition worker reopens USB.
    for device in list_d2xx_devices():
        if device["index"] == index:
            serial = device.get("serial")
            if isinstance(serial, bytes):
                serial = serial.decode("utf-8")
            return (serial or "").strip() or index
    raise ValueError(f"D2XX device index {index} not found")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    connection = parser.add_mutually_exclusive_group()
    connection.add_argument("--com-port", "-c", default="COM3", help="Serial port (default COM3)")
    connection.add_argument("--device", "-p", type=int, metavar="INDEX", help="Use a D2XX USB device by index")
    parser.add_argument("--baudrate", type=int, default=9600, help="Communication speed in baud (default 9600)")
    parser.add_argument("--sample-rate", type=int, choices=OUTPUT_RATES, default=2000,
                        help="Output samples/s per channel (default 2000). Lower rates average "
                             "groups of samples acquired at 2000 sps.")
    parser.add_argument("--duration", "-d", type=float, default=30, help="Recording time in seconds (default 30)")
    parser.add_argument("--output", "-o", default="8401HS_data.pvfs", help="PVFS output path")
    parser.add_argument("--plot", action="store_true", help="Show a live plot (requires ptech-morelia[plot])")
    parser.add_argument("--span", type=float, default=60, help="Plot window in seconds (default 60)")
    parser.add_argument("--debug", action="store_true",
                        help="Trace setup and report packet rate, reads, bytes, discarded bytes and counter gaps")
    args = parser.parse_args(argv)
    if not all(math.isfinite(v) and v > 0 for v in (args.duration, args.span)):
        parser.error("Duration and span must be positive, finite seconds.")
    if args.debug:
        enable_debug()

    use_d2xx = args.device is not None
    pod = None
    try:
        port = _d2xx_port(args.device) if use_d2xx else args.com_port
        _log.debug("Initializing port=%s D2XX=%s baudrate=%s", port, use_d2xx, args.baudrate)
        pod = _build_pod(port, args.baudrate, use_d2xx)
        rates = configure_sample_rate(pod, args.sample_rate, use_d2xx)
        preferences = rates.preferences(*device_identity(pod))
        queue = mp.Queue(maxsize=2048) if args.plot else None
        sinks = output_sinks(pod, rates, queue, args.output, preferences)
        flow = DataFlow([(pod, sinks)])
        print(f"Starting 8401HS recording on {port} at {rates.output} sps per channel "
              f"for {args.duration} s to {args.output}.", flush=True)
        run_collection(flow, pod, queue, args.duration, args.span)
    except Exception as exc:
        _log.debug("8401HS recording failed", exc_info=True)
        sys.exit(f"8401HS recording failed: {exc}")
    finally:
        if pod is not None:
            pod.cleanup()
    print("Done.")


if __name__ == "__main__":
    main()
elif __name__ == "__mp_main__" and "--debug" in sys.argv:
    enable_debug()
