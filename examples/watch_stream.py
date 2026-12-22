"""Run from the Morelia folder with python -m examples.watch_stream."""

import argparse
from time import monotonic

from Morelia.Stream.data_flow import DataFlow
from Morelia.Watchdog.watchdog import Watchdog
from tests.Watchdog.rate_replay import make_8401hr


def main():
    parser = argparse.ArgumentParser(description="Monitor a simulated 8401HR for ten seconds.")
    parser.add_argument("--stop-early", action="store_true", help="End the stream after three seconds.")
    args = parser.parse_args()

    pod = make_8401hr(1000)
    flowgraph = DataFlow([(pod, [])])
    watchdog = Watchdog(
        flowgraph=flowgraph,
        first_packet_timeout_sec=10,
        port_presence_checker=lambda index: True,  # The simulated POD has no USB port.
    )
    try:
        watchdog.preflight()
        flowgraph.collect(duration_sec=3 if args.stop_early else float("inf"))
        end = monotonic() + 10

        def show(report):
            stream = report["streams"][0]
            print(
                f"worker={stream['worker_status']}  "
                f"heartbeat={stream['heartbeat']}  "
                f"action={stream['action']}"
            )
            if monotonic() >= end:
                watchdog.stop()

        watchdog.run(stream_interval=1, report_interval_sec=1, on_result=show)
    finally:
        watchdog.close()


if __name__ == "__main__":
    main()
