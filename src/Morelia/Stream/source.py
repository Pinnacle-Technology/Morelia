"""Functions for getting streaming data from a POD device using `ReactiveX (RxPy) <https://rxpy.readthedocs.io/en/latest/index.html>`_."""

__author__      = 'James Hurd'
__maintainer__  = 'James Hurd'
__credits__     = ['James Hurd', 'Sam Groth', 'Thresa Kelly', 'Seth Gabbert']
__license__     = 'New BSD License'
__copyright__   = 'Copyright (c) 2023, Thresa Kelly'
__email__       = 'sales@pinnaclet.com'

#environment imports
import logging
import signal
import sys
import traceback
from multiprocessing import Event
import threading
import time
from functools import partial
from contextlib import ExitStack

#local imports
from Morelia.Devices import Pod8206, Pod8206HR, AcquisitionDevice

from Morelia.packet import ControlPacket
from Morelia.Stream.timing import COUNTER_DEVICES, timestamp_with_counters

import reactivex as rx
from reactivex import operators as ops
from reactivex.operators import do_action

_log = logging.getLogger(__name__)

# Optional: schedulers for observe_on (decouple slow sinks from emission thread)
def _scheduler_for(spec):  # noqa: C901
    """Return a scheduler for the given spec, or None. Used by sinks that set observe_on_scheduler."""
    if spec is None:
        return None
    if spec == "thread_pool":
        try:
            from reactivex.scheduler import ThreadPoolScheduler
            return ThreadPoolScheduler()
        except ImportError:
            return None
    if spec == "new_thread":
        try:
            from reactivex.scheduler import NewThreadScheduler
            return NewThreadScheduler()
        except ImportError:
            return None
    return None

#TODO: __all__ to tell us what to export.

#TODO: type hints
#reactivex operator to timestamp packets as we get them based on the average observed sample
#rate (# total packets/time elapsed). this way, our timestamps are more evenly distributed
#and more closely resemble the time at which they were read from the device (as opposed
#to things like transfer and buffering delays by the OS/USB messign with things.
def _timestamp_8206_batches(sample_rate: int):
    """Timestamp legacy batches at the assigned sample rate.

    The 8206 has no packet sequence counter. Its sample_count is only the
    received batch length, not a hardware acquisition counter. Keep this fixed
    rate path separate from counter-based loss detection used by other devices.
    """
    def operator(source):
        def subscribe(observer, scheduler=None):
            start = None
            samples = 0

            def on_next(packet):
                nonlocal start, samples
                if start is None:
                    start = time.time_ns()
                observer.on_next((start + round(samples * 1e9 / sample_rate), packet))
                samples += packet.sample_count

            return source.subscribe(on_next, observer.on_error, observer.on_completed,
                                    scheduler=scheduler)
        return rx.create(subscribe)
    return operator


def _timestamp_via_adjusted_sample_rate(starting_sample_rate: int):
    def _timestamp_via_adjusted_sample_rate_operator(source):
        def subscribe(observer, scheduler=None):

            # Ensure starting_sample_rate is valid (must be > 0)
            # Store a safe fallback value that won't be modified
            safe_sample_rate = starting_sample_rate if starting_sample_rate and starting_sample_rate > 0 else 1000
            
            observer.sample_rate = safe_sample_rate
            observer.time_at_last_update = time.perf_counter()
            observer.starting_time = time.perf_counter()
            observer.last_timestamp = time.time_ns()
            observer.packet_count = 0
            
            def on_next(value):
                now_real_time_ns = time.time_ns()
                # Guard against division by zero if sample_rate is invalid
                if observer.sample_rate <= 0:
                    observer.sample_rate = safe_sample_rate  # Reset to safe fallback value
                
                # Ensure sample_rate is still valid before division
                if observer.sample_rate > 0:
                    predicted = int(observer.last_timestamp + (10**9 / observer.sample_rate))
                else:
                    predicted = now_real_time_ns  # Fallback if sample_rate is still invalid
                    
                drift = now_real_time_ns - predicted

                correction_factor = 0.005

                #add on a fraction of the sample rate to last timestamp, plus drift correction
                observer.last_timestamp = int(predicted + (drift * correction_factor))

                # timestamps used to be this, without correction factors:
                # observer.last_timestamp = int(observer.last_timestamp + (10**9 / observer.sample_rate))

                # if predicted time is greater than current time, reset time stamps
                if observer.last_timestamp > now_real_time_ns: 
                    observer.last_timestamp = now_real_time_ns

                observer.packet_count += 1

                # if it's been more than a second...
                if time.perf_counter() - observer.time_at_last_update >= 1:
                    
                    # adjust sample rate to be closer to what we are actually getting
                    # Guard against division by zero if time difference is too small
                    time_diff = time.perf_counter() - observer.starting_time
                    if time_diff > 0.001 and observer.packet_count > 0:  # At least 1ms elapsed and packets received
                        new_rate = observer.packet_count / time_diff
                        # Ensure calculated rate is valid (must be > 0)
                        if new_rate > 0:
                            observer.sample_rate = new_rate
                        else:
                            observer.sample_rate = safe_sample_rate  # Fallback if calculation gives invalid value
                    # If time_diff is too small or no packets, keep current sample_rate
                
                    observer.time_at_last_update = time.perf_counter()

                # send packet and timestamp on its way.
                observer.on_next((observer.last_timestamp, value))

            return source.subscribe(on_next,
                observer.on_error,
                observer.on_completed,
                scheduler=scheduler)
        return rx.create(subscribe)
    return(_timestamp_via_adjusted_sample_rate_operator)

#TODO: type hints
#function used by reactivex to create an observable from a packet stream from an acquisition device.
def _stream_from_pod_device(pod: AcquisitionDevice, duration: float, manual_stop_event: Event):
    # Use fixed-size streaming read when available (1-2 read() per packet instead of many) for higher throughput
    read_fn = getattr(pod, "read_pod_packet_streaming", None)
    use_streaming = callable(read_fn)
    stream_timeout_sec = 0.2  # polling interval, not the threshold for a stalled stream
    stall_warning_sec = 2.0

    def _stream_from_pod_device_observable(observer, scheduler) -> None:
        timeout_message_shown = False  # only print first timeout so we don't forget it's there
        received_data = False
        startup_grace_sec = 2.0 if isinstance(pod, Pod8206HR) else 0.0
        _log.debug("Starting stream, waiting for first data packet")
        with pod:
            stream_start_time : float = time.perf_counter()
            last_data_time = stream_start_time
            debug = _log.isEnabledFor(logging.DEBUG)
            packets = read_errors = timeouts = 0
            next_report = stream_start_time + 5

            def report(now):
                elapsed = now - stream_start_time
                _log.debug("Acquisition %.2f s: %d data packets (%.1f packets/s), "
                           "timeouts=%d read_errors=%d reads=%s bytes=%s "
                           "discarded_bytes=%s last_rx_queue_bytes=%s",
                           elapsed, packets, packets / elapsed if elapsed else 0,
                           timeouts, read_errors, getattr(pod, "stream_reads", "-"),
                           getattr(pod, "stream_bytes", "-"), getattr(pod, "stream_discarded_bytes", "-"),
                           getattr(pod._port, "rx_queue_bytes", "-"))

            while time.perf_counter()-stream_start_time < duration and not manual_stop_event.is_set():

                try:
                    if use_streaming:
                        packet = read_fn(timeout_sec=stream_timeout_sec,
                                         validate_checksum=isinstance(pod, Pod8206HR))
                    else:
                        packet = pod.read_pod_packet()
                    if not isinstance(packet, ControlPacket):
                        last_data_time = time.perf_counter()
                        packets += 1
                        if debug and last_data_time >= next_report:
                            report(last_data_time)
                            next_report = last_data_time + 5
                        if not received_data:
                            _log.debug("First data packet after %.3f s", last_data_time - stream_start_time)
                            received_data = True
                        timeout_message_shown = False
                except TimeoutError as e:
                    timeouts += 1
                    # Waiting for a complete frame does not establish packet loss.
                    # Keep short reads for responsiveness while hardware starts.
                    if manual_stop_event.is_set():
                        continue
                    now = time.perf_counter()
                    if now - stream_start_time >= duration:
                        continue
                    if not received_data and now - stream_start_time < startup_grace_sec:
                        continue
                    if received_data and now - last_data_time < stall_warning_sec:
                        continue
                    if not timeout_message_shown:
                        state = "Waiting for first data packet" if not received_data else "Waiting for streaming data"
                        print(f"{state}: {e}")
                        timeout_message_shown = True
                    continue
                except Exception as e:
                    read_errors += 1
                    print(f"Dropped packet due to {type(e).__name__}: {e}")
                    continue
                # Sink failures must fail the acquisition, not be treated as
                # recoverable packet decoding errors.
                observer.on_next(packet)
            if debug:
                report(time.perf_counter())
        # After exiting "with pod": __exit__ has run (STREAM 0 sent, read buffer drained).
        # Now close the port so the USB/D2XX handle is released cleanly.
        pod.close_port()

        # tell the observer we are finished.
        observer.on_completed()
    return _stream_from_pod_device_observable

#function used by reactivex to place raw packets (binary) into the read queue
def make_packet_putter(read_queue):
    def put_read_packet(item):
        if isinstance(item, ControlPacket):
            try:
                read_queue.put_nowait(item._raw_packet)
            except Exception as e:
                print(f"[!] Failed to queue control packet: {e}")
    return put_read_packet

def get_data(duration: float, manual_stop_event: Event, pod: AcquisitionDevice, sinks) -> None: 
    """Streams data from the POD device.
    Streaming will continue until a "stop streaming" packet is recieved. 

    :param duration: How long to stream data for.
    :param manual_stop_event: Used to synchronize multiple ``get_data`` operations in a flowgraph. When a flowgraph is told to stop collecting, \
            this event is set which stops the loop within the reactivex operator that is collecting data.
    :param pod: The device to collect data from.
    """
    
    # Ensure port is open before we need it (e.g. sample_rate via write_read). D2XX defers open to first use.
    if pod._port is None:
        pod.open_port()

    #obtain read_queue from pod device
    read_queue = pod.obtain_read_queue()

    #obtain put read packet from the closure function
    put_read_packet = make_packet_putter(read_queue)

    # create an observable to stream from POD device.
    device = rx.create(_stream_from_pod_device(pod, duration, manual_stop_event))

    # create background queue 
    def background_writer(pod: AcquisitionDevice):
        while True:
            try:
                pod.check_write_queue()
            except Exception as e:
                # Catch any unexpected errors to prevent thread from crashing
                # This ensures the program remains interruptable
                import sys
                print(f"Warning: Error in background_writer thread: {type(e).__name__}: {e}", file=sys.stderr)
            time.sleep(0.005) # sleep to avoid CPU performance issues

    threading.Thread(target=background_writer, args=(pod,), daemon=True).start()

    # pipe the packets from ``device`` into a filter that throws out control packets (eventually we don't want to do this, but have
    # a seperate place these get put so they can still be read during streaming to enable feedback.),
    # and them timestamp packets.
    
    data = device.pipe(
           do_action(lambda item: put_read_packet(item) if isinstance(item, ControlPacket) else None),
           ops.filter(lambda i: not isinstance(i, ControlPacket)), #todo: more strict filtering
           (_timestamp_8206_batches(pod.sample_rate) if isinstance(pod, Pod8206)
            else timestamp_with_counters(pod) if isinstance(pod, COUNTER_DEVICES)
            else _timestamp_via_adjusted_sample_rate(pod.sample_rate))
       )
     
    # Rx converts device startup failures (including HS calibration timeouts)
    # into on_error notifications. Keep the error before fan-out so a failed
    # acquisition cannot look like normal completion to the parent process.
    errors = []
    stream = data.pipe(ops.do_action(on_error=errors.append), ops.publish())
   
    # now, subscribe each sink to the connectable observable. Since sinks implment the context manager protocol, we can use an ExitStack.
    # Sinks that set observe_on_scheduler (e.g. "thread_pool") run their flush() on that scheduler, so the emission thread is not blocked by slow sinks.
    _OBSERVE_ON_BATCH_SIZE = 100

    with ExitStack() as context_manager_stack:

        send_to_sink = lambda sink, args: sink.flush(*args)
        send_batch_to_sink = lambda sink, batch: [sink.flush(*args) for args in batch]
        
        for sink in sinks:
            context_manager_stack.enter_context(sink)
            s = stream
            scheduler_spec = getattr(sink, "observe_on_scheduler", None)
            if scheduler_spec is not None:
                scheduler = _scheduler_for(scheduler_spec)
                if scheduler is not None:
                    s = s.pipe(
                        ops.buffer_with_count(_OBSERVE_ON_BATCH_SIZE),
                        ops.observe_on(scheduler),
                    )
                    s.subscribe(on_next=partial(send_batch_to_sink, sink), on_error=lambda e: print(e))
                    continue
            s.subscribe(on_next=partial(send_to_sink, sink), on_error=lambda _: None)
        
        # start streaming data from the observable!
        stream.connect()
        if errors:
            pod.close_port()
            raise errors[0]
        print("[DataFlow worker] stream.connect() returned, exiting sinks...", flush=True)

# wrapper function for get_data which reconstructs pod devices and sources after the process is created
def get_data_wrapper(duration_sec, manual_stop_event, source_class, source_dict, sinks_list):
    # Ignore SIGINT (Ctrl+C) in the worker so only the main process handles it. The main process
    # sets manual_stop_event and joins; the worker then exits the loop and runs sink __exit__.
    try:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
    except (AttributeError, ValueError):
        pass  # Windows or unsupported

    _log.debug("Reconstructing %s port=%s baudrate=%s D2XX=%s",
               source_class.__name__, source_dict.get("port"), source_dict.get("baudrate"),
               source_dict.get("use_d2xx"))
    source = source_class(**source_dict)

    # D2XX defers opening. Sink constructors may query the sample rate before
    # get_data starts the thread that handles queued control commands.
    try:
        if source._port is None:
            _log.debug("Opening deferred device port")
            source.open_port()
        _log.debug("Worker port ready (%s)", type(source._port).__name__)
        sinks = []
        for sink_class, sink_dict in sinks_list:
            _log.debug("Initializing %s", sink_class.__name__)
            sinks.append(sink_class(**{**sink_dict, "pod": source}))
        _log.debug("Sinks ready, cached sample rate=%s", getattr(source, "_sample_rate", None))
    except Exception:
        source.close_port()
        raise

    # run get_data with the pod device and list of sinks
    # on Ctrl+C or shutdown (e.g. stop_collection), worker may get KeyboardInterrupt or I/O errors;
    # exit cleanly so we don't dump a traceback when the main process is stopping us
    try:
        get_data(duration_sec, manual_stop_event, source, sinks)
    except (KeyboardInterrupt, OSError, BrokenPipeError):
        if manual_stop_event.is_set():
            sys.exit(0)
        raise
