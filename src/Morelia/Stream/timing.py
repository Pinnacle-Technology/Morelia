"""Counter-aware acquisition timing for 8206HR, 8401HR/HS and 8274D EEG batches.

Timestamps identify the first sample. Missing positions count toward measured
rate exactly like real samples. Calendar time is anchored once; subsequent
elapsed time comes exclusively from a monotonic clock. Transport latency remains
unknown. Legacy 8206 deliberately uses a separate, assigned-rate path.
"""

from collections import Counter
from enum import Enum
import logging
import math
import time

import reactivex as rx

from Morelia.Devices import Pod8206HR, Pod8401HR, Pod8401HS, Pod8274D
from Morelia.packet.data import DataPacket

_log = logging.getLogger(__name__)
COUNTER_DEVICES = (Pod8206HR, Pod8401HR, Pod8401HS, Pod8274D)
_REPORT_INTERVAL_NS = 5_000_000_000
_STALL_NS = 6_000_000_000


class _CounterDiagnostics:
    """Limit repeated messages independently for each subscription and event type."""

    def __init__(self, device):
        self.device = device
        self.counts = Counter()
        self.next_report = {}
        self.backfilled = 0
        self.resyncs = 0

    def report(self, now, kind, level, message, *args):
        self.counts[kind] += 1
        if now < self.next_report.get(kind, now):
            return
        self.next_report[kind] = now + _REPORT_INTERVAL_NS
        _log.log(level, "%s " + message, self.device, *args)

    def interruption(self, now, elapsed, limit, previous, current, step, enabled, max_missing):
        # A unit step across a wrap is still consecutive. Entire lost cycles
        # remain possible, so keep resynchronizing without inventing samples.
        if enabled and step == 1 and elapsed < _STALL_NS:
            kind, level = "buffered", logging.DEBUG
            message = "likely buffered delay, consecutive counters"
        elif enabled and 1 < step <= max_missing + 1:
            kind, level = "loss", logging.WARNING
            message = "probable packet loss after interruption, exact gap unknown"
        else:
            kind, level = "ambiguous", logging.WARNING
            message = "ambiguous interruption, counter continuity uncertain"
        self.report(now, kind, level,
                    message + " (%.2f ms, limit %.2f ms, counter %d -> %d), resynchronizing",
                    elapsed / 1e6, limit / 1e6, previous, current)

    def summary(self):
        _log.info("%s counter summary: resyncs=%d, likely buffered delays=%d, "
                  "probable loss after interruption=%d, ambiguous interruptions=%d, "
                  "large jumps=%d, recoverable gaps=%d, packets backfilled=%d",
                  self.device, self.resyncs, self.counts["buffered"], self.counts["loss"],
                  self.counts["ambiguous"], self.counts["jump"], self.counts["gap"],
                  self.backfilled, extra={"counter_resyncs": self.resyncs})


class MissingReason(Enum):
    PACKET_LOSS = "packet_loss"
    DEVICE_DISCONNECT = "device_disconnect"


class MissingDataPacket(DataPacket):
    """Synthetic missing positions, including unknown EXT/TTL state.

    Packet loss retains the inferred hardware counter and batch size.
    A disconnect fills one sample at a time without inventing a counter.
    """

    is_missing = True

    def __init__(self, sample_count: int, packet_counter: int | None, batched: bool,
                 *, reason: MissingReason = MissingReason.PACKET_LOSS):
        super().__init__(b"")
        self.reason = reason
        self.sample_count = sample_count
        self.packet_counter = packet_counter
        for name in ("ch0", "ch1", "ch2", "ch3", "ext0", "ext1",
                     "ttl1", "ttl2", "ttl3", "ttl4"):
            setattr(self, name, math.nan)
        if batched:
            for name in ("ch5", "ch6", "ch7"):
                setattr(self, name, (math.nan,) * sample_count)

    @classmethod
    def for_disconnect(cls):
        # Legacy 8274 sinks expect iterable channels even for one sample.
        return cls(sample_count=1, packet_counter=None, batched=True,
                   reason=MissingReason.DEVICE_DISCONNECT)


def is_disconnect_sample(packet) -> bool:
    return isinstance(packet, MissingDataPacket) and packet.reason is MissingReason.DEVICE_DISCONNECT


def timestamp_with_counters(pod):
    """Return an Rx operator with fresh sequence and clock state per subscription.

    Sirenia-compatible limits: 64 missing packets for HR/HS, 20 for 8274D.
    Unlike clamping a large 8274 gap to 20 packets, resync it explicitly rather
    than imply that the unfilled remainder was recovered. HR/HS counters are enabled
    after 200 transitions with at least 95% unit steps. On the 8206HR, hold
    packets from the first plausible gap until that check finishes so the
    gap can be filled in order. Duplicate packets are suppressed when enabled.
    """
    if not isinstance(pod, COUNTER_DEVICES):
        raise ValueError("Counter timing requires an 8206HR, 8401HR, 8401HS or 8274D device")
    rate = float(pod.sample_rate)
    if not math.isfinite(rate) or rate <= 0:
        raise ValueError("sample_rate must be positive and finite")
    batched = isinstance(pod, Pod8274D)
    samples_per_packet = 40 if batched else 1
    modulus = 65536 if batched else 256
    max_missing = 20 if batched else 64
    probe_required = not batched
    buffer_startup_gaps = isinstance(pod, Pod8206HR)
    device_label = next(cls.__name__.removeprefix("Pod") for cls in COUNTER_DEVICES if isinstance(pod, cls))

    def operator(source):
        def subscribe(observer, scheduler=None):
            diagnostics = _CounterDiagnostics(device_label)
            enabled = not probe_required
            probe_total = probe_good = 0
            probe_examples = []
            pending = []
            bad_jumps = 0
            last_counter = None
            last_arrival = None
            monotonic_anchor = time.perf_counter_ns()
            epoch_anchor = time.time_ns()
            next_timestamp = None
            period = round(1e9 / rate)
            window_start = None
            window_samples = 0

            def emit(packet, now, missing):
                nonlocal next_timestamp
                if missing:
                    counter = packet.packet_counter
                    previous = (counter - missing - 1) % modulus
                    diagnostics.backfilled += missing
                    diagnostics.report(now, "gap", logging.WARNING,
                                       "probable packet loss (counter %d -> %d), "
                                       "backfilling %d missing packets with NaNs",
                                       previous, counter, missing)
                    for offset in range(missing):
                        gap = MissingDataPacket(samples_per_packet,
                                                (previous + offset + 1) % modulus, batched)
                        if batched and getattr(pod, "_is_hr", False):
                            gap.channels = (gap.ch5,) * pod._number_channels
                        gap.sample_period_ns = period
                        observer.on_next((next_timestamp, gap))
                        next_timestamp += samples_per_packet * period

                packet.sample_period_ns = period
                observer.on_next((next_timestamp, packet))
                next_timestamp += samples_per_packet * period

            def flush_pending(confirmed=False):
                nonlocal pending
                buffered, pending = pending, []
                for packet, arrival, missing in buffered:
                    emit(packet, arrival, missing if confirmed else 0)

            def on_next(packet):
                nonlocal enabled, probe_total, probe_good, last_counter, last_arrival
                nonlocal next_timestamp, period
                nonlocal window_start, window_samples
                nonlocal bad_jumps
                if is_disconnect_sample(packet):
                    if pending:
                        flush_pending()
                    # The source already filled this time. Use the next real
                    # packet as a new baseline, even if its counter continued.
                    last_counter = None
                    bad_jumps = 0
                    if next_timestamp is None:
                        next_timestamp = epoch_anchor + period
                    packet.sample_period_ns = period
                    observer.on_next((next_timestamp, packet))
                    next_timestamp += packet.sample_count * period
                    return
                # Windows Python 3.12 monotonic_ns can tick every 15.625 ms,
                # longer than a full 8-bit counter cycle at 20,000 sps.
                now = time.perf_counter_ns()
                counter = packet.packet_counter
                if probe_required and probe_total < 200 and len(probe_examples) < 8:
                    raw = getattr(packet, "raw_packet", b"")
                    probe_examples.append(f"{counter}:{raw.hex()}")
                if not 0 <= counter < modulus:
                    if pending:
                        flush_pending()
                    raise ValueError("Packet counter outside its device range")
                missing = 0
                restart_window = False
                resync = last_counter is None
                # After a whole counter cycle of silence, the number of wraps
                # is unknowable. Also reset after catastrophic transport stalls.
                if last_counter is not None:
                    step = (counter - last_counter) % modulus
                    silence_limit = min(_STALL_NS, modulus * samples_per_packet * period)
                    if now - last_arrival >= silence_limit:
                        if pending:
                            flush_pending()
                        resync = True
                        diagnostics.interruption(now, now - last_arrival, silence_limit,
                                                 last_counter, counter, step, enabled, max_missing)
                    elif probe_required and probe_total < 200:
                        probe_total += 1
                        probe_good += step == 1
                        if buffer_startup_gaps and 1 < step <= max_missing + 1:
                            missing = step - 1
                        if probe_total == 200:
                            enabled = probe_good >= 190
                            if pending:
                                flush_pending(confirmed=enabled)
                            if not enabled:
                                missing = 0
                            # A new rate window must not include untracked losses.
                            restart_window = True
                            if enabled:
                                _log.info("%s counter enabled (%d/200 unit steps)", device_label, probe_good)
                            else:
                                _log.warning(
                                    "%s counter disabled (%d/200 unit steps). No NaNs will be inserted; "
                                    "using assigned sample rate. Counter:raw-frame examples: %s",
                                    device_label, probe_good, ", ".join(probe_examples))
                    elif enabled:
                        if step == 0:
                            # Do not update last_arrival: a stalled counter must
                            # eventually trigger the interruption/resync path.
                            return
                        missing = step - 1
                        if missing > max_missing:
                            bad_jumps += 1
                            if probe_required and bad_jumps >= 3:
                                enabled = False
                                diagnostics.counts["jump"] += 1
                                _log.warning("%s counter disabled after repeated implausible jumps; "
                                             "no further NaN insertion, using assigned sample rate. "
                                             "Last counters: %d -> %d; raw frame: %s",
                                             device_label, last_counter, counter,
                                             getattr(packet, "raw_packet", b"").hex())
                            else:
                                diagnostics.report(now, "jump", logging.WARNING,
                                                   "counter jump %d exceeds backfill limit %d "
                                                   "(counter %d -> %d), resynchronizing",
                                                   missing, max_missing, last_counter, counter)
                            missing = 0
                            resync = True
                        else:
                            bad_jumps = 0

                if resync:
                    if last_counter is not None:
                        diagnostics.resyncs += 1
                    period = round(1e9 / rate)
                    arrival_epoch = epoch_anchor + now - monotonic_anchor
                    first = arrival_epoch - (samples_per_packet - 1) * period
                    next_timestamp = first if next_timestamp is None else max(next_timestamp, first)
                    window_start, window_samples = now, 0
                    if probe_required and probe_total < 200:
                        probe_total = probe_good = 0
                else:
                    window_samples += (missing + 1) * samples_per_packet

                # Sinks cannot insert a gap before an already written packet.
                # Only the unconfirmed suffix of the 200-step probe needs to wait.
                if pending or (missing and not enabled):
                    pending.append((packet, now, missing))
                else:
                    emit(packet, now, missing)
                last_counter, last_arrival = counter, now

                if restart_window:
                    window_start, window_samples = now, 0

                # Three-second windows suppress packet/USB bursts. Count device
                # progression (including recovered positions), not arrivals.
                elapsed = now - window_start
                if enabled and elapsed >= 3_000_000_000 and window_samples:
                    measured_period = elapsed / window_samples
                    target = period + 0.1 * (measured_period - period)
                    period = max(1, round(min(period * 1.02, max(period * 0.98, target))))
                    window_start, window_samples = now, 0

            def on_completed():
                flush_pending()
                diagnostics.summary()
                observer.on_completed()

            def on_error(error):
                flush_pending()
                observer.on_error(error)

            return source.subscribe(on_next, on_error, on_completed,
                                    scheduler=scheduler)
        return rx.create(subscribe)
    return operator
