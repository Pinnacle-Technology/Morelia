"""Disconnect and counter loss must never fill the same sample position twice."""

from unittest.mock import Mock

import pytest

from Morelia.Devices import Pod8206, Pod8206HR, Pod8274D, Pod8401HR, Pod8401HS
from Morelia.packet import ControlPacket
from Morelia.Stream.timing import MissingDataPacket
from tests.Stream.missing_data_replay import run_stream, sample


MS = 1_000_000


def missing_positions(rows):
    # Recognize the current one-sample marker as well as batched gaps. The
    # class contract has its own tests, independent of the number of positions.
    return sum(p.sample_count if isinstance(p, MissingDataPacket) else 1
               for _, p in rows if getattr(p, "is_missing_sample", False)
               or isinstance(p, MissingDataPacket))


@pytest.mark.parametrize(("model", "rate"), [
    (Pod8206HR, 1000), (Pod8401HR, 2000), (Pod8401HS, 2000), (Pod8274D, 1024),
])
def test_disconnect_during_counter_startup_reaches_sink(model, rate):
    count = 40 if model is Pod8274D else 1
    record, _ = run_stream([(0, sample(0, count)), (200 * MS, TimeoutError())], model, rate=rate)
    assert missing_positions(record.rows) == rate // 5


def test_disconnect_before_first_packet_does_not_push_recovery_into_the_future():
    record, events = run_stream([(20 * MS, TimeoutError()), (21 * MS, sample(0))], Pod8206HR)
    assert missing_positions(record.rows) == 20
    assert record.rows[-1][0] == events[-1]["timestamp_ns"]
    assert record.rows[-1][0] - record.rows[0][0] == 20 * MS


def test_one_second_disconnect_preserves_the_entire_three_second_grid():
    reads = [(i * MS, sample(i % 256)) for i in range(1000)]
    reads += [(i * MS, TimeoutError()) for i in range(1199, 2000, 200)]
    reads += [(i * MS, sample(i % 256)) for i in range(2000, 3000)]
    record, events = run_stream(reads, Pod8206HR)
    assert missing_positions(record.rows) == 1000
    assert sum(e["state"] == "recovered" for e in events) == 1
    start = record.rows[0][0]
    assert [ts - start for ts, _ in record.rows] == [i * MS for i in range(3000)]
    assert [p.packet_counter for _, p in record.rows if not isinstance(p, MissingDataPacket)] == [
        i % 256 for i in range(3000) if i < 1000 or i >= 2000
    ]


@pytest.mark.parametrize("resume", [121, 0], ids=["counter-continues", "counter-resets"])
def test_reconnect_fills_20_positions_once_then_resumes_counter_tracking(resume):
    # Prime the 200-transition probe. The final real counter before loss is 100.
    reads = [(i * MS, sample((i - 100) % 256)) for i in range(201)]
    reads += [(220 * MS, OSError("unplugged")), (221 * MS, sample(resume)),
              (222 * MS, sample(resume + 1))]
    record, _ = run_stream(reads, Pod8206HR, collect_events=False)
    actual = missing_positions(record.rows)
    assert actual == 20
    assert [p.packet_counter for _, p in record.rows[-2:]] == [resume, resume + 1]
    start = record.rows[0][0]
    assert [ts - start for ts, _ in record.rows] == [i * MS for i in range(223)]


@pytest.mark.parametrize("timeout_ms", [210, 220])
def test_reconnect_rebases_counter_but_still_detects_the_next_loss(timeout_ms):
    reads = [(i * MS, sample(i)) for i in range(201)]
    reads += [(timeout_ms * MS, TimeoutError()), (221 * MS, sample(221)), (223 * MS, sample(223))]
    record, _ = run_stream(reads, Pod8206HR)
    rows = record.rows
    assert [ts - rows[0][0] for ts, _ in rows] == [i * MS for i in range(224)]
    gaps = [p for _, p in rows if isinstance(p, MissingDataPacket)]
    assert [p.packet_counter for p in gaps] == [None] * 20 + [222]


def test_8274_disconnect_preserves_a_partial_batch():
    # At 1024 Hz, 53 samples span 51.7578125 ms. Round to the nearest ns.
    record, _ = run_stream([(0, sample(3, 40)), (51_757_813, OSError("unplugged")),
                            (90_820_313, sample(0, 40))], Pod8274D, rate=1024)
    assert missing_positions(record.rows) == 53
    assert record.rows[-1][0] - record.rows[0][0] == pytest.approx(93 * 1e9 / 1024, abs=100)


def test_8206_variable_batches_keep_their_positions_across_disconnect():
    record, _ = run_stream([(0, sample(0, 4)), (200 * MS, TimeoutError()),
                            (220 * MS, sample(1, 8))], Pod8206, rate=400)
    assert missing_positions(record.rows) == 80
    assert record.rows[-1][0] - record.rows[0][0] == 210 * MS


@pytest.mark.parametrize(("present", "window"), [(True, 2), (False, None)])
def test_connected_timeout_or_disabled_recovery_does_not_insert_data(present, window):
    record, _ = run_stream([(0, sample(1)), (200 * MS, TimeoutError()),
                            (201 * MS, sample(2))], Pod8206HR, present=present, window=window)
    assert [p.packet_counter for _, p in record.rows] == [1, 2]


def test_control_ack_does_not_signal_sample_recovery():
    ack = Mock(spec=ControlPacket)
    ack._raw_packet = b"ack"
    record, events = run_stream([(0, sample(1)), (200 * MS, TimeoutError()), (201 * MS, ack)])
    assert missing_positions(record.rows) == 200
    assert "recovered" not in [e["state"] for e in events]


def test_recovery_window_caps_missing_positions_and_stops_reading():
    record, events = run_stream([(0, sample(1)), (200 * MS, TimeoutError()),
                                 (400 * MS, TimeoutError()), (401 * MS, sample(2))], window=0.25)
    assert missing_positions(record.rows) == 250
    assert events[-1]["state"] == "recovery_window_expired"
    assert record.closed and len(record.rows) == 251


def test_immediate_read_error_does_not_invent_a_full_poll_interval():
    record, _ = run_stream([(0, sample(1)), (20 * MS, OSError("removed"))])
    actual = missing_positions(record.rows)
    assert actual == 20


@pytest.mark.parametrize("jump", [-10**10, 0, 10**10])
def test_repeated_disconnects_remain_monotonic_across_wall_clock_changes(jump):
    record, events = run_stream([(0, sample(1)), (200 * MS, TimeoutError()),
                                 (201 * MS, sample(2)), (401 * MS, TimeoutError()),
                                 (402 * MS, sample(3))], wall_jump_ns=jump)
    assert sum(e["state"] == "recovered" for e in events) == 2
    assert missing_positions(record.rows) == 400
    times = [ts for ts, _ in record.rows]
    assert all(b > a for a, b in zip(times, times[1:]))


def test_disconnect_does_not_reduce_estimated_rate_on_fallback_clock():
    reads = [(i * MS, sample(i)) for i in range(1, 801)]
    reads += [(1000 * MS, TimeoutError()), (1001 * MS, sample(801)),
              (1021 * MS, sample(802))]  # late delivery exposes the period before clamping
    record, _ = run_stream(reads)
    period = record.rows[-1][0] - record.rows[-2][0]
    # Allow the fallback clock's 0.5% correction for 19 ms of delivery jitter.
    assert MS <= period <= 1.10 * MS


def test_manual_stop_during_gap_closes_sink():
    record, events = run_stream([(0, sample(1)), (200 * MS, TimeoutError())])
    assert record.closed
    assert missing_positions(record.rows) > 0
    assert "recovery_window_expired" not in [e["state"] for e in events]
