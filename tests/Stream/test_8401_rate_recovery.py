"""High-rate 8401 timing stress cases. See test_rate_recovery for port reopens."""

import pytest

from Morelia.Devices import Pod8401HR, Pod8401HS
from Morelia.Stream.timing import MissingDataPacket, MissingReason
from tests.Stream.missing_data_replay import run_stream, sample


RATE = 20_000
PERIOD_NS = 50_000
SECOND_NS = 1_000_000_000


def test_five_second_disconnect_preserves_100000_positions_at_20khz():
    # The final half second is filled on arrival, after two failed reads.
    reads = [(0, sample(253)), (SECOND_NS, TimeoutError()),
             (4_500_000_000, TimeoutError()),
             (5 * SECOND_NS + PERIOD_NS, sample(0)),
             (5 * SECOND_NS + 2 * PERIOD_NS, sample(1))]
    record, events = run_stream(reads, Pod8401HR, rate=RATE, window=10)
    assert len(record.rows) == 100_003
    start = record.rows[0][0]
    for i, (ts, packet) in enumerate(record.rows):
        assert ts - start == i * PERIOD_NS
        if 1 <= i <= 100_000:
            assert isinstance(packet, MissingDataPacket)
            assert packet.reason == MissingReason.DEVICE_DISCONNECT
            assert packet.sample_count == 1
    assert [p.packet_counter for _, p in record.rows[-2:]] == [0, 1]
    assert sum(e["state"] == "recovered" for e in events) == 1


@pytest.mark.parametrize("model", [Pod8401HR, Pod8401HS])
def test_repeated_recovery_discards_old_drift_and_outage_time(model):
    # Prime the counter and let a slightly slow device move the estimator
    # away from nominal. A fixed-rate implementation must not pass by accident.
    warmup = 61_000
    resumed = 3 * RATE + 5
    reads = [(i * 50_500, sample(i % 256)) for i in range(warmup)]
    expected_rows = warmup
    restarts = []
    for gap_ns, positions in [(200_000_000, 4_000), (600_000_000, 12_000)]:
        end = reads[-1][0] + gap_ns
        reads.append((end, TimeoutError()))
        restarts.append(expected_rows + positions)
        expected_rows += positions + resumed
        # Run beyond the next 3 s update, including multiple counter wraps.
        reads.extend((end + (i + 1) * PERIOD_NS, sample(i % 256))
                     for i in range(resumed))

    record, events = run_stream(reads, model, rate=RATE)
    assert sum(e["state"] == "recovered" for e in events) == 2
    assert record.rows[warmup - 1][1].sample_period_ns > PERIOD_NS
    assert len(record.rows) == expected_rows
    for start in restarts:
        first_ts = record.rows[start][0]
        for i in range(resumed):
            ts, packet = record.rows[start + i]
            assert packet.packet_counter == i % 256
            assert packet.sample_period_ns == PERIOD_NS
            assert ts - first_ts == i * PERIOD_NS


@pytest.mark.parametrize("arrival_ns", [35_000, 65_000], ids=["faster", "slower"])
def test_first_post_recovery_adjustment_is_bounded_to_two_percent(arrival_ns):
    # Exaggerate the delivery skew so an unrestricted correction would exceed 2%.
    reads = [(i * PERIOD_NS, sample(i)) for i in range(201)]
    end = reads[-1][0] + 100_000_000
    reads.append((end, TimeoutError()))
    intervals = (3 * SECOND_NS + arrival_ns - 1) // arrival_ns
    reads.extend((end + PERIOD_NS + i * arrival_ns, sample(i % 256))
                 for i in range(intervals + 3))
    record, _ = run_stream(reads, Pod8401HR, rate=RATE)
    before, after, following = record.rows[-3:]
    assert before[1].sample_period_ns == PERIOD_NS
    adjusted = after[1].sample_period_ns
    assert following[0] - after[0] == adjusted
    if arrival_ns < PERIOD_NS:
        assert 49_000 <= adjusted < PERIOD_NS
    else:
        assert PERIOD_NS < adjusted <= 51_000
