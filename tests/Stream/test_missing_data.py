"""Packet loss and disconnects share one packet type with distinct reasons."""

import math

import pytest

from Morelia.Devices import Pod8206HR, Pod8274D
from Morelia.Stream.device_layout import resolve_layout
from Morelia.Stream.timing import MissingDataPacket, MissingReason
from tests.Stream.missing_data_replay import pod, replay, run_stream, sample


@pytest.mark.parametrize(("counters", "expected"), [
    ([1, 2, 3], []),
    ([100, 102], [101]),
    ([100, 103], [101, 102]),
    ([254, 255, 0, 1], []),
    ([254, 1], [255, 0]),
    ([1, 1, 2], []),
], ids=["healthy", "one-loss", "two-losses", "rollover", "rollover-with-loss", "duplicate"])
def test_counter_gaps_only_fill_missing_positions(counters, expected):
    rows = replay(pod(Pod8206HR), counters)
    gaps = [p for _, p in rows if isinstance(p, MissingDataPacket)]
    assert [p.packet_counter for p in gaps] == expected
    assert len(rows) == len(set(counters)) + len(expected)
    assert all(math.isnan(p.ch0) and math.isnan(p.ttl1) for p in gaps)


def test_packet_loss_reason_preserves_the_inferred_counter():
    rows = replay(pod(Pod8206HR), [100, 102])
    gap = rows[1][1]
    assert type(gap) is MissingDataPacket
    assert gap.is_missing
    assert gap.packet_counter == 101
    assert gap.sample_count == 1
    assert gap.reason is MissingReason.PACKET_LOSS


def test_disconnect_has_the_same_type_and_no_invented_counter():
    record, _ = run_stream([(0, sample(1)), (200_000_000, TimeoutError())])
    gaps = [p for _, p in record.rows[1:]]
    assert len(gaps) == 200
    for gap in gaps:
        assert type(gap) is MissingDataPacket
        assert gap.is_missing and gap.packet_counter is None
        assert gap.reason is MissingReason.DEVICE_DISCONNECT
        assert gap.sample_count == 1
        for channel in (gap.ch5, gap.ch6, gap.ch7):
            assert len(channel) == 1 and math.isnan(channel[0])


@pytest.mark.parametrize("hr", [False, True], ids=["8274D", "8274D-HR"])
def test_one_lost_8274_packet_expands_to_40_rows_on_every_channel(hr):
    device = pod(Pod8274D, 1024)
    device._is_hr = hr
    device._number_channels = 4
    device._accelerometer_channels = ()
    rows = replay(device, [10, 12])
    ts, gap = rows[1]
    layout = resolve_layout(device)
    expanded = layout.expand(ts, gap)
    assert len(expanded) == gap.sample_count == 40
    assert all(len(values) == (4 if hr else 3) for _, values in expanded)
    assert all(math.isnan(v) for _, values in expanded for v in values)
    assert expanded[-1][0] + gap.sample_period_ns == rows[2][0]
