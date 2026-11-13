"""Validate persisted float32 channel blocks and their catalog identities."""

import hashlib
import math
import struct
import zlib
from pathlib import Path

# These operational caps bound decoder work; larger valid recordings need separate calibration.
MAX_SAMPLES = 2_000_000
MAX_BLOCKS = 100_000


def decode_channel(index_path, data_path):
    """Validate persisted blocks without using the library's permissive channel reader."""
    ix, data = Path(index_path).read_bytes(), Path(data_path).read_bytes()
    if len(ix) < 1000 or (len(ix) - 1000) % 44:
        raise ValueError("Incomplete index header or entry")
    magic, version, dtype, rate, ss, sf, es, ef, interval = struct.unpack_from("<IIIfqdqdI", ix)
    if magic != 0xFF01FF01 or version != 1 or dtype != 0 or not math.isfinite(rate) or rate <= 0:
        raise ValueError("Unsupported index header")
    if not all(math.isfinite(t) for t in (sf, ef)) or not 0 <= sf < 1 or not 0 <= ef < 1:
        raise ValueError("Invalid index header time")
    entry_count = (len(ix) - 1000) // 44
    if entry_count > MAX_BLOCKS:
        raise ValueError("Index block cap exceeded")

    def entry(i):
        offset = 1000 + i * 44
        marker, seconds, fraction, reserved, location, crc = struct.unpack_from(
            "<8sqdqqI", ix, offset
        )
        if marker != b"\xa5" * 8 or zlib.crc32(ix[offset + 8 : offset + 40]) != crc:
            raise ValueError("Invalid index marker or CRC")
        if not math.isfinite(fraction) or not 0 <= fraction < 1:
            raise ValueError("Invalid index time")
        return seconds + fraction, location, ix[offset : offset + 32]

    values, times, crc_blocks = [], [], 0
    previous_end = None
    gaps, gap_count = [], 0
    current = entry(0) if entry_count else None
    for i in range(entry_count):
        start, location, header = current
        if location < 0 or location + 32 > len(data) or data[location : location + 32] != header:
            raise ValueError("Data block header does not match index")
        following = entry(i + 1) if i + 1 < entry_count else None
        stop = following[1] - 4 if following is not None else len(data)
        if stop < location + 32 or (stop - location - 32) % 4:
            raise ValueError("Invalid data block extent")
        raw = data[location + 32 : stop]
        if following is not None:
            if zlib.crc32(raw) != struct.unpack_from("<I", data, stop)[0]:
                raise ValueError("Data CRC mismatch")
            crc_blocks += 1
        if len(values) + len(raw) // 4 > MAX_SAMPLES:
            raise ValueError("Sample cap exceeded")
        block = list(struct.unpack(f"<{len(raw) // 4}f", raw))
        if block and previous_end is not None and start <= previous_end:
            raise ValueError("Overlapping or unordered sample blocks")
        if block and previous_end is not None and start - previous_end - 1 / rate > 1e-6:
            gap_count += 1
            if len(gaps) < 256:
                gaps.append({"after": previous_end, "before": start})
        values.extend(block)
        times.extend(start + j / rate for j in range(len(block)))
        if block:
            previous_end = times[-1]
        current = following
    if not values:
        raise ValueError("No persisted samples")
    if any(math.isinf(v) for v in values):
        raise ValueError("Infinite samples are unsupported")
    missing = bytes(math.isnan(v) for v in values)
    nan_count = sum(missing)
    # Index bounds and block times must share a clock; 1 microsecond allows float rounding only.
    if abs(times[0] - (ss + sf)) > 1e-6 or abs(times[-1] - (es + ef)) > 1e-6:
        raise ValueError("Index header range disagrees with persisted samples")
    return {
        "count": len(values),
        "nan_count": nan_count,
        "finite_count": len(values) - nan_count,
        "missing_mask_sha256": hashlib.sha256(missing).hexdigest(),
        "rate": rate,
        "start": times[0],
        "end": times[-1],
        "values_sha256": hashlib.sha256(struct.pack(f"<{len(values)}f", *values)).hexdigest(),
        "times_sha256": hashlib.sha256(struct.pack(f"<{len(times)}d", *times)).hexdigest(),
        "first_values": [None if math.isnan(v) else v for v in values[:8]],
        "last_values": [None if math.isnan(v) else v for v in values[-8:]],
        "crc_blocks": crc_blocks,
        "gaps": gaps,
        "gap_count": gap_count,
        "blocks": entry_count,
        "last_block_samples": len(block),
    }


def validate_members(extracted, catalog):
    members = {m["name"]: m for m in extracted["members"]}
    channels, failures = {}, {}
    seen, ids = set(), set()
    for number, row in enumerate(catalog["channels"]):
        name, base = row.get("name"), row.get("filename")
        if not isinstance(name, str) or not name or not isinstance(base, str) or not base:
            failures[f"_row_{number}"] = "Channel name and filename must be nonempty text"
            continue
        try:
            if name in channels or base in seen or not base:
                raise ValueError("Duplicate or absent channel identity")
            if row["id"] in ids:
                raise ValueError("Duplicate channel ID")
            seen.add(base)
            ids.add(row["id"])
            result = decode_channel(
                members[base + ".index"]["path"], members[base + ".idat"]["path"]
            )
            rate = float(row["data_rate_float"] or row["data_rate"])
            if not math.isfinite(rate) or abs(rate - result["rate"]) > 1e-6:
                raise ValueError("Catalog and index rate differ")
            for end in ("start", "end"):
                t = (row[end + "_time_seconds"] or 0) + (row[end + "_time_sub_seconds"] or 0)
                if not math.isfinite(t):
                    raise ValueError("Nonfinite catalog time")
                if t and (
                    abs(t - result[end]) > 1e-6 if end == "start" else t > result[end] + 1e-6
                ):
                    raise ValueError("Catalog and index time differ")
            channels[name] = result
        except (KeyError, ValueError, struct.error) as exc:
            failures[name] = str(exc)
    expected = {
        r["filename"] + suffix
        for r in catalog["channels"]
        for suffix in (".index", ".idat")
        if isinstance(r.get("filename"), str)
    }
    actual = {n for n in members if n.endswith((".index", ".idat"))}
    if expected != actual:
        failures["_member_set"] = {
            "missing": sorted(expected - actual),
            "extra": sorted(actual - expected),
        }
    if not catalog["channels"]:
        failures["_catalog"] = "Empty channel catalog"
    return channels, failures


def identity(catalog):
    return {
        "experiment": [
            {
                k: r.get(k)
                for k in (
                    "experiment_id",
                    "animal_id",
                    "researcher",
                    "comments",
                    "start_time_seconds",
                    "start_time_sub_seconds",
                )
            }
            for r in catalog["experiment"]
        ],
        "channels": [
            {
                k: r.get(k)
                for k in (
                    "name",
                    "id",
                    "type",
                    "filename",
                    "unit",
                    "device_name",
                    "data_rate",
                    "data_rate_float",
                )
            }
            for r in catalog["channels"]
        ],
        "preferences": catalog["preferences"],
    }
