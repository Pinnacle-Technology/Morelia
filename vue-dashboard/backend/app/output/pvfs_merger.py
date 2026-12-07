"""PVFS continuation-component merger (packet 18; gaps SINK-06 / SINK-26).

Reads one acquisition-complete, ordered PVFS component chain and writes ONE
verified merged PVFS container WITHOUT mutating or deleting any source
component. It is the format-aware ``Merger`` the finalization coordinator
(packet 16) injects for ``sink_type == "pvfs"`` — the sibling of packet 17's
:mod:`app.output.edf_merger`.

Contract (see :mod:`app.services.output_finalization`)
------------------------------------------------------
Given a :class:`~app.services.output_finalization.MergeRequest` it:

1. orders the components by ``segment_index`` and verifies the
   ``previous_output_id`` back-chain (missing / duplicate / gapped / reordered
   chains fail the attempt — never a silent partial merge);
2. opens every component with ``pvfs_tools`` and validates the PVFS metadata is
   uniform across segments — channel identity AND order, per-channel unit,
   per-channel data rate, and the pinned ``device_preferences`` rows in the
   container's ``experiment.db3``; an incompatible schema/preference set fails
   the attempt rather than concealing it;
3. reads each channel's samples per segment and concatenates them in ordinal
   (chronological) order (nothing is interpolated, nothing is overwritten — the
   destructive same-container reopen that SINK-06 documents is never used);
4. writes a temporary merged container on the SAME filesystem as the components,
   re-opens it to verify channel identity / order / unit / rate and the exact
   merged sample count per channel, then atomically publishes it to a FRESH path
   (``<stem>.merged<suffix>``) distinct from every component — so every component
   remains for packet-29 retention cleanup;
5. returns :class:`~app.services.output_finalization.MergeResult` with
   ``ok=True``, the ``published_path``, a fresh ``final_output_id`` and the merged
   ``sample_count`` — or ``ok=False`` with a classified ``reason`` and the
   retained ``temp_path`` for diagnosis.

Why the merge runs in a child process
--------------------------------------
The native ``pvfs_tools`` library keeps a container's OS file handle open for the
lifetime of the process that opened it — even after ``PvfsDataFile.close()``, and
even for a read-only open (verified on this platform). While such a handle is
held, Windows refuses the atomic ``os.replace`` that publishes the merged
artifact. So ALL native PVFS I/O (read components, write temp, verify readback)
is confined to a dedicated child process, mirroring the managed sink's
writer-process ownership model: the child opens/writes/verifies and then EXITS,
releasing every handle, and only then does the parent — which never opens a PVFS
file — atomically rename the temp container onto the published path. The parent
therefore holds no native handle, satisfying both the atomic-publish contract and
the finalizer's "release all native handles" requirement.

PVFS is a single container file on this platform (design doc section 6 "PVFS"),
so the temp/publish rename is a single atomic ``os.replace``. Values round-trip
through the native ``float32`` sample encoding exactly as the original
acquisition wrote them; the merge adds no re-quantization.
"""

from __future__ import annotations

import math
import multiprocessing as mp
import os
import struct
import time
import uuid
import zlib
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from app.services.output_finalization import MergeRequest, MergeResult

# The merge child is CPU/IO bound by the total component size; this ceiling only
# guards against a wedged native call, not normal runtime.
_WORKER_JOIN_TIMEOUT = 300.0
_WORKER_TERMINATE_TIMEOUT = 5.0


class PvfsMergeError(Exception):
    """A classified reason a PVFS merge could not be produced (retryable)."""


def pvfs_merger(request: MergeRequest) -> MergeResult:
    """Merge an ordered PVFS component chain into one published container.

    Pure function matching the ``Merger`` type. Never mutates or deletes a
    component; on any failure it publishes nothing and retains a diagnostic
    temp container when one was written.
    """
    return _pvfs_merger(request, publish=True)


def pvfs_staging_merger(request: MergeRequest) -> MergeResult:
    """Produce and verify a temporary container for fenced publication."""
    return _pvfs_merger(request, publish=False)


def _pvfs_merger(request: MergeRequest, *, publish: bool) -> MergeResult:
    started = time.monotonic()
    temp_path: Path | None = None
    try:
        ordered = _ordered_components(request)  # chain validation (pure, no I/O)
        paths = [component.path for component in ordered]

        published_path = _published_path(request.base_path)
        temp_path = _temp_path(published_path, request.finalization_id)
        temp_path.parent.mkdir(parents=True, exist_ok=True)
        # A retried attempt may find a stale partial from a crashed predecessor;
        # remove it so the child's create() starts from a clean, provably-ours path.
        if temp_path.exists():
            temp_path.unlink()

        # All native PVFS I/O happens here and is released when the child exits.
        outcome = _run_merge_worker(paths, temp_path)
        if not outcome.get("ok"):
            return _failure(
                temp_path,
                outcome.get("reason", "pvfs merge worker failed"),
                retryable=outcome.get("retryable", True),
            )

        if not temp_path.exists():
            return _failure(None, "merged artifact vanished before publish")

        # Parent holds no PVFS handle (the child released them on exit), so this
        # atomic rename succeeds and overwrites any prior merged artifact (an
        # idempotent re-run yields an equivalent container, never a duplicate).
        if publish:
            os.replace(temp_path, published_path)
        if publish and not published_path.exists():
            return _failure(str(temp_path), "published artifact missing after replace")

        return MergeResult(
            ok=True,
            temp_path=str(temp_path),
            published_path=str(published_path),
            final_output_id=uuid.uuid4().hex,
            sample_count=outcome["sample_count"],
            details={
                "sink_type": "pvfs",
                "component_count": len(ordered),
                "channels": outcome["channels"],
                "units": outcome["units"],
                "sample_rate": outcome["sample_rate"],
                "per_segment_sample_counts": outcome["per_segment_counts"],
                "merged_sample_count": outcome["sample_count"],
                "device_preference_count": outcome["device_preference_count"],
                "elapsed_seconds": round(time.monotonic() - started, 6),
            },
        )
    except PvfsMergeError as exc:
        return _failure(temp_path, str(exc), retryable=False)
    except Exception as exc:  # noqa: BLE001 - any read/write fault is a failed, retryable merge
        return _failure(temp_path, f"pvfs merge error: {exc!r}")


# ---------------------------------------------------------------------------
# Ordering / chain validation (mirrors app.output.edf_merger)
# ---------------------------------------------------------------------------


def _ordered_components(request: MergeRequest) -> list:
    components = list(request.components)
    if not components:
        raise PvfsMergeError("no components to merge")

    for component in components:
        if component.sink_type != "pvfs":
            raise PvfsMergeError(
                f"component {component.output_id!r} is not a PVFS component "
                f"(sink_type={component.sink_type!r})"
            )

    ordered = sorted(components, key=lambda c: c.segment_index)
    indices = [c.segment_index for c in ordered]
    if indices != list(range(len(ordered))):
        raise PvfsMergeError(
            f"component segment indices {indices} are not a contiguous 0..N "
            f"chain (missing, duplicate, or gapped segments)"
        )

    if ordered[0].previous_output_id is not None:
        raise PvfsMergeError("head component (segment_index 0) must have no previous_output_id")
    for previous, current in zip(ordered, ordered[1:], strict=False):
        if current.previous_output_id != previous.output_id:
            raise PvfsMergeError(
                f"broken component chain at segment_index {current.segment_index}: "
                f"previous_output_id {current.previous_output_id!r} does not link "
                f"to predecessor {previous.output_id!r} (reordered/mismatched chain)"
            )
    return ordered


# ---------------------------------------------------------------------------
# Child-process merge worker (owns every native PVFS handle)
# ---------------------------------------------------------------------------


def _run_merge_worker(paths: list[str], temp_path: Path) -> dict:
    """Run read+write+verify in a child process; return its result dict.

    The child is the sole owner of every native PVFS handle. When it exits the
    handles are released, so the parent can atomically publish the temp file.
    """
    queue: mp.Queue = mp.Queue()
    proc = mp.Process(target=_merge_worker, args=(queue, paths, str(temp_path)))
    proc.start()

    result: dict | None = None
    deadline = time.monotonic() + _WORKER_JOIN_TIMEOUT
    while time.monotonic() < deadline:
        try:
            result = queue.get(timeout=0.5)
            break
        except Exception:  # noqa: BLE001 - Empty; keep polling while the child lives
            if not proc.is_alive():
                # Child gone: give the queue one final flush window, then stop.
                try:
                    result = queue.get(timeout=0.5)
                except Exception:  # noqa: BLE001
                    result = None
                break

    proc.join(_WORKER_TERMINATE_TIMEOUT)
    if proc.is_alive():
        # The native PVFS runtime can keep its process alive after _merge_worker
        # has closed every file and returned a verified result.  Terminating at
        # that point is the handle-release boundary this child exists to provide;
        # it must not turn an already completed merge into a false timeout.
        result_received = result is not None
        proc.terminate()
        proc.join(_WORKER_TERMINATE_TIMEOUT)
        if proc.is_alive():
            result = {
                "ok": False,
                "reason": "pvfs merge worker could not be stopped after completion",
            }
        elif not result_received:
            result = {"ok": False, "reason": "pvfs merge worker timed out"}

    try:
        queue.close()
        queue.join_thread()
    except Exception:  # noqa: BLE001
        pass

    if result is None:
        return {
            "ok": False,
            "reason": f"pvfs merge worker exited without a result (exitcode={proc.exitcode})",
        }
    return result


def _merge_worker(queue: mp.Queue, paths: list[str], temp_path: str) -> None:
    """Child entrypoint: read+validate components, write temp, verify readback.

    Puts exactly one result dict on *queue*. All native handles opened here are
    released when this process exits, which is what lets the parent publish.
    """
    try:
        schema, segments, per_segment_counts, device_preferences = _read_and_validate(paths)
        _write_merged(Path(temp_path), schema, segments, device_preferences)
        sample_count = _verify(
            Path(temp_path),
            schema,
            per_segment_counts,
            [start for start, _segment in segments],
            segments,
        )
        queue.put(
            {
                "ok": True,
                "sample_count": sample_count,
                "channels": list(schema.channels),
                "units": list(schema.units),
                "sample_rate": schema.sample_rate,
                "per_segment_counts": list(per_segment_counts),
                "device_preference_count": len(device_preferences),
            }
        )
    except PvfsMergeError as exc:
        queue.put({"ok": False, "reason": str(exc), "retryable": False})
    except Exception as exc:  # noqa: BLE001 - any fault is a failed, retryable merge
        queue.put({"ok": False, "reason": f"pvfs merge error: {exc!r}"})


# ---------------------------------------------------------------------------
# Read + metadata-compatibility validation (child-process only)
# ---------------------------------------------------------------------------


class _Schema:
    """The uniform PVFS metadata a compatible chain must share."""

    __slots__ = (
        "channels",
        "units",
        "sample_rate",
        "experiment_start",
        "timelines",
        "metadata",
    )

    def __init__(
        self,
        channels: tuple[str, ...],
        units: tuple[str, ...],
        sample_rate: float,
        experiment_start: float,
    ):
        self.channels = channels
        self.units = units
        self.sample_rate = sample_rate
        self.experiment_start = experiment_start
        self.timelines = []
        self.metadata = None

    def signature(self) -> tuple:
        return (self.channels, self.units, self.sample_rate)


def _read_and_validate(paths: list[str]):
    """Open every component, validate metadata uniformity, and read its samples.

    Returns ``(schema, segments, per_segment_counts, device_preferences)`` where
    ``segments`` is a list (one per component, in ordinal order) of
    ``{channel_name: [float, ...]}`` and ``device_preferences`` is the pinned,
    cross-component-verified preference row set to re-apply to the merged file.
    """
    reference: _Schema | None = None
    reference_prefs: list[dict] | None = None
    segments: list[tuple[float, dict[str, list[float]]]] = []
    per_segment_counts: list[int] = []

    for path_str in paths:
        path = Path(path_str)
        if not path.exists():
            raise PvfsMergeError(f"component file missing: {path}")

        with open_pvfs_reader(str(path)) as reader:
            channels = _channel_names(reader)
            if not channels:
                raise PvfsMergeError(f"component {path} exposes no channels")

            units: list[str] = []
            rates: list[float] = []
            channel_data: dict[str, list[float]] = {}
            channel_starts: list[float] = []
            channel_times = []
            for name in channels:
                idf = reader.open_channel(name)
                if idf is None:
                    raise PvfsMergeError(f"component {path} channel {name!r} could not be opened")
                info = reader.get_channel_info(name)
                units.append((getattr(info, "unit", "") or "").strip())
                rates.append(float(idf.get_data_rate()))
                timestamps, channel_data[name] = read_channel_samples(idf)
                channel_start = idf.get_start_time().to_seconds()
                channel_times.append(timestamps)
                channel_starts.append(channel_start)

            rate_set = set(rates)
            if len(rate_set) != 1:
                raise PvfsMergeError(
                    f"component {path} mixes channel data rates {sorted(rate_set)}"
                )
            if len(set(channel_starts)) != 1:
                raise PvfsMergeError(
                    f"component {path} has misaligned channel starts {channel_starts}"
                )
            if any(times != channel_times[0] for times in channel_times[1:]):
                raise PvfsMergeError(f"component {path} has misaligned channel timelines")
            if any(b <= a for a, b in zip(channel_times[0], channel_times[0][1:], strict=False)):
                raise PvfsMergeError(f"component {path} has overlapping or reversed samples")
            experiment = reader.get_experiment_info()
            if experiment is None or experiment.start_time is None:
                raise PvfsMergeError(f"component {path} has no experiment start time")
            schema = _Schema(
                channels,
                tuple(units),
                rates[0],
                experiment.start_time.to_seconds(),
            )
            prefs = _read_device_preferences(reader)
            schema.metadata = _merge_metadata(reader)

            if reference is None:
                reference = schema
                reference_prefs = prefs
            else:
                if schema.signature() != reference.signature():
                    raise PvfsMergeError(
                        f"component {path} has an incompatible PVFS schema: "
                        f"{schema.signature()} != {reference.signature()}"
                    )
                if prefs != reference_prefs:
                    raise PvfsMergeError(
                        f"component {path} has incompatible device preferences: "
                        f"{prefs} != {reference_prefs}"
                    )
                if schema.metadata != reference.metadata:
                    raise PvfsMergeError(
                        f"component {path} has incompatible experiment or channel metadata"
                    )

            counts = {len(v) for v in channel_data.values()}
            if len(counts) != 1:
                raise PvfsMergeError(
                    f"component {path} has ragged channel sample counts "
                    f"{ {k: len(v) for k, v in channel_data.items()} }"
                )
            segments.append((channel_starts[0], channel_data))
            per_segment_counts.append(next(iter(counts)))
            reference.timelines.append(channel_times[0])

    assert reference is not None
    return reference, segments, per_segment_counts, (reference_prefs or [])


def _channel_names(reader) -> tuple[str, ...]:
    """Preserve creation order; the dependency lists channel names alphabetically."""
    names = reader.get_channel_names()
    if len(names) != len(set(names)):
        raise PvfsMergeError("PVFS duplicate channel names cannot be merged independently")
    channels = []
    for name in names:
        info = reader.get_channel_info(name)
        if info is None:
            raise PvfsMergeError(f"PVFS channel {name!r} has no catalog information")
        channels.append((info.id, name))
    return tuple(name for _, name in sorted(channels))


def _load_catalog_in_scratch(reader, directory):
    from pvfs_tools.Database.database import ExperimentDatabase
    from pvfs_tools.Database.exceptions import DatabaseConnectionError

    class ReaderDatabase(ExperimentDatabase):
        def __init__(self, filename):
            try:
                super().__init__(filename=filename)
            except DatabaseConnectionError:
                self.close()
                raise

    members = set(reader._pvfs.get_file_list())
    names = (
        reader.EXPERIMENT_DB_FILENAME,
        f"{reader.filename}.db3",
        reader.EXPERIMENT_DB_BACKUP_FILENAME,
    )
    for index, name in enumerate(names):
        if name not in members:
            continue
        catalog = str(directory / f"catalog-{index}.sqlite")
        if reader._pvfs.extract(name, catalog) != 0:
            continue
        try:
            reader._database = ReaderDatabase(catalog)
        except DatabaseConnectionError:
            continue
        reader._temp_db_path = catalog
        reader._owns_temp_db = True
        return True
    return False


@contextmanager
def open_pvfs_reader(path, *, catalog_only=False):
    """Open a PVFS recording without saving its catalog during reader cleanup."""
    from pvfs_tools.Core.pvfs_data_file import PvfsDataFile

    reader = PvfsDataFile(read_only=True)
    with TemporaryDirectory() as scratch:
        reader._load_database = lambda: _load_catalog_in_scratch(reader, Path(scratch))
        if catalog_only:
            # Names and units come from SQLite; opening channels loads every index entry.
            reader._open_channels = lambda filename: True
        try:
            if not reader.open(str(path)):
                raise ValueError(f"PVFS recording is unreadable or corrupt: {path}")
            yield reader
        finally:
            container = reader._pvfs
            try:
                if not reader.close() or (container is not None and container.is_open):
                    raise ValueError(f"PVFS reader close failed: {path}")
            except Exception as exc:
                raise ExceptionGroup("PVFS reader cleanup failed", [exc]) from exc


def _exact(handle, offset: int, size: int) -> bytes:
    handle.seek(offset)
    data = handle.read(size)
    if len(data) != size:
        raise ValueError("PVFS payload is truncated")
    return data


def read_channel_samples(channel) -> tuple[list[float], list[float]]:
    """Read all sample timestamps and values from an already-open PVFS channel."""
    index = channel._index_file
    data = channel._data_file
    if index is None or data is None:
        raise ValueError("PVFS channel has no open index or data handle")
    channel._pvfs_file.lock()
    try:
        index_size = index.get_file_info().size
        data_size = data.get_file_info().size
        if index_size < 1000 or (index_size - 1000) % 44:
            raise ValueError("PVFS index length is invalid")
        header = _exact(index, 0, 52)
        magic, version, datatype, rate, start_sec, start_sub, end_sec, end_sub, _ = struct.unpack(
            "<IIIfqdqdI", header
        )
        if magic != 0xFF01FF01 or version != 1 or datatype != 0:
            raise ValueError("PVFS channel encoding is unsupported")
        if not math.isfinite(rate) or rate <= 0:
            raise ValueError("PVFS sample rate is invalid")
        if not all(math.isfinite(v) and 0 <= v < 1 for v in [start_sub, end_sub]):
            raise ValueError("PVFS channel time bounds are invalid")
        entries = []
        for offset in range(1000, index_size, 44):
            raw = _exact(index, offset, 44)
            marker, seconds, fraction, reserved, data_offset, crc = struct.unpack("<8sqdqqI", raw)
            if marker != b"\xa5" * 8 or reserved != 0 or zlib.crc32(raw[8:40]) != crc:
                raise ValueError("PVFS index entry failed validation")
            if not math.isfinite(fraction) or not 0 <= fraction < 1:
                raise ValueError("PVFS index timestamp is invalid")
            if data_offset < 0 or data_offset + 32 > data_size:
                raise ValueError("PVFS index points outside channel data")
            if entries and data_offset < entries[-1][2] + 36:
                raise ValueError("PVFS block offsets overlap")
            entries.append((seconds, fraction, data_offset))
        if not entries:
            if data_size:
                raise ValueError("PVFS channel data has no index")
            return [], []
        if entries[0][2] != 0:
            raise ValueError("PVFS first block does not start at zero")
        timestamps: list[float] = []
        samples: list[float] = []
        last_sample = None
        end_tolerance = 0.0
        for number, (seconds, fraction, offset) in enumerate(entries):
            raw_header = _exact(data, offset, 32)
            marker, block_sec, block_sub, reserved = struct.unpack("<8sqdq", raw_header)
            if (
                marker != b"\xa5" * 8
                or reserved != 0
                or (block_sec, block_sub) != (seconds, fraction)
            ):
                raise ValueError("PVFS block header differs from its index")
            next_offset = entries[number + 1][2] if number + 1 < len(entries) else None
            payload_end = next_offset - 4 if next_offset is not None else data_size
            payload_size = payload_end - offset - 32
            if payload_size < 0 or payload_size % 4:
                raise ValueError("PVFS float payload length is invalid")
            values = []
            crc = 0
            for cursor in range(offset + 32, payload_end, 65536):
                raw = _exact(data, cursor, min(65536, payload_end - cursor))
                crc = zlib.crc32(raw, crc)
                values.extend(struct.unpack(f"<{len(raw) // 4}f", raw))
            if next_offset is not None:
                (stored_crc,) = struct.unpack("<I", _exact(data, payload_end, 4))
                if crc != stored_crc:
                    raise ValueError("PVFS sample payload checksum mismatch")
            # Native checkpoints can leave empty timestamp blocks between writes.
            if values:
                block_start = seconds + fraction
                block_times = [block_start + i * (1.0 / rate) for i in range(len(values))]
                if not math.isfinite(block_times[-1]):
                    raise ValueError("PVFS sample timestamps are invalid")
                timestamps.extend(block_times)
                samples.extend(values)
                # Rates use float32 storage, while native block endpoints use doubles.
                end_tolerance = max(
                    end_tolerance,
                    (len(values) - 1) / rate * 2**-23,
                    2 * math.ulp(block_times[-1]),
                )
                last_sample = (
                    max(last_sample, block_times[-1])
                    if last_sample is not None
                    else block_times[-1]
                )
        if timestamps:
            if timestamps[0] != start_sec + start_sub:
                raise ValueError("PVFS first sample differs from channel start")
            if not math.isclose(last_sample, end_sec + end_sub, rel_tol=0, abs_tol=end_tolerance):
                raise ValueError("PVFS final sample differs from channel end")
        return timestamps, samples
    finally:
        channel._pvfs_file.unlock()


def _read_channel(idf) -> tuple[float, list[float]]:
    """Read every sample and the original start of an opened channel."""
    start = idf.get_start_time().to_seconds()
    _timestamps, values = read_channel_samples(idf)
    return start, values


def _read_device_preferences(reader) -> list[dict]:
    """Read the pinned ``device_preferences_table`` rows from a container.

    ``pvfs_tools`` exposes no reader for this table, so query the extracted
    ``experiment.db3`` through the open handle's database session. A container
    without the table (older layout) is treated as having no preferences.
    """
    database = getattr(reader, "_database", None)
    if database is None:
        return []
    try:
        from sqlalchemy import text

        with database.session() as session:
            rows = session.execute(
                text(
                    "SELECT name, type, value, ProductNumber, SerialNumber "
                    "FROM device_preferences_table ORDER BY rowid"
                )
            ).fetchall()
    except Exception:  # noqa: BLE001 - a missing/legacy table means no pinned prefs
        return []
    return [
        {
            "name": row[0],
            "type": row[1],
            "value": row[2],
            "ProductNumber": row[3],
            "SerialNumber": row[4],
        }
        for row in rows
    ]


def _merge_metadata(reader):
    from sqlalchemy import text

    ignored = {
        "start_time_seconds",
        "start_time_sub_seconds",
        "end_time_seconds",
        "end_time_sub_seconds",
        "num_channels",
    }
    tables = ("experiment_information_table", "experiment_channel_information_table")
    metadata = {}
    with reader._database.session() as session:
        names = session.execute(text("SELECT name FROM sqlite_master WHERE type='table'")).scalars()
        for name in names:
            if name in (*tables, "device_preferences_table") or name.startswith("sqlite_"):
                continue
            quoted = name.replace('"', '""')
            if session.execute(text(f'SELECT 1 FROM "{quoted}" LIMIT 1')).first():
                raise PvfsMergeError(f"PVFS metadata table {name!r} requires a preserving merger")
        for table in tables:
            rows = session.execute(text(f'SELECT * FROM "{table}" ORDER BY rowid')).mappings()
            metadata[table] = [{k: v for k, v in row.items() if k not in ignored} for row in rows]
    return metadata


def _restore_merge_metadata(writer, metadata):
    from sqlalchemy import text

    with writer._database.session() as session:
        for table, rows in metadata.items():
            for row in rows:
                assignments = ", ".join(
                    '"' + key.replace('"', '""') + f'" = :v{i}' for i, key in enumerate(row)
                )
                values = {f"v{i}": value for i, value in enumerate(row.values())}
                where = ""
                if table == "experiment_channel_information_table":
                    where = " WHERE name = :channel_name"
                    values["channel_name"] = row["name"]
                session.execute(text(f'UPDATE "{table}" SET {assignments}{where}'), values)
        session.commit()


# ---------------------------------------------------------------------------
# Merged-container write (child-process only)
# ---------------------------------------------------------------------------


def _write_merged(
    temp_path: Path,
    schema: _Schema,
    segments: list[tuple[float, dict[str, list[float]]]],
    device_preferences: list[dict],
) -> None:
    """Create the merged container and append every segment's block in order."""
    from pvfs_tools.Core.pvfs_binding import HighTime
    from pvfs_tools.Core.pvfs_data_file import PvfsDataFile

    rate = schema.sample_rate
    writer = PvfsDataFile()
    try:
        if not writer.create(str(temp_path)):
            raise PvfsMergeError(f"could not create merged PVFS container at {temp_path}")

        start_time = HighTime.from_seconds(schema.experiment_start)
        writer.set_experiment_info(
            name="Morelia PVFS recording (merged)",
            description="Merged continuation components from Morelia data collection",
            start_time=start_time,
        )
        for name, unit in zip(schema.channels, schema.units, strict=False):
            idf = writer.create_channel(name, data_rate=rate, unit=unit or "uV")
            if idf is None:
                raise PvfsMergeError(f"failed to create merged PVFS channel {name}")
            idf._delta_time = HighTime(0, 1.0 / rate)

        # Each component retains its source start. This preserves a real recovery
        # gap without manufacturing zero or interpolated samples.
        for segment_number, (_segment_start, segment) in enumerate(segments):
            n = len(next(iter(segment.values()))) if segment else 0
            if n == 0:
                continue
            times = schema.timelines[segment_number]
            boundaries = [0]
            for index in range(1, n):
                expected = times[boundaries[-1]] + (index - boundaries[-1]) / rate
                if not math.isclose(
                    times[index], expected, rel_tol=0, abs_tol=max(2 * math.ulp(times[index]), 1e-9)
                ):
                    boundaries.append(index)
            boundaries.append(n)
            for start, end in zip(boundaries, boundaries[1:], strict=False):
                block_start = HighTime.from_seconds(times[start])
                for name in schema.channels:
                    idf = writer._indexed_data_files.get(name)
                    if idf is not None:
                        idf.append_block(block_start, segment[name][start:end])

        if device_preferences:
            writer.set_device_preferences(device_preferences)

        _restore_merge_metadata(writer, schema.metadata)

        for idf in writer._indexed_data_files.values():
            if idf is not None:
                idf.flush(synchronous=True)
        writer.flush(synchronous=True)
    finally:
        writer.close()


# ---------------------------------------------------------------------------
# Verification (child-process only)
# ---------------------------------------------------------------------------


def _verify(
    temp_path: Path,
    schema: _Schema,
    per_segment_counts: list[int],
    segment_starts: list[float],
    segments=None,
) -> int:
    """Re-open the merged container and confirm it backs a publish.

    Checks channel identity + order, per-channel unit and rate, and that every
    channel holds exactly the total merged sample count. Returns that count.
    """
    expected_total = sum(per_segment_counts)
    populated_segments = [
        (start, count)
        for start, count in zip(segment_starts, per_segment_counts, strict=False)
        if count
    ]
    expected_start = populated_segments[0][0] if populated_segments else None
    expected_end = (
        max(start + (count - 1) / schema.sample_rate for start, count in populated_segments)
        if populated_segments
        else None
    )
    with open_pvfs_reader(str(temp_path)) as reader:
        if _merge_metadata(reader) != schema.metadata:
            raise PvfsMergeError("merged artifact changed experiment or channel metadata")
        channels = _channel_names(reader)
        if channels != schema.channels:
            raise PvfsMergeError(
                f"merged artifact channels {channels} != expected {schema.channels}"
            )
        experiment = reader.get_experiment_info()
        if expected_start is not None and (
            experiment is None
            or experiment.start_time is None
            or experiment.start_time.to_seconds() != expected_start
        ):
            raise PvfsMergeError("merged artifact experiment start differs from head component")
        for name, unit in zip(schema.channels, schema.units, strict=False):
            idf = reader.open_channel(name)
            if idf is None:
                raise PvfsMergeError(f"merged artifact channel {name!r} could not be opened")
            actual_rate = float(idf.get_data_rate())
            if actual_rate != schema.sample_rate:
                raise PvfsMergeError(
                    f"merged artifact channel {name!r} rate {actual_rate} != "
                    f"expected {schema.sample_rate}"
                )
            info = reader.get_channel_info(name)
            actual_unit = (getattr(info, "unit", "") or "").strip()
            if actual_unit != unit:
                raise PvfsMergeError(
                    f"merged artifact channel {name!r} unit {actual_unit!r} != expected {unit!r}"
                )
            times, values = read_channel_samples(idf)
            actual_count = len(values)
            if actual_count != expected_total:
                raise PvfsMergeError(
                    f"merged artifact channel {name!r} sample count {actual_count} "
                    f"!= expected {expected_total}"
                )
            if segments is not None:
                expected_times = [t for timeline in schema.timelines for t in timeline]
                expected_values = [v for _, segment in segments for v in segment[name]]
                if len(times) != len(expected_times) or any(
                    not math.isclose(a, b, rel_tol=0, abs_tol=max(2 * math.ulp(b), 1e-9))
                    for a, b in zip(times, expected_times, strict=False)
                ):
                    raise PvfsMergeError(f"merged channel {name!r} changed sample timestamps")
                if any(
                    not (a == b or math.isnan(a) and math.isnan(b))
                    for a, b in zip(values, expected_values, strict=False)
                ):
                    raise PvfsMergeError(
                        f"merged channel {name!r} changed sample values or missing positions"
                    )
                expected_end = max(expected_times) if expected_times else None
            if expected_start is not None and (
                idf.get_start_time().to_seconds() != expected_start
                or not math.isclose(
                    idf.get_end_time().to_seconds(),
                    expected_end,
                    rel_tol=0,
                    abs_tol=max(2 * math.ulp(expected_end), 1e-9),
                )
            ):
                raise PvfsMergeError(
                    f"merged artifact channel {name!r} timeline does not retain component bounds"
                )
    return expected_total


# ---------------------------------------------------------------------------
# Publish helpers
# ---------------------------------------------------------------------------


def _published_path(base_path: str) -> Path:
    base = Path(base_path)
    return base.with_name(f"{base.stem}.merged{base.suffix}")


def _temp_path(published_path: Path, finalization_id: str) -> Path:
    # Keep the ``.pvfs`` suffix; the merge is written here first, verified, then
    # atomically renamed onto published_path (PVFS is a single container file).
    return published_path.with_name(
        f"{published_path.stem}.{finalization_id}.partial{published_path.suffix}"
    )


def _failure(temp_path: Path | str | None, reason: str, *, retryable: bool = True) -> MergeResult:
    return MergeResult(
        ok=False,
        temp_path=str(temp_path) if temp_path is not None else None,
        reason=reason,
        retryable=retryable,
        details={"sink_type": "pvfs"},
    )
