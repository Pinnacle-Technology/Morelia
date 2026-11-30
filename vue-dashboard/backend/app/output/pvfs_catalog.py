"""Attach a recording catalog without decoding its sample payloads."""

from __future__ import annotations

import contextlib
import ctypes
import hashlib
import math
import os
import sqlite3
import struct
from pathlib import Path

from app.finalizer_process.attempt import artifact_version, report_work

COPY_BYTES = 1024 * 1024
DB_NAMES = ("experiment.db3", "experiment_backup.db3")


@contextlib.contextmanager
def closed_file_read(path, *, shared=False):
    """Exclude writers, allowing fellow catalog readers when requested."""
    if os.name != "nt":
        raise RuntimeError("PVFS finalization requires Windows exclusive file sharing checks")
    import msvcrt

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateFileW.argtypes = [
        ctypes.c_wchar_p,
        ctypes.c_uint32,
        ctypes.c_uint32,
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_uint32,
        ctypes.c_void_p,
    ]
    kernel.CreateFileW.restype = ctypes.c_void_p
    # Catalog discovery can inspect the same database in two independent attempts.
    # FILE_SHARE_READ allows that overlap while denying write and delete access.
    sharing = 0x00000001 if shared else 0
    handle = kernel.CreateFileW(str(Path(path).resolve()), 0x80000000, sharing, None, 3, 0x80, None)
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    with os.fdopen(msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY), "rb") as stream:
        yield stream


def file_digest(path):
    before = artifact_version(path)
    result = hashlib.sha256()
    with open(path, "rb") as source:
        while block := source.read(COPY_BYTES):
            result.update(block)
            report_work()
    if artifact_version(path) != before:
        raise ValueError("Catalog output changed while fingerprinting")
    return result.hexdigest()


def copy_source(source, target):
    """Preserve a closed source while excluding concurrent writers."""
    result = hashlib.sha256()
    with closed_file_read(source) as stream, open(target, "xb") as out:
        while block := stream.read(COPY_BYTES):
            out.write(block)
            result.update(block)
            report_work()
        out.flush()
        os.fsync(out.fileno())
    return result.hexdigest()


def _snapshot(source, directory):
    directory.mkdir()
    paths = [source] + [
        Path(str(source) + suffix)
        for suffix in ("-wal", "-shm", "-journal")
        if Path(str(source) + suffix).exists()
    ]
    with contextlib.ExitStack() as stack:
        streams = [
            (path, stack.enter_context(closed_file_read(path, shared=True))) for path in paths
        ]
        if any(
            Path(str(source) + suffix).exists() and Path(str(source) + suffix) not in paths
            for suffix in ("-wal", "-shm", "-journal")
        ):
            raise ValueError("SQLite sidecar appeared while taking the catalog snapshot")
        for path, stream in streams:
            with (directory / path.name).open("xb") as out:
                while block := stream.read(COPY_BYTES):
                    out.write(block)
                    report_work()
    working = directory / source.name
    snapshot = directory / "snapshot.sqlite"
    last_remaining = None

    def copied_pages(status, remaining, total):
        nonlocal last_remaining
        if status in (sqlite3.SQLITE_OK, sqlite3.SQLITE_DONE) and (
            last_remaining is None or remaining < last_remaining
        ):
            report_work()
            last_remaining = remaining

    with (
        contextlib.closing(sqlite3.connect(working)) as db,
        contextlib.closing(sqlite3.connect(snapshot)) as target,
    ):
        db.backup(target, pages=64, progress=copied_pages)
    return snapshot


def _catalog(path):
    with contextlib.closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA query_only=ON")
        db.set_progress_handler(lambda: (report_work(), 0)[1], 1000)
        if [tuple(row) for row in db.execute("PRAGMA integrity_check")] != [("ok",)]:
            raise ValueError("SQLite catalog integrity check failed")
        required = {"experiment_information_table", "experiment_channel_information_table"}
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        if not required.issubset(tables):
            raise ValueError("SQLite catalog is missing recording tables")
        experiment = [dict(row) for row in db.execute("SELECT * FROM experiment_information_table")]
        channels = [
            dict(row) for row in db.execute("SELECT * FROM experiment_channel_information_table")
        ]
        if len(experiment) != 1 or not channels:
            raise ValueError("Catalog must describe one experiment and its channels")
        fingerprint = hashlib.sha256()
        for line in db.iterdump():
            fingerprint.update(line.encode("utf-8") + b"\n")
            report_work()
        return {
            "experiment": experiment,
            "channels": channels,
            "contents_sha256": fingerprint.hexdigest(),
        }


def _member_to_file(vfs, name, path):
    handle = vfs.open_file(name)
    if not handle:
        raise ValueError(f"Cannot open PVFS member {name}")
    try:
        remaining = handle.get_file_info().size
        if remaining < 0:
            raise ValueError(f"Invalid PVFS member size: {name}")
        with path.open("xb") as out:
            while remaining:
                block = handle.read(min(COPY_BYTES, remaining))
                if not block:
                    raise ValueError(f"Incomplete PVFS member {name}")
                out.write(block)
                remaining -= len(block)
                report_work()
    finally:
        handle.close()


def _headers(vfs, names):
    result = {}
    for name in names:
        if not name.endswith(".index"):
            continue
        if name[:-6] + ".idat" not in names:
            raise ValueError("PVFS channel is missing its data member")
        handle = vfs.open_file(name)
        try:
            raw = handle.read(1000)
        finally:
            handle.close()
        if len(raw) != 1000:
            raise ValueError("PVFS index header is incomplete")
        magic, version, _stream_type, rate, ss, sf, es, ef, _ = struct.unpack_from(
            "<IIIfqdqdI", raw
        )
        if (
            magic != 0xFF01FF01
            or version != 1
            or not math.isfinite(rate)
            or rate <= 0
        ):
            raise ValueError("PVFS channel header is unsupported")
        start, end = ss + sf, es + ef
        if not math.isfinite(start) or not math.isfinite(end) or end < start:
            raise ValueError("PVFS channel time range is invalid")
        result[name[:-6]] = {"rate": rate, "start": start, "end": end}
        report_work()
    if not result or {name[:-5] for name in names if name.endswith(".idat")} != set(result):
        raise ValueError("PVFS channel members are missing or inconsistent")
    return result


def _matches(catalog, physical):
    rows = catalog["channels"]
    if len(rows) != len(physical) or {row["filename"] for row in rows} != set(physical):
        return False
    if len({row["name"] for row in rows}) != len(rows):
        return False
    for row in rows:
        channel = physical[row["filename"]]
        start = (row["start_time_seconds"] or 0) + (row["start_time_sub_seconds"] or 0)
        end = (row["end_time_seconds"] or 0) + (row["end_time_sub_seconds"] or 0)
        rate = float(row["data_rate_float"] or row["data_rate"])
        if not all(math.isfinite(value) for value in (start, end, rate)):
            return False
        if start <= 0 or abs(start - channel["start"]) > 1e-6:
            return False
        if abs(rate - channel["rate"]) > 1e-6 or end > channel["end"] + 1e-6:
            return False
    return True


def _replace(vfs, name, database):
    if name in vfs.get_file_list():
        vfs.delete_file(name)
    handle = vfs.fcreate(name)
    if not handle:
        raise ValueError(f"Cannot create embedded catalog {name}")
    try:
        with database.open("rb") as source:
            while block := source.read(COPY_BYTES):
                if handle.write(block, len(block)) != len(block):
                    raise ValueError("Incomplete embedded catalog write")
                report_work()
        handle.flush(commit=True)
    finally:
        handle.close()


def attach_catalog(source, target, work):
    """Publishable catalog attachment on one copy, leaving recorded sample members untouched."""
    from pvfs_tools.Core.pvfs_binding import PvfsFile

    from app.output.pvfs_merger import open_pvfs_reader

    source, target, work = Path(source).resolve(), Path(target).resolve(), Path(work).resolve()
    work.mkdir(parents=True)
    source_hash = copy_source(source, target)
    report_work(force=True)
    vfs = PvfsFile.open(str(target))
    try:
        names = list(vfs.get_file_list())
        if len(names) != len(set(names)):
            raise ValueError("PVFS member names are duplicated")
        physical = _headers(vfs, set(names))
        embedded = []
        for name in DB_NAMES:
            if name in names:
                path = work / name
                _member_to_file(vfs, name, path)
                try:
                    catalog = _catalog(path)
                    if _matches(catalog, physical):
                        embedded.append((path, catalog))
                except (sqlite3.Error, ValueError, KeyError, TypeError):
                    pass
        candidates = embedded
        if not candidates:
            candidates = []
            for number, path in enumerate(sorted(source.parent.glob("*.db3"))):
                report_work(force=True)
                try:
                    snapshot = _snapshot(path, work / f"db-{number}")
                    catalog = _catalog(snapshot)
                    if _matches(catalog, physical):
                        candidates.append((snapshot, catalog))
                except (sqlite3.Error, ValueError, KeyError, TypeError):
                    continue
        if not candidates:
            raise ValueError(
                "No readable catalog matches this recording's channels, rates, and start times"
            )
        different_catalogs = len({catalog["contents_sha256"] for _, catalog in candidates}) > 1
        if not embedded and different_catalogs:
            raise ValueError(
                "Matching catalogs disagree; attachment requires an unambiguous database"
            )
        selected, catalog = candidates[0]
        changed = len(embedded) != len(DB_NAMES)
        if changed:
            for name in DB_NAMES:
                _replace(vfs, name, selected)
            for name in DB_NAMES:
                actual = work / (name + ".attached")
                _member_to_file(vfs, name, actual)
                if _catalog(actual)["contents_sha256"] != catalog["contents_sha256"]:
                    raise ValueError("Embedded catalog differs after attachment")
    finally:
        vfs.close()
    report_work(force=True)
    expected = {row["name"]: row for row in catalog["channels"]}
    with open_pvfs_reader(target, catalog_only=True) as reader:
        if set(reader.get_channel_names()) != set(expected):
            raise ValueError("PVFS reader exposes unexpected channels after attachment")
        for name, row in expected.items():
            info = reader.get_channel_info(name)
            if info is None or info.unit != row.get("unit"):
                raise ValueError("PVFS reader metadata differs after attachment")
            report_work()
    with target.open("r+b") as artifact:
        os.fsync(artifact.fileno())
    return {
        "status": "catalog_attached" if changed else "catalog_present",
        "source_sha256": source_hash,
        "selected_catalog": str(selected),
        "catalog_sha256": catalog["contents_sha256"],
        "warnings": (
            ["The embedded backup differs from the primary catalog. Both were preserved."]
            if different_catalogs else []
        ),
        "channels": sorted(expected),
        "channel_ranges": {name: physical[row["filename"]] for name, row in expected.items()},
        "validation_scope": "catalog",
    }
