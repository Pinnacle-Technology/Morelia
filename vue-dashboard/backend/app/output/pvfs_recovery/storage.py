"""Preserve sources and contain SQLite and native recovery work on copies."""

import contextlib
import ctypes
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

# Operational budgets assume component-sized recovery jobs. Valid PVFS files can exceed them.
# Calibrate these limits against the largest supported recordings and slowest storage.
# See docs/sinks/pvfs-catalog-recovery.md, "Assumptions behind the limits".
MAX_BYTES = 128 * 1024 * 1024
MAX_SAMPLES = 2_000_000
DB_NAMES = ("experiment.db3", "experiment_backup.db3")


def dump(path, value):
    path = Path(path)
    payload = json.dumps(value, indent=2, allow_nan=False)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=path.name + ".", delete=False
        ) as out:
            temporary = Path(out.name)
            out.write(payload)
            out.flush()
            os.fsync(out.fileno())
        temporary.replace(path)
    finally:
        if temporary is not None:
            with contextlib.suppress(OSError):
                temporary.unlink(missing_ok=True)


def digest(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


@contextlib.contextmanager
def exclusive_read(path):
    """Hold a Windows read handle that excludes all concurrent file owners."""
    if os.name != "nt":
        raise RuntimeError("PVFS recovery requires Windows exclusive file sharing checks")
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
    handle = kernel.CreateFileW(str(Path(path).resolve()), 0x80000000, 0, None, 3, 0x80, None)
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    with os.fdopen(msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY), "rb") as f:
        yield f


def preserve(paths, destination):
    """Copy closed source files and SQLite sidecars while exclusive handles remain held."""
    destination = Path(destination).resolve()
    destination.mkdir(parents=True, exist_ok=False)
    sources = []
    for p in map(Path, paths):
        sources.append(p.resolve())
        if p.suffix.lower() == ".db3":
            sources.extend(
                Path(str(p.resolve()) + suffix)
                for suffix in ("-wal", "-shm", "-journal")
                if Path(str(p.resolve()) + suffix).exists()
            )
    if len({p.name for p in sources}) != len(sources):
        raise ValueError("Duplicate source basenames")
    if sum(p.stat().st_size for p in sources) > MAX_BYTES:
        raise ValueError("Preservation exceeds 128 MiB cap")
    records = []
    with contextlib.ExitStack() as stack:
        handles = [(p, stack.enter_context(exclusive_read(p))) for p in sources]
        if sum(os.fstat(f.fileno()).st_size for _, f in handles) > MAX_BYTES:
            raise ValueError("Locked source sizes exceed 128 MiB cap")
        locked = set(sources)
        for p in sources:
            if p.suffix.lower() == ".db3":
                for suffix in ("-wal", "-shm", "-journal"):
                    sidecar = Path(str(p) + suffix)
                    if sidecar.exists() and sidecar not in locked:
                        raise ValueError("SQLite sidecar appeared before exclusive snapshot")
        for p, f in handles:
            before = hashlib.file_digest(f, "sha256").hexdigest()
            f.seek(0)
            target = destination / p.name
            with target.open("xb") as out:
                shutil.copyfileobj(f, out, 1024 * 1024)
            f.seek(0)
            after = hashlib.file_digest(f, "sha256").hexdigest()
            if before != after or digest(target) != before:
                raise ValueError("Source changed or preservation failed")
            records.append(
                {
                    "source": str(p),
                    "copy": str(target),
                    "bytes": target.stat().st_size,
                    "sha256": before,
                    "source_sha256_after_copy": after,
                    "exclusive_read": True,
                }
            )
    dump(destination / "preservation.json", records)
    return records


@contextlib.contextmanager
def catalog_connection(path):
    """Bound SQLite work and reject schema that can execute during catalog repair."""
    # Assumption: small, disposable catalogs finish comfortably within these provisional budgets.
    started = time.monotonic()
    # A copied catalog should have no competing owner; this timeout covers lock waits only.
    with contextlib.closing(sqlite3.connect(Path(path).resolve(), timeout=2)) as db:
        db.row_factory = sqlite3.Row
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 16 * 1024 * 1024)
        db.setlimit(sqlite3.SQLITE_LIMIT_SQL_LENGTH, 1024 * 1024)
        # The budget resets per connection. SQL checks it every 1,000 VM instructions;
        # blocked filesystem calls can outlast it because the callback cannot run during I/O.
        db.set_progress_handler(lambda: int(time.monotonic() - started > 8), 1000)
        db.execute("PRAGMA trusted_schema=OFF")
        schema = db.execute("SELECT type, name FROM sqlite_schema LIMIT 513").fetchall()
        if len(schema) > 512:
            raise ValueError("Catalog schema object cap exceeded")
        if any(row["type"] not in ("table", "index") for row in schema):
            raise ValueError("Catalog triggers and views are unsupported")
        for table in db.execute("PRAGMA table_list"):
            if table["type"] != "table":
                raise ValueError("Virtual and shadow catalog tables are unsupported")
            name = table["name"].replace('"', '""')
            if any(row["hidden"] for row in db.execute(f'PRAGMA table_xinfo("{name}")')):
                raise ValueError("Generated catalog columns are unsupported")
        yield db


def db_catalog(path, snapshot=None):
    started = time.monotonic()
    # SQLite may replay journals on the disposable working copy.
    with catalog_connection(path) as db:
        if db.execute("PRAGMA integrity_check").fetchall()[0][0] != "ok":
            raise ValueError("SQLite integrity_check failed")
        result = {}
        for name, table in [
            ("experiment", "experiment_information_table"),
            ("channels", "experiment_channel_information_table"),
            ("preferences", "device_preferences_table"),
        ]:
            result[name] = [dict(row) for row in db.execute(f"SELECT * FROM {table} LIMIT 257")]
            if len(result[name]) > 256:
                raise ValueError("Catalog row cap exceeded")
        contents = hashlib.sha256()
        total = 0
        for line in db.iterdump():
            total += len(line)
            if total > 16 * 1024 * 1024:
                raise ValueError("SQLite logical dump exceeds 16 MiB cap")
            contents.update(line.encode("utf-8"))
            contents.update(b"\n")
        result["contents_sha256"] = contents.hexdigest()
        if snapshot:
            with contextlib.closing(sqlite3.connect(Path(snapshot).resolve())) as target:

                def check_deadline(*_):
                    # Assume backup needs little extra time after inspection. This provisional
                    # 10-second budget starts at db_catalog entry, not at backup start.
                    if time.monotonic() - started >= 10:
                        raise TimeoutError("SQLite snapshot deadline exceeded")

                # Checks run between 64-page batches, so a blocked batch can exceed the budget.
                db.backup(target, pages=64, progress=check_deadline)
        return result


def child(action, work, **args):
    work = Path(work).resolve()
    work.mkdir(parents=True, exist_ok=True)
    request = work / f"{action}-request.json"
    response = work / f"{action}-result.json"
    if response.exists():
        raise ValueError("Worker result already exists; use a fresh directory")
    dump(request, {"action": action, "response": str(response), "root": str(work.parent), **args})
    with (work / f"{action}.log").open("wb") as log:
        try:
            # Assumption: a component within the byte/sample caps fits in 45 seconds per phase.
            # This is provisional, not a benchmarked limit. subprocess.run kills and reaps a
            # timed-out child; exceeding the budget does not prove the recording is corrupt.
            run = subprocess.run(
                [sys.executable, str(Path(__file__).with_name("worker.py")), str(request)],
                cwd=work,
                stdout=log,
                stderr=subprocess.STDOUT,
                timeout=45,
            )
            if run.returncode != 0 or not response.exists():
                detail = (
                    json.loads(response.read_text()).get("error", "") if response.exists() else ""
                )
                raise RuntimeError(
                    f"Native worker failed: exit={run.returncode}; {detail}; {log.name}"
                )
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(f"Native worker exceeded 45 seconds; {log.name}") from exc
    result = json.loads(response.read_text())
    if "error" in result:
        raise RuntimeError(result["error"])
    return result


def inspect_copy(container, directory):
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=False)
    scratch = directory / "inspect.pvfs"
    shutil.copy2(container, scratch)
    return child(
        "extract", directory, container=str(scratch), destination=str(directory / "members")
    )
