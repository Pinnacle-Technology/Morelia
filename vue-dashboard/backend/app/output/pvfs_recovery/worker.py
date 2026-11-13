"""Run each native PVFS operation in a disposable process."""

import hashlib
import json
import math
import struct
import sys
import traceback
from pathlib import Path

from storage import DB_NAMES, MAX_BYTES, MAX_SAMPLES, dump


def replace_member(vfs, name, payload):
    if name in set(vfs.get_file_list()):
        vfs.delete_file(name)
    handle = vfs.fcreate(name)
    if not handle:
        raise ValueError(f"Cannot create {name}")
    for offset in range(0, len(payload), 1024):
        block = payload[offset : offset + 1024]
        if handle.write(block, len(block)) != len(block):
            raise ValueError("Short native write")
    handle.flush(commit=True)
    handle.close()


def main(req):
    from pvfs_tools.Core.pvfs_binding import PvfsFile
    from pvfs_tools.Core.pvfs_data_file import PvfsDataFile

    def owned(path):
        path = Path(path).resolve()
        if not path.is_relative_to(Path(req["root"]).resolve()):
            raise ValueError("Worker path escapes recovery workspace")
        return path

    owned(req["response"])
    container = owned(req["container"])
    action = req["action"]
    if action == "readback":
        pvfs = PvfsDataFile(read_only=True)
        if not pvfs.open(str(container)):
            raise ValueError("High-level reader cannot open")
        result = {}
        for name in pvfs.get_channel_names():
            ch = pvfs.open_channel(name)
            if ch is None:
                raise ValueError("Channel cannot open")
            times, values = ch.get_data(
                ch.get_start_time(), ch.get_end_time() + 0.001, MAX_SAMPLES + 1
            )
            if not values or len(values) > MAX_SAMPLES:
                raise ValueError("Empty channel or sample cap exceeded")
            seconds = [t.to_seconds() for t in times]
            missing = bytes(math.isnan(v) for v in values)
            if any(math.isinf(v) for v in values):
                raise ValueError("Infinite samples are unsupported")
            result[name] = {
                "count": len(values),
                "nan_count": sum(missing),
                "finite_count": len(values) - sum(missing),
                "missing_mask_sha256": hashlib.sha256(missing).hexdigest(),
                "rate": ch.get_data_rate(),
                "start": seconds[0],
                "end": seconds[-1],
                "values_sha256": hashlib.sha256(
                    struct.pack(f"<{len(values)}f", *values)
                ).hexdigest(),
                "times_sha256": hashlib.sha256(
                    struct.pack(f"<{len(times)}d", *seconds)
                ).hexdigest(),
                "first_values": [None if math.isnan(v) else v for v in values[:8]],
                "last_values": [None if math.isnan(v) else v for v in values[-8:]],
            }
        # Process exit releases handles without a high-level close that rewrites metadata.
        return {"channels": result}
    vfs = PvfsFile.open(str(container))
    if action == "extract":
        target = owned(req["destination"])
        target.mkdir()
        names = list(vfs.get_file_list())
        if len(names) > 128 or len(names) != len(set(names)):
            raise ValueError("Member count cap or duplicate names")
        members, total = [], 0
        for i, name in enumerate(names):
            handle = vfs.open_file(name)
            size = handle.get_file_info().size
            handle.close()
            total += size
            if size < 0 or total > MAX_BYTES:
                raise ValueError("Extraction byte cap exceeded")
            path = target / f"member-{i:03d}.bin"
            if vfs.extract(name, str(path)) != 0 or path.stat().st_size != size:
                raise ValueError("Extraction failed or size differs")
            members.append(
                {
                    "name": name,
                    "path": str(path),
                    "bytes": size,
                    "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                }
            )
        vfs.close()
        return {"members": members}
    if action == "replace":
        payload = owned(req["database"]).read_bytes()
        for name in DB_NAMES:
            replace_member(vfs, name, payload)
        vfs.close()
        return {"written": list(DB_NAMES), "bytes": len(payload)}
    raise ValueError(f"Unknown worker action: {action}")


if __name__ == "__main__":
    request = json.loads(Path(sys.argv[1]).read_text())
    try:
        dump(request["response"], main(request))
    except Exception as exc:
        traceback.print_exc()
        dump(request["response"], {"error": f"{type(exc).__name__}: {exc}"})
        sys.exit(1)
