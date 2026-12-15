"""Isolate PVFS block writing and byte-compare scalar/bulk channel files.

Uses the benchmark-only prototype from benchmark_8401hr; no package edits.
Run with --output NEW_DIRECTORY. Each variant runs in a fresh child process.
"""
import argparse
from contextlib import closing
import cProfile
import hashlib
import io
import json
import multiprocessing as mp
from pathlib import Path
import pstats
import time
import traceback

from benchmark_8401hr import install_bulk_pvfs


def channel_file_hashes(path):
    """Compare the stored index and sample bytes after the writer has closed."""
    from pvfs_tools.Core.pvfs_binding import PvfsFile
    from pvfs_tools.Core.pvfs_data_file import PvfsDataFile

    with PvfsDataFile(read_only=True) as recording:
        if not recording.open(str(path)):
            raise RuntimeError(f"Cannot reopen PVFS output: {recording.last_error}")
        stems = [info.filename for info in recording.get_channels()]
    hashes = []
    with closing(PvfsFile.open(str(path), read_only=True)) as vfs:
        for stem in stems:
            row = []
            for suffix in (".index", ".idat"):
                with closing(vfs.fopen(stem + suffix)) as handle:
                    size = handle.get_file_info().size
                    raw = handle.read(size)
                    assert len(raw) == size
                    row.append({"size": size, "sha256": hashlib.sha256(raw).hexdigest()})
            hashes.append(row)
    return hashes


def worker(out, rate, blocks, bulk, results):
    try:
        from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
        from pvfs_tools.Core.pvfs_binding import HighTime
        if bulk:
            install_bulk_pvfs()
        target = Path(out)
        target.mkdir()
        f = PvfsDataFile()
        assert f.create(str(target / "test.pvfs"))
        channels = [f.create_channel(n, data_rate=rate, unit="uV") for n in "ABCD"]
        for ch in channels:
            ch._delta_time = HighTime(0, 1/rate)
        values = [[(i % 1000)/10 - 40 + c for i in range(rate)] for c in range(4)]
        profile = cProfile.Profile()
        cpu, start = time.process_time(), time.perf_counter()
        profile.enable()
        for block in range(blocks):
            stamp = HighTime.from_seconds(1700000000+block)
            for ch, data in zip(channels, values):
                assert ch.append_block(stamp, data) == 0
        for ch in channels:
            ch.flush(synchronous=True)
        f.flush(synchronous=True)
        profile.disable()
        elapsed, cpu = time.perf_counter()-start, time.process_time()-cpu
        profile.dump_stats(str(target/"write.prof"))
        s = io.StringIO()
        pstats.Stats(profile,stream=s).sort_stats("cumulative").print_stats(30)
        (target/"profile.txt").write_text(s.getvalue())
        if not f.close():
            raise RuntimeError("Could not finalize PVFS output")
        hashes = channel_file_hashes(target / "test.pvfs")
        assert len(hashes) == len(channels)
        results.put({"bulk": bulk, "rate": rate, "blocks": blocks,
                     "seconds_profiled": elapsed, "cpu_seconds_profiled": cpu,
                     "channel_sps_profiled": rate*blocks/elapsed, "channel_file_hashes": hashes})
    except BaseException:
        results.put({"error": traceback.format_exc()})


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--pvfs-source", help="PVFS package/source directory (resolved before imports)")
    p.add_argument("--rate", type=int, default=20000)
    p.add_argument("--blocks", type=int, default=3)
    args = p.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    all_results = []
    for bulk in [False, True]:
        q = mp.Queue()
        proc = mp.Process(target=worker, args=(str(args.output/str(bulk)),args.rate,args.blocks,bulk,q))
        proc.start()
        try:
            result = q.get(timeout=120)
            proc.join(timeout=10)
            if proc.exitcode != 0 or "error" in result:
                raise RuntimeError(result)
        finally:
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=5)
            proc.close()
            q.close()
        all_results.append(result)
        print(json.dumps(result), flush=True)
    same = all_results[0]["channel_file_hashes"] == all_results[1]["channel_file_hashes"]
    report = {"results": all_results, "index_and_data_files_byte_identical": same}
    (args.output/"results.json").write_text(json.dumps(report,indent=2))
    assert same, "Prototype changed channel file bytes"


if __name__ == "__main__":
    mp.freeze_support()
    main()
