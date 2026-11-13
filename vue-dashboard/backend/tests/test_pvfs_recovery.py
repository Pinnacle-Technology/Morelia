"""Verify catalog recovery against fixed samples and deliberately damaged native files."""

import contextlib
import hashlib
import json
import shutil
import sqlite3
import struct
import subprocess
import sys
import zlib
from pathlib import Path

import pytest

from app.output.pvfs_recovery import PairingEvidence, RecoveryRequest, recover_component
from app.output.pvfs_recovery.storage import db_catalog, digest, exclusive_read, inspect_copy

pytestmark = pytest.mark.skipif(sys.platform != "win32", reason="Windows file sharing contract")
START = 1700000000.25
VALUES = [1.25, -2.5, 0.0, 8.0, 16.0, -4.0, 2.0, 0.5]

CREATE = r"""
import os, sqlite3, sys
from pathlib import Path
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
from pvfs_tools.Core.pvfs_binding import HighTime
p = Path(sys.argv[1])
f = PvfsDataFile()
assert f.create(str(p / "source.pvfs"))
assert f.set_experiment_info("Recovery test", "Fixed values", HighTime(1700000000.25))
c = f.create_channel("alpha", 4.0, unit="uV")
c._delta_time = HighTime(0, 0.25)
assert c.append_block(HighTime(1700000000.25), [1.25, -2.5, 0, 8, 16, -4, 2, 0.5]) == 0
c.flush(True)
f._database.update_channel_start_time("alpha", c.get_start_time())
f._database.update_channel_end_time("alpha", c.get_end_time())
f._database.sync_to_disk()
if sys.argv[2] == "clean":
    f.flush()
with sqlite3.connect(f._temp_db_path) as db, sqlite3.connect(p / "orphan.db3") as dst:
    db.backup(dst)
if sys.argv[2] == "clean":
    assert f.close()
os._exit(0)
"""


@pytest.fixture(scope="module")
def golden(tmp_path_factory):
    root = tmp_path_factory.mktemp("golden")
    for mode in ("clean", "detached"):
        work = root / mode
        work.mkdir()
        subprocess.run(
            [sys.executable, "-c", CREATE, str(work), mode],
            cwd=work,
            check=True,
            capture_output=True,
            timeout=30,
        )
    return root


def assert_samples(result):
    assert result.ok, result.reason
    ch = result.details["readback"]["channels"]["alpha"]
    assert ch["count"] == 8
    assert ch["first_values"] == VALUES
    assert ch["values_sha256"] == hashlib.sha256(struct.pack("<8f", *VALUES)).hexdigest()
    times = [START + i / 4 for i in range(8)]
    assert ch["times_sha256"] == hashlib.sha256(struct.pack("<8d", *times)).hexdigest()
    for original in result.details["originals"]:
        assert original["sha256"] == original["source_sha256_after_recovery"]


def test_clean_needs_no_orphan(golden, tmp_path):
    result = recover_component(RecoveryRequest(golden / "clean/source.pvfs", tmp_path / "result"))
    assert_samples(result)
    assert result.status == "no_repair_needed"
    assert digest(result.published_path) == digest(golden / "clean/source.pvfs")


def test_detached_requires_provenance(golden, tmp_path):
    result = recover_component(
        RecoveryRequest(
            golden / "detached/source.pvfs", tmp_path / "result", (golden / "detached/orphan.db3",)
        )
    )
    assert not result.ok
    assert result.published_path is None
    assert "proven" in result.reason


def test_detached_with_bound_writer_evidence(golden, tmp_path):
    source = golden / "detached/source.pvfs"
    database = golden / "detached/orphan.db3"
    extracted = inspect_copy(source, tmp_path / "identity")
    proof = PairingEvidence(
        digest(source),
        digest(database),
        {
            m["name"]: m["sha256"]
            for m in extracted["members"]
            if m["name"].endswith((".index", ".idat"))
        },
        "Controlled fixture writer created both files from fixed input",
    )
    result = recover_component(RecoveryRequest(source, tmp_path / "result", (database,), proof))
    assert_samples(result)
    assert result.status == "recovered"
    assert result.details["selected_catalog"] == str(database)


@pytest.mark.parametrize("change", ["start_time_seconds=start_time_seconds+1", "unit='WRONG'"])
def test_wrong_database_cannot_replace_healthy_catalog(golden, tmp_path, change):
    wrong = tmp_path / "wrong.db3"
    shutil.copy2(golden / "clean/orphan.db3", wrong)
    with contextlib.closing(sqlite3.connect(wrong)) as db:
        db.execute(f"UPDATE experiment_channel_information_table SET {change}")
        db.commit()
    result = recover_component(
        RecoveryRequest(golden / "clean/source.pvfs", tmp_path / "result", (wrong,))
    )
    assert_samples(result)
    assert result.status == "no_repair_needed"
    assert not result.details["candidates"][0]["matched"]
    assert result.details["selected_catalog"] == "embedded:experiment.db3"


def test_duplicate_databases_are_reported_as_equivalent(golden, tmp_path):
    first, second = tmp_path / "a.db3", tmp_path / "b.db3"
    for target in (first, second):
        shutil.copy2(golden / "clean/orphan.db3", target)
    result = recover_component(
        RecoveryRequest(golden / "clean/source.pvfs", tmp_path / "result", (first, second))
    )
    assert_samples(result)
    assert len(result.details["pairing"]["matches"]) == 2
    assert result.details["pairing"]["distinct_catalogs"] == 1


def test_conflicting_orphan_is_not_used_over_healthy_catalog(golden, tmp_path):
    wrong = tmp_path / "wrong.db3"
    shutil.copy2(golden / "clean/orphan.db3", wrong)
    with contextlib.closing(sqlite3.connect(wrong)) as db:
        db.execute("INSERT INTO annotation_parameters_table (id) VALUES (42)")
        db.commit()
    result = recover_component(
        RecoveryRequest(golden / "clean/source.pvfs", tmp_path / "result", (wrong,))
    )
    assert_samples(result)
    assert result.status == "no_repair_needed"
    assert "retained the healthy" in result.details["warnings"][0]


EDIT = r"""
import sys
from pvfs_tools.Core.pvfs_binding import PvfsFile
f = PvfsFile.open(sys.argv[1])
kind = sys.argv[2]
if kind == "missing":
    f.delete_file("alpha0.idat")
else:
    name = "alpha0.index" if kind == "index" else "alpha0.idat"
    h = f.open_file(name)
    data = bytearray(h.read(h.get_file_info().size))
    h.close()
    data[1010 if kind == "index" else 33] ^= 1
    f.delete_file(name)
    h = f.fcreate(name)
    assert h.write(bytes(data), len(data)) == len(data)
    h.flush(commit=True)
    h.close()
f.close()
"""


@pytest.mark.parametrize("damage", ["index", "data", "missing", "truncated"])
def test_damaged_samples_are_not_certified(golden, tmp_path, damage):
    source = tmp_path / "source.pvfs"
    shutil.copy2(golden / "clean/source.pvfs", source)
    if damage == "truncated":
        with source.open("r+b") as f:
            f.truncate(1024)
    else:
        subprocess.run(
            [sys.executable, "-c", EDIT, str(source), damage],
            check=True,
            cwd=tmp_path,
            capture_output=True,
            timeout=30,
        )
    before = digest(source)
    result = recover_component(RecoveryRequest(source, tmp_path / "result"))
    assert not result.ok
    assert result.published_path is None
    assert before == digest(source)


def test_active_owner_is_rejected(golden, tmp_path):
    source = golden / "clean/source.pvfs"
    with exclusive_read(source):
        result = recover_component(RecoveryRequest(source, tmp_path / "result"))
    assert not result.ok
    assert "PermissionError" in result.reason


def test_import_does_not_load_native_library():
    subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import app.output.pvfs_recovery; assert 'pvfs_tools' not in sys.modules",
        ],
        check=True,
        timeout=15,
    )


def test_nan_positions_remain_missing(golden, tmp_path):
    work = tmp_path / "input"
    work.mkdir()
    script = CREATE.replace(
        "[1.25, -2.5, 0, 8, 16, -4, 2, 0.5]", "[1.25, float('nan'), 0, 8, float('nan'), -4, 2, 0.5]"
    )
    subprocess.run(
        [sys.executable, "-c", script, str(work), "clean"],
        check=True,
        capture_output=True,
        timeout=30,
    )
    result = recover_component(RecoveryRequest(work / "source.pvfs", tmp_path / "result"))
    assert result.ok, result.reason
    ch = result.details["channels"]["alpha"]
    assert ch["count"] == 8 and ch["nan_count"] == 2 and ch["finite_count"] == 6
    assert result.details["readback"]["channels"]["alpha"]["nan_count"] == 2
    assert ch["first_values"] == [1.25, None, 0, 8, None, -4, 2, 0.5]
    assert result.status == "no_repair_needed"
    assert digest(result.published_path) == digest(work / "source.pvfs")


@pytest.mark.parametrize("multiple", [True, False])
def test_ambiguous_orphans_are_not_attached(golden, tmp_path, multiple):
    source = tmp_path / "source.pvfs"
    shutil.copy2(golden / "clean/source.pvfs", source)
    script = r"""
import sqlite3, sys
from pathlib import Path
from pvfs_tools.Core.pvfs_binding import PvfsFile
f = PvfsFile.open(sys.argv[1])
for name in ("experiment.db3", "experiment_backup.db3"):
    p = Path(sys.argv[1]).parent / name
    f.extract(name, str(p))
    db = sqlite3.connect(p)
    db.execute("UPDATE experiment_channel_information_table "
               "SET end_time_seconds=end_time_seconds-1")
    db.commit()
    db.close()
    data = p.read_bytes()
    f.delete_file(name)
    h = f.fcreate(name)
    assert h.write(data, len(data)) == len(data)
    h.flush(commit=True)
    h.close()
f.close()
"""
    subprocess.run(
        [sys.executable, "-c", script, str(source)],
        cwd=tmp_path,
        capture_output=True,
        check=True,
        timeout=30,
    )
    first, second = tmp_path / "a.db3", tmp_path / "b.db3"
    for target in (first, second):
        shutil.copy2(golden / "clean/orphan.db3", target)
    with contextlib.closing(sqlite3.connect(second)) as db:
        db.execute("INSERT INTO annotation_parameters_table (id) VALUES (42)")
        db.commit()
    candidates = (first, second) if multiple else (second,)
    result = recover_component(RecoveryRequest(source, tmp_path / "result", candidates))
    assert not result.ok
    assert result.published_path is None
    assert ("Ambiguous" if multiple else "conflicts") in result.reason


def test_wal_snapshot_preserves_committed_metadata(golden, tmp_path):
    database = tmp_path / "orphan.db3"
    shutil.copy2(golden / "detached/orphan.db3", database)
    script = r"""
import os, sqlite3, sys
db = sqlite3.connect(sys.argv[1])
db.execute("PRAGMA journal_mode=WAL")
db.execute("PRAGMA wal_autocheckpoint=0")
db.execute("INSERT INTO annotation_parameters_table (id) VALUES (42)")
db.commit()
os._exit(0)
"""
    subprocess.run([sys.executable, "-c", script, str(database)], check=True, timeout=15)
    source = golden / "detached/source.pvfs"
    extracted = inspect_copy(source, tmp_path / "identity")
    sidecars = {suffix: digest(str(database) + suffix) for suffix in ("-wal", "-shm")}
    proof = PairingEvidence(
        digest(source),
        digest(database),
        {
            m["name"]: m["sha256"]
            for m in extracted["members"]
            if m["name"].endswith((".index", ".idat"))
        },
        "Controlled WAL fixture",
        sidecars,
    )
    result = recover_component(RecoveryRequest(source, tmp_path / "result", (database,), proof))
    assert_samples(result)
    snapshot = tmp_path / "result/candidates/000/prepared/catalog.db3"
    with contextlib.closing(sqlite3.connect(snapshot)) as db:
        assert db.execute("SELECT id FROM annotation_parameters_table").fetchall() == [(42,)]
    assert db_catalog(snapshot)["channels"][0]["name"] == "alpha"


@pytest.mark.parametrize(
    "schema",
    [
        "CREATE TRIGGER relabel AFTER UPDATE ON experiment_channel_information_table "
        "BEGIN UPDATE experiment_channel_information_table SET unit='mV'; END",
        "CREATE VIEW extra_metadata AS SELECT * FROM experiment_information_table",
    ],
)
def test_executable_catalog_schema_is_rejected_without_updates(golden, tmp_path, schema):
    from app.output.pvfs_recovery.core import _prepare

    database = tmp_path / "catalog.db3"
    shutil.copy2(golden / "clean/orphan.db3", database)
    with contextlib.closing(sqlite3.connect(database)) as db:
        db.execute(schema)
        db.commit()
    before = digest(database)
    extracted = inspect_copy(golden / "clean/source.pvfs", tmp_path / "members")
    with pytest.raises(ValueError, match="triggers and views"):
        _prepare(database, tmp_path / "prepared", extracted)
    assert digest(database) == before
    with contextlib.closing(sqlite3.connect(database)) as db:
        assert db.execute("SELECT unit FROM experiment_channel_information_table").fetchone() == (
            "uV",
        )


def test_catalog_deadline_interrupts_real_sql(golden, tmp_path, monkeypatch):
    from app.output.pvfs_recovery import storage

    database = tmp_path / "catalog.db3"
    shutil.copy2(golden / "clean/orphan.db3", database)
    now = [0]
    monkeypatch.setattr(storage.time, "monotonic", lambda: now[0])
    with storage.catalog_connection(database) as db:
        now[0] = 9
        with pytest.raises(sqlite3.OperationalError, match="interrupted"):
            db.execute(
                "WITH RECURSIVE n(x) AS (VALUES(0) UNION ALL "
                "SELECT x+1 FROM n WHERE x<1000) SELECT sum(x) FROM n"
            ).fetchone()


CATALOG_EDIT = r"""
import sqlite3, sys
from pathlib import Path
from pvfs_tools.Core.pvfs_binding import PvfsFile
f = PvfsFile.open(sys.argv[1])
names = ("experiment.db3",)
if sys.argv[2] == "both":
    names += ("experiment_backup.db3",)
for name in names:
    p = Path(sys.argv[1]).parent / name
    assert f.extract(name, str(p)) == 0
    db = sqlite3.connect(p)
    db.execute("UPDATE experiment_channel_information_table SET name=CAST(name AS BLOB), "
               "data_rate=0, data_rate_float=0")
    db.commit()
    db.close()
    data = p.read_bytes()
    f.delete_file(name)
    h = f.fcreate(name)
    assert h.write(data, len(data)) == len(data)
    h.flush(commit=True)
    h.close()
f.close()
"""


@pytest.mark.parametrize("catalogs", ["primary", "both"])
def test_blob_channel_name_has_serializable_failure(golden, tmp_path, catalogs):
    source = tmp_path / "source.pvfs"
    shutil.copy2(golden / "clean/source.pvfs", source)
    subprocess.run(
        [sys.executable, "-c", CATALOG_EDIT, str(source), catalogs],
        check=True,
        capture_output=True,
        timeout=30,
    )
    before = digest(source)
    result = recover_component(RecoveryRequest(source, tmp_path / "result"))
    assert result.ok == (catalogs == "primary")
    receipt = json.loads(Path(result.receipt_path).read_text())
    assert "nonempty text" in str(receipt["details"]["embedded_failures"])
    assert before == digest(source)
    if result.ok:
        assert_samples(result)


def test_receipt_write_failure_does_not_publish(golden, tmp_path, monkeypatch):
    from app.output.pvfs_recovery import core

    original_dump = core.dump

    def fail_receipt(path, value):
        if Path(path).name in ("result.json", "result.pending.json"):
            raise OSError("simulated receipt disk failure")
        return original_dump(path, value)

    monkeypatch.setattr(core, "dump", fail_receipt)
    result = recover_component(RecoveryRequest(golden / "clean/source.pvfs", tmp_path / "result"))
    assert not result.ok and result.published_path is None and result.receipt_path is None
    assert "simulated receipt disk failure" in result.reason
    assert "receipt_error" in result.details
    assert not (tmp_path / "result/verified.pvfs").exists()
    assert (tmp_path / "result/candidate.pvfs").exists()


@pytest.mark.parametrize("rollback_fails", [False, True])
def test_receipt_commit_failure_rolls_back_artifact(golden, tmp_path, monkeypatch, rollback_fails):
    original_rename = Path.rename

    def fail_receipt_rename(path, target):
        if path.name == "result.pending.json":
            raise PermissionError("simulated receipt commit failure")
        if rollback_fails and path.name == "verified.pvfs":
            raise PermissionError("simulated artifact rollback failure")
        return original_rename(path, target)

    monkeypatch.setattr(Path, "rename", fail_receipt_rename)
    result = recover_component(RecoveryRequest(golden / "clean/source.pvfs", tmp_path / "result"))
    assert not result.ok and result.published_path is None
    assert "simulated receipt commit failure" in result.reason
    assert (tmp_path / "result/verified.pvfs").exists() == rollback_fails
    assert (tmp_path / "result/candidate.pvfs").exists() != rollback_fails
    if rollback_fails:
        assert result.details["uncommitted_artifact"] == str(tmp_path / "result/verified.pvfs")
        assert "simulated artifact rollback failure" in result.details["publication_rollback_error"]
    assert json.loads(Path(result.receipt_path).read_text())["status"] == "unrecoverable"


def test_malformed_index_rejected_before_later_entries(tmp_path):
    from app.output.pvfs_recovery.format import decode_channel

    header = struct.pack("<IIIfqdqdI", 0xFF01FF01, 1, 0, 4, 0, 0, 0, 0, 1).ljust(1000, b"\0")
    raw = struct.pack("<8sqdqq", b"\xa5" * 8, 0, 0, 0, 0)
    entry = raw + struct.pack("<I", zlib.crc32(raw[8:]))
    index, data = tmp_path / "channel.index", tmp_path / "channel.idat"
    index.write_bytes(header + entry * 2 + b"\0" * 44)
    data.write_bytes(raw[:32] + struct.pack("<f", 1))
    with pytest.raises(ValueError, match="Invalid data block extent"):
        decode_channel(index, data)


def test_index_block_count_is_bounded(tmp_path):
    from app.output.pvfs_recovery.format import MAX_BLOCKS, decode_channel

    header = struct.pack("<IIIfqdqdI", 0xFF01FF01, 1, 0, 4, 0, 0, 0, 0, 1).ljust(1000, b"\0")
    index, data = tmp_path / "channel.index", tmp_path / "channel.idat"
    with index.open("wb") as f:
        f.write(header)
        f.truncate(1000 + (MAX_BLOCKS + 1) * 44)
    data.write_bytes(b"")
    with pytest.raises(ValueError, match="Index block cap exceeded"):
        decode_channel(index, data)


def test_incremental_index_preserves_multiple_blocks(tmp_path):
    from app.output.pvfs_recovery.format import decode_channel

    header = struct.pack("<IIIfqdqdI", 0xFF01FF01, 1, 0, 4, 10, 0, 10, 0.75, 1).ljust(1000, b"\0")
    entries, blocks = [], []
    for fraction, location, values in [(0, 0, [1, -2]), (0.5, 44, [3, 4])]:
        raw = struct.pack("<8sqdqq", b"\xa5" * 8, 10, fraction, 0, location)
        entries.append(raw + struct.pack("<I", zlib.crc32(raw[8:])))
        payload = struct.pack("<2f", *values)
        block = raw[:32] + payload
        if location == 0:
            block += struct.pack("<I", zlib.crc32(payload))
        blocks.append(block)
    index, data = tmp_path / "channel.index", tmp_path / "channel.idat"
    index.write_bytes(header + b"".join(entries))
    data.write_bytes(b"".join(blocks))
    result = decode_channel(index, data)
    assert result["first_values"] == [1, -2, 3, 4]
    assert result["blocks"] == 2 and result["crc_blocks"] == 1
    assert (
        result["times_sha256"]
        == hashlib.sha256(struct.pack("<4d", 10, 10.25, 10.5, 10.75)).hexdigest()
    )
