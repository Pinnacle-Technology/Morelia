"""Run recording publication through the deployed Python module entrypoint."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from app.database import db, transaction
from app.domain.enums import SessionStatus
from app.models.output_file import OutputFile
from app.models.session import Session
from app.services import session_completion, sessions

_BACKEND = Path(__file__).resolve().parents[3] / "vue-dashboard" / "backend"
_CREATE_PVFS = """
import os, sys
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
from pvfs_tools.Core.pvfs_binding import HighTime
recording = PvfsDataFile()
assert recording.create(sys.argv[1])
assert recording.set_experiment_info('Module entrypoint', 'Known samples', HighTime(1700000000))
channel = recording.create_channel('signal', 4.0, unit='uV')
channel._delta_time = HighTime(0, 0.25)
assert channel.append_block(HighTime(1700000000), [1.25, -2.5, 8.0, 0.5]) == 0
channel.flush(True)
recording.flush()
assert recording.close()
os._exit(0)
"""
_READ_PVFS = """
import json, os, struct, sys
from pvfs_tools.Core.pvfs_data_file import PvfsDataFile
recording = PvfsDataFile(read_only=True)
assert recording.open(sys.argv[1])
channel = recording.open_channel('signal')
values = []
for index, entry in enumerate(channel._indices):
    start = entry.data_location
    end = (channel._indices[index + 1].data_location - 4
           if index + 1 < len(channel._indices) else channel._data_file.get_file_info().size)
    channel._data_file.seek(start + 32)
    raw = channel._data_file.read(end - start - 32)
    values.extend(struct.unpack('<' + str(len(raw) // 4) + 'f', raw))
print(json.dumps(values), flush=True)
os._exit(0)
"""


@pytest.mark.parametrize("kind", ["csv", "pvfs"])
def test_module_entrypoint_publishes_recording_and_preserves_source(
    app, tmp_path, kind
):
    source = tmp_path / f"original.{kind}"
    if kind == "pvfs":
        subprocess.run(
            [sys.executable, "-c", _CREATE_PVFS, str(source)],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
    else:
        source.write_bytes(b"time,value\n0,1.25\n1,-2.5\n")
    original_digest = hashlib.sha256(source.read_bytes()).hexdigest()
    with app.app_context():
        session = Session(
            name="Module entrypoint recording",
            status=SessionStatus.ACTIVE,
            dataflow_id="entrypoint-flow",
            device_flows=[],
        )
        db.session.add(session)
        db.session.flush()
        row = OutputFile(
            output_id="entrypoint-source",
            logical_sink_id="entrypoint-logical",
            session_id=session.id,
            dataflow_id=session.dataflow_id,
            device_id="device",
            sink_id="sink",
            sink_type=kind,
            path=str(source),
            status="open",
            acquisition_state="interrupted",
            termination_reason="writer_failure",
        )
        db.session.add(row)
        db.session.commit()
        stop = sessions.accept_manual_stop(session)
        with transaction():
            sessions._complete_proven_stop(
                session,
                stop,
                {
                    "teardown_confirmed": True,
                    "output_integrity_confirmed": False,
                    "stop_reason": "user_stop",
                },
            )
        session_id = session.id
        database_url = str(db.engine.url)
        db.session.remove()

    env = {
        **os.environ,
        "DATABASE_URL": database_url,
        "FLASK_CONFIG": "development",
        "FINALIZER_TEMP_DIR": str(tmp_path / "finalizer-temp"),
        "FINALIZER_MAX_MERGE_ATTEMPTS": "1",
        "DIAGNOSTIC_LOG_DIR": str(tmp_path / "diagnostics"),
    }
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "app.finalizer_process",
            "--once",
            "--worker-id",
            "module-entrypoint-test",
            "--config",
            "development",
        ],
        cwd=_BACKEND,
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert "READY" in completed.stdout.splitlines(), completed.stdout
    assert hashlib.sha256(source.read_bytes()).hexdigest() == original_digest
    with app.app_context():
        projection = session_completion.describe(session_id)
        assert projection["phase"] == "ready", (projection, completed.stderr)
        assert projection["outputs_ready"] == 1
        assert projection["components_verified"] == 1
        row = db.session.scalar(
            db.select(OutputFile).where(OutputFile.output_id == "entrypoint-source")
        )
        canonical = Path(row.canonical_path)
        if kind == "pvfs":
            assert canonical == source
        else:
            assert canonical != source
        assert (
            row.verification_sha256
            == hashlib.sha256(canonical.read_bytes()).hexdigest()
        )
    if kind == "csv":
        assert canonical.read_bytes() == source.read_bytes()
    else:
        actual = subprocess.run(
            [sys.executable, "-c", _READ_PVFS, str(canonical)],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert actual.returncode == 0, actual.stderr
        assert json.loads(actual.stdout.strip().splitlines()[-1]) == [
            1.25,
            -2.5,
            8.0,
            0.5,
        ]
