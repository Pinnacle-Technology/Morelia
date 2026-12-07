import hashlib
import os
import shutil
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest
from app.database import db
from app.models.output_file import OutputFile
from app.output.pvfs_finalization import finalize_pvfs_output
from app.services import session_completion, session_status
from app.services.output_finalization import FinalizationCoordinator

from .test_pvfs_catalog_completion import DETACH, make_file
from .test_session_completion import release, seed


def finalize(coordinator):
    return coordinator.finalize_once(
        finalize_pvfs_output, worker_id="recheck-test", logical_sink_id="logical-0"
    )


def make_publication(tmp_path, *, repair_second=False, count=2):
    session, operation, rows = seed(tmp_path, count=count)
    for i, row in enumerate(rows):
        path = tmp_path / f"recording-{i}.pvfs"
        make_file(path)
        row.path = str(path)
        row.sink_type = "pvfs"
        row.sink_id = "sink-0"
        row.logical_sink_id = "logical-0"
        row.segment_index = i
        row.previous_output_id = rows[i - 1].output_id if i else None
    if repair_second:
        subprocess.run([sys.executable, "-c", DETACH, rows[1].path], check=True)
    db.session.commit()
    release(session, operation, clean=True)
    coordinator = FinalizationCoordinator(
        temp_dir=str(tmp_path), heartbeat_interval_seconds=0.2,
        lease_ttl_seconds=30, retention_seconds=0,
    )
    assert finalize(coordinator).action == "merged"
    return session.id, coordinator


def published_paths(session_id):
    completion = session_completion.describe(session_id)
    assert completion["outputs_ready"] == 1
    sink = session_status._sink_outputs(session_id)[("source", "sink-0")]
    assert sink["files"] == completion["outputs"][0]["files"]
    return [Path(entry["path"]) for entry in sink["files"]]


def test_identical_bytes_resume_on_replacement_and_changed_bytes_remain_blocked(app, tmp_path):
    with app.app_context():
        session_id, coordinator = make_publication(tmp_path)
        paths = published_paths(session_id)
        first, second = paths
        before = second.read_bytes()
        old_stat = first.stat()
        os.utime(first, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns + 2_000_000_000))
        duplicate = tmp_path / "replacement.pvfs"
        shutil.copy2(second, duplicate)
        os.replace(duplicate, second)
        verifying = session_completion.retry(session_id)
        assert verifying["phase"] == "verifying" and verifying["retryable"] is False
        assert coordinator.repository.get_head("logical-0").artifact_state == "merged"
        session_completion.reconcile_pending()
        assert session_completion.describe(session_id)["phase"] == "recovering"
        assert finalize(coordinator).action == "merged"
        assert published_paths(session_id) == paths
        assert list(tmp_path.glob("*.repaired.*")) == []

        altered = before[:-1] + bytes([before[-1] ^ 1])
        second.write_bytes(altered)
        session_completion.reconcile_pending()
        changed = finalize(coordinator)
        assert changed.action == "blocked"
        assert changed.reason == "The contents of the verified recording changed"
        session_completion.reconcile_pending()
        assert finalize(coordinator) is None

        second.write_bytes(before)
        session_completion.retry(session_id)
        assert finalize(coordinator).action == "merged"
        second.unlink()
        session_completion.reconcile_pending()
        missing = session_completion.retry(session_id)
        assert missing["phase"] == "attention" and missing["retryable"] is False
        assert str(second) in missing["blockers"][0]["message"]
        assert finalize(coordinator) is None
        second.write_bytes(altered)
        db.session.remove()
        session_completion.reconcile_pending()
        changed = finalize(coordinator)
        assert changed.action == "blocked" and "contents" in changed.reason
        session_completion.reconcile_pending()
        assert finalize(coordinator) is None
        assert session_completion.describe(session_id)["outputs_ready"] == 0

        second.write_bytes(before)
        session_completion.retry(session_id)
        assert finalize(coordinator).action == "merged"
        assert published_paths(session_id) == paths
        assert second.read_bytes() == before


def test_recheck_reuses_a_repair_and_manual_retry_can_rebuild_it(app, tmp_path):
    with app.app_context():
        session_id, coordinator = make_publication(tmp_path, repair_second=True)
        original, repaired = published_paths(session_id)
        assert repaired != tmp_path / "recording-1.pvfs"
        old_stat = original.stat()
        os.utime(original, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns + 2_000_000_000))
        session_completion.reconcile_pending()
        assert finalize(coordinator).action == "merged"
        assert published_paths(session_id) == [original, repaired]
        repaired.unlink()
        session_completion.retry(session_id)
        assert finalize(coordinator).action == "merged"
        reused, rebuilt = published_paths(session_id)
        assert reused == original and rebuilt != repaired and rebuilt.is_file()
        rebuilt.unlink()
        flip_sample(tmp_path / "recording-1.pvfs")
        session_completion.retry(session_id)
        changed = finalize(coordinator)
        assert changed.action == "blocked"
        assert changed.reason == "The contents of the verified recording changed"


def flip_sample(path):
    from pvfs_tools.Core.pvfs_binding import PvfsFile

    with closing(PvfsFile.open(str(path))) as container:
        name = next(n for n in container.get_file_list() if n.endswith(".idat"))
        with closing(container.open_file(name)) as data:
            offset = data.get_file_info().size - 1
            data.seek(offset)
            byte = data.read(1)
            data.seek(offset)
            assert data.write(bytes([byte[0] ^ 1]), 1) == 1
            data.flush(commit=True)


def mark_old_canonical(coordinator):
    head = coordinator.repository.get_head("logical-0")
    directory = Path(head.path).parent / f".final-{head.finalization_id}"
    head.canonical_path = str(directory / "recording.pvfs")
    head.finalization_details = {
        "warnings": ["Recording warning"],
        "components": [
            {
                "output_id": c["output_id"], "status": "no_repair_needed",
                "verified_sha256": c["verified_sha256"], "source_sha256": c["source_sha256"],
                "warnings": ["Historical CRC warning"],
            }
            for c in head.finalization_details["components"]
        ],
        "artifact_version": [1, 2, 3, 4],
    }
    db.session.commit()
    return head


@pytest.mark.parametrize("changed", [False, True])
def test_legacy_single_duplicate_requires_old_digest_and_preserves_warnings(app, tmp_path, changed):
    with app.app_context():
        session_id, coordinator = make_publication(tmp_path, count=1)
        head = mark_old_canonical(coordinator)
        original = Path(head.path)
        baseline = original.read_bytes()
        assert head.verification_sha256 == hashlib.sha256(baseline).hexdigest()
        if changed:
            flip_sample(original)
        session_completion.reconcile_pending()
        outcome = finalize(coordinator)
        if changed:
            assert outcome.action == "blocked"
            assert outcome.reason == "The contents of the verified recording changed"
            db.session.remove()
            session_completion.retry(session_id)
            assert finalize(coordinator).action == "blocked"
            original.write_bytes(baseline)
            session_completion.retry(session_id)
            outcome = finalize(coordinator)
        assert outcome.action == "merged"
        assert published_paths(session_id) == [original]
        completion = session_completion.describe(session_id)
        assert completion["outputs"][0]["validation_scope"] == "catalog"
        assert {w["message"] for w in completion["warnings"]} >= {
            "Historical CRC warning", "Recording warning",
        }


def test_old_aggregate_cannot_be_replaced_with_separate_files(app, tmp_path):
    with app.app_context():
        session_id, coordinator = make_publication(tmp_path)
        old_path = mark_old_canonical(coordinator).canonical_path
        session_completion.reconcile_pending()
        assert finalize(coordinator) is None
        completion = session_completion.retry(session_id)
        assert completion["outputs_ready"] == 0
        assert finalize(coordinator) is None
        assert coordinator.repository.get_head("logical-0").canonical_path == old_path


@pytest.mark.parametrize("field,value", [
    ("source_sha256", "b" * 64),
    ("verified_sha256", ""),
    ("output_id", "other"),
    ("status", "recovered"),
])
def test_inconsistent_singleton_receipt_cannot_authorize_replacement(tmp_path, field, value):
    path = tmp_path / "original.pvfs"
    path.write_bytes(b"retained recording")
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    receipt = {
        "output_id": "source", "status": "no_repair_needed",
        "source_sha256": digest, "verified_sha256": digest, field: value,
    }
    head = OutputFile(
        output_id="source", path=str(path), sink_type="pvfs", artifact_state="merged",
        finalization_id="old", verification_sha256=digest,
        canonical_path=str(tmp_path / ".final-old" / "recording.pvfs"),
        finalization_details={"components": [receipt]},
    )
    inventory = {"components": [{"output_id": "source", "path": str(path), "segment_index": 0}]}
    assert not session_completion._legacy_original_proof(head, inventory)
    assert not session_completion._needs_automatic_recheck(head, inventory)


def test_old_segment_copy_checks_retained_source_bytes(app, tmp_path):
    with app.app_context():
        session_id, coordinator = make_publication(tmp_path, repair_second=True)
        head = coordinator.repository.get_head("logical-0")
        directory = tmp_path / f".final-{head.finalization_id}"
        files = [
            {**entry, "path": str(directory / f"segment-{i}.pvfs")}
            for i, entry in enumerate(head.finalization_details["files"])
        ]
        head.finalization_details = {**head.finalization_details, "files": files}
        db.session.commit()
        source = tmp_path / "recording-1.pvfs"
        baseline = source.read_bytes()
        flip_sample(source)
        session_completion.reconcile_pending()
        assert finalize(coordinator).action == "blocked"
        session_completion.retry(session_id)
        assert finalize(coordinator).action == "blocked"
        source.write_bytes(baseline)
        session_completion.retry(session_id)
        assert finalize(coordinator).action == "merged"
        original, repaired = published_paths(session_id)
        assert original == Path(head.path) and repaired != source


@pytest.mark.parametrize("files, components", [
    ([None], [{}]),
    ([{"output_ids": [None], "path": None}], [None]),
    ({"path": "recording.pvfs"}, [{"output_id": "source"}]),
    ([{"output_ids": ["source"], "path": ""}], [{"source_path": "recording.pvfs"}]),
])
def test_malformed_catalog_evidence_does_not_stop_reconciliation(tmp_path, files, components):
    path = str(tmp_path / "recording.pvfs")
    head = OutputFile(
        path=path, sink_type="pvfs", artifact_state="merged", finalization_id="attempt",
        finalization_details={"validation_scope": "catalog", "components": components, "files": files},
    )
    inventory = {"components": [{"output_id": "source", "path": path, "segment_index": 0}]}
    assert not session_completion._catalog_metadata_changed(head, inventory)
    assert not session_completion._needs_automatic_recheck(head, inventory)
