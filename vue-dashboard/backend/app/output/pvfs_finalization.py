"""Verify retained recording components before publishing a canonical copy."""

from __future__ import annotations

import csv
import hashlib
import json
import math
import os
import shutil
import uuid
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

from app.finalizer_process.attempt import report_progress
from app.services.output_finalization import MergeRequest, MergeResult


def _digest(path):
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _dump(path, value):
    with open(path, "x", encoding="utf-8") as stream:
        json.dump(value, stream, allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())


def _directory(request):
    base = Path(request.base_path)
    directory = base.parent / f".final-{request.finalization_id}"
    directory.mkdir(exist_ok=False)
    return directory


def _warnings(component):
    warnings = []
    if component.sample_loss:
        warnings.append(
            f"Component {component.output_id}: "
            f"{component.sample_loss} earlier lost samples remain lost"
        )
    if component.byte_loss:
        warnings.append(
            f"Component {component.output_id}: {component.byte_loss} earlier lost bytes remain lost"
        )
    if component.acquisition_state == "interrupted" or component.termination_reason in (
        "writer_failure",
        "forced",
        "watchdog_crash",
        "recovery",
    ):
        warnings.append(
            f"Component {component.output_id} was interrupted; "
            "earlier acquisition loss remains possible"
        )
    return warnings


def _success(request, directory, temporary, components, *, sample_count=None, extra=None):
    with open(temporary, "r+b") as artifact:
        os.fsync(artifact.fileno())
    details = {
        **(extra or {}),
        "components": components,
        "warnings": list(
            dict.fromkeys(
                [
                    *(extra or {}).get("warnings", []),
                    *(w for c in components for w in c["warnings"]),
                ]
            )
        ),
        "verification_sha256": _digest(temporary),
    }
    report_progress("verifying", details)
    result = MergeResult(
        ok=True,
        temp_path=str(temporary),
        published_path=str(directory / ("recording" + Path(request.base_path).suffix)),
        final_output_id=uuid.uuid4().hex,
        sample_count=sample_count,
        details=details,
    )
    return result


def _recheck_catalog_file(component):
    from app.finalizer_process.attempt import artifact_version, hash_stream
    from app.output.pvfs_catalog import closed_file_read
    from app.services.output_finalization import FinalizedFile

    published = component.prior_publication
    try:
        with closed_file_read(published.path, shared=True) as stream:
            digest = hash_stream(stream)
            version = tuple(artifact_version(published.path))
    except FileNotFoundError as exc:
        if published.may_regenerate:
            return None
        raise ValueError("The verified recording file is missing") from exc
    if digest != published.sha256:
        if published.may_regenerate:
            return None
        raise ValueError("The contents of the verified recording changed")
    return FinalizedFile(
        (component.output_id,), published.path, published.path, digest, version,
    )


def finalize_pvfs_output(request: MergeRequest) -> MergeResult:
    from app.finalizer_process.attempt import artifact_version, verified_digest
    from app.output.pvfs_catalog import prepare_catalog
    from app.output.pvfs_merger import PvfsMergeError, _ordered_components, pvfs_staging_merger
    from app.services.output_finalization import FinalizedFile, pvfs_repair_paths

    if not request.finalization_required:
        return pvfs_staging_merger(request)
    records = []
    try:
        if request.pvfs_finalization_mode not in {"separate", "merge"}:
            raise ValueError("PVFS finalization mode must be separate or merge")
        ordered = _ordered_components(request)
        combine = request.pvfs_finalization_mode == "merge" and len(ordered) > 1
        staged = []
        for component in ordered:
            prior = component.prior_publication
            if prior and not prior.verify_source:
                report_progress("verifying", {"components": records, "validation_scope": "catalog"})
                checked = _recheck_catalog_file(component)
                if checked is not None:
                    records.append(prior.component)
                    staged.append(checked)
                    continue
            report_progress("recovering", {"components": records, "validation_scope": "catalog"})
            repair, repaired_output = pvfs_repair_paths(component.path, request.finalization_id)
            try:
                path, digest, version, attached = prepare_catalog(component.path, repair)
            except FileNotFoundError as exc:
                if prior and not Path(component.path).is_file():
                    raise ValueError("The verified recording file is missing") from exc
                raise
            if prior:
                source_digest = (
                    prior.sha256 if prior.verify_source else prior.component.get("source_sha256")
                )
                if attached["source_sha256"] != source_digest:
                    raise ValueError("The contents of the verified recording changed")
            published = repaired_output if path == repair else path
            warnings = _warnings(component) + attached["warnings"]
            if prior:
                warnings = list(dict.fromkeys([*prior.component.get("warnings", []), *warnings]))
            record = {
                **attached,
                "output_id": component.output_id,
                "source_path": component.path,
                "verified_sha256": digest,
                "warnings": warnings,
            }
            if not combine:
                record["verified_path"] = str(published)
            records.append(record)
            staged.append(FinalizedFile(
                (component.output_id,), str(path), str(published), digest, version,
            ))
        scope = "catalog"
        warnings = [warning for record in records for warning in record.get("warnings", [])]
        for component in ordered:
            if component.prior_publication:
                warnings.extend(component.prior_publication.output_warnings)
        if combine:
            for previous, current in zip(records, records[1:], strict=False):
                for name, channel in current["channel_ranges"].items():
                    before = previous["channel_ranges"].get(name)
                    if before is not None and channel["start"] <= before["end"]:
                        raise ValueError(
                            "PVFS continuation components overlap or run backwards in time"
                        )
            report_progress("merging", {"components": records, "validation_scope": "samples"})
            merged = pvfs_staging_merger(replace(
                request,
                components=tuple(replace(component, path=item.temp_path)
                                 for component, item in zip(ordered, staged, strict=True)),
            ))
            if not merged.ok:
                return replace(merged, details={**merged.details, "components": records})
            if any(tuple(artifact_version(item.temp_path)) != item.artifact_version
                   for item in staged):
                raise ValueError("PVFS component changed during merge")
            digest, version = verified_digest(merged.temp_path)
            published = Path(merged.published_path).with_suffix(f".{request.finalization_id}.pvfs")
            staged = [FinalizedFile(tuple(c.output_id for c in ordered), merged.temp_path,
                                    str(published), digest, tuple(version))]
            warnings.extend(merged.details.get("warnings", []))
            scope = "samples"
        report_progress("verifying", {"components": records, "validation_scope": scope})
        files = [{"output_ids": list(item.output_ids), "path": item.published_path,
                  "sha256": item.sha256, "artifact_version": list(item.artifact_version),
                  "validation_scope": scope} for item in staged]
        fingerprint = (staged[0].sha256 if len(staged) == 1 else
                       hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest())
        details = {
            "components": records, "files": files, "warnings": list(dict.fromkeys(warnings)),
            "validation_scope": scope, "pvfs_finalization_mode": request.pvfs_finalization_mode,
            "verification_sha256": fingerprint,
        }
        return MergeResult(ok=True, temp_path=staged[0].temp_path,
                             published_path=staged[0].published_path,
                             final_output_id=uuid.uuid4().hex, details=details, files=tuple(staged))
    except (PvfsMergeError, ValueError, FileNotFoundError) as exc:
        return MergeResult(ok=False, reason=str(exc), retryable=False,
                           details={"components": records, "validation_scope": "catalog"})
    except Exception as exc:
        return MergeResult(ok=False, reason=f"PVFS catalog finalization failed: {exc!r}",
                           details={"components": records, "validation_scope": "catalog"})


def _verify_csv(path, component):
    with open(path, "rb") as stream:
        if os.fstat(stream.fileno()).st_size == 0:
            raise ValueError("CSV is empty")
        stream.seek(-1, os.SEEK_END)
        if stream.read(1) != b"\n":
            raise ValueError("CSV has an incomplete trailing record")
    with open(path, encoding="utf-8", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        header = next(reader, [])
        if not header or len(set(header)) != len(header) or any(not h for h in header):
            raise ValueError("CSV header is missing or ambiguous")
        count = 0
        for row in reader:
            if len(row) != len(header):
                raise ValueError("CSV record width differs from its header")
            count += 1
    if count == 0 or count < component.row_offset:
        raise ValueError("CSV lacks the required persisted sample rows")
    return count


def _verify_edf(path, component):
    from pyedflib import highlevel

    try:
        signals, headers, _ = highlevel.read_edf(str(path), digital=True)
    except Exception as exc:
        raise ValueError(f"EDF component is unreadable: {exc}") from exc
    if not len(signals) or len(signals) != len(headers) or any(len(s) == 0 for s in signals):
        raise ValueError("EDF has no usable recorded signals")
    if min(len(s) for s in signals) < component.row_offset:
        raise ValueError("EDF lacks the required persisted samples")
    return len(signals[0])


def _finalize_single(request, verify):
    records = []
    try:
        if len(request.components) != 1:
            raise ValueError(
                f"{request.sink_type.upper()} continuation verification is unsupported"
            )
        component = request.components[0]
        if component.segment_index != 0 or component.previous_output_id is not None:
            raise ValueError("single component has an invalid identity chain")
        directory = _directory(request)
        source_hash = _digest(component.path)
        verified = directory / ("verified" + Path(component.path).suffix)
        shutil.copyfile(component.path, verified)
        if _digest(verified) != source_hash or _digest(component.path) != source_hash:
            raise ValueError("recording changed while copying")
        report_progress("verifying", {"components": records})
        count = verify(verified, component)
        receipt = directory / "component.json"
        record = {
            "output_id": component.output_id,
            "status": "verified",
            "verified_path": str(verified),
            "receipt_path": str(receipt),
            "source_sha256": source_hash,
            "verified_sha256": source_hash,
            "warnings": _warnings(component),
        }
        records.append(record)
        _dump(receipt, record)
        temporary = directory / ("recording.partial" + Path(component.path).suffix)
        shutil.copyfile(verified, temporary)
        if _digest(temporary) != source_hash:
            raise ValueError("verified recording copy changed")
        return _success(request, directory, temporary, records, sample_count=count)
    except (ValueError, FileNotFoundError, csv.Error, UnicodeError) as exc:
        return MergeResult(
            ok=False, reason=str(exc), retryable=False, details={"components": records}
        )
    except Exception as exc:
        return MergeResult(
            ok=False,
            reason=f"recording verification failed: {exc!r}",
            details={"components": records},
        )


def finalize_edf_output(request):
    if not request.finalization_required:
        from app.output.edf_merger import edf_staging_merger

        return edf_staging_merger(request)
    if len(request.components) > 1:
        return _finalize_edf_chain(request)
    return _finalize_single(request, _verify_edf)


def _finalize_edf_chain(request):
    from pyedflib import highlevel

    from app.output.edf_merger import EdfMergeError, _ordered_components, edf_staging_merger

    records = []
    try:
        ordered = _ordered_components(request)
        directory = _directory(request)
        verified_components = []
        expected_start = None
        metadata = None
        for component in ordered:
            source_hash = _digest(component.path)
            verified = directory / f"component-{component.segment_index}.edf"
            shutil.copyfile(component.path, verified)
            if _digest(verified) != source_hash or _digest(component.path) != source_hash:
                raise ValueError("EDF recording changed while copying")
            _verify_edf(verified, component)
            signals, headers, header = highlevel.read_edf(str(verified), digital=True)
            durations = [
                len(values) / float(h.get("sample_frequency", h.get("sample_rate")))
                for values, h in zip(signals, headers, strict=False)
            ]
            if not durations or any(not math.isfinite(d) or d <= 0 for d in durations):
                raise ValueError("EDF component has an invalid duration")
            if any(not math.isclose(d, durations[0], abs_tol=1e-6) for d in durations):
                raise ValueError("EDF channel durations differ")
            if expected_start is not None and header.get("startdate") != expected_start:
                raise ValueError(
                    "EDF continuation time gaps or overlaps cannot be preserved by this merger"
                )
            current_metadata = {
                k: v for k, v in header.items() if k not in ("startdate", "annotations")
            }
            if metadata is not None and current_metadata != metadata:
                raise ValueError("EDF continuation metadata differs")
            if expected_start is not None and header.get("annotations"):
                raise ValueError("EDF continuation annotations require a preserving merger")
            metadata = current_metadata
            expected_start = header["startdate"] + timedelta(seconds=durations[0])
            receipt = directory / f"component-{component.segment_index}.json"
            record = {
                "output_id": component.output_id,
                "status": "verified",
                "verified_path": str(verified),
                "receipt_path": str(receipt),
                "source_sha256": source_hash,
                "verified_sha256": source_hash,
                "warnings": _warnings(component),
            }
            records.append(record)
            _dump(receipt, record)
            verified_components.append(replace(component, path=str(verified)))
            report_progress("verifying", {"components": records})
        report_progress("merging", {"components": records})
        result = edf_staging_merger(
            replace(
                request,
                components=tuple(verified_components),
                base_path=str(directory / "recording.edf"),
            )
        )
        if not result.ok:
            return replace(
                result, retryable=False, details={**result.details, "components": records}
            )
        return _success(
            request,
            directory,
            Path(result.temp_path),
            records,
            sample_count=result.sample_count,
            extra=result.details,
        )
    except (EdfMergeError, ValueError, FileNotFoundError) as exc:
        return MergeResult(
            ok=False, reason=str(exc), retryable=False, details={"components": records}
        )
    except Exception as exc:
        return MergeResult(
            ok=False, reason=f"EDF finalization failed: {exc!r}", details={"components": records}
        )


def finalize_csv_output(request):
    if not request.finalization_required:
        return MergeResult(ok=False, reason="no legacy CSV continuation merger is registered")
    return _finalize_single(request, _verify_csv)


finalize_pvfs_output.contained = True
finalize_edf_output.contained = True
finalize_csv_output.contained = True
