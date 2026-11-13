"""Select a justified catalog and publish a separately verified component copy."""

from __future__ import annotations

import hashlib
import shutil
import sqlite3
from dataclasses import asdict, dataclass, field
from pathlib import Path

from .format import decode_channel, identity, validate_members
from .storage import (
    DB_NAMES,
    catalog_connection,
    child,
    db_catalog,
    digest,
    dump,
    exclusive_read,
    inspect_copy,
    preserve,
)


@dataclass(frozen=True)
class PairingEvidence:
    """Bind a pair using independently established writer or forensic provenance."""

    container_sha256: str
    database_sha256: str
    member_sha256: dict[str, str]
    authority: str
    database_sidecars_sha256: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class RecoveryRequest:
    container: Path
    destination: Path
    candidate_databases: tuple[Path, ...] = ()
    provenance: PairingEvidence | None = None


@dataclass
class RecoveryResult:
    status: str = "unrecoverable"
    published_path: str | None = None
    receipt_path: str | None = None
    reason: str | None = None
    details: dict = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.status in ("recovered", "no_repair_needed") and self.published_path is not None


def discover_databases(directory: Path) -> tuple[Path, ...]:
    """Find small candidate databases in one directory without following subdirectories."""
    candidates = []
    for count, path in enumerate(Path(directory).iterdir(), 1):
        if count > 6000:
            raise ValueError("Directory entry cap exceeded")
        if (
            path.is_file()
            and path.suffix.lower() == ".db3"
            and path.stat().st_size <= 2 * 1024 * 1024
        ):
            candidates.append(path.resolve())
        if len(candidates) > 256:
            raise ValueError("Candidate database cap exceeded")
    return tuple(sorted(candidates))


def _time(row, edge):
    return (row[f"{edge}_time_seconds"] or 0) + (row[f"{edge}_time_sub_seconds"] or 0)


def _current(catalog, channels):
    return all(
        abs(_time(row, edge) - channels[row["name"]][edge]) <= 1e-6
        for row in catalog["channels"]
        for edge in ("start", "end")
    )


def _prepare(path, directory, extracted):
    directory.mkdir(parents=True)
    snapshot = directory / "catalog.db3"
    catalog = db_catalog(path, snapshot)
    channels, failures = validate_members(extracted, catalog)
    if len(catalog["experiment"]) != 1:
        failures["_experiment"] = "Exactly one experiment row is required"
    result = {
        "catalog": catalog,
        "snapshot": str(snapshot),
        "channels": channels,
        "failures": failures,
    }
    if failures:
        return result
    with catalog_connection(snapshot) as db:
        allowed = {
            "experiment_channel_information_table": {
                "start_time_seconds",
                "start_time_sub_seconds",
                "end_time_seconds",
                "end_time_sub_seconds",
            },
            "experiment_information_table": {
                "start_time_seconds",
                "start_time_sub_seconds",
                "end_time_seconds",
                "end_time_sub_seconds",
                "num_channels",
            },
        }

        def authorize(action, table, column, _database, origin):
            if origin is not None or action in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_DELETE):
                return sqlite3.SQLITE_DENY
            if action == sqlite3.SQLITE_UPDATE and column not in allowed.get(table, set()):
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        db.set_authorizer(authorize)
        for row in catalog["channels"]:
            channel = channels[row["name"]]
            for edge in ("start", "end"):
                t = channel[edge]
                db.execute(
                    f"UPDATE experiment_channel_information_table SET {edge}_time_seconds=?, "
                    f"{edge}_time_sub_seconds=? WHERE name=?",
                    (int(t), t - int(t), row["name"]),
                )
        for edge, select in (("start", min), ("end", max)):
            t = select(c[edge] for c in channels.values())
            db.execute(
                f"UPDATE experiment_information_table SET {edge}_time_seconds=?, "
                f"{edge}_time_sub_seconds=?, num_channels=?",
                (int(t), t - int(t), len(channels)),
            )
        db.commit()
    result["normalized_sha256"] = db_catalog(snapshot)["contents_sha256"]
    result["current"] = _current(catalog, channels)
    return result


def _pairing_reasons(catalog, embedded, physical):
    reasons = []
    rows = catalog["channels"]
    if not rows or {r["filename"] for r in rows} != set(physical):
        return ["channel member set differs"]
    for row in rows:
        channel = physical[row["filename"]]
        if "error" in channel:
            reasons.append(f"{row['name']}: damaged data")
            continue
        # Assume catalog/index clocks share an origin. The tolerance covers float rounding,
        # not clock drift; exact origins alone still do not establish database ownership.
        if _time(row, "start") <= 0 or abs(_time(row, "start") - channel["start"]) > 1e-6:
            reasons.append(f"{row['name']}: exact start time differs or is absent")
        if float(row["data_rate_float"] or row["data_rate"]) != channel["rate"]:
            reasons.append(f"{row['name']}: rate differs")
        # Catalog flushes can lag persisted samples, but cannot justify data beyond their end.
        if _time(row, "end") > channel["end"] + 1e-6:
            reasons.append(f"{row['name']}: database extends past persisted data")
    if embedded is None or identity(catalog) != identity(embedded):
        reasons.append("no matching embedded experiment, channel, and device identity")
    return reasons


def _check_originals(records):
    errors = []
    for record in records:
        try:
            with exclusive_read(record["source"]) as source:
                record["source_sha256_after_recovery"] = hashlib.file_digest(
                    source, "sha256"
                ).hexdigest()
            if record["sha256"] != record["source_sha256_after_recovery"]:
                errors.append(f"Source changed: {record['source']}")
        except OSError as exc:
            record["postcheck_error"] = str(exc)
            errors.append(f"Source postcheck failed: {record['source']}")
    return errors


def recover_component(request: RecoveryRequest) -> RecoveryResult:
    """Verify or restore one component on copies, rejecting uncertain catalog assignments.

    The caller must stop acquisition before recovery. A fresh destination owns all
    evidence and outputs. This function never changes Stop state or merges continuations.
    """
    destination = Path(request.destination).resolve()
    destination.mkdir(parents=True, exist_ok=False)
    result = RecoveryResult(receipt_path=str(destination / "result.json"))
    records = []
    published = None
    publication_started = False
    result.details = {
        "originals": records,
        "candidates": [],
        "warnings": [],
        "format": "pypvfs-float32-v1",
    }
    # Per-connection and per-child budgets do not bound the whole attempt. Candidate loops,
    # file copies, hashing, and parent-side decoding have no overall wall-clock deadline.
    try:
        candidates = tuple(dict.fromkeys(Path(p).resolve() for p in request.candidate_databases))
        if len(candidates) > 256 or sum(p.stat().st_size for p in candidates) > 32 * 1024 * 1024:
            raise ValueError("Candidate discovery exceeds 256 databases or 32 MiB")
        records.extend(preserve([request.container], destination / "preserved"))
        source = Path(records[0]["copy"])
        extracted = inspect_copy(source, destination / "before")
        members = {m["name"]: m for m in extracted["members"]}
        physical = {}
        for name, member in members.items():
            if name.endswith(".index"):
                base = name[:-6]
                try:
                    physical[base] = decode_channel(member["path"], members[base + ".idat"]["path"])
                except (KeyError, ValueError) as exc:
                    physical[base] = {"error": str(exc)}
        result.details["physical_channels"] = physical
        embedded, embedded_failures = [], {}
        for name in DB_NAMES:
            if name not in members:
                embedded_failures[name] = "missing"
                continue
            try:
                prepared = _prepare(
                    members[name]["path"], destination / "embedded" / name, extracted
                )
                if prepared["failures"]:
                    embedded_failures[name] = prepared["failures"]
                else:
                    prepared["source"] = "embedded:" + name
                    embedded.append(prepared)
            except (sqlite3.Error, ValueError) as exc:
                embedded_failures[name] = str(exc)
        result.details["embedded_failures"] = embedded_failures
        if len({e["normalized_sha256"] for e in embedded}) > 1:
            raise ValueError(
                "Embedded catalogs conflict beyond time bounds; automatic choice refused"
            )
        anchor = embedded[0]["catalog"] if embedded else None
        matches = []
        for i, path in enumerate(candidates):
            report = {"path": str(path), "matched": False}
            result.details["candidates"].append(report)
            try:
                candidate_dir = destination / "candidates" / f"{i:03d}"
                candidate_records = preserve([path], candidate_dir / "preserved")
                records.extend(candidate_records)
                work = candidate_dir / "work"
                shutil.copytree(candidate_dir / "preserved", work)
                catalog = db_catalog(work / path.name)
                reasons = _pairing_reasons(catalog, anchor, physical)
                evidence = request.provenance
                if (
                    evidence is not None
                    and evidence.database_sha256 == candidate_records[0]["sha256"]
                ):
                    actual_members = {
                        m["name"]: m["sha256"]
                        for m in extracted["members"]
                        if m["name"].endswith((".index", ".idat"))
                    }
                    if (
                        evidence.container_sha256 != records[0]["sha256"]
                        or evidence.member_sha256 != actual_members
                    ):
                        raise ValueError("Provenance input or channel member hashes differ")
                    if not evidence.authority.strip():
                        raise ValueError("Provenance authority is absent")
                    sidecars = {
                        r["source"][len(str(path)) :]: r["sha256"] for r in candidate_records[1:]
                    }
                    if sidecars != evidence.database_sidecars_sha256:
                        raise ValueError("Provenance SQLite sidecar hashes differ")
                    reasons = []
                    report["authority"] = evidence.authority
                report["reasons"] = reasons
                if reasons:
                    continue
                prepared = _prepare(work / path.name, candidate_dir / "prepared", extracted)
                if prepared["failures"]:
                    report["reasons"] = [str(prepared["failures"])]
                    continue
                prepared["source"] = str(path)
                matches.append(prepared)
                report.update(
                    matched=True,
                    normalized_sha256=prepared["normalized_sha256"],
                    authority=report.get(
                        "authority",
                        "exact channel origins, rates, embedded identity and preferences",
                    ),
                )
            except (OSError, ValueError, sqlite3.Error, KeyError, TypeError) as exc:
                report["reasons"] = [str(exc)]
        result.details["pairing"] = {
            "matches": [m["source"] for m in matches],
            "distinct_catalogs": len({m["normalized_sha256"] for m in matches}),
        }
        # A usable embedded catalog does not need an external database to validate its samples.
        if embedded and embedded[0]["current"]:
            selected = embedded[0]
            if any(m["normalized_sha256"] != selected["normalized_sha256"] for m in matches):
                result.details["warnings"].append(
                    "Matching orphan metadata differs; retained the healthy embedded catalog"
                )
        elif matches:
            if len({m["normalized_sha256"] for m in matches}) != 1:
                raise ValueError("Ambiguous matching databases; automatic attachment refused")
            if embedded and matches[0]["normalized_sha256"] != embedded[0]["normalized_sha256"]:
                raise ValueError("Orphan conflicts with retained metadata beyond time bounds")
            selected = matches[0]
        elif embedded:
            selected = embedded[0]
        else:
            result.status = (
                "partially_recoverable"
                if any("error" not in c for c in physical.values())
                else "unrecoverable"
            )
            raise ValueError(
                "No usable catalog: inspect embedded_failures and physical_channels. "
                "Detached metadata without an embedded identity requires explicit provenance."
            )
        channels = selected["channels"]
        result.details.update(selected_catalog=selected["source"], channels=channels)
        for name, channel in channels.items():
            if channel["last_block_samples"]:
                result.details["warnings"].append(
                    f"{name}: final block lacks a stored CRC; prior tail corruption is unverified"
                )
            if channel["nan_count"]:
                result.details["warnings"].append(
                    f"{name}: {channel['nan_count']} NaN positions remain missing measurements"
                )
            if channel["gap_count"]:
                result.details["warnings"].append(
                    f"{name}: {channel['gap_count']} persisted time gaps"
                )
        unchanged = len(embedded) == 2 and all(
            e["catalog"]["contents_sha256"] == selected["normalized_sha256"] for e in embedded
        )
        status = "no_repair_needed" if unchanged else "recovered"
        candidate = destination / "candidate.pvfs"
        shutil.copy2(source, candidate)
        if not unchanged:
            child(
                "replace",
                destination / "replace",
                container=str(candidate),
                database=selected["snapshot"],
            )
        after = inspect_copy(candidate, destination / "after")
        after_members = {m["name"]: m for m in after["members"]}
        if not set(DB_NAMES).issubset(after_members):
            raise ValueError("Repaired container lacks both catalogs")
        if not unchanged and any(
            after_members[n]["sha256"] != digest(selected["snapshot"]) for n in DB_NAMES
        ):
            raise ValueError("Embedded catalog bytes differ from the SQLite snapshot")
        before_data = {n: m["sha256"] for n, m in members.items() if n not in DB_NAMES}
        after_data = {n: m["sha256"] for n, m in after_members.items() if n not in DB_NAMES}
        if before_data != after_data:
            raise ValueError("Recovery changed non-catalog members")
        readcopy = destination / "readback.pvfs"
        shutil.copy2(candidate, readcopy)
        readback = child("readback", destination / "readback", container=str(readcopy))
        if set(readback["channels"]) != set(channels):
            raise ValueError("Fresh readback channel identity differs")
        for name, expected in channels.items():
            for key in (
                "count",
                "rate",
                "start",
                "end",
                "values_sha256",
                "times_sha256",
                "nan_count",
                "finite_count",
                "missing_mask_sha256",
            ):
                if readback["channels"][name][key] != expected[key]:
                    raise ValueError(f"Fresh readback differs: {name} {key}")
        result.details.update(readback=readback, non_catalog_members_unchanged=True)
        errors = _check_originals(records)
        if errors:
            raise ValueError("; ".join(errors))
        published = destination / "verified.pvfs"
        result.details["sha256"] = digest(candidate)
        result.status, result.published_path = status, str(published)
        pending_receipt = destination / "result.pending.json"
        dump(pending_receipt, asdict(result))
        candidate.rename(published)
        publication_started = True
        pending_receipt.rename(result.receipt_path)
        return result
    except Exception as exc:
        result.reason = f"{type(exc).__name__}: {exc}"
        if result.ok:
            result.status = "unrecoverable"
        result.published_path = None
        if publication_started:
            try:
                published.rename(destination / "candidate.pvfs")
            except OSError as rollback_error:
                result.details["uncommitted_artifact"] = str(published)
                result.details["publication_rollback_error"] = str(rollback_error)
    result.details["original_postcheck_errors"] = _check_originals(records)
    try:
        dump(result.receipt_path, asdict(result))
    except (OSError, TypeError, ValueError) as exc:
        result.details["receipt_error"] = f"{type(exc).__name__}: {exc}"
        result.receipt_path = None
    return result
