r"""Output finalization coordinator (packet 16).

The control plane owns a durable, fenced finalization JOB; this service is the
orchestration layer that turns one fenced :class:`FinalizationClaim` into a
single merge attempt and a fenced terminal transition. It performs NO format
I/O itself — the actual EDF/PVFS byte merge is injected as a ``Merger``
callable (packets 17/18). It never owns hardware and never blocks a stop.

State machine (per logical output, carried on the head component)::

    not_required                      (single component: nothing to merge)
    merge_pending --claim--> merging --publish--> merged
                                     \--fail-----> merge_failed --claim--> merging ...
                                     \--terminal-> merge_blocked

Every transition out of ``merging`` is fenced by the claim's
``(finalization_id, fence_token)``: a crashed-then-revived finalizer whose
lease was taken over cannot publish a false artifact or fail the job out from
under the live owner (see ``app.repositories.output_files``).

Merger contract (the downstream boundary for packets 17/18)
-----------------------------------------------------------
A merger is ``Callable[[MergeRequest], MergeResult]``. It must:

1. write a temporary artifact on the SAME filesystem as the components
   (``request.temp_dir`` is the configured fallback base);
2. verify it (readability, expected sample counts, chronological order,
   durable metadata);
3. leave the verified temporary artifact in place for the coordinator;
4. return :class:`MergeResult` with ``ok=True``, the intended ``published_path``, a
   fresh ``final_output_id``, and (optionally) ``sample_count``.

On any failure it returns ``ok=False`` with a ``reason`` and leaves the
components untouched. Managed EDF/PVFS staging artifacts are disposable: the
coordinator removes the attempt's ``*.partial`` file after success, failure, or
fencing, while durable state and logs retain the diagnostic evidence. The
coordinator re-verifies the published artifact exists before it commits, so a
merger that reports success without a real file is downgraded to
``merge_failed`` rather than publishing a false artifact.

Cleanup eligibility (the boundary for packet 29)
------------------------------------------------
Component cleanup is NEVER part of the merge transaction. A component may be
deleted only once :func:`cleanup_eligibility` reports eligible: the logical
output is ``merged``, ``final_output_id`` is set, and the configured retention
window has elapsed since the durable publish (``finalized_at``).
"""

from __future__ import annotations

import math
import os
import queue
import threading
import time
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import structlog

from app.database import db, transaction
from app.domain.enums import RuntimeOwnershipState, SessionStatus
from app.models.output_file import OutputFile
from app.models.runtime_ownership import RuntimeOwnership
from app.models.session import Session
from app.repositories.output_files import (
    ACQUISITION_COMPLETE,
    ACQUISITION_INTERRUPTED,
    ARTIFACT_MERGE_BLOCKED,
    ARTIFACT_MERGE_FAILED,
    ARTIFACT_MERGE_PENDING,
    ARTIFACT_MERGED,
    ARTIFACT_MERGING,
    ARTIFACT_NOT_REQUIRED,
    STATUS_CLOSED,
    ComponentRef,
    FinalizationClaim,
    NotFinalizable,
    OutputFilesRepository,
    StaleFinalizerClaim,
)

_log = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Merger contract (published for packets 17 and 18)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class MergeRequest:
    """Everything a merger needs to read the components and write a temp merge.

    Grants no delete/mutate rights over the components — only their paths for
    reading. ``finalization_id``/``fence_token`` are echoed so a merger may
    heartbeat the lease during a long merge.
    """

    logical_sink_id: str
    finalization_id: str
    fence_token: int
    sink_type: str
    base_path: str
    temp_dir: str
    components: tuple[ComponentRef, ...]
    finalization_required: bool = False
    pvfs_finalization_mode: str = "separate"


def _unlink_partial(path: Path) -> bool:
    try:
        path.unlink(missing_ok=True)
        return True
    except OSError as exc:
        _log.warning("output_partial_cleanup_failed", partial_path=str(path), reason=repr(exc))
        return False


def pvfs_repair_paths(source: str, attempt_id: str) -> tuple[Path, Path]:
    published = Path(source).resolve().with_suffix(f".repaired.{attempt_id}.pvfs")
    return published.with_suffix(".partial.pvfs"), published


@dataclass(frozen=True)
class FinalizedFile:
    """One staged file and the recording components represented by it."""

    output_ids: tuple[str, ...]
    temp_path: str
    published_path: str
    sha256: str
    artifact_version: tuple[int, ...]


@dataclass(frozen=True)
class MergeResult:
    """A merger's verification result and publish outcome.

    ``ok`` means the merger wrote, verified, and atomically published a merged
    artifact at ``published_path`` under identity ``final_output_id``.
    ``temp_path`` is the disposable staging artifact for this attempt.
    """

    ok: bool
    temp_path: str | None = None
    published_path: str | None = None
    final_output_id: str | None = None
    sample_count: int | None = None
    reason: str | None = None
    retryable: bool = True
    details: dict = field(default_factory=dict)
    files: tuple[FinalizedFile, ...] = ()


Merger = Callable[[MergeRequest], MergeResult]


@dataclass(frozen=True)
class FinalizationOutcome:
    """What one :meth:`FinalizationCoordinator.finalize_once` attempt did."""

    logical_sink_id: str
    action: str  # "merged" | "failed" | "not_required" | "skipped" | "idempotent"
    final_output_id: str | None = None
    published_path: str | None = None
    temp_path: str | None = None
    reason: str | None = None


def _now() -> datetime:
    return datetime.now(UTC)


class FinalizationCoordinator:
    """Orchestrates one fenced merge attempt without owning hardware."""

    def __init__(
        self,
        *,
        repository: OutputFilesRepository | None = None,
        temp_dir: str,
        lease_ttl_seconds: float,
        retention_seconds: float,
        heartbeat_interval_seconds: float = 15.0,
        max_merge_attempts: int = 5,
        retry_backoff_seconds: tuple[float, ...] = (5.0, 15.0, 60.0, 300.0),
        now_fn: Callable[[], datetime] = _now,
        attempt_timeout_seconds: float = 300.0,
    ) -> None:
        self._repo = repository or OutputFilesRepository()
        self._temp_dir = temp_dir
        self._lease_ttl_seconds = lease_ttl_seconds
        self._retention_seconds = retention_seconds
        self._heartbeat_interval_seconds = float(heartbeat_interval_seconds)
        if self._heartbeat_interval_seconds <= 0:
            raise ValueError("heartbeat_interval_seconds must be greater than zero")
        self._max_merge_attempts = int(max_merge_attempts)
        if self._max_merge_attempts < 1:
            raise ValueError("max_merge_attempts must be at least one")
        self._retry_backoff_seconds = tuple(float(value) for value in retry_backoff_seconds)
        if any(value < 0 for value in self._retry_backoff_seconds):
            raise ValueError("retry_backoff_seconds cannot contain negative values")
        self._now_fn = now_fn
        self._attempt_timeout_seconds = float(attempt_timeout_seconds)
        if not math.isfinite(self._attempt_timeout_seconds) or self._attempt_timeout_seconds <= 0:
            raise ValueError("attempt_timeout_seconds must be positive")

    @property
    def repository(self) -> OutputFilesRepository:
        return self._repo

    # -- scheduling ---------------------------------------------------------

    def schedule(self, logical_sink_id: str):
        """Persist that a completed logical output is ready for finalization.

        Thin pass-through to the repository so the stop/completion boundary
        (``app/services/sessions.py``, a different packet) can request
        background finalization without waiting on it. Marks ``not_required``
        for a single-component output and ``merge_pending`` otherwise.
        """
        return self._repo.mark_merge_pending(logical_sink_id)

    # -- one attempt --------------------------------------------------------

    def finalize_once(
        self,
        merger: Merger,
        *,
        worker_id: str,
        logical_sink_id: str | None = None,
    ) -> FinalizationOutcome | None:
        """Claim one logical output and run a single fenced merge attempt.

        If ``logical_sink_id`` is given, only that output is considered;
        otherwise the oldest claimable output is picked. Returns ``None`` when
        nothing was claimable.
        """
        claim = self.claim_next(worker_id=worker_id, logical_sink_id=logical_sink_id)
        return None if claim is None else self._run_attempt(merger, claim)

    def claim_next(
        self,
        *,
        worker_id: str,
        logical_sink_id: str | None = None,
        catalog_only: bool = False,
        excluded_paths: tuple[str, ...] = (),
    ) -> FinalizationClaim | None:
        """Reserve eligible work before starting its isolated file process."""
        now = self._now_fn()
        if logical_sink_id is not None:
            claim = self._repo.claim(
                logical_sink_id,
                worker_id=worker_id,
                now=now,
                lease_ttl_seconds=self._lease_ttl_seconds,
                max_attempts=self._max_merge_attempts,
                retry_backoff_seconds=self._retry_backoff_seconds,
            )
        else:
            claim = self._repo.claim_next(
                worker_id=worker_id,
                now=now,
                lease_ttl_seconds=self._lease_ttl_seconds,
                max_attempts=self._max_merge_attempts,
                retry_backoff_seconds=self._retry_backoff_seconds,
                catalog_only=catalog_only,
                excluded_paths=excluded_paths,
            )
        return claim

    def _request_for(self, claim: FinalizationClaim) -> MergeRequest:
        # A claimed attempt is the sole live owner for this logical output.
        # Remove superseded managed staging files before creating the next one;
        # recovery components never match this deliberately narrow pattern.
        self._discard_managed_partials(claim.base_path)
        if claim.sink_type == "pvfs" and claim.previous_finalization_id:
            previous = replace(claim, finalization_id=claim.previous_finalization_id)
            self._discard_attempt_partial(previous, None)
        return MergeRequest(
            logical_sink_id=claim.logical_sink_id,
            finalization_id=claim.finalization_id,
            fence_token=claim.fence_token,
            sink_type=claim.sink_type,
            base_path=claim.base_path,
            temp_dir=self._temp_dir,
            components=claim.components,
            finalization_required=claim.finalization_required,
            pvfs_finalization_mode=claim.pvfs_finalization_mode,
        )

    def _attempt_options(self, claim):
        return {
            "timeout": self._attempt_timeout_seconds,
            "heartbeat_interval": self._heartbeat_interval_seconds,
            "heartbeat": lambda: self._repo.heartbeat(
                claim.logical_sink_id,
                finalization_id=claim.finalization_id,
                fence_token=claim.fence_token,
                now=self._now_fn(),
            ),
            "progress": lambda phase, details: self._repo.record_progress(
                claim.logical_sink_id,
                finalization_id=claim.finalization_id,
                fence_token=claim.fence_token,
                phase=phase,
                details=details,
            ),
        }

    def start_attempt(self, merger, claim):
        """Launch file work while keeping all database callbacks in the coordinator."""
        from app.finalizer_process.attempt import start_attempt

        return start_attempt(merger, self._request_for(claim), **self._attempt_options(claim))

    def _run_attempt(self, merger: Merger, claim: FinalizationClaim) -> FinalizationOutcome:
        request = self._request_for(claim)
        try:
            result = self._merge_with_heartbeats(merger, request, claim)
        except Exception as exc:  # noqa: BLE001 - a crashing merger must not publish
            return self._fail(
                claim,
                reason=f"merger raised: {exc!r}",
                temp_path=None,
                retryable=True,
            )

        return self.finish_attempt(claim, result)

    def finish_attempt(self, claim: FinalizationClaim, result: MergeResult) -> FinalizationOutcome:
        """Verify and publish only the current claim after its child has released files."""
        # Verify before publish: never commit a merged state the merger cannot
        # back with a real, published file and a fresh artifact id.
        verification = self._verify(result)
        if verification is None and claim.finalization_required:
            digest = result.details.get("verification_sha256", "")
            if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
                verification = "artifact verification digest is missing"
            evidence = result.details.get("components", [])
            if {c.get("output_id") for c in evidence} != {c.output_id for c in claim.components}:
                verification = "verified component inventory differs from the claimed inventory"
            if any(not c.get("verified_sha256") for c in evidence):
                verification = "component verification digest is missing"
            if not result.files and any(not c.get("receipt_path") for c in evidence):
                verification = "component verification receipt is missing"
        if verification is not None:
            return self._fail(
                claim,
                reason=verification,
                temp_path=result.temp_path,
                retryable=result.retryable,
                details=result.details,
            )

        try:
            assert result.temp_path is not None
            assert result.published_path is not None

            def publish():
                if result.files:
                    from app.finalizer_process.attempt import artifact_version

                    for item in result.files:
                        if tuple(artifact_version(item.temp_path)) != item.artifact_version:
                            raise NotFinalizable(
                                claim.logical_sink_id, "staged file changed after catalog checks"
                            )
                    for item in result.files:
                        if item.temp_path != item.published_path:
                            if os.name == "nt":
                                os.rename(item.temp_path, item.published_path)
                            else:
                                # POSIX rename would overwrite an existing recording.
                                os.link(item.temp_path, item.published_path)
                            rollback.callback(Path(item.published_path).unlink, missing_ok=True)
                            if os.name != "nt":
                                Path(item.temp_path).unlink()
                    return
                if claim.finalization_required:
                    from app.finalizer_process.attempt import artifact_version

                    if artifact_version(result.temp_path) != result.details.get("artifact_version"):
                        raise NotFinalizable(
                            claim.logical_sink_id, "staged artifact changed after verification"
                        )
                os.replace(result.temp_path, result.published_path)

            with ExitStack() as rollback:
                self._repo.publish_under_fence(
                    claim.logical_sink_id,
                    finalization_id=claim.finalization_id,
                    fence_token=claim.fence_token,
                    final_output_id=result.final_output_id,
                    publish=publish,
                    now=self._now_fn(),
                    canonical_path=(
                        result.files[0].published_path
                        if len(result.files) == 1
                        else None
                        if result.files
                        else result.published_path
                    ),
                    verification_sha256=result.details.get("verification_sha256"),
                    details=result.details,
                )
                rollback.pop_all()
        except StaleFinalizerClaim:
            # A stale-lease takeover fenced us out between merge and commit.
            # Do NOT retry the publish — the live owner will finalize. Remove
            # only this fenced-out attempt's disposable staging artifact.
            self._discard_attempt_partial(claim, result.temp_path)
            return FinalizationOutcome(
                logical_sink_id=claim.logical_sink_id,
                action="skipped",
                temp_path=result.temp_path,
                reason="fenced out by a newer finalization attempt",
            )
        except Exception as exc:  # noqa: BLE001 - publish faults are durable failures
            return self._fail(
                claim,
                reason=f"atomic publish failed: {exc!r}",
                temp_path=result.temp_path,
                retryable=not isinstance(exc, NotFinalizable),
                details=result.details,
            )

        if claim.sink_type == "pvfs" and claim.finalization_required:
            self._discard_attempt_partial(claim, None)
        return FinalizationOutcome(
            logical_sink_id=claim.logical_sink_id,
            action="merged",
            final_output_id=result.final_output_id,
            published_path=None if len(result.files) > 1 else result.published_path,
            temp_path=result.temp_path,
        )

    def _merge_with_heartbeats(
        self, merger: Merger, request: MergeRequest, claim: FinalizationClaim
    ) -> MergeResult:
        """Keep database ownership in the parent while bounded workers do file I/O."""
        if request.finalization_required or getattr(merger, "contained", False):
            from app.finalizer_process.attempt import run_attempt

            return run_attempt(merger, request, **self._attempt_options(claim))

        completion = queue.Queue(maxsize=1)

        def invoke():
            try:
                completion.put((merger(request), None))
            except Exception as exc:
                completion.put((None, exc))

        threading.Thread(target=invoke, name="injected-output-merger", daemon=True).start()
        deadline = time.monotonic() + self._attempt_timeout_seconds
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("finalization attempt exceeded its deadline")
            try:
                result, error = completion.get(
                    timeout=min(remaining, self._heartbeat_interval_seconds)
                )
            except queue.Empty:
                self._repo.heartbeat(
                    claim.logical_sink_id,
                    finalization_id=claim.finalization_id,
                    fence_token=claim.fence_token,
                    now=self._now_fn(),
                )
                continue
            if error is not None:
                raise error
            return result

    def _verify(self, result: MergeResult) -> str | None:
        """Return a failure reason if the result cannot back a publish, else None."""
        if not result.ok:
            return result.reason or "merger reported failure"
        if not result.final_output_id:
            return "merger reported ok without a final_output_id"
        if result.files:
            for item in result.files:
                if not Path(item.temp_path).is_file():
                    return f"staged catalog output is missing: {item.temp_path}"
            return None
        if not result.temp_path:
            return "merger reported ok without a temp_path"
        if not Path(result.temp_path).exists():
            return f"verified temporary artifact missing at {result.temp_path!r}"
        if not result.published_path:
            return "merger reported ok without a published_path"
        return None

    def _fail(
        self,
        claim: FinalizationClaim,
        *,
        reason: str,
        temp_path: str | None,
        retryable: bool,
        details: dict | None = None,
    ) -> FinalizationOutcome:
        try:
            blocked = (
                not retryable
                or (claim.attempt_number or claim.fence_token) >= self._max_merge_attempts
            )
            self._repo.record_progress(
                claim.logical_sink_id,
                finalization_id=claim.finalization_id,
                fence_token=claim.fence_token,
                phase=None if blocked else "retry_wait",
                details={**(details or {}), "error": {"message": reason, "retryable": not blocked}},
            )
            if blocked:
                self._repo.mark_merge_blocked(
                    claim.logical_sink_id,
                    finalization_id=claim.finalization_id,
                    fence_token=claim.fence_token,
                    now=self._now_fn(),
                )
            else:
                self._repo.mark_merge_failed(
                    claim.logical_sink_id,
                    finalization_id=claim.finalization_id,
                    fence_token=claim.fence_token,
                    now=self._now_fn(),
                )
        except StaleFinalizerClaim:
            self._discard_attempt_partial(claim, temp_path)
            return FinalizationOutcome(
                logical_sink_id=claim.logical_sink_id,
                action="skipped",
                temp_path=temp_path,
                reason="fenced out by a newer finalization attempt",
            )
        self._discard_attempt_partial(claim, temp_path)
        return FinalizationOutcome(
            logical_sink_id=claim.logical_sink_id,
            action="blocked" if blocked else "failed",
            temp_path=temp_path,
            reason=reason,
        )

    def cleanup_inactive_partials(self) -> int:
        """Delete managed staging artifacts that have no active merge owner.

        This startup/cycle sweep handles artifacts left by older application
        versions and process crashes. A head in ``merging`` is skipped because
        another fenced finalizer may still own its staging file.
        """
        heads = db.session.scalars(
            db.select(OutputFile).where(
                OutputFile.segment_index == 0,
                OutputFile.sink_type.in_(("edf", "pvfs")),
                OutputFile.artifact_state != ARTIFACT_MERGING,
            )
        ).all()
        return sum(self._discard_managed_partials(head.path) for head in heads)

    @staticmethod
    def _discard_managed_partials(base_path: str) -> int:
        """Remove only merger-owned partials adjacent to one component chain."""
        base = Path(base_path)
        prefix = f"{base.stem}.merged."
        suffix = f".partial{base.suffix}"
        try:
            candidates = tuple(base.parent.iterdir())
        except OSError as exc:
            _log.warning(
                "output_partial_cleanup_scan_failed",
                base_path=str(base),
                reason=repr(exc),
            )
            return 0

        return sum(
            _unlink_partial(path) for path in candidates
            if path.name.startswith(prefix) and path.name.endswith(suffix) and not path.is_dir()
        )

    @staticmethod
    def _discard_attempt_partial(claim: FinalizationClaim, reported_temp_path: str | None) -> None:
        base = Path(claim.base_path)
        attempt = claim.finalization_id
        merged = base.with_name(f"{base.stem}.merged.{attempt}.partial{base.suffix}")
        reported = Path(reported_temp_path) if reported_temp_path is not None else None
        if not claim.finalization_required:
            if reported is None or reported == merged:
                _unlink_partial(merged)
            else:
                _log.warning(
                    "output_partial_cleanup_refused",
                    reported_temp_path=reported_temp_path, expected_path=str(merged),
                )
            return

        directory = base.parent / f".final-{attempt}"
        names = (
            f"recording.partial{base.suffix}",
            f"recording.merged.{attempt}.partial{base.suffix}",
        )
        for name in names:
            path = directory / name
            if reported is None or reported == path or claim.sink_type == "pvfs":
                _unlink_partial(path)
        if claim.sink_type == "pvfs":
            _unlink_partial(merged)
            for component in claim.components:
                partial, _ = pvfs_repair_paths(component.path, attempt)
                _unlink_partial(partial)
                _unlink_partial(directory / f"segment-{component.segment_index}.partial.pvfs")

    # -- cleanup gate (boundary for packet 29) ------------------------------

    def cleanup_eligibility(self, logical_sink_id: str) -> bool:
        """True only when superseded components may be deleted.

        Cleanup cannot run until a verified publish is durable: the output must
        be ``merged`` with a ``final_output_id`` and the configured retention
        window must have elapsed since ``finalized_at``. Single-component
        (``not_required``) outputs are never eligible — the component *is* the
        output.
        """
        head = self._repo.get_head(logical_sink_id)
        if head is None:
            return False
        if head.artifact_state != ARTIFACT_MERGED:
            return False
        if head.final_output_id is None or head.finalized_at is None:
            return False
        files = (head.finalization_details or {}).get("files", [])
        if files:
            published = {Path(item["path"]).resolve() for item in files}
            components = self._repo.list_components(logical_sink_id)
            if any(Path(c.path).resolve() in published for c in components):
                return False
        finalized_at = head.finalized_at
        if finalized_at.tzinfo is None:
            finalized_at = finalized_at.replace(tzinfo=UTC)
        deadline = finalized_at + timedelta(seconds=self._retention_seconds)
        return self._now_fn() >= deadline


def coordinator_from_config(
    config, *, now_fn: Callable[[], datetime] = _now
) -> FinalizationCoordinator:
    """Build a coordinator from a resolved config class (see app.config)."""
    return FinalizationCoordinator(
        temp_dir=config.FINALIZER_TEMP_DIR,
        lease_ttl_seconds=config.FINALIZER_LEASE_TTL_SECONDS,
        retention_seconds=config.FINALIZER_COMPONENT_RETENTION_SECONDS,
        heartbeat_interval_seconds=config.FINALIZER_HEARTBEAT_INTERVAL_SECONDS,
        max_merge_attempts=config.FINALIZER_MAX_MERGE_ATTEMPTS,
        retry_backoff_seconds=config.FINALIZER_RETRY_BACKOFF_SECONDS,
        attempt_timeout_seconds=getattr(config, "FINALIZER_ATTEMPT_TIMEOUT_SECONDS", 300.0),
        now_fn=now_fn,
    )


# ---------------------------------------------------------------------------
# Stop / completion boundary (packet 29)
# ---------------------------------------------------------------------------
#
# A clean user stop (or another terminal recording completion such as a daemon
# shutdown) is a COMPLETION BOUNDARY for every logical output the stopped
# session owns. This is the control-plane side of the SINK-24/SINK-26 contract:
#
#   * mark each logical output's terminal component acquisition-``complete`` and
#     durably record WHY writing ended (``termination_reason``), so a completed
#     acquisition can never be confused with an error-recovery continuation or a
#     forced/crash termination;
#   * SCHEDULE finalization (``mark_merge_pending``) — ``merge_pending`` for a
#     multi-component EDF/PVFS output, ``not_required`` for a single component —
#     WITHOUT waiting for the merge;
#   * never reuse the completed logical output's identity: a later start
#     allocates a wholly new ``logical_sink_id`` + path (see
#     ``app.output.managed_file.create``), so a stale finalizer holding the prior
#     logical output's fenced claim physically cannot touch the new acquisition's
#     rows.
#
# It NEVER owns hardware and NEVER blocks the stop on merge completion.

# Completion causes: WHICH control-plane path completed the acquisition. The
# durable evidence of a clean completion is the component's
# ``acquisition_state``/``termination_reason``; the cause labels the origin so
# release gates and operator status can distinguish an operator stop from a
# daemon shutdown.
COMPLETION_USER_STOP = "user_stop"
COMPLETION_DURATION_ENDED = "duration_ended"
COMPLETION_SHUTDOWN = "shutdown"
COMPLETION_RECONCILIATION = "reconciliation"

# Terminal ``termination_reason`` recorded on the completing component. Kept in
# the packet-11 vocabulary (``clean`` / ``recovery`` / ``watchdog_crash`` /
# ``forced`` / ``writer_failure``); a clean stop ends writing cleanly.
TERMINATION_CLEAN = "clean"

# Head ``artifact_state`` values that already reflect a scheduled/finalized job,
# so re-scheduling is a no-op.
_SCHEDULED_STATES = frozenset(
    {
        ARTIFACT_MERGE_PENDING,
        ARTIFACT_MERGING,
        ARTIFACT_MERGED,
        ARTIFACT_MERGE_FAILED,
        ARTIFACT_MERGE_BLOCKED,
    }
)


@dataclass(frozen=True)
class AcquisitionCompletion:
    """What completing + scheduling one logical output at a stop boundary did."""

    logical_sink_id: str
    completion_cause: str
    termination_reason: str
    artifact_state: str  # head state after scheduling
    finalization_scheduled: bool  # True when a multi-component merge was enqueued
    already_complete: bool  # the writers had already recorded completion


def _session_head_logical_ids(session_id: int) -> list[str]:
    """The ``logical_sink_id`` of every logical output owned by ``session_id``.

    Ordered by creation so a caller-visible summary is stable. Reads head rows
    (``segment_index == 0``) — the canonical finalization-state carriers.
    """
    rows = db.session.scalars(
        db.select(OutputFile.logical_sink_id)
        .where(
            OutputFile.session_id == session_id,
            OutputFile.segment_index == 0,
        )
        .order_by(OutputFile.created_at.asc(), OutputFile.id.asc())
    ).all()
    seen: set[str] = set()
    ordered: list[str] = []
    for logical in rows:
        if logical not in seen:
            seen.add(logical)
            ordered.append(logical)
    return ordered


def _mark_terminal_complete(
    component: OutputFile, *, termination_reason: str, now: datetime
) -> None:
    """Durably record the completion boundary on one terminal component.

    Idempotent and non-destructive: it closes the row and stamps
    ``acquisition_state='complete'``, but never OVERWRITES a
    ``termination_reason`` a writer already recorded (e.g. a more specific
    ``forced``/``recovery``) — it only fills one in when absent.
    """
    with transaction():
        component.status = STATUS_CLOSED
        component.acquisition_state = ACQUISITION_COMPLETE
        if component.termination_reason is None:
            component.termination_reason = termination_reason


def complete_session_acquisitions(
    session_id: int,
    *,
    completion_cause: str = COMPLETION_USER_STOP,
    termination_reason: str = TERMINATION_CLEAN,
    repository: OutputFilesRepository | None = None,
    now_fn: Callable[[], datetime] = _now,
) -> list[AcquisitionCompletion]:
    """Complete a stopped session's acquisitions and enqueue any finalization.

    The stop-boundary primitive for packet 29. For every logical output owned by
    ``session_id`` it (1) records the completion boundary on the terminal
    component — ``acquisition_state='complete'`` + a durable
    ``termination_reason`` — then (2) schedules finalization via
    :meth:`OutputFilesRepository.mark_merge_pending`: ``merge_pending`` for a
    multi-component output, ``not_required`` for a single component.

    Returns one :class:`AcquisitionCompletion` per logical output. It never
    waits for the merge, never owns hardware, and never reuses a completed
    logical output's identity — so it is safe to call on the stop path and an
    immediate later start allocates entirely fresh output identities.
    """
    repo = repository or OutputFilesRepository()
    now = now_fn()
    outcomes: list[AcquisitionCompletion] = []

    for logical in _session_head_logical_ids(session_id):
        components = repo.list_components(logical)
        if not components:
            continue

        terminal = components[-1]  # highest segment_index (ordered ascending)
        already_complete = terminal.acquisition_state == ACQUISITION_COMPLETE and all(
            c.status == STATUS_CLOSED for c in components
        )
        if not already_complete:
            _mark_terminal_complete(terminal, termination_reason=termination_reason, now=now)

        try:
            head = repo.mark_merge_pending(logical)
        except NotFinalizable as exc:
            head = repo.mark_merge_blocked(logical)
            _log.warning(
                "output_finalization_scheduling_blocked",
                session_id=session_id,
                logical_sink_id=logical,
                reason=exc.reason,
            )
            continue
        outcomes.append(
            AcquisitionCompletion(
                logical_sink_id=logical,
                completion_cause=completion_cause,
                termination_reason=terminal.termination_reason or termination_reason,
                artifact_state=head.artifact_state,
                finalization_scheduled=head.artifact_state == ARTIFACT_MERGE_PENDING,
                already_complete=already_complete,
            )
        )

    return outcomes


class OutputReconciliationRefused(RuntimeError):
    """A completed-session output repair failed its ownership safety gates."""


def _require_repairable_session(session_id: int) -> Session:
    from app.control.orphan_teardown import ownership_teardown_confirmed

    session = db.session.get(Session, session_id)
    if session is None:
        raise KeyError(f"session {session_id} not found")
    if session.status is not SessionStatus.COMPLETED:
        raise OutputReconciliationRefused(
            f"session {session_id} is {session.status!s}, not completed"
        )
    ownerships = db.session.scalars(
        db.select(RuntimeOwnership).where(RuntimeOwnership.session_id == session_id)
    ).all()
    unsafe = [
        row
        for row in ownerships
        if row.state != RuntimeOwnershipState.STOPPED or not ownership_teardown_confirmed(row)
    ]
    if unsafe:
        states = ", ".join(sorted({str(row.state) for row in unsafe}))
        raise OutputReconciliationRefused(
            f"session {session_id} has unconfirmed runtime ownership release in state(s): {states}"
        )
    return session


def _plan_logical_output_repair(
    repo: OutputFilesRepository, logical_sink_id: str
) -> dict[str, object]:
    components = repo.list_components(logical_sink_id)
    head = components[0] if components else None
    result: dict[str, object] = {
        "logical_sink_id": logical_sink_id,
        "action": "skipped",
        "reason": None,
        "artifact_state_before": None if head is None else head.artifact_state,
        "artifact_state_after": None if head is None else head.artifact_state,
        "components": [],
    }
    if not components:
        result["reason"] = "no components exist"
        return result

    indices = [component.segment_index for component in components]
    if indices != list(range(len(components))):
        result["reason"] = f"component indices are not contiguous: {indices}"
        return result
    if components[0].previous_output_id is not None:
        result["reason"] = "head component has a previous_output_id"
        return result
    for previous, successor in zip(components, components[1:], strict=False):
        if successor.previous_output_id != previous.output_id:
            result["reason"] = f"segment {successor.segment_index} does not link to its predecessor"
            return result

    terminal = components[-1]
    if terminal.status != STATUS_CLOSED:
        result["reason"] = "terminal component is not closed"
        return result
    if terminal.acquisition_state != ACQUISITION_COMPLETE:
        result["reason"] = "terminal acquisition is not complete"
        return result
    missing = [component.path for component in components if not Path(component.path).is_file()]
    if missing:
        result["reason"] = f"component file is missing: {missing[0]}"
        return result

    assert head is not None
    if (
        head.finalization_id is not None
        or head.finalizer_fence_token is not None
        or head.final_output_id is not None
    ):
        result["reason"] = "head records a merge attempt or published artifact"
        return result
    if head.artifact_state not in (ARTIFACT_NOT_REQUIRED, ARTIFACT_MERGE_BLOCKED):
        result["reason"] = f"artifact state {head.artifact_state!r} is not repairable"
        return result

    stale = [component for component in components[:-1] if component.status != STATUS_CLOSED]
    if any(component.status != "open" for component in stale):
        result["reason"] = "a superseded component has an unsupported writer state"
        return result

    result["components"] = [
        {
            "output_id": component.output_id,
            "segment_index": component.segment_index,
            "path": component.path,
            "from_status": component.status,
            "to_status": STATUS_CLOSED,
        }
        for component in stale
    ]
    result["action"] = "would_repair" if stale else "would_requeue"
    result["reason"] = (
        "superseded open components have linked successors"
        if stale
        else "chain is finalizable but its scheduling block has not been requeued"
    )
    result["artifact_state_after"] = (
        ARTIFACT_MERGE_PENDING if len(components) > 1 else ARTIFACT_NOT_REQUIRED
    )
    return result


def reconcile_stopped_session_outputs(session_id: int, *, apply: bool = False) -> dict:
    """Preview or repair crash-orphaned predecessors for one terminal session.

    This never repairs the terminal component and never requeues a head that has
    been claimed by a merger.  A linked successor is the durable proof that an
    older ``open`` row is superseded; terminal session + stopped ownership are
    the control-plane proof that no writer may still own it.
    """
    _require_repairable_session(session_id)
    repo = OutputFilesRepository()
    logical_ids = _session_head_logical_ids(session_id)
    plans = [_plan_logical_output_repair(repo, logical) for logical in logical_ids]
    repairable = sum(len(plan["components"]) for plan in plans)

    report = {
        "session_id": session_id,
        "mode": "apply" if apply else "dry_run",
        "repairable_components": repairable,
        "repaired_components": 0,
        "scheduled_outputs": 0,
        "logical_outputs": plans,
    }
    if not apply:
        return report

    applied_plans: list[dict[str, object]] = []
    for original in plans:
        logical = str(original["logical_sink_id"])
        if original["action"] not in ("would_repair", "would_requeue"):
            applied_plans.append(original)
            continue

        with transaction():
            _require_repairable_session(session_id)
            current = _plan_logical_output_repair(repo, logical)
            if current["action"] not in ("would_repair", "would_requeue"):
                applied_plans.append(current)
                continue

            components = repo.list_components(logical)
            repair_ids = {str(component["output_id"]) for component in current["components"]}
            for component in components[:-1]:
                if component.output_id not in repair_ids:
                    continue
                component.status = STATUS_CLOSED
                component.acquisition_state = ACQUISITION_INTERRUPTED
                if component.termination_reason is None:
                    component.termination_reason = "recovery"
                component.byte_offset = Path(component.path).stat().st_size

            head = components[0]
            head.artifact_state = (
                ARTIFACT_MERGE_PENDING if len(components) > 1 else ARTIFACT_NOT_REQUIRED
            )
            head.finalized_at = None

            repaired_count = len(repair_ids)
            report["repaired_components"] += repaired_count
            report["scheduled_outputs"] += int(len(components) > 1)
            current["action"] = "repaired" if repaired_count else "requeued"
            current["artifact_state_after"] = head.artifact_state
            applied_plans.append(current)

    report["logical_outputs"] = applied_plans
    return report


def reconcile_completed_session_acquisitions() -> list[AcquisitionCompletion]:
    """Repair finalization scheduling that an older stop path left incomplete.

    Only terminal sessions are considered. Per-output isolation inside
    :func:`complete_session_acquisitions` quarantines malformed chains while
    allowing later valid chains from the same session to be scheduled.
    """
    from app.services.session_completion import reconcile_pending

    reconcile_pending()
    enrolled = set(
        db.session.scalars(db.select(Session.id).where(Session.completion_id.is_not(None))).all()
    )
    session_ids = db.session.scalars(
        db.select(Session.id)
        .where(Session.status == SessionStatus.COMPLETED)
        .order_by(Session.id.asc())
    ).all()
    outcomes: list[AcquisitionCompletion] = []
    for session_id in session_ids:
        if session_id in enrolled:
            continue
        # A terminal process state alone cannot certify recorded output. New
        # stop receipts explicitly gate integrity; legacy sessions retain their
        # prior reconciliation policy.
        from app.models.operation import Operation

        stops = db.session.scalars(
            db.select(Operation).where(
                Operation.session_id == session_id, Operation.command == "stop"
            )
        ).all()
        if any((op.details or {}).get("output_integrity_confirmed") is False for op in stops):
            continue
        try:
            outcomes.extend(
                complete_session_acquisitions(
                    session_id,
                    completion_cause=COMPLETION_RECONCILIATION,
                )
            )
        except Exception as exc:  # noqa: BLE001 - one legacy session cannot starve others
            _log.warning(
                "output_finalization_reconciliation_failed",
                session_id=session_id,
                error_type=type(exc).__name__,
                reason=str(exc),
            )
    return outcomes


# A merger registry maps a sink_type to its Merger. Real mergers (EDF/PVFS)
# land in packets 17/18; until then the registry is empty and an unmatched
# sink_type leaves the job retryable (merge_failed) rather than crashing the
# finalizer process — never publishing a false artifact.
MergerRegistry = dict[str, Merger]


@dataclass
class RegistryMerger:
    """Dispatch format work from an importable module for spawned workers."""

    registry: MergerRegistry

    @property
    def contained(self):
        return all(getattr(merger, "contained", False) for merger in self.registry.values())

    def __call__(self, request):
        return resolve_merger(self.registry, request.sink_type)(request)


def resolve_merger(registry: MergerRegistry, sink_type: str) -> Merger:
    """Return a merger for ``sink_type`` or a no-op that fails the attempt.

    The fallback keeps the finalizer process alive and the job retryable when
    no format merger is registered yet (e.g. before packets 17/18 land).
    """
    merger = registry.get(sink_type)
    if merger is not None:
        return merger

    def _no_merger(_request: MergeRequest) -> MergeResult:
        return MergeResult(
            ok=False,
            reason=f"no merger registered for sink_type {sink_type!r}",
        )

    return _no_merger


def register_merger(registry: MergerRegistry, sink_type: str, merger: Merger) -> MergerRegistry:
    """Register ``merger`` for ``sink_type`` in ``registry`` (additive, in place).

    A ``register``-style hook shared by every format-merger packet: packet 17
    registers ``"edf"`` and packet 18 registers ``"pvfs"`` through this same
    function, so the registry grows without any packet rewriting another's
    wiring or packet 16's coordinator/contract. Returns the (mutated) registry
    for chaining.
    """
    registry[sink_type] = merger
    return registry


def build_default_merger_registry() -> MergerRegistry:
    """Build the merger registry a finalizer process injects at startup.

    Additive by construction — each format packet contributes exactly one
    ``register_merger`` line here. Imports are deferred so this module keeps its
    zero hard-dependency on the format/native libraries at import time; the
    finalizer only imports them when a real merge runs.
    """
    registry: MergerRegistry = {}

    # Packet 17 — EDF continuation-component merge.
    from app.output.pvfs_finalization import finalize_csv_output, finalize_edf_output

    register_merger(registry, "edf", finalize_edf_output)
    register_merger(registry, "csv", finalize_csv_output)

    # Packet 18 — PVFS continuation-component merge.
    from app.output.pvfs_finalization import finalize_pvfs_output

    register_merger(registry, "pvfs", finalize_pvfs_output)

    return registry
