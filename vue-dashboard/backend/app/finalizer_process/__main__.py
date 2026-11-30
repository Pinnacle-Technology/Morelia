"""Finalizer process entrypoint — ``python -m app.finalizer_process``.

The dedicated, control-plane-owned worker that turns acquisition-complete
multi-component EDF/PVFS recordings into ONE published merged artifact. It is
deliberately the *least-privileged* process in the system:

- it owns NO hardware, NO Morelia/DataFlow runtime, NO sink handles, and no
  watchdog/runtime-host handles — it only opens the shared control-plane
  database (via ``app.database.create_database_app``) and, per merge attempt,
  temporary file handles owned by an injected merger;
- one coordinator owns database writes and admits up to two independent PVFS
  catalog attempts. Heavy merges run alone. Publication requires the current
  fence token.

Mirrors ``app/watchdog_process/__main__.py`` conventions: ``argparse`` args, a
``READY`` line on stdout once the loop is up (so a supervisor can detect
readiness without polling), structured logs on stderr (never stdout — that
would corrupt the handshake), and a SIGINT/SIGTERM signal loop. Exit code 0 on
a clean shutdown.

``--once`` runs a single scan-and-finalize cycle and exits, which the tests use
to drive the loop deterministically.
"""

from __future__ import annotations

import argparse
import signal
import sys
import threading
import time
from collections.abc import Callable

import structlog

from app.config import get_config
from app.database import create_database_app
from app.logging_config import configure_logging
from app.services.output_finalization import (
    FinalizationCoordinator,
    MergeResult,
    MergerRegistry,
    RegistryMerger,
    build_default_merger_registry,
    coordinator_from_config,
    reconcile_completed_session_acquisitions,
)

_log = structlog.get_logger(__name__)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Output Finalizer Process")
    parser.add_argument(
        "--worker-id",
        required=True,
        help="This finalizer instance's identity (used as the claim owner id)",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Flask config name (default: FLASK_CONFIG env or 'development')",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=None,
        help="Idle poll interval seconds (default: FINALIZER_POLL_INTERVAL_SECONDS)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single scan-and-finalize cycle, then exit",
    )
    parser.add_argument("--max-in-flight", type=int, choices=(1, 2), default=None)
    parser.add_argument("--containment-marker", default=None)
    parser.add_argument("--parent-pid", type=int, default=None)
    return parser


def run_cycle(
    coordinator: FinalizationCoordinator,
    *,
    worker_id: str,
    registry: MergerRegistry,
    max_claims: int = 128,
    max_in_flight: int = 2,
    cancel_event: threading.Event | None = None,
) -> list:
    """Overlap independent catalog jobs while one coordinator owns database writes."""
    if type(max_in_flight) is not int or max_in_flight not in (1, 2):
        raise ValueError("max_in_flight must be one or two")
    outcomes = []
    active = {}
    claim = None
    claimed = 0
    stopping = False
    failure = None
    merger = RegistryMerger(registry)

    def catalog_job(claim):
        return (
            claim.finalization_required
            and claim.sink_type == "pvfs"
            and (claim.pvfs_finalization_mode == "separate" or len(claim.components) == 1)
        )

    def completed(claim, result):
        outcome = coordinator.finish_attempt(claim, result)
        outcomes.append(outcome)
        log_method = _log.warning if outcome.action in {"failed", "blocked"} else _log.info
        log_method(
            "output_finalization_attempt",
            logical_sink_id=outcome.logical_sink_id,
            action=outcome.action,
            final_output_id=outcome.final_output_id,
            published_path=outcome.published_path,
            reason=outcome.reason,
        )

    try:
        while True:
            if cancel_event is not None and cancel_event.is_set():
                stopping = True
            if stopping:
                for _, attempt in active.values():
                    attempt.cancel()
            while not stopping and claimed < max_claims and len(active) < max_in_flight:
                if active and any(not catalog_job(claim) for claim, _ in active.values()):
                    break
                excluded = tuple(
                    component.path for claim, _ in active.values() for component in claim.components
                )
                claim = coordinator.claim_next(
                    worker_id=worker_id,
                    catalog_only=bool(active),
                    excluded_paths=excluded,
                )
                if claim is None:
                    break
                claimed += 1
                if cancel_event is not None and cancel_event.is_set():
                    completed(
                        claim, MergeResult(ok=False, reason="finalization cancelled before launch")
                    )
                    stopping = True
                    break
                try:
                    attempt = coordinator.start_attempt(merger, claim)
                except Exception as exc:
                    completed(
                        claim, MergeResult(ok=False, reason=f"finalizer launch failed: {exc!r}")
                    )
                    continue
                active[claim.finalization_id] = (claim, attempt)
            for identity, (claim, attempt) in list(active.items()):
                try:
                    result = attempt.poll()
                except Exception as exc:
                    result = MergeResult(ok=False, reason=f"finalizer monitoring failed: {exc!r}")
                if result is None:
                    continue
                if not attempt.released:
                    stopping = True
                    failure = RuntimeError(
                        "Finalizer child release is unconfirmed; stopping this coordinator"
                    )
                    result = MergeResult(ok=False, reason=str(failure), retryable=False)
                completed(claim, result)
                del active[identity]
            if not active:
                if stopping or claimed >= max_claims or claim is None:
                    break
                continue
            time.sleep(0.01)
    finally:
        # A coordinator exception must not leave native attempts running behind it.
        for _, attempt in active.values():
            attempt.cancel()
        while active:
            for identity, (_, attempt) in list(active.items()):
                try:
                    result = attempt.poll()
                except Exception:
                    result = True
                if result is not None:
                    del active[identity]
            if active:
                time.sleep(0.01)
    if failure is not None:
        raise failure
    return outcomes


def main(
    argv: list[str] | None = None,
    *,
    coordinator_factory: Callable[..., FinalizationCoordinator] | None = None,
    merger_registry: MergerRegistry | None = None,
    poll_interval_seconds: float | None = None,
) -> int:
    args = build_arg_parser().parse_args(argv)
    from app.finalizer_process.driver import install_finalizer_guard

    _process_tree_guard = install_finalizer_guard(
        args.worker_id,
        args.containment_marker,
        args.parent_pid,
    )
    config = get_config(args.config)

    # stderr, not stdout: stdout carries the READY handshake.
    configure_logging(config, stream=sys.stderr)

    registry = build_default_merger_registry() if merger_registry is None else merger_registry
    if coordinator_factory is None:
        coordinator_factory = coordinator_from_config

    poll_interval = (
        (
            args.poll_interval
            if args.poll_interval is not None
            else config.FINALIZER_POLL_INTERVAL_SECONDS
        )
        if poll_interval_seconds is None
        else poll_interval_seconds
    )

    app = create_database_app(args.config)

    stop_event = threading.Event()
    partials_cleaned = False

    def _shutdown(signum, frame):  # noqa: ARG001
        stop_event.set()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    # Flush immediately — the supervisor reads this line to learn we are up.
    print("READY", flush=True)

    def _cycle() -> None:
        nonlocal partials_cleaned
        with app.app_context():
            coordinator = coordinator_factory(config)
            reconcile_completed_session_acquisitions()
            cleanup_partials = getattr(coordinator, "cleanup_inactive_partials", None)
            if not partials_cleaned and cleanup_partials is not None:
                removed = cleanup_partials()
                partials_cleaned = True
                if removed:
                    _log.info("output_partial_cleanup_completed", removed=removed)
            run_cycle(
                coordinator,
                worker_id=args.worker_id,
                registry=registry,
                max_in_flight=(
                    args.max_in_flight
                    if args.max_in_flight is not None
                    else config.FINALIZER_MAX_IN_FLIGHT
                ),
                cancel_event=stop_event,
            )

    if args.once:
        _cycle()
        return 0

    while not stop_event.wait(timeout=poll_interval):
        _cycle()

    return 0


if __name__ == "__main__":
    sys.exit(main())
