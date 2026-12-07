"""Bound a complete format attempt and terminate its native descendants."""

from __future__ import annotations

import hashlib
import json
import math
import multiprocessing as mp
import os
import signal
import sys
import threading
import time
from contextlib import suppress
from pathlib import Path

import structlog

_log = structlog.get_logger(__name__)
_progress_connection = None
_last_work_report = 0.0


def report_work(*, force=False):
    """Report completed I/O or SQLite work so slow progress does not expire a job."""
    global _last_work_report
    now = time.monotonic()
    if _progress_connection is not None and (force or now - _last_work_report >= 1):
        _progress_connection.send(("work",))
        _last_work_report = now


def install_finalizer_guard():
    from app.watchdog_process.process_tree import install_process_tree_guard

    return install_process_tree_guard()


def report_progress(phase: str, details: dict) -> None:
    if _progress_connection is not None:
        _progress_connection.send(("progress", phase, details))


def artifact_version(path):
    stat = Path(path).stat()
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns]


def hash_stream(source, output=None):
    result = hashlib.sha256()
    while block := source.read(1024 * 1024):
        if output is not None:
            output.write(block)
        result.update(block)
        report_work()
    return result.hexdigest()


def verified_digest(path):
    before = artifact_version(path)
    with open(path, "rb") as stream:
        digest = hash_stream(stream)
    if artifact_version(path) != before:
        raise ValueError("verified artifact changed while hashing")
    return digest, before


def _validate_result(request, result):
    from dataclasses import replace

    if not result.ok or not request.finalization_required:
        return result
    if result.files:
        expected = {component.output_id: component for component in request.components}
        represented = [identity for item in result.files for identity in item.output_ids]
        if len(represented) != len(expected) or set(represented) != set(expected):
            raise ValueError("finalized file inventory differs from the claim")
        if len({item.published_path for item in result.files}) != len(result.files):
            raise ValueError("finalized paths are duplicated")
        reported_files = result.details.get("files", [])
        if len(reported_files) != len(result.files) or any(
            reported.get("path") != item.published_path
            or reported.get("sha256") != item.sha256
            or tuple(reported.get("artifact_version", [])) != item.artifact_version
            or tuple(reported.get("output_ids", [])) != item.output_ids
            for reported, item in zip(reported_files, result.files, strict=True)
        ):
            raise ValueError("published file descriptions differ from staged files")
        for item in result.files:
            if len(item.sha256) != 64 or any(c not in "0123456789abcdef" for c in item.sha256):
                raise ValueError("catalog output fingerprint is invalid")
            if tuple(artifact_version(item.temp_path)) != item.artifact_version:
                raise ValueError("catalog output changed after checking")
        components = result.details.get("components", [])
        if len(components) != len(expected) or {
            c.get("output_id") for c in components
        } != set(expected):
            raise ValueError("catalog component inventory differs from the claim")
        for component in components:
            if component.get("status") not in {"catalog_attached", "catalog_present"}:
                raise ValueError("catalog attachment did not succeed")
            if Path(component["source_path"]).resolve() != Path(
                expected[component["output_id"]].path
            ).resolve():
                raise ValueError("catalog component belongs to a different source")
        return result
    components = result.details.get("components", [])
    expected = {component.output_id: component for component in request.components}
    if len(components) != len(expected) or {c.get("output_id") for c in components} != set(
        expected
    ):
        raise ValueError("verified component inventory differs from the claim")
    for component in components:
        status = component.get("status")
        if status != "verified":
            raise ValueError("component has no successful verification")
        receipt_path = Path(component["receipt_path"])
        if receipt_path.stat().st_size > 8 * 1024 * 1024:
            raise ValueError("component receipt exceeds the verification size limit")
        with open(receipt_path, encoding="utf-8") as stream:
            receipt = json.load(stream)
        if receipt.get("status") != status:
            raise ValueError("component receipt status differs")
        verified = Path(component["verified_path"])
        digest, _ = verified_digest(verified)
        if digest != component.get("verified_sha256"):
            raise ValueError("component copy differs from its verified digest")
        if any(
            receipt.get(key) != component.get(key)
            for key in ("output_id", "verified_path", "source_sha256", "verified_sha256")
        ):
            raise ValueError("component receipt identity differs")
    digest, version = verified_digest(result.temp_path)
    if digest != result.details.get("verification_sha256"):
        raise ValueError("staged artifact differs from its verified digest")
    return replace(result, details={**result.details, "artifact_version": version})


def _worker(connection, merger, request, marker):
    global _progress_connection
    from app.services.output_finalization import MergeResult

    try:
        if sys.platform == "win32":
            from app.watchdog_process.process_tree import install_owned_process_tree

            _guard = install_owned_process_tree(
                marker,
                watchdog_id=request.finalization_id,
                dataflow_id=request.logical_sink_id,
                manifest_hash=str(request.fence_token),
            )
        else:
            os.setpgid(0, 0)
            parent = mp.parent_process()

            def stop_on_coordinator_exit():
                parent.join()
                os.killpg(os.getpid(), signal.SIGKILL)

            threading.Thread(target=stop_on_coordinator_exit, daemon=True).start()
        connection.send(("ready",))
        _progress_connection = connection
        result = merger(request)
        result = _validate_result(request, result)
    except (ValueError, KeyError, TypeError, FileNotFoundError) as exc:
        result = MergeResult(
            ok=False, reason=f"finalization verification failed: {exc}", retryable=False
        )
    except Exception as exc:
        result = MergeResult(ok=False, reason=f"finalization worker failed: {exc!r}")
    connection.send(("result", result))
    connection.close()


class RunningAttempt:
    """Own one child and service it without waiting for sibling attempts."""

    def __init__(self, merger, request, *, timeout, heartbeat_interval, heartbeat, progress):
        self.request = request
        self._timeout = timeout
        self._heartbeat_interval = heartbeat_interval
        self._heartbeat = heartbeat
        self._progress = progress
        context = mp.get_context("spawn")
        self._connection, child = context.Pipe(duplex=False)
        self._marker = str(
            Path(request.base_path).with_name(
                Path(request.base_path).name + ".finalization." + request.finalization_id
            )
        )
        self.process = context.Process(target=_worker, args=(child, merger, request, self._marker))
        try:
            self.process.start()
        except BaseException:
            self._connection.close()
            raise
        finally:
            child.close()
        now = time.monotonic()
        self._deadline = now + timeout
        self._next_heartbeat = now + heartbeat_interval
        self._ready = False
        self._result = None
        self._callback_error = None
        self._cleanup_started = None
        self._killed = False
        self.done = False
        self.released = False

    def cancel(self):
        """Stop this attempt; poll until its process tree has exited."""
        from app.services.output_finalization import MergeResult

        if self.done or self._cleanup_started is not None:
            return
        self._result = MergeResult(ok=False, reason="finalization attempt cancelled")
        self._begin_cleanup()

    def poll(self):
        """Handle ready messages and return a result only after bounded cleanup."""
        from app.services.output_finalization import MergeResult

        if self.done:
            return self._completed()
        now = time.monotonic()
        try:
            if self._callback_error is None and now >= self._next_heartbeat:
                self._heartbeat()
                self._next_heartbeat = now + self._heartbeat_interval
            if self._cleanup_started is None:
                if now >= self._deadline:
                    self._result = MergeResult(ok=False, reason="finalization attempt timed out")
                    self._begin_cleanup()
                else:
                    # A noisy child must not starve its siblings' leases or deadlines.
                    drained = False
                    for _ in range(32):
                        try:
                            if not self._connection.poll(0):
                                drained = True
                                break
                            message = self._connection.recv()
                        except (EOFError, BrokenPipeError, ConnectionResetError):
                            self._begin_cleanup()
                            break
                        if message[0] == "ready":
                            self._ready = True
                        elif message[0] == "progress":
                            self._progress(message[1], message[2])
                        elif (message[0] == "work" and self.request.sink_type == "pvfs"
                              and self.request.finalization_required):
                            self._deadline = time.monotonic() + self._timeout
                        elif message[0] == "result":
                            self._result = message[1]
                            self._begin_cleanup()
                            break
                    if self._cleanup_started is None and drained and not self.process.is_alive():
                        self._begin_cleanup()
        except Exception as exc:
            # A lost database claim still requires child cleanup before the caller handles it.
            self._callback_error = exc
            self._begin_cleanup()
        if self._cleanup_started is not None:
            self._poll_cleanup()
        return self._completed() if self.done else None

    def _begin_cleanup(self):
        if self._cleanup_started is not None:
            return
        self._cleanup_started = time.monotonic()
        if sys.platform != "win32":
            with suppress(ProcessLookupError):
                os.killpg(self.process.pid, signal.SIGKILL)
        if self.process.is_alive():
            with suppress(OSError):
                self.process.terminate()

    def _poll_cleanup(self):
        from app.services.output_finalization import MergeResult

        now = time.monotonic()
        elapsed = now - self._cleanup_started
        self.process.join(timeout=0)
        alive = self.process.is_alive()
        if alive and elapsed >= 2 and not self._killed:
            with suppress(OSError):
                self.process.kill()
            self._killed = True
        released = not alive
        if released and sys.platform != "win32":
            try:
                os.killpg(self.process.pid, 0)
            except ProcessLookupError:
                pass
            else:
                released = False
        marker_path = Path(self._marker + ".containment.json")
        if released and sys.platform == "win32" and (self._ready or marker_path.exists()):
            from app.watchdog_process.process_tree import cleanup_owned_process_tree

            try:
                cleanup = cleanup_owned_process_tree(
                    self._marker,
                    watchdog_id=self.request.finalization_id,
                    dataflow_id=self.request.logical_sink_id,
                    manifest_hash=str(self.request.fence_token),
                    deadline=time.monotonic() + .005,
                )
                released = cleanup.released
            except (OSError, ValueError):
                released = False
            if released:
                try:
                    marker_path.unlink(missing_ok=True)
                except OSError as exc:
                    _log.warning(
                        "finalization_marker_removal_failed", path=str(marker_path), error=str(exc)
                    )
        if not released and elapsed < 9:
            return
        self.released = released
        if not released:
            self._result = MergeResult(
                ok=False, reason="finalization process tree did not release", retryable=False
            )
            self._callback_error = None
        elif self._result is None:
            self._result = MergeResult(
                ok=False,
                reason=(
                    "finalization worker exited without a result "
                    f"(exit code {self.process.exitcode})"
                ),
            )
        self._connection.close()
        self.done = True

    def _completed(self):
        if self._callback_error is not None:
            raise self._callback_error
        return self._result


def start_attempt(merger, request, *, timeout, heartbeat_interval, heartbeat, progress):
    """Launch one isolated attempt whose events the coordinator must poll."""
    if any(not math.isfinite(value) or value <= 0 for value in (timeout, heartbeat_interval)):
        raise ValueError("Attempt timeout and heartbeat interval must be finite and positive")
    return RunningAttempt(
        merger, request, timeout=timeout, heartbeat_interval=heartbeat_interval,
        heartbeat=heartbeat, progress=progress,
    )


def run_attempt(merger, request, *, timeout, heartbeat_interval, heartbeat, progress):
    """Run one attempt through the same lifecycle used by the parallel dispatcher."""
    attempt = start_attempt(
        merger, request, timeout=timeout, heartbeat_interval=heartbeat_interval,
        heartbeat=heartbeat, progress=progress,
    )
    try:
        while True:
            result = attempt.poll()
            if result is not None:
                return result
            time.sleep(.01)
    finally:
        if not attempt.done:
            attempt.cancel()
            while not attempt.done:
                with suppress(Exception):
                    attempt.poll()
                time.sleep(.01)
