"""Run sink recovery separately from combined status reporting."""

import time
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass, field
from queue import Empty, Queue
from threading import Lock, Thread

import structlog

_log = structlog.get_logger(__name__)


@dataclass
class _Request:
    device_id: str
    outputs: dict[str, str]
    recover: Callable
    progress: dict = field(default_factory=dict)
    running: bool = False
    done: bool = False
    cancelled: bool = False


class SinkRecoveryWorker:
    """Serialize device restarts while exposing their latest completed transitions."""

    def __init__(self, cancelled, capacity):
        self._cancelled = cancelled
        self._requests = Queue(maxsize=max(1, capacity))
        self._queued = set()
        self._latest = {}
        self._lock = Lock()
        self._thread = None

    def request(self, device_id, outputs, recover):
        with self._lock:
            if self._cancelled.is_set():
                return
            previous = self._latest.get(device_id)
            if (previous is not None and not previous.done and not previous.cancelled
                    and previous.outputs == outputs):
                return
            request = _Request(device_id, dict(outputs), recover)
            self._set_progress(request, "detected")
            # Replacing queued work must not consume another device's queue slot.
            if device_id not in self._queued:
                self._requests.put_nowait(device_id)
                self._queued.add(device_id)
            self._latest[device_id] = request
            if self._thread is None:
                self._thread = Thread(target=self._run, name="sink-recovery", daemon=True)
                self._thread.start()

    def supersede(self, device_id, sink_id, output_id):
        with self._lock:
            request = self._latest.get(device_id)
            if request is None or sink_id not in request.outputs:
                return
            if output_id == request.outputs[sink_id] or request.running:
                return
            if not request.done or request.progress["stage"] == "restart_failed":
                request.cancelled = True

    def snapshot(self, device_id, *, healthy=False, source_recovering=False):
        with self._lock:
            request = self._latest.get(device_id)
            if request is None or request.cancelled or self._cancelled.is_set():
                return None
            if request.done and source_recovering:
                del self._latest[device_id]
                return None
            if healthy and request.done and request.progress["stage"] == "waiting_for_data":
                self._set_progress(request, "streaming")
                request.progress["verification"] = "data"
                # Later source recovery must not inherit this completed sink episode.
                del self._latest[device_id]
            return deepcopy(request.progress)

    def close(self, timeout):
        thread = self._thread
        if thread is not None:
            thread.join(timeout=max(0, timeout))
            if thread.is_alive():
                raise RuntimeError("Sink recovery worker has not exited")

    def _set_progress(self, request, stage, error=None):
        now = time.time()
        previous = request.progress
        history = list(previous.get("history", []))
        if previous.get("stage") != stage:
            history.append({"stage": stage, "at": now, "attempt": 1})
        request.progress = {
            "stage": stage, "started_at": previous.get("started_at", now),
            "history": history[-16:], "last_error": str(error)[:500] if error else None,
            "ping_status": None, "verification": None,
        }

    def _run(self):
        while not self._cancelled.is_set():
            try:
                device_id = self._requests.get(timeout=.05)
            except Empty:
                continue
            with self._lock:
                self._queued.discard(device_id)
                request = self._latest.get(device_id)
                if request is None or request.cancelled or self._cancelled.is_set():
                    continue
                request.running = True

            def progress(stage):
                with self._lock:
                    if not self._cancelled.is_set():
                        self._set_progress(request, stage)

            try:
                result = request.recover(progress)
            except Exception as exc:
                result = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
            if not result.get("ok") and not self._cancelled.is_set():
                _log.error("PVFS recovery requires attention", device_id=request.device_id,
                           result=result)
            with self._lock:
                request.done = True
                request.running = False
                if self._cancelled.is_set() or result.get("superseded"):
                    request.cancelled = True
                else:
                    error = result.get("error") or result.get("status")
                    self._set_progress(
                        request, "waiting_for_data" if result.get("ok") else "restart_failed",
                        error if not result.get("ok") else None,
                    )
