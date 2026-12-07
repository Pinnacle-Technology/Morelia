"""Control-plane ownership and supervision of the output-finalizer child."""

from __future__ import annotations

import os
import queue
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from uuid import uuid4

import structlog

from app.runtime_host.process_exit import release_posix_session

_log = structlog.get_logger(__name__)


def install_finalizer_guard(
    worker_id: str, marker: str | None = None, parent_pid: int | None = None,
):
    """Enrol the worker and its descendants before it announces readiness."""
    from app.watchdog_process.process_tree import (
        install_owned_process_tree,
        install_process_tree_guard,
    )

    guard = (
        install_process_tree_guard() if marker is None else install_owned_process_tree(
            marker,
            watchdog_id=worker_id,
            dataflow_id="output-finalizer",
            manifest_hash=worker_id,
        )
    )
    if parent_pid is not None:
        if sys.platform == "win32":
            _exit_when_parent_exits(parent_pid)
        else:
            def watch_parent():
                while os.getppid() == parent_pid:
                    time.sleep(.1)
                os.kill(os.getpid(), signal.SIGTERM)

            threading.Thread(target=watch_parent, name="finalizer-parent", daemon=True).start()
    return guard


def _exit_when_parent_exits(parent_pid: int) -> None:
    """Stop the finalizer tree if its backend exits without running cleanup."""
    import ctypes
    from ctypes import wintypes

    if parent_pid <= 0:
        raise ValueError("finalizer parent PID must be positive")
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    kernel32.WaitForSingleObject.restype = wintypes.DWORD
    kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = kernel32.OpenProcess(0x00100000, False, parent_pid)  # SYNCHRONIZE
    if not handle:
        raise ctypes.WinError(ctypes.get_last_error())
    if kernel32.WaitForSingleObject(handle, 0) != 0x00000102:  # WAIT_TIMEOUT
        kernel32.CloseHandle(handle)
        raise RuntimeError("finalizer parent already exited")

    def wait_for_parent():
        try:
            kernel32.WaitForSingleObject(handle, 0xFFFFFFFF)
        finally:
            kernel32.CloseHandle(handle)
            # Closing this process's Job Object kills its active file workers too.
            os._exit(1)

    try:
        threading.Thread(target=wait_for_parent, name="finalizer-parent", daemon=True).start()
    except BaseException:
        kernel32.CloseHandle(handle)
        raise


class FinalizerProcessDriver:
    """Own exactly one finalizer child and replace it after an unexpected exit."""

    def __init__(
        self,
        *,
        config_name: str | None = None,
        ready_timeout_seconds: float = 10.0,
        poll_interval_seconds: float = 1.0,
        popen: Callable[..., subprocess.Popen] = subprocess.Popen,
        start_monitor: bool = True,
    ) -> None:
        self._config_name = config_name
        self._ready_timeout = ready_timeout_seconds
        self._poll_interval = poll_interval_seconds
        self._popen = popen
        self._start_monitor = start_monitor
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._process: subprocess.Popen | None = None
        self._monitor: threading.Thread | None = None
        self._worker_id: str | None = None
        self._marker: Path | None = None

    @property
    def process(self) -> subprocess.Popen | None:
        return self._process

    def start(self) -> None:
        with self._lock:
            if self._stop_event.is_set():
                raise RuntimeError("a stopped finalizer driver cannot be restarted")
            if self._process is not None and self._process.poll() is None:
                return
            self._spawn_locked()
            if self._start_monitor and self._monitor is None:
                self._monitor = threading.Thread(
                    target=self._monitor_loop,
                    name="output-finalizer-supervisor",
                    daemon=True,
                )
                self._monitor.start()

    def check_and_restart(self) -> bool:
        """Replace an exited child; return whether a restart occurred."""
        with self._lock:
            if self._stop_event.is_set():
                return False
            if self._process is None or self._process.poll() is not None:
                self._spawn_locked()
                return True
            return False

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            self._release_locked()
        monitor = self._monitor
        if monitor is not None and monitor is not threading.current_thread():
            monitor.join(timeout=self._poll_interval + 1.0)

    def _monitor_loop(self) -> None:
        while not self._stop_event.wait(self._poll_interval):
            try:
                self.check_and_restart()
            except Exception:
                _log.exception("failed to restart output finalizer")

    def _spawn_locked(self) -> None:
        # An exited launcher can leave the actual Windows worker alive.
        self._release_locked()
        worker_id = uuid4().hex
        marker = Path(tempfile.mkdtemp(prefix="ged-finalizer-")) / "owner"
        args = [
            sys.executable,
            "-m",
            "app.finalizer_process",
            "--worker-id",
            worker_id,
            "--containment-marker",
            str(marker),
            "--parent-pid",
            str(os.getpid()),
        ]
        if self._config_name:
            args.extend(["--config", self._config_name])
        try:
            process = self._popen(
                args,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=None,
                text=True,
                bufsize=1,
                start_new_session=sys.platform != "win32",
            )
        except BaseException:
            marker.parent.rmdir()
            raise
        self._process = process
        self._worker_id = worker_id
        self._marker = marker
        assert process.stdout is not None
        ready: queue.Queue[str] = queue.Queue(maxsize=1)
        threading.Thread(
            target=lambda: ready.put(process.stdout.readline()),
            name="output-finalizer-ready",
            daemon=True,
        ).start()
        try:
            line = ready.get(timeout=self._ready_timeout).strip()
        except queue.Empty as exc:
            self._release_locked()
            raise RuntimeError("output finalizer did not become ready") from exc
        if line != "READY":
            self._release_locked()
            raise RuntimeError(f"output finalizer exited before READY: {line!r}")
        _log.info("output finalizer started", pid=getattr(process, "pid", None))

    def _release_locked(self) -> None:
        process = self._process
        if process is None:
            return
        if sys.platform == "win32":
            from app.watchdog_process.process_tree import cleanup_owned_process_tree

            cleanup = cleanup_owned_process_tree(
                self._marker,
                watchdog_id=self._worker_id,
                dataflow_id="output-finalizer",
                manifest_hash=self._worker_id,
                deadline=time.monotonic() + 5,
            )
            if not cleanup.released:
                raise RuntimeError(f"output finalizer release is unconfirmed: {cleanup.reason}")
        else:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=2)
        if process.poll() is None:
            raise RuntimeError("output finalizer launcher did not exit")
        if sys.platform != "win32":
            release_posix_session(process.pid)
        if process.stdout is not None:
            process.stdout.close()
        if self._marker is not None:
            Path(str(self._marker) + ".containment.json").unlink(missing_ok=True)
            with suppress(OSError):
                self._marker.parent.rmdir()
        self._process = None
        self._worker_id = None
        self._marker = None


__all__ = ["FinalizerProcessDriver", "install_finalizer_guard"]
