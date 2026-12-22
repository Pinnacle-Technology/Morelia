
class HardwareMonitor:
    """
    Watchdog for serial hardware devices (e.g. Pod8206HR): detects dropped
    connections by pinging, and automatically rebuilds the device object to
    recover.

    Status values: 
    - "unknown": never polled
    - "connected"/"reconnected": lasts one poll, then becomes "connected"
    - "ping failed": failing but below threshold
    - "disconnected": threshold reached, handle is None

    Notes
    -------------------
    - The constructor kwargs are snapshotted ONCE, at watch() time. If the
      device is reconfigured afterwards, a reconnect will rebuild it with
      the ORIGINAL settings. Re-call watch() to refresh the snapshot.
    - failure_threshold counts consecutive failed POLLS (each poll = one
      ping + one full reconnect attempt), not raw pings.
    - Polling is synchronous and serial: worst case one poll blocks about
      n_devices * 2 * timeout_sec (failed ping + failed reconnect ping),
      plus device construction time.
    - Device objects must provide: .port, .get_dict() (constructor kwargs),
      .write_read("PING", timeout_sec=...), and .close_port().
    """
    def __init__(self, failure_threshold: int):
        #Single source of truth: each device is one complete record keyed by name
        self.tracked_devices = {}
        #Number of consecutive failed polls before a device is declared disconnected
        self.failure_threshold = failure_threshold

    def watch(self, device, name=None):
        """
        Register an already-connected device for monitoring.

        Stores the live device plus everything needed to rebuild it later
        (class + constructor kwargs from device.get_dict()). The kwargs are
        snapshotted NOW — if the device's configuration changes afterwards,
        call watch() again so reconnects use the new settings.

        Re-watching an existing name overwrites the record and resets its
        failure state to a clean slate.

        :param device: Live device object (e.g. an initiated Pod8206HR)
        :param name: Optional display name; defaults to the device's port
        """
        device_name = name or str(device.port)
        self.tracked_devices[device_name] = {
            "device": device,           #live handle we ping; set to None once declared disconnected
            "owns_device": False,       #the caller owns the original handle
            "device_class": type(device),
            "device_kwargs": device.get_dict(),  #recipe for rebuilding the device on reconnect
            "state": {
                "consecutive_failures": 0,      #failed polls in a row; reset to 0 on any success
                "last_error": None,             #message from the most recent failure, None when healthy
                "status": "unknown",            #see class docstring for the full set of values
            },
        }

    def get_devices(self):
        """
        Return (name, live_device) pairs for every tracked device.

        Note: the device is None for anything currently declared
        disconnected, so callers must None-check before using it.
        """
        return [(name, record["device"]) for name, record in self.tracked_devices.items()]

    def _ping_source_once(self, source, timeout_sec=1.0):
        """
        Send one PING to a device and report (ping_ok, error_message).

        error_message is None on success, otherwise a human-readable string.
        Never raises — any exception from the device is caught and returned
        as the error string. A None source (already declared disconnected)
        fails immediately without touching hardware.
        """
        if source is None:
            return False, "Device is not connected"
        try:
            source.write_read("PING", timeout_sec=timeout_sec)
            return True, None
        except Exception as error:
            return False, str(error)

    def poll_device_health_once(self, timeout_sec = 1.0):
        """
        Run one health-check pass over every tracked device. Call this
        periodically (e.g. from a timer loop) — each call is one "tick" of
        the watchdog state machine described in the class docstring.

        Per device: ping it; on failure, immediately try one full reconnect
        (close + rebuild + ping). Only a poll where BOTH fail counts toward
        failure_threshold. Reaching the threshold marks the device
        "disconnected" and drops its handle (record["device"] = None), but
        future polls keep retrying the rebuild, so recovery is automatic.

        Blocking: serial, worst case ~2 * timeout_sec per failing device.

        Output: dict(dict)
        "device_name": {
            - "status": str ("connected" | "reconnected" |"ping failed" | "disconnected")
            - "consecutive_failures": int, 
            - "last_error": str or None, message from the most recent failure
            }
        """
        results = {}
        #Loop through one dictionary; each record holds its own device + state
        for device_name, record in self.tracked_devices.items():
            device = record["device"]
            state = record["state"]

            #Start checking health
            ping_ok, error = self._ping_source_once(device, timeout_sec = timeout_sec)

            state["last_error"] = None if ping_ok else error

            if ping_ok:
                state["consecutive_failures"] = 0
                state["status"] = "connected"

            else: #ping failed -> don't wait, attempt a full reconnect this same poll
                reconnect_ok, new_device, reconnect_error = self.reconnect_device(record, timeout_sec=timeout_sec)
                if reconnect_ok:
                    #Recovered within the same poll: swap in the rebuilt device
                    record["device"] = new_device
                    record["owns_device"] = True
                    state["status"] = "reconnected"
                    state["consecutive_failures"] = 0
                    state["last_error"] = None
                else:
                    #Both ping AND reconnect failed -> this poll counts toward the threshold
                    state["consecutive_failures"] += 1
                    state["last_error"] = reconnect_error

                    if state["consecutive_failures"] >= self.failure_threshold:
                        #Officially dead: drop the handle so callers see None.
                        #Still tracked though — next poll will retry the rebuild.
                        record["device"] = None
                        state["status"] = "disconnected"
                        state["last_error"] = reconnect_error
                    else:
                        state["status"] = "ping failed"
                
            results[device_name] = dict(state)
        return results        

                
    def _safe_close_device(self, device):
        """Best-effort close. Never let close errors crash reconnect logic."""
        if device is None:
            return
        try:
            device.close_port()
        except Exception:
            if getattr(device, "_backend_managed", False):
                # The application retains ownership until native close is
                # confirmed. A reset must not report success after failed close.
                raise

    def _cleanup_replacement(self, device):
        """Release resources created by reconnect, including the device's queue manager."""
        cleanup = getattr(device, "cleanup", None)
        if callable(cleanup):
            cleanup()
        else:
            self._safe_close_device(device)

    def _release_replacement(self, record):
        self._cleanup_replacement(record["device"])
        record["device"] = None
        record["owns_device"] = False

    def close_replacements(self):
        """Release rebuilt handles after polling stops. Original devices belong to the caller."""
        for record in self.tracked_devices.values():
            if record["owns_device"]:
                self._release_replacement(record)

    def _create_device(self, record):
        """
        Build a brand-new device from the recipe captured at watch() time
        (stored class called with the stored get_dict() kwargs). May raise —
        the caller (reconnect_device) handles failures.
        """
        device_class = record["device_class"]
        device_kwargs = record["device_kwargs"]
        return device_class(**device_kwargs)

    def reconnect_device(self, record, timeout_sec = 1.0):
        """
        One full reconnect attempt: close the old device, rebuild it from
        the stored recipe, and verify the new one answers a ping.

        Retire a previous replacement before trying another. The caller
        installs the new device only after a successful ping.

        :return: (True, new_device, None) on success,
                 (False, None, error_message) on failure (a new device that
                 was built but failed its ping is closed before returning).
        """
        if record.get("owns_device"):
            self._release_replacement(record)
        else:
            self._safe_close_device(record["device"])
        new_device = None

        try:
            new_device = self._create_device(record)
        except Exception as error:
            return False, None, f"Failed to recreate device: {error}"

        ping_ok, error = self._ping_source_once(new_device, timeout_sec = timeout_sec)

        if not ping_ok:
            self._cleanup_replacement(new_device)
            return False, None, error

        return True, new_device, None

    def reset_streaming_device(self, device, max_reset_sec= 3.0 , idle_gap_sec= 1.0):
        """
        Stop leftover streaming on a device and drain its buffer so the next control handshake isn't buried in stale data
        """
        import time
        opened_here = getattr(device, "_port", None) is None
        try:
            if opened_here:
                # A just-stopped worker may not have released the port yet, so
                # retry the open briefly before giving up.
                last_open_error = None
                for _ in range(5):
                    try:
                        opener = getattr(device, "open_port_for_reset", device.open_port)
                        opener()
                        break
                    except Exception as error:
                        if callable(getattr(error, "retry_close", None)):
                            raise
                        last_open_error = f"{type(error).__name__}: {error}"
                        time.sleep(0.2)
                else:
                    # Preserve the driver status for the watchdog's temporary-error policy.
                    return {"ok": False, "error": f"open_port_failed_after_retries: {last_open_error}"}
            device.write_packet("STREAM", 0)
            drained, went_quiet, errs = 0, False, 0
            deadline = time.time() + max_reset_sec
            while time.time() < deadline:
                try:
                    device.read_pod_packet(validate_checksum=False, timeout_sec=idle_gap_sec)
                    drained += 1
                    errs = 0
                except TimeoutError:
                    went_quiet = True
                    break
                except Exception:
                    errs += 1
                    if errs >= 5: 
                        break
                    continue
            return {"ok": True, "drained_packets": drained, "device_quiet": went_quiet}
        except Exception as e:
            return {"ok": False, "error": f"{type(e).__name__}: {e}"}
        finally:
            if opened_here:
                self._safe_close_device(device) 

    @staticmethod
    def _sample_rate_from_response(verify_cmd, response):
        """Return a validated sample rate from a GET SAMPLE RATE response."""
        if str(verify_cmd).strip().upper() != "GET SAMPLE RATE":
            return None

        try:
            sample_rate = response.payload[0]
        except (AttributeError, IndexError, TypeError) as error:
            raise ValueError("Invalid GET SAMPLE RATE response payload.") from error

        if (
            isinstance(sample_rate, bool)
            or not isinstance(sample_rate, int)
            or sample_rate <= 0
        ):
            raise ValueError("GET SAMPLE RATE returned an invalid value.")

        return sample_rate

    @staticmethod
    def _cache_verified_sample_rate(device, verify_cmd, response):
        """Cache a sample rate verified while the device is quiet."""
        sample_rate = HardwareMonitor._sample_rate_from_response(verify_cmd, response)
        if sample_rate is None:
            return

        # AcquisitionDevice.sample_rate stores the response payload in this
        # exact shape. Keep the local device snapshot consistent with the
        # hardware value that was just verified.
        device._sample_rate = response.payload

    def preflight_device(
        self,
        device,
        attempts=3,
        timeout_sec=5.0,
        verify_cmd="GET SAMPLE RATE",
        desired_sample_rate=None,
    ):
        """Stop and drain streaming before configuring and verifying the device.

        Apply managed startup settings after the device becomes quiet. When
        supplied, set and verify the desired sample rate. Configuration and
        verification failures retry after another reset; return failure details
        when attempts are exhausted.
        """
        opened_here = getattr(device, "_port", None) is None
        if desired_sample_rate is not None: #if there is a requested sample rate, validate
            if ( #case sample rate is negative
                isinstance(desired_sample_rate, bool)
                or not isinstance(desired_sample_rate, int)
                or desired_sample_rate <= 0
            ):
                return {
                    "ok": False,
                    "attempts_used": 0,
                    "error": "desired_sample_rate must be a positive integer",
                }
        if opened_here: #if requested sample rate is good, try to open devic
            try: #see if the device is a new device that need config or a returning device
                opener = getattr(device, "open_port_for_reset", device.open_port)
                opener()
            except Exception as e:
                return {"ok": False, "attempts_used": 0, "error": f"open_port: {e}"}
        try:
            last_error = None
            prepare = getattr(device, "prepare_acquisition", None)
            for attempt in range(attempts):
                reset = self.reset_streaming_device(device)
                try:
                    if desired_sample_rate is not None or callable(prepare):
                        if not reset.get("ok"):
                            raise RuntimeError(
                                f"device reset failed: {reset.get('error', 'unknown error')}"
                            )
                        if not reset.get("device_quiet"):
                            raise RuntimeError("device did not become quiet before configuration")
                    if callable(prepare):
                        prepare()

                    if desired_sample_rate is not None: #if there is a requested  sample rate, set it
                        device.write_read(
                            cmd="SET SAMPLE RATE",
                            payload=(desired_sample_rate,),
                            timeout_sec=timeout_sec,
                        )
                    response = device.write_read(cmd=verify_cmd, timeout_sec=timeout_sec)
                    actual_sample_rate = self._sample_rate_from_response(verify_cmd, response)
                    if ( #check if the actual and requested sample rate is the same
                        desired_sample_rate is not None
                        and actual_sample_rate != desired_sample_rate
                    ):
                        raise ValueError(
                            f"expected {desired_sample_rate} Hz, "
                            f"device reported {actual_sample_rate} Hz"
                        )
                    ping_ok, error = True, None
                    self._cache_verified_sample_rate(device, verify_cmd, response)
                except Exception as e:
                    ping_ok, error = False, str(e)
                if ping_ok:
                    return {"ok": True, "attempts_used": attempt + 1, "reset": reset}
                last_error = error if reset.get("ok") else f"{error}; reset: {reset.get('error')}" 
            return {"ok": False, "attempts_used": attempts, "error": last_error}
        finally:
            if opened_here:
                self._safe_close_device(device)
