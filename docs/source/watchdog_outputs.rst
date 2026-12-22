Watchdog output reference
=========================

The JSON example above each table shows a Watchdog result. The table
explains each field and gives its Python type. JSON ``null``, ``true`` and
``false`` correspond to Python ``None``, ``True`` and ``False``. An optional
key can be absent. See :doc:`watchdog` for setup.

.. contents:: On this page
   :local:
   :depth: 1
   :backlinks: none

.. _watchdog-report-output:

Combined report
---------------

``watchdog.get_report()`` returns the latest observations. Watchdog passes the
same format to ``on_result(report)``.
Reading a snapshot does not trigger a new poll.

.. code-block:: json

   {
     "watchdog_status": "ok",
     "checked_at": 8.2,
     "streams": [
       {
         "stream_index": 0,
         "port": "COM4",
         "port_owner": "worker",
         "stream_health": "healthy",
         "worker_status": "alive",
         "heartbeat": "fresh",
         "failure_count": 0,
         "action": "none",
         "reason": "ok",
         "recovery_event": null,
         "recovery_progress": null
       }
     ],
     "devices": {}
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``watchdog_status``
     - ``str``
     - * ``ok`` All monitored items are healthy.
       * ``degraded`` Some checks are still in progress or the results are mixed.
       * ``failed`` All monitored items are unhealthy.
       * ``unknown`` There are no reports yet.
   * - ``checked_at``
     - ``float``
     - Time of the snapshot in seconds since the Watchdog module loaded. Individual checks can be older.
   * - ``streams``
     - ``list[dict]``
     - Stream reports sorted by ``stream_index``. Each entry uses the :ref:`compact <compact-stream>` or :ref:`verbose <watchdog-verbose-output>` format.
   * - ``devices``
     - ``dict[str, dict]``
     - Maps each standalone device key to its :ref:`latest report <watchdog-device-output>`.

.. _compact-stream:

Compact stream
--------------

``report["streams"][i]`` uses this format by default. The first stream has index zero.

.. code-block:: json

   {
     "stream_index": 0,
     "port": "COM4",
     "port_owner": "worker",
     "stream_health": "healthy",
     "worker_status": "alive",
     "heartbeat": "fresh",
     "failure_count": 0,
     "action": "none",
     "reason": "ok",
     "recovery_event": null,
     "recovery_progress": null
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``stream_index``
     - ``int``
     - Position of the stream in the DataFlow.
   * - ``port``
     - ``str | None``
     - Port identifier, such as ``COM4``. Unknown before the first check.
   * - ``port_owner``
     - ``str | None``
     - * ``main`` The application has the port open.
       * ``worker`` The worker has the port.
       * ``none`` Neither process has the port open.
       * ``null`` Watchdog does not know who has the port.
   * - ``stream_health``
     - ``str``
     - * ``unknown`` Watchdog has not checked the stream yet.
       * ``healthy`` The worker is alive and data is fresh.
       * ``suspect`` Data may be late, the stream may be recovering, or someone stopped it.
       * ``unhealthy`` The worker stopped unexpectedly, data stayed stale, or someone needs to act.
   * - ``worker_status``
     - ``str | None``
     - * ``alive`` The process is running.
       * ``dead`` The process exited.
       * ``missing`` There is no process in this worker slot.
       * ``unknown`` Watchdog could not read the process state.
       * ``null`` The first check has not run yet.
   * - ``heartbeat``
     - ``str | None``
     - * ``fresh`` The last sample is within the time limit.
       * ``stale`` The last sample is older than the time limit.
       * ``missing`` Watchdog has no heartbeat reading.
       * ``null`` The first check has not run yet.
   * - ``failure_count``
     - ``int | None``
     - Number of consecutive failed checks. Starts as ``None`` before the first poll.
   * - ``action``
     - ``str``
     - What Watchdog did. See :ref:`action names <wd-action-names>`.
   * - ``reason``
     - ``str``
     - Short text for display. See :ref:`compact reasons <wd-compact-reasons>`.
   * - ``recovery_event``
     - ``dict | None``
     - Result of this check's :ref:`recovery action <watchdog-recovery-output>`. Idle checks return ``None``.
   * - ``recovery_progress``
     - ``dict | None``
     - Latest :ref:`recovery stage and history <wd-progress>`. Can persist after recovery.

.. _watchdog-verbose-output:

Verbose stream
--------------

``watchdog.get_report(verbose=True)`` returns these entries in ``streams``.
The ``on_stream_result(stream_index, stream)`` callback always receives this
format, even when the combined report uses compact entries.

.. code-block:: json

   {
     "stream_index": 0,
     "source_class": "Pod8206HR",
     "sink_classes": [
       "HealthSink"
     ],
     "stream_health": "healthy",
     "summary": "Worker is alive and heartbeat is fresh.",
     "port": "COM4",
     "port_owner": "worker",
     "checked_at": 8.2,
     "rule": "worker_alive_heartbeat_fresh",
     "failure_reason": null,
     "initiating_failure_reason": null,
     "action": {
       "taken": "none",
       "detail": null
     },
     "signals": {
       "worker": {
         "status": "alive",
         "pid": 4820,
         "exitcode": null,
         "fault": null
       },
       "heartbeat": {
         "status": "fresh",
         "last_data_at": 8.15,
         "last_data_at_epoch": 1798000008.15,
         "reason": null,
         "age_sec": 0.05,
         "max_age_sec": 2,
         "packet_count": 15200,
         "measured_sample_rate": 1999.8
       },
       "failure": {
         "count": 0,
         "threshold": 3,
         "last_error": null,
         "last_error_at": null
       }
     },
     "recovery_progress": null,
     "recovery_event": null
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``stream_index``
     - ``int``
     - Zero-based stream position.
   * - ``source_class``
     - ``str | None``
     - Class name of the acquisition source. A failed status lookup returns ``None``.
   * - ``sink_classes``
     - ``list[str]``
     - Names of the attached sink classes, including the health sink.
   * - ``port``
     - ``str | None``
     - Identifier of the port assigned to this stream.
   * - ``port_owner``
     - ``str | None``
     - * ``main`` The application has the port open.
       * ``worker`` The worker has the port.
       * ``none`` Neither process has the port open.
       * ``null`` Watchdog does not know who has the port.
   * - ``checked_at``
     - ``float``
     - Time of the stream check in seconds since module import.
   * - ``stream_health``
     - ``str``
     - * ``unknown`` Watchdog has not checked the stream yet.
       * ``healthy`` The worker is alive and data is fresh.
       * ``suspect`` Data may be late, the stream may be recovering, or someone stopped it.
       * ``unhealthy`` The worker stopped unexpectedly, data stayed stale, or someone needs to act.
   * - ``summary``
     - ``str``
     - Human-readable explanation of the assessment.
   * - ``rule``
     - ``str``
     - The :ref:`health rule <wd-rules>` behind the current state.
   * - ``failure_reason``
     - ``str | None``
     - What is wrong now. See :ref:`failure reasons <wd-failures>`.
   * - ``initiating_failure_reason``
     - ``str | None``
     - What started the problem. See :ref:`failure reasons <wd-failures>`.
   * - ``signals``
     - ``dict``
     - Observations behind the assessment. See :ref:`signals <wd-signals>`.
   * - ``action``
     - ``dict``
     - Current operation and its details. See :ref:`actions and verification <watchdog-action-output>`.
   * - ``recovery_event``
     - ``dict | None``
     - One :ref:`recovery event <watchdog-recovery-output>` for a non-idle action.
   * - ``recovery_progress``
     - ``dict | None``
     - Most recent :ref:`recovery progress <wd-progress>`, including earlier stage changes.

Before the first check
~~~~~~~~~~~~~~~~~~~~~~

The first snapshot can arrive before the worker reports its status.
Only these keys are available at that point.

.. code-block:: json

   {
     "stream_index": 0,
     "stream_health": "unknown",
     "summary": "starting",
     "rule": "starting",
     "signals": {},
     "action": {
       "taken": "none",
       "detail": null
     }
   }

.. _wd-signals:

Signals
-------

``stream["signals"]`` is empty until the first check. The remaining tables
in this section describe each nested dictionary.

.. code-block:: json

   {
     "worker": {
       "status": "alive",
       "pid": 4820,
       "exitcode": null,
       "fault": null
     },
     "heartbeat": {
       "status": "missing",
       "last_data_at": null,
       "last_data_at_epoch": null,
       "reason": "no_data_seen_yet",
       "age_sec": null,
       "max_age_sec": 2,
       "packet_count": 0,
       "measured_sample_rate": null
     },
     "failure": {
       "count": 0,
       "threshold": 3,
       "last_error": null,
       "last_error_at": null
     },
     "startup": {
       "elapsed_sec": 0.5,
       "timeout_sec": 10,
       "remaining_sec": 9.5
     }
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``worker``
     - ``dict``
     - Process identity, exit code and reported fault.
   * - ``heartbeat``
     - ``dict``
     - Sample arrival times, packet count and measured rate.
   * - ``failure``
     - ``dict``
     - Failure count, threshold and error from this check.
   * - ``startup``
     - ``dict``
     - Optional. Appears while the worker waits for its first packet.

Worker
~~~~~~

``signals["worker"]``

.. code-block:: json

   {
     "status": "alive",
     "pid": 4820,
     "exitcode": null,
     "fault": null
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``status``
     - ``str``
     - * ``alive`` The process is running.
       * ``dead`` The process exited.
       * ``missing`` There is no process in this worker slot.
       * ``unknown`` Watchdog could not read the process state.
   * - ``pid``
     - ``int | None``
     - Operating system process ID. A replacement worker normally has a new PID.
   * - ``exitcode``
     - ``int | None``
     - Exit code after termination. A running worker has no exit code.
   * - ``fault``
     - ``dict | None``
     - Failure reported by the worker during shutdown. Some workers exit without reporting an error.

Worker fault
~~~~~~~~~~~~

``signals["worker"]["fault"]`` contains these fields when a failure record exists.

.. code-block:: json

   {
     "error_type": "OSError",
     "reason": "Disk full",
     "action": "flush",
     "worker_exitcode": 1,
     "sink_id": "csv-0"
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``error_type``
     - ``str | None``
     - Name of the exception class.
   * - ``reason``
     - ``str | None``
     - Exception message from the worker.
   * - ``action``
     - ``str | None``
     - Worker operation that raised the exception.
   * - ``worker_exitcode``
     - ``int | None``
     - Exit code captured in the failure record.
   * - ``sink_id``
     - ``str``
     - Optional. Identifies the sink that reported the failure.

.. _wd-heartbeat:

Heartbeat
~~~~~~~~~

``signals["heartbeat"]`` counts real packets. Missing-data markers do not
refresh the heartbeat or contribute to the measured rate.

.. code-block:: json

   {
     "status": "fresh",
     "last_data_at": 8.15,
     "last_data_at_epoch": 1798000008.15,
     "reason": null,
     "age_sec": 0.05,
     "max_age_sec": 2,
     "packet_count": 15200,
     "measured_sample_rate": 1999.8
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``status``
     - ``str``
     - * ``fresh`` The last sample is within the time limit.
       * ``stale`` The last sample is older than the time limit.
       * ``missing`` Watchdog has no heartbeat reading.
   * - ``reason``
     - ``str | None``
     - * ``null`` The heartbeat is fresh.
       * ``data_older_than_max_age`` The last sample is too old.
       * ``no_health_sink_attached`` This stream has no health sink.
       * ``no_data_seen_yet`` The sink has not seen a real packet yet.
       * ``heartbeat_check_failed: <error>`` Watchdog could not read the heartbeat. The message gives the error.
   * - ``last_data_at``
     - ``float | None``
     - Time of the last published heartbeat in seconds since module import.
   * - ``last_data_at_epoch``
     - ``float | None``
     - Optional. Time of the last heartbeat in Unix seconds. Omitted if the check fails.
   * - ``age_sec``
     - ``float | None``
     - Elapsed seconds since the last published heartbeat.
   * - ``max_age_sec``
     - ``int | float``
     - Maximum heartbeat age in seconds before Watchdog considers the stream stale.
   * - ``packet_count``
     - ``int | None``
     - Real packets counted by the current health sink as of the last update. A packet can contain several samples.
   * - ``measured_sample_rate``
     - ``float | None``
     - Samples per second per channel in the last completed window. Starts as ``None``. A stalled worker can retain an old rate.

Failure
~~~~~~~

``signals["failure"]``

.. code-block:: json

   {
     "count": 1,
     "threshold": 3,
     "last_error": null,
     "last_error_at": null
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``count``
     - ``int``
     - Consecutive failures reported for this check. A successful check resets the count.
   * - ``threshold``
     - ``int``
     - Number of consecutive failures that triggers recovery for stale or absent data.
   * - ``last_error``
     - ``str | None``
     - Error from this check, restart or verification, if available.
   * - ``last_error_at``
     - ``float | None``
     - Relative check time in seconds when this check reports an error.

Startup
~~~~~~~

``signals["startup"]`` appears during the first-packet grace period. The failure count stays at zero during this period.

.. code-block:: json

   {
     "elapsed_sec": 0.5,
     "timeout_sec": 10,
     "remaining_sec": 9.5
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``elapsed_sec``
     - ``float``
     - Seconds since the watcher started waiting for data.
   * - ``timeout_sec``
     - ``int | float``
     - How long Watchdog waits for the first packet. Native D2XX devices get at least 30 seconds.
   * - ``remaining_sec``
     - ``float``
     - Seconds left for the first real packet to arrive.

.. _wd-rules:

Health rules
~~~~~~~~~~~~

The verbose report's ``rule`` explains why Watchdog chose a health state.

**Unknown**

* ``starting`` means the first check has not finished.

**Healthy**

* ``worker_alive_heartbeat_fresh`` means the worker is running and samples are recent.
* ``connection_restored`` means real samples resumed.

**Suspect**

* ``first_packet_startup_grace`` means the first packet still has time to arrive.
* ``no_data_below_threshold`` means no packet arrived after startup. Watchdog will check again.
* ``worker_alive_heartbeat_stale_below_threshold`` means data stopped recently. The worker is still running.
* ``heartbeat_missing`` means Watchdog has no usable heartbeat.
* ``port_disconnect_heartbeat_window`` means the device disappeared. The same worker still has time to resume.
* ``waiting_for_port`` means Watchdog is waiting for the device to return.
* ``stream_reconnecting`` means Watchdog is trying to restore the stream.
* ``manual_stop`` means someone stopped collection.
* ``action_failure`` means the operation failed for another reason.

**Unhealthy**

* ``worker_not_alive`` means Watchdog could not confirm that the worker is running.
* ``no_data_threshold_reached`` means the first packet never arrived and the retry limit was reached.
* ``worker_alive_heartbeat_stale_threshold_reached`` means the worker is running but data has been stale for too many checks.
* ``needs_action`` means Watchdog needs a command before continuing.

.. _wd-failures:

Failure reasons
~~~~~~~~~~~~~~~

``failure_reason`` describes the current check. ``initiating_failure_reason``
explains what started the problem. Either can be ``null`` when there is no
reason to report.

**Worker and data**

* ``worker_dead`` means the worker exited.
* ``worker_missing`` means there is no worker in the slot.
* ``worker_unknown`` means Watchdog could not read the worker state.
* ``first_packet_pending`` means the first packet still has time to arrive.
* ``data_never_started`` means the first packet did not arrive in time.
* ``heartbeat_stale`` means the last sample is too old.
* ``heartbeat_missing`` means Watchdog could not get a heartbeat reading.
* ``port_absent_heartbeat_window`` means the port disappeared and the worker still has time to resume.
* ``heartbeat_age_exceeded`` means that time ran out.

**Recovery**

* ``worker_cold_open_failed`` means the new worker exited just after starting.
* ``restart_completed_worker_not_response`` means the replacement did not deliver fresh samples in time.
* ``cleanup_failed`` means Watchdog could not confirm the old worker stopped.
* ``port_release_timeout`` means Watchdog waited too long for the port to become usable.
* ``waiting_for_explicit_command`` means automatic recovery is paused.
* ``watcher_error`` means the watcher caught an unexpected error.

Some checks use the :ref:`action name <wd-action-names>` as the reason.
For example, ``waiting_for_port`` means the device is still absent.

.. _wd-compact-reasons:

Compact reasons
~~~~~~~~~~~~~~~

``reason`` is text for display. Watchdog can also use the full summary
when there is no short message.

* ``starting`` means the first check has not finished.
* ``ok`` means the worker is running and samples are recent.
* ``waiting for first packet`` means the stream is still starting.
* ``no data yet, below threshold`` means startup time ran out. Watchdog will check again.
* ``no data, threshold reached`` means no samples arrived after repeated checks.
* ``worker not alive`` means Watchdog could not confirm the worker is running.
* ``heartbeat missing`` means there is no heartbeat reading.
* ``heartbeat stale, below threshold`` means the last sample is old. Watchdog will check again.
* ``heartbeat stale, threshold reached`` means too many checks passed without fresh data.
* ``unplug detected`` means the device disappeared.
* ``port not connected`` means Watchdog is waiting for the port to return.
* ``reconnecting`` means Watchdog is trying to restore the stream.
* ``connection restored`` means data resumed.
* ``needs action`` means the stream needs a command.
* ``stopped by command`` means the application or operator stopped collection.

.. _watchdog-action-output:

Actions and verification
------------------------

``stream["action"]`` describes one operation. A single check can publish
several intermediate actions.

.. code-block:: json

   {
     "taken": "needs_action",
     "detail": {
       "ok": false,
       "failure_reason": "needs_action",
       "initiating_failure_reason": "heartbeat_stale",
       "failure_count": 3,
       "recovery_policy": "recommend",
       "recommended_commands": [
         "restart_stream"
       ],
       "lifecycle_state": {
         "state": "needs_action",
         "reason": "heartbeat_stale",
         "updated_at": 1798000013.2,
         "requested_by": "watchdog",
         "command": "recommend_recovery"
       }
     }
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``taken``
     - ``str``
     - Name of the operation. See :ref:`action names <wd-action-names>`.
   * - ``detail``
     - ``dict | None``
     - Evidence available at this step. The idle action ``none`` has no details.

Action details
~~~~~~~~~~~~~~

``stream["action"]["detail"]`` contains only the fields available for the
current operation. All keys in this table are optional.

.. code-block:: json

   {
     "ok": false,
     "failure_reason": "needs_action",
     "initiating_failure_reason": "heartbeat_stale",
     "failure_count": 3,
     "recovery_policy": "recommend",
     "recommended_commands": [
       "restart_stream"
     ],
     "lifecycle_state": {
       "state": "needs_action",
       "reason": "heartbeat_stale",
       "updated_at": 1798000013.2,
       "requested_by": "watchdog",
       "command": "recommend_recovery"
     }
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - Whether this operation succeeded. A pending operation can report ``False``.
   * - ``failure_reason``
     - ``str | None``
     - What is wrong at this step. See :ref:`failure reasons <wd-failures>`.
   * - ``initiating_failure_reason``
     - ``str | None``
     - What started recovery. See :ref:`failure reasons <wd-failures>`.
   * - ``failure_count``
     - ``int``
     - Number of failed checks at this step.
   * - ``error``
     - ``str``
     - Reason the operation failed.
   * - ``recovery_policy``
     - ``str``
     - * ``recommend`` Watchdog waits for a restart command.
       * ``automate`` Watchdog tries to restart the stream.
   * - ``recovery_attempt``
     - ``dict``
     - Current attempt and retry limit. See :ref:`restart budget <wd-budget>`.
   * - ``recommended_commands``
     - ``list[str]``
     - Commands available to the operator. The list can be empty after failed cleanup.
   * - ``hardware_present``
     - ``bool | None``
     - * ``true`` Watchdog detected the device.
       * ``false`` Watchdog could not find the device.
       * ``null`` Watchdog has no port check result.
   * - ``port``
     - ``dict``
     - Port checks for this attempt. The top-level ``stream["port"]`` holds the identifier.
   * - ``busy``
     - ``dict``
     - Response from a conflicting :ref:`stream command <watchdog-command-output>`. Its nested ``busy`` field identifies the lock holder.
   * - ``lifecycle_state``
     - ``dict``
     - Current state and the command that set it.
   * - ``disconnect``
     - ``dict``
     - Timing and worker continuity for a :ref:`disconnect <wd-disconnect>`.
   * - ``shutdown_result``
     - ``dict``
     - Evidence available when Watchdog could not confirm cleanup.
   * - ``restart_result``
     - ``dict``
     - Inner :ref:`restart result <wd-command-result>` from the monitor.
   * - ``verify_result``
     - ``dict``
     - Whether Watchdog tried to send a PING during recovery.
   * - ``heartbeat_verify``
     - ``dict``
     - Evidence that the replacement worker received real packets.

.. _wd-budget:

Restart budget
~~~~~~~~~~~~~~

``detail["recovery_attempt"]`` and ``recovery_event["recovery_attempt"]``
use the same fields.

.. code-block:: json

   {
     "current": 1,
     "max": 3
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``current``
     - ``int``
     - Attempts charged to the current incident. Can be zero while waiting for port access.
   * - ``max``
     - ``int``
     - Maximum automatic restart attempts per incident.

Port checks
~~~~~~~~~~~

``detail["port"]``

.. code-block:: json

   {
     "present": true,
     "openable": true
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``present``
     - ``bool``
     - Whether the device appeared in the port inventory.
   * - ``openable``
     - ``bool``
     - Whether Watchdog could open the port for recovery.

Lifecycle state
~~~~~~~~~~~~~~~

``detail["lifecycle_state"]``

.. code-block:: json

   {
     "state": "needs_action",
     "reason": "heartbeat_stale",
     "updated_at": 1798000013.2,
     "requested_by": "watchdog",
     "command": "recommend_recovery"
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``state``
     - ``str``
     - * ``running`` The stream is active or trying to recover.
       * ``stopped`` Collection has stopped.
       * ``needs_action`` Watchdog is waiting for a command.
   * - ``reason``
     - ``str | None``
     - Why the state changed. See :ref:`failure reasons <wd-failures>`.
   * - ``updated_at``
     - ``float``
     - Time of the change in Unix seconds.
   * - ``requested_by``
     - ``str | None``
     - Operator or component that requested the change.
   * - ``command``
     - ``str | None``
     - The operation that changed the state. See :ref:`lifecycle commands <wd-lifecycle-commands>`.

.. _wd-disconnect:

Disconnect details
~~~~~~~~~~~~~~~~~~

``detail["disconnect"]`` describes one interruption. This example shows
recovery after Watchdog replaced the worker.

.. code-block:: json

   {
     "recording_continued": false,
     "episode_id": "a301ffa3cc774c40a6098534c903949c",
     "started_at": 1798000008.15,
     "ended_at": 1798000013.75,
     "max_heartbeat_age_sec": 2
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``episode_id``
     - ``str | None``
     - Identifier that connects reports about the same interruption.
   * - ``started_at``
     - ``float | None``
     - Estimated start in Unix seconds, based on the last heartbeat when available.
   * - ``max_heartbeat_age_sec``
     - ``int | float``
     - Length of the window for the original worker to resume delivery.
   * - ``elapsed_sec``
     - ``float``
     - Optional. Seconds since the last heartbeat or the first observed absence.
   * - ``remaining_sec``
     - ``float``
     - Optional. Time left in the window, in seconds.
   * - ``fill_value``
     - ``str``
     - Optional. ``NaN`` indicates missing samples. A sink may store gaps differently.
   * - ``exceeded_at``
     - ``float``
     - Optional. Unix time when Watchdog observed that the window had expired.
   * - ``ended_at``
     - ``float``
     - Optional. Unix time when real data resumed.
   * - ``recording_continued``
     - ``bool``
     - * ``true`` The same worker received new samples.
       * ``false`` The time limit expired or a replacement worker took over.
       * Absent while Watchdog waits for samples to resume.

.. note::

   ``recording_continued`` describes the worker. It cannot confirm which rows
   reached disk. When Watchdog rebuilds the built-in ``CSVSink``, the new
   worker opens a :ref:`numbered file <watchdog-csv-recovery>`. The original
   file stays intact.

Shutdown result
~~~~~~~~~~~~~~~

``detail["shutdown_result"]`` contains the fields available from the worker's
stop operation. A custom monitor can supply additional teardown checks.

.. code-block:: json

   {
     "ok": false,
     "forced_termination": true,
     "worker_exitcode": null
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - Whether the worker stopped cleanly.
   * - ``teardown_confirmed``
     - ``bool``
     - Optional. Whether the monitor confirmed that teardown finished.
   * - ``worker_exited``
     - ``bool``
     - Optional. Whether the worker process exited.
   * - ``worker_exitcode``
     - ``int | None``
     - Optional. Exit code observed during shutdown.
   * - ``descendants_teardown_confirmed``
     - ``bool``
     - Optional. Whether the monitor confirmed that child processes also stopped.
   * - ``forced_termination``
     - ``bool``
     - Optional. Whether the monitor had to terminate the worker.
   * - ``error``
     - ``str``
     - Optional. Error raised during shutdown.

PING verification
~~~~~~~~~~~~~~~~~

``detail["verify_result"]`` records the skipped PING during automatic
stream recovery. The heartbeat determines whether acquisition resumed.

.. code-block:: json

   {
     "ok": null,
     "poll_status": "skipped",
     "stream_index": 0
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``None``
     - No PING verdict is available.
   * - ``poll_status``
     - ``str``
     - ``skipped`` for automatic stream recovery.
   * - ``stream_index``
     - ``int``
     - Index of the stream under verification.

Heartbeat verification
~~~~~~~~~~~~~~~~~~~~~~

``detail["heartbeat_verify"]``

.. code-block:: json

   {
     "ok": true,
     "attempts_used": 1,
     "max_attempts": 2,
     "remaining": 1,
     "results": [
       {
         "status": "fresh",
         "last_data_at": 8.15,
         "last_data_at_epoch": 1798000008.15,
         "reason": null,
         "age_sec": 0.05,
         "max_age_sec": 2,
         "packet_count": 15200,
         "measured_sample_rate": 1999.8
       }
     ]
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - ``True`` when the worker is alive and the latest heartbeat is fresh.
   * - ``attempts_used``
     - ``int``
     - Number of heartbeat checks since the restart.
   * - ``max_attempts``
     - ``int``
     - Initial number of checks allowed for verification.
   * - ``remaining``
     - ``int``
     - Checks left. Native D2XX verification uses an elapsed deadline even when this reaches zero.
   * - ``results``
     - ``list[dict]``
     - Heartbeat observations in check order. Each entry has the fields in :ref:`heartbeat <wd-heartbeat>`.

.. _wd-action-names:

Action names
~~~~~~~~~~~~

The compact report uses ``action``. The verbose report uses ``action["taken"]``.

**Monitoring**

* ``none`` means Watchdog took no action. This can also happen during startup.
* ``check_failed`` means the check raised an error.
* ``unplug_detected`` means the device just disappeared.
* ``filling_missing_samples`` means Watchdog is waiting for real data to resume. The recording may contain gaps.
* ``heartbeat_age_exceeded`` means the time allowed for data to resume ran out.

**Stopping and restarting**

* ``recovery_stopping_stream`` means Watchdog is stopping the old worker.
* ``stopped_stream_waiting_for_reconnect`` means the worker stopped. Watchdog will try to reconnect.
* ``recovery_checking_presence`` means Watchdog is looking for the device.
* ``port_check_failed`` means Watchdog could not check whether the device was present.
* ``waiting_for_port`` means the device is still absent.
* ``recovery_checking_port`` means Watchdog is checking whether it can open the port.
* ``waiting_for_port_release`` means the port is present but not ready to use.
* ``recovery_restarting_stream`` means Watchdog is starting a new worker.
* ``restart_failed`` means Watchdog could not restart the stream.
* ``waiting_for_heartbeat`` means the new worker has yet to deliver fresh data.
* ``reconnect_failed_stop_stream_completed`` means Watchdog stopped the new worker because it did not deliver data in time.
* ``connection_restored`` means real samples resumed.

**Waiting for a command**

* ``lifecycle_busy`` means another operation has the lock. Watchdog will check again.
* ``manual_stop`` means an operator or application stopped collection.
* ``needs_action`` means Watchdog is waiting for a decision from the application or operator.

.. _watchdog-recovery-output:

Recovery event and progress
---------------------------

Both compact and verbose streams include ``recovery_event`` and
``recovery_progress``. An idle check can have no event and still show
the history of a previous recovery.

Recovery event
~~~~~~~~~~~~~~

``stream["recovery_event"]`` is ``None`` for the action ``none``.

.. code-block:: json

   {
     "event_type": "stream_recovery",
     "stream_index": 0,
     "checked_at": 13.2,
     "port": "COM4",
     "action": "needs_action",
     "status": "needs_action",
     "stream_health": "unhealthy",
     "failure_reason": "needs_action",
     "initiating_failure_reason": "heartbeat_stale",
     "failure_count": 3,
     "recovery_policy": "recommend",
     "recovery_attempt": null,
     "requested_by": null,
     "summary": "Automatic recovery is paused after heartbeat_stale; stream is stopped and waiting for an explicit control-plane command."
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``event_type``
     - ``str``
     - Always ``stream_recovery``.
   * - ``stream_index``
     - ``int``
     - Index of the affected stream.
   * - ``checked_at``
     - ``float``
     - Time of this check in seconds since module import.
   * - ``port``
     - ``str | None``
     - Port identifier for the affected stream.
   * - ``action``
     - ``str``
     - What Watchdog did. See :ref:`action names <wd-action-names>`.
   * - ``status``
     - ``str``
     - * ``pending`` Recovery is still in progress.
       * ``failed`` This step failed. Watchdog may try again.
       * ``succeeded`` Real samples started arriving again.
       * ``needs_action`` Watchdog needs a command. A manual stop also gives this status.
   * - ``stream_health``
     - ``str``
     - * ``unknown`` Watchdog has not checked the stream yet.
       * ``healthy`` The worker is alive and data is fresh.
       * ``suspect`` Data may be late, the stream may be recovering, or someone stopped it.
       * ``unhealthy`` The worker stopped unexpectedly, data stayed stale, or someone needs to act.
   * - ``failure_reason``
     - ``str | None``
     - Current problem. See :ref:`failure reasons <wd-failures>`.
   * - ``initiating_failure_reason``
     - ``str | None``
     - First problem in this incident. See :ref:`failure reasons <wd-failures>`.
   * - ``failure_count``
     - ``int``
     - Failed checks reported at the time of this event.
   * - ``recovery_policy``
     - ``str``
     - * ``recommend`` Watchdog waits for a restart command. The event also uses this value if the check omitted its policy.
       * ``automate`` Watchdog tries to restart the stream.
   * - ``recovery_attempt``
     - ``dict | None``
     - Current attempt and limit. See :ref:`restart budget <wd-budget>`.
   * - ``requested_by``
     - ``str | None``
     - Operator or component named in the action detail, if available.
   * - ``summary``
     - ``str``
     - Explanation of the stream assessment for this event.

.. _wd-progress:

Recovery progress
~~~~~~~~~~~~~~~~~

``stream["recovery_progress"]`` is ``None`` until Watchdog starts tracking recovery.

.. code-block:: json

   {
     "stage": "awaiting_approval",
     "started_at": 1798000011.2,
     "ping_status": null,
     "verification": null,
     "last_error": null,
     "history": [
       {
         "stage": "detected",
         "at": 1798000011.2,
         "attempt": null
       },
       {
         "stage": "settling",
         "at": 1798000011.2,
         "attempt": null
       },
       {
         "stage": "stopping_stream",
         "at": 1798000013.2,
         "attempt": null
       },
       {
         "stage": "awaiting_approval",
         "at": 1798000013.3,
         "attempt": null
       }
     ]
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``stage``
     - ``str``
     - What Watchdog is doing now. See :ref:`recovery stages <wd-stages>`.
   * - ``started_at``
     - ``float``
     - Start of recovery tracking in Unix seconds.
   * - ``ping_status``
     - ``str | None``
     - ``skipped`` when Watchdog bypasses PING.
   * - ``verification``
     - ``str | None``
     - ``data`` when real samples confirm recovery.
   * - ``last_error``
     - ``str | None``
     - Most recent recorded recovery error, limited to 500 characters. Successful verification clears it.
   * - ``history``
     - ``list[dict]``
     - Up to 16 recent stage transitions in chronological order.

History entry
~~~~~~~~~~~~~

``recovery_progress["history"][i]``

.. code-block:: json

   {
     "stage": "stopping_stream",
     "at": 1798000013.2,
     "attempt": null
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``stage``
     - ``str``
     - The :ref:`stage <wd-stages>` Watchdog entered.
   * - ``at``
     - ``float``
     - Time of the transition in Unix seconds.
   * - ``attempt``
     - ``int | None``
     - Restart attempt active at that time, if any.

.. _wd-stages:

Recovery stages
~~~~~~~~~~~~~~~

``stage`` names the current step. The history uses the same names.

* ``detected`` means Watchdog noticed a problem.
* ``settling`` means Watchdog is waiting to see if the stream resumes.
* ``stopping_stream`` means Watchdog is stopping the worker.
* ``checking_presence`` means Watchdog is looking for the device.
* ``waiting_for_device`` means the device is absent.
* ``checking_port`` means Watchdog is testing access to the port.
* ``waiting_for_port`` means the device is present but the port is busy.
* ``restarting_stream`` means Watchdog is starting a replacement.
* ``waiting_for_data`` means Watchdog is waiting for a fresh sample.
* ``recovery_verified`` means the new worker delivered real data.
* ``streaming`` means data is flowing again.
* ``retrying`` means Watchdog can try another restart.
* ``check_failed`` means a stream check raised an error.
* ``presence_check_failed`` means Watchdog could not check whether the device was present.
* ``restart_failed`` means the latest restart failed.
* ``cleanup_failed`` means the old worker may still be running.
* ``port_access_timeout`` means the port stayed busy too long.
* ``awaiting_approval`` means an operator or application must decide what to do.
* ``attempts_exhausted`` means Watchdog used all automatic restart attempts.

.. _watchdog-device-output:

Standalone device
-----------------

``report["devices"][key]`` and ``on_device_result(key, device)`` use the same
dictionary. The key comes from ``port``, ``device_name`` or ``_name``, in that
order. The fallback is ``device-<object ID>``. A reconnect keeps the same key.

.. code-block:: json

   {
     "status": "reconnected",
     "checked_at": 9.2,
     "consecutive_failures": 0,
     "last_error": null
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``status``
     - ``str``
     - * ``starting`` The first check has not finished.
       * ``connected`` The device answered PING.
       * ``reconnected`` The old connection failed. The new one answered PING.
       * ``ping failed`` Both attempts failed. Watchdog will try again.
       * ``disconnected`` Failures reached the limit. Watchdog keeps trying.
       * ``suspect`` A check raised an error.
       * ``unknown`` The check returned no device state.
   * - ``checked_at``
     - ``float``
     - Optional. Poll time in seconds since module import.
   * - ``consecutive_failures``
     - ``int``
     - Optional. Polls in which both PING and reconnect failed. Success resets the count.
   * - ``last_error``
     - ``str | None``
     - Optional. Latest reconnect error, or ``None`` after success.
   * - ``error``
     - ``str``
     - Optional. Exception caught by the watcher. Appears with ``suspect`` instead of the normal poll fields.

Before the first poll, the only field is ``status``. The combined report treats
``connected`` and ``reconnected`` as healthy and ``disconnected`` as unhealthy.
All other device states count as suspect.

.. _watchdog-preflight-output:

Preflight
---------

``watchdog.preflight(require_ready=False)`` returns per-device results even
if verification fails. With the default ``require_ready=True``, a failed
check raises ``RuntimeError``. Preflight always raises ``RuntimeError`` if
workers already own the ports.

.. code-block:: json

   {
     "ok": false,
     "devices": {
       "COM4": {
         "ok": true,
         "attempts_used": 1,
         "reset": {
           "ok": true,
           "drained_packets": 2,
           "device_quiet": true
         }
       },
       "COM5": {
         "ok": false,
         "attempts_used": 0,
         "error": "open_port: busy"
       }
     }
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - ``True`` if every configured device passed verification.
   * - ``devices``
     - ``dict[str, dict]``
     - Maps each port string to a device result. A device without a port attribute uses its object ID as a string.

Device result
~~~~~~~~~~~~~

``result["devices"][port]``

.. code-block:: json

   {
     "ok": true,
     "attempts_used": 1,
     "reset": {
       "ok": true,
       "drained_packets": 2,
       "device_quiet": true
     }
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - Whether this device passed verification.
   * - ``attempts_used``
     - ``int``
     - Number of attempts. Failure to open a port can leave this at zero.
   * - ``reset``
     - ``dict``
     - Optional. Reset observations included after successful verification.
   * - ``error``
     - ``str``
     - Optional. Open or verification error on failure.

.. _wd-reset:

Reset details
~~~~~~~~~~~~~

``device["reset"]`` describes the reset before verification. A device can
answer a rate query after a failed reset. Setting a requested rate requires
a successful reset and a quiet device.

.. code-block:: json

   {
     "ok": true,
     "drained_packets": 2,
     "device_quiet": true
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - Whether the device completed the reset.
   * - ``drained_packets``
     - ``int``
     - Optional. Pending packets read during a successful reset.
   * - ``device_quiet``
     - ``bool``
     - Optional. Whether packets stopped arriving before the reset deadline.
   * - ``error``
     - ``str``
     - Optional. Reason the reset failed.

.. _watchdog-command-output:

Stream commands
---------------

``watchdog.stream_command(0, "restart_stream", requested_by="operator")``
targets stream zero. Only ``restart_stream`` acts on one stream.
``stop``, ``start`` and ``restart_session`` apply to the entire DataFlow.
An out-of-range restart index raises ``IndexError``.

.. code-block:: json

   {
     "ok": false,
     "stream_index": 0,
     "command": "restart_stream",
     "requested_by": "operator",
     "status": "busy",
     "busy": {
       "command": "auto_recovery",
       "requested_by": "watchdog",
       "started_at": 1798000013.2
     }
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - Whether the command completed successfully. Sample delivery requires a separate heartbeat check.
   * - ``command``
     - ``str | None``
     - * ``restart_stream`` Restart the selected stream.
       * ``restart_session`` Restart every stream, including healthy ones.
       * ``stop`` Stop all streams. Watchdog keeps monitoring.
       * ``start`` Start collection for the stopped DataFlow.
       * ``null`` No command name was supplied.
   * - ``requested_by``
     - ``str``
     - Operator or component that issued the command.
   * - ``stream_index``
     - ``int | None``
     - Target index for ``restart_stream``. A session restart validates the supplied index or zero. Session-wide start and stop return ``None``.
   * - ``status``
     - ``str``
     - * ``detached`` There is no DataFlow to control.
       * ``invalid_command`` Watchdog does not recognize this command.
       * ``missing_stream_index`` The restart request did not say which stream to restart.
       * ``busy`` Another operation holds the lock.
   * - ``error``
     - ``str``
     - Optional. Reason Watchdog rejected the request before execution.
   * - ``busy``
     - ``dict | None``
     - Optional. Information about the operation holding the lock.
   * - ``busy_stream_index``
     - ``int``
     - Optional. Index that blocked a session-wide request.
   * - ``result``
     - ``dict``
     - Optional. Outcome returned by the monitor when the command ran.

Lock holder
~~~~~~~~~~~

``response["busy"]`` can be ``None`` if the lock holder is unknown.

.. code-block:: json

   {
     "command": "auto_recovery",
     "requested_by": "watchdog",
     "started_at": 1798000013.2
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``command``
     - ``str``
     - The operation that holds the lock. See :ref:`lifecycle commands <wd-lifecycle-commands>`.
   * - ``requested_by``
     - ``str``
     - Component or operator that acquired the lock.
   * - ``started_at``
     - ``float``
     - Time of lock acquisition in Unix seconds.

.. _wd-command-result:

Command result
~~~~~~~~~~~~~~

``response["result"]`` contains the inner outcome. The example shows a successful
single-stream restart. A session restart can also return a live
``DataFlow`` object, which JSON cannot represent directly.

.. code-block:: json

   {
     "ok": true,
     "stream_index": 0,
     "worker_status": "alive",
     "worker_pid": 6152,
     "source_class": "Pod8206HR",
     "sink_classes": [
       "HealthSink"
     ],
     "reset_result": {
       "ok": true,
       "drained_packets": 2,
       "device_quiet": true,
       "stream_index": 0
     },
     "heartbeat_reset": {
       "ok": true,
       "stream_index": 0,
       "cleared_keys": [
         "stream0.last_data_time",
         "stream0.last_stream_timestamp",
         "stream0.data_flowing",
         "stream0.packet_count",
         "stream0.measured_sample_rate"
       ]
     },
     "dataflow_status": "running"
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - Whether the monitor completed the requested operation.
   * - ``dataflow_status``
     - ``str``
     - State of the whole DataFlow. See :ref:`DataFlow states <wd-flow-states>`.
   * - ``error``
     - ``str``
     - Optional. Description of the failure.
   * - ``status``
     - ``str``
     - * ``already_running`` All workers are already running.
       * ``partially_running`` Some workers are still running.
       * ``cleanup_required`` Watchdog must confirm the old workers stopped before starting again.
   * - ``stream_index``
     - ``int``
     - Optional. Index of the stream that Watchdog tried to restart.
   * - ``worker_status``
     - ``str``
     - Optional. Process state after a single-stream restart.
   * - ``worker_pid``
     - ``int | None``
     - Optional. Process ID to match against a later verbose report.
   * - ``source_class``
     - ``str``
     - Optional. Name of the source class for a restarted stream.
   * - ``sink_classes``
     - ``list[str]``
     - Optional. Names of the reconstructed sink classes.
   * - ``reset_result``
     - ``dict``
     - Optional. Device reset outcome for a single-stream restart.
   * - ``heartbeat_reset``
     - ``dict``
     - Optional. Result of clearing the previous worker's heartbeat.
   * - ``stream_statuses``
     - ``list[dict]``
     - Optional. Worker snapshots after a session-wide operation.
   * - ``stream_results``
     - ``list[dict]``
     - Optional. One stop outcome per stream for ``stop``.
   * - ``flowgraph``
     - ``DataFlow``
     - Optional. Live Python object returned after a successful session restart.

Restart reset
~~~~~~~~~~~~~

``result["reset_result"]`` uses the :ref:`reset details <wd-reset>` and
the fields below. If the address changes, Watchdog skips the old port
and resets the rebuilt source at its new address.

.. code-block:: json

   {
     "ok": true,
     "drained_packets": 2,
     "device_quiet": true,
     "stream_index": 0
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - Whether the reset succeeded or Watchdog safely skipped the old port.
   * - ``drained_packets``
     - ``int``
     - Optional. Number of packets Watchdog read while it waited for the device to stop sending data.
   * - ``device_quiet``
     - ``bool``
     - Optional. Whether the device stopped sending packets before the timeout.
   * - ``stream_index``
     - ``int``
     - Index of the stream under reset.
   * - ``skipped``
     - ``str``
     - Optional. ``port_changed`` means Watchdog skipped the old address.
   * - ``port``
     - ``str | None``
     - Optional. Address returned by the port resolver.

Heartbeat reset
~~~~~~~~~~~~~~~

``result["heartbeat_reset"]``

.. code-block:: json

   {
     "ok": true,
     "stream_index": 0,
     "cleared_keys": [
       "stream0.last_data_time",
       "stream0.last_stream_timestamp",
       "stream0.data_flowing",
       "stream0.packet_count",
       "stream0.measured_sample_rate"
     ]
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - Whether Watchdog cleared the previous heartbeat.
   * - ``stream_index``
     - ``int``
     - Index of the affected stream.
   * - ``cleared_keys``
     - ``list[str]``
     - Names of the entries removed from shared status.

Worker snapshot
~~~~~~~~~~~~~~~

``result["stream_statuses"][i]``

.. code-block:: json

   {
     "stream_index": 0,
     "source_class": "Pod8206HR",
     "sink_classes": [
       "HealthSink"
     ],
     "worker_status": "alive",
     "worker_pid": 6152,
     "worker_exitcode": null
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``stream_index``
     - ``int``
     - Position in the DataFlow.
   * - ``source_class``
     - ``str``
     - Name of the source class.
   * - ``sink_classes``
     - ``list[str]``
     - Names of attached sink classes.
   * - ``worker_status``
     - ``str``
     - * ``alive`` The process is running.
       * ``dead`` The process exited.
       * ``missing`` There is no process in this worker slot.
   * - ``worker_pid``
     - ``int | None``
     - Operating system process ID when a worker exists.
   * - ``worker_exitcode``
     - ``int | None``
     - Exit code if the worker has exited.

Stop outcome
~~~~~~~~~~~~

``result["stream_results"][i]`` describes one worker during a session stop.

.. code-block:: json

   {
     "ok": true,
     "stream_index": 0,
     "worker_status": "stopped",
     "forced_termination": false,
     "worker_exitcode": 0
   }

.. list-table::
   :class: wd-fields
   :header-rows: 1
   :widths: 28 20 52

   * - Field
     - Python type
     - Description
   * - ``ok``
     - ``bool``
     - Whether the monitor stopped the worker cleanly or confirmed it had already stopped.
   * - ``stream_index``
     - ``int``
     - Position of the worker in the DataFlow.
   * - ``worker_status``
     - ``str``
     - * ``stopped`` The worker exited cleanly.
       * ``missing`` The worker had already stopped and its slot is empty.
       * ``failed`` Watchdog could not confirm a clean stop.
   * - ``forced_termination``
     - ``bool``
     - Optional. Whether Watchdog forced the worker to exit after waiting too long.
   * - ``worker_exitcode``
     - ``int | None``
     - Optional. Exit code observed after the stop request.
   * - ``teardown_confirmed``
     - ``bool``
     - Optional. ``False`` if an exception prevented confirmation.
   * - ``error``
     - ``str``
     - Optional. Exception raised while stopping this worker.

.. _wd-lifecycle-commands:

Lifecycle commands
~~~~~~~~~~~~~~~~~~

The lock holder and lifecycle state can name an operator command or a
step that Watchdog started itself.

* ``start`` starts collection.
* ``stop`` stops all streams.
* ``restart_stream`` restarts one stream.
* ``restart_session`` restarts all streams.
* ``auto_recovery`` means Watchdog is handling a failed stream.
* ``recommend_recovery`` means Watchdog stopped the stream for an operator to review.
* ``auto_rearm`` means a new disconnect reset the automatic retry limit.
* ``auto_recovery_exhausted`` means Watchdog stopped trying to recover automatically.
* ``heartbeat_age_exceeded`` means the disconnect lasted too long.
* ``null`` means no command has set the lifecycle state yet.

.. _wd-flow-states:

DataFlow states
~~~~~~~~~~~~~~~

``dataflow_status`` describes worker processes. A running process can
still have a stale heartbeat.

* ``detached`` means the monitor has no DataFlow.
* ``attached`` means the monitor has a DataFlow to watch.
* ``not_started`` means there are no stream entries to check.
* ``starting`` means collection is starting.
* ``running`` means every worker is running.
* ``degraded`` means only some workers are running.
* ``failed`` means no worker is running.
* ``stopping`` means the monitor is stopping collection.
* ``stopped`` means collection stopped cleanly.
* ``restarting`` means a restart is in progress.
* ``start_failed`` means collection could not start.
* ``stop_failed`` means at least one worker did not stop cleanly or the stop request failed.
* ``restart_failed`` means the restart failed.
