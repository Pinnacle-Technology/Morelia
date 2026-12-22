Morelia Watchdog
================

Watchdog checks whether a stream is running and whether new samples
are arriving. A device can stop sending data while its worker keeps running.

* The **worker** is the process that collects data from the device.
* The **heartbeat** tells you how recently the worker received data.

Watchdog has two recovery modes for failed streams.

* ``recommend`` (default) stops the stream and waits for you to restart it.
* ``automate`` stops the stream and tries to restart it as soon as the
  device port is available.

For the exact fields returned by preflight, callbacks and commands, see
:doc:`watchdog_outputs`.

.. toctree::
   :hidden:

   watchdog_outputs

Quick start on Windows
----------------------

Try a simulated 8401HR for ten seconds. You don't need a device or a
server. The example prints the stream status without saving a recording.

1. Use Python 3.10 or newer. Open the Morelia source folder in PowerShell.
   You should see ``pyproject.toml``, ``examples``, and ``tests`` in that folder.
   The simulator comes with the source code. If you installed Morelia
   from PyPI, see :doc:`getting_started` to get the source files.
2. Install Morelia and run the example.

   .. code-block:: powershell

      python -m pip install -e ".[tests]"
      python -m examples.watch_stream

   During startup, you may see ``None`` or ``heartbeat=missing``. Once samples
   arrive, look for this line.

   .. code-block:: text

      worker=alive  heartbeat=fresh  action=none

3. Run the example again. This time, the worker stops after three seconds.

   .. code-block:: powershell

      python -m examples.watch_stream --stop-early

   Watchdog continues checking for the rest of the ten seconds.

   .. code-block:: text

      worker=dead  heartbeat=fresh  action=needs_action
      worker=missing  heartbeat=stale  action=needs_action

   The last sample can still be recent when the worker stops. As it ages,
   the heartbeat changes to ``stale``. The action ``needs_action`` means
   Watchdog is waiting for a restart command. The example exits on its own.

Monitor a hardware stream
-------------------------

This example monitors one 8206HR until you press Ctrl+C. Change ``COM4`` and
``preamp_gain`` to match your device. Save the script as ``watch_pod.py``
and run ``python watch_pod.py``. Keep the ``if __name__ == "__main__"``
line so Windows starts collection only once.

.. code-block:: python

   from Morelia.Devices import Pod8206HR
   from Morelia.Stream.data_flow import DataFlow
   from Morelia.Watchdog.watchdog import Watchdog


   def show(report):
       stream = report["streams"][0]
       print(stream["worker_status"], stream["heartbeat"], stream["action"])


   def main():
       pod = Pod8206HR("COM4", preamp_gain=10)
       flowgraph = DataFlow([(pod, [])])
       watchdog = Watchdog(flowgraph=flowgraph, first_packet_timeout_sec=10)
       try:
           watchdog.preflight()
           flowgraph.collect()
           watchdog.run(stream_interval=1, report_interval_sec=1, on_result=show)
       except KeyboardInterrupt:
           pass
       finally:
           watchdog.close()


   if __name__ == "__main__":
       main()

``DataFlow`` pairs the device with a list of destinations for its data.
The empty list ``[]`` means this example monitors the stream without
writing a file. See :ref:`watchdog-csv-recovery` to save samples to CSV.

Create Watchdog before calling ``collect()``. The ``preflight()`` check
verifies that the device responds before collection starts. During
collection, ``run()`` calls ``show`` with the latest report.

Use ``stop()`` to end monitoring while collection continues. Use
``close()`` to stop both, as shown above.

Read the health signals
-----------------------

A worker can be ``alive`` with a ``stale`` heartbeat. Check the connection
if the heartbeat stays stale. Morelia can fill gaps in a recording with
missing samples. These entries don't refresh the heartbeat or count
toward the measured sample rate.

To see the measured rate, define this function alongside ``show()`` and
add ``on_stream_result=show_rate`` to ``watchdog.run(...)``. Watchdog
passes this function a detailed report for each stream.

.. code-block:: python

   def show_rate(index, stream):
       heartbeat = stream["signals"]["heartbeat"]
       if heartbeat["status"] == "fresh":
           print(index, heartbeat["measured_sample_rate"])

The rate is ``None`` until the first five-second measurement finishes.
A fresh heartbeat means data arrived recently. It doesn't tell you
whether the device reached the requested sample rate.

Recover a stream
----------------

With the default policy, ``recommend``, reconnecting the device alone
won't restart a stopped stream. If you see ``needs_action`` in the script
above, press Ctrl+C and check the connection. If you record to CSV, choose
a new filename before running the script again.

In an application with a restart button, call this code once when the
user clicks it. Stream number zero selects the first stream.

.. code-block:: python

   result = watchdog.stream_command(
       stream_index=0, command="restart_stream", requested_by="operator"
   )
   if not result["ok"]:
       print(result)

Check the next reports for ``alive`` and ``fresh`` to confirm that data
has resumed.

To let Watchdog restart the stream automatically, add
``recovery_policy="automate"`` to the ``Watchdog(...)`` call. Watchdog
waits for the port to become available, restarts the stream, and reports
``connection_restored`` when new samples arrive.

.. _watchdog-csv-recovery:

CSV files after a restart
-------------------------

To save samples in the hardware example, replace the ``flowgraph = DataFlow(...)``
line in ``main()`` with the following code. **Choose a new path for each
recording.** Opening an existing file for a new recording erases its contents.

.. code-block:: python

   from Morelia.Stream.sink import CSVSink

   sink = CSVSink(file_path="recording.csv", pod=pod)
   flowgraph = DataFlow([(pod, [sink])])

When Watchdog rebuilds the built-in ``CSVSink``, it keeps the original file
and opens a new file in the same folder. This applies to automatic recovery,
``restart_stream`` and ``restart_session``.

.. list-table::
   :header-rows: 1

   * - What happens
     - Where samples go
   * - Collection starts.
     - ``recording.csv``
   * - The same worker resumes after a brief disconnect.
     - The current file stays open.
   * - Watchdog replaces the worker.
     - ``recording-recovery-001.csv`` if that name is free.
   * - Watchdog replaces the worker again.
     - ``recording-recovery-002.csv`` if that name is free.

The worker uses the first unused number starting at ``001``. Each file has
its own header. Keep the original and all segments from that recording.
Check the timestamps for gaps across files.

.. note::

   A ``stop`` command followed by ``start`` reuses the configured sinks.
   If the sink still points to the original file with ``recovery_segment=False``,
   opening it again clears that file.

If you supply a ``reconstruction_hook`` or a ``CSVSink`` subclass, you control
the output path. To use numbered files in a hook, return a replacement sink
with ``recovery_segment=True`` and the original base path.

Monitoring settings
-------------------

Pass these options to ``Watchdog(...)``.

.. list-table::
   :header-rows: 1

   * - Option
     - Default
     - Meaning
   * - ``first_packet_timeout_sec``
     - Same as ``max_heartbeat_age_sec``
     - Time allowed for the first packet. Native D2XX connections get at least 30 seconds.
   * - ``max_heartbeat_age_sec``
     - 2 seconds
     - A heartbeat older than this is stale.
   * - ``failure_threshold``
     - 3
     - Consecutive stale checks before recovery. A dead worker can trigger recovery immediately.
   * - ``max_auto_restart_attempts``
     - 3
     - Failed automatic restarts before Watchdog reports ``needs_action``.

In ``run()``, ``stream_interval`` sets how often Watchdog checks the stream.
``report_interval_sec`` sets how often it calls ``on_result`` with a report.
Both default to 30 seconds. The example sets both to one second.

Monitor a standalone device
---------------------------

For a device outside ``DataFlow``, Watchdog sends a PING to check whether
the device responds. It tries to reconnect if the PING fails. This check
doesn't measure sample delivery.

To try it with the same 8206HR, replace everything in ``main()`` after
the ``pod = Pod8206HR(...)`` line with this block.

.. code-block:: python

   watchdog = Watchdog(devices=[pod])
   try:
       watchdog.preflight()
       watchdog.run(device_interval=2, on_device_result=print)
   except KeyboardInterrupt:
       pass
   finally:
       watchdog.close()
       pod.cleanup()

Your application owns the original device. If Watchdog reconnects, the
watcher releases its replacement when polling ends.

Troubleshooting
---------------

* **Python can't find the simulator.** Run ``python -m examples.watch_stream``
  from the folder containing both ``examples`` and ``tests``.
* **Preflight fails.** Check the port name and close any other program
  using the device.
* **The worker starts but the heartbeat stays missing.** Check the device
  connection. If the device needs more time to start, increase
  ``first_packet_timeout_sec``.
* **The port stays busy after a failure.** Stop the session and confirm
  the previous worker has exited before starting another.
