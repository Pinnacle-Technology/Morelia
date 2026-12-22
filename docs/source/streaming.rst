###########################################
Streaming From Data Acquisition Systems 🤠
###########################################

.. TODO: You cant use commands when streaming, you have to stop streaming.

.. contents:: 

Acquisition timing and missing samples
======================================

See :doc:`watchdog` to check whether a worker is alive, distinguish real
samples from gap markers, and recover a stalled stream.

See :doc:`8401hr_hardware` for a ten-minute recording with live plotting,
including the counter summary and checks on the closed PVFS file.

For 8206-HR, 8401HR, 8401HS and 8274D, Morelia decodes packet sequence counters and
inserts synthetic NaN samples before the next real packet when a recoverable
gap is detected. All channels in the lost packet are unknown, including
EXT and TTL channels. A missing HR or HS packet represents one sample per channel.
A missing standard three-channel 8274D EEG packet represents 40 samples
per channel.

.. warning::

   For HR/M2 transmitters connected through an 8274D, timing assumes 40
   samples per channel even when a four-channel packet contains 30. This
   can distort timestamps. A recoverable gap can also interrupt streaming
   because the HR/M2 layout expects a channel list that the synthetic
   packet lacks.

* 8206-HR, 8401HR and 8401HS first probe 200 counter transitions and require at least
  95 percent to advance by one. They then use their 8-bit counters with at most
  64 missing packets backfilled. The probe does not retrospectively fill gaps.
  If it fails, streaming preserves received samples at the assigned rate, with
  no gap insertion, duplicate suppression or adaptive rate estimation. One
  warning includes counter and raw-frame examples for diagnosis. Three
  consecutive implausible jumps after a successful probe disable the counter
  for the rest of that subscription as well.
* 8274D uses a 16-bit counter, with at most 20 missing packets backfilled.

Counter wraparound is supported. Confirmed duplicate packets are suppressed.
Larger jumps, backward jumps and long interruptions cause a logged timing
resynchronization rather than speculative NaN insertion. A short counter cannot
uniquely distinguish every reset or multiple wrap. State starts fresh for each
streaming subscription. Counter timing uses the high-resolution monotonic
``time.perf_counter_ns()`` clock. At 20,000 sps the 8401HR counter wraps every
12.8 ms. A processing pause this long can trigger a resynchronization even if
the driver buffered every packet.

For a verified counter, a consecutive step after a pause shorter than six
seconds is logged at debug level as a likely buffered delay. This includes
wraparound from 255 to 0. A counter gap still raises a warning. If the pause
could cover a whole counter cycle, the exact loss is unknown and no samples
are inserted. Unverified counters, stalled counters and pauses of six seconds
or more retain warnings. Repeated messages are limited to one per category
per stream every five seconds. An info-level summary at the end of the stream
counts events even when their individual messages were suppressed.

Source timestamps are integer Unix-epoch nanoseconds identifying the first
sample in a packet. The first packet anchors calendar time; subsequent elapsed
time uses a monotonic clock. For batches, the anchor subtracts the duration of
the preceding samples in the batch. Unknown transport latency remains in the
absolute-time estimate. The configured rate initializes timing. Three-second
measurement windows count both received and recovered missing positions; the
sample period moves ten percent toward the measured period, limited to two
percent change per update. The shared 8274D expansion uses the packet's
``sample_period_ns`` for consistent batch boundaries and within-batch spacing.

Legacy 8206 is a separate case: it has no acquisition packet counter. Morelia
uses its assigned sample rate and received batch lengths, without counter-based
NaN insertion or adaptive rate estimation.

Sinks own their missing-data representation. EDF substitutes zeros and limits
missing-value annotations to one per ten seconds. InfluxDB and QuestDB omit the
numeric field and write ``missing=true``. Other sinks receive NaNs. EDF and PVFS
still use their configured sample frequency: inserted positions preserve small
recovered gaps, but they do not reproduce source clock corrections or large
resynchronization discontinuities.

PvfsSink sets the experiment and channel start times from the first sample it
receives. For averaged output this is the timestamp of the first completed
average. The file creation time is used only when the recording is empty.
When calling ``flush()`` directly, supply a Unix timestamp in nanoseconds.

With ``use_writer_process=True``, PvfsSink transfers up to 256 samples per
channel in each message. The writer combines these into one-second blocks.
The queue holds up to 1,024 batches. If it fills, recording fails explicitly.
On shutdown the producer sends any remaining samples followed by the expected
count. The writer checks the count, flushes the final block and closes the file
before reporting success. ``DataFlow.collect_for_seconds()`` raises on worker
failure. For nonblocking collection, check ``DataFlow.worker_exitcodes`` after
``stop_collection()``.

Read timeouts use a short polling interval for stop responsiveness. During an
established stream, a waiting-for-data warning is emitted only after two seconds
without a complete data packet, once per sustained stall. A counter-detected
missing sample is handled independently and does not itself generate a read
timeout warning.

======================
The 1000-Foot View 👀
======================

Streaming in Morelia takes the form of defining and executing data-flow graphs. Each data-flow
graph (in Morelia) consists of three parts:

* A collection of data **sources**.
* A collection of data **sinks**.
* A **mapping** that defines the flow of data between sources and sinks.

Let's expand on each of those concepts.

A **data source** (or more simply *source*) is anything that supplies :doc:`POD data packets </Morelia.packet.data>`. For almost all use-cases, this will be a
data acquisition device such as an 8206HR, 8401HR, 8401HS or 8274D.

A **data sink** (oftentimes just called a *sink*), is a place to you want to send data. Some examples of this are EDF files, PVFS files, or even
a time-series database like InfluxDB.

We then relate sources to sinks via a one-to-many mapping with following constraint: A source can map to many sinks, but a sink can only map
to exactly **one** source. In more mathematical terms, it is an *injective* mapping.

To shed some more light on this, let us view an example data-flow graph.

.. image:: _static/dataflow_example.png

This data flow graph streams data to both EDF files and InfluxDB. As you can see, each data source maps to one or more sinks, but each sink maps to only one source.
We will use this diagram as a running example as we move into the next section. 

================================
Defining a Streaming Workflow 📐 
================================
Now, with the concepts out of the way it's time to get our hands dirty in the code. Throughout this section, we will use the diagram at the
end of the previous section as an example as we walk through how to setup a data-flow graph.

.. note:: 
   If you are on Windows, you will need to wrap all of your code within the code below:

.. code-block:: python

   if __name__ == "__main__":
      '''
      All code should be placed here, besides imports
      '''

This is due to the usage of multiprocessing within the library, which needs to be held within this ``if`` statement in Windows, by how the OS spawns its processes.

All streaming functionality is handled through the 
``Morelia.Stream`` subpackage. When streaming, the first step is to set up a data source. Great news, if you followed our :doc:`Hitchhiker's Guide to
Morelia </getting_started>`, then you already know how to do this. Any acquisition device can function as data source, so go ahead and wire up
any devices you want in the API. As an example, let's connect to three 8206HR devices,

.. code-block:: python
    
   # Import the proper class.
   from Morelia.Devices import Pod8206HR

   # Connect to an 8206HR devices on on /dev/ttyUSB0-2 and set the preamplifer gain to 10.
   pod_1 = Pod8206HR('/dev/ttyUSB0', 10)
   pod_2 = Pod8206HR('/dev/ttyUSB1', 10)
   pod_3 = Pod8206HR('/dev/ttyUSB2', 10)


On an 8206HR, call ``prepare_sample_rate(1000)`` before creating sinks to
request 1,000 sps and verify the rate with ``GET SAMPLE RATE``. A mismatch
produces a warning and the reported rate is used for timing and recording.
An invalid reply or timeout stops setup. Call ``prepare_sample_rate()``
without an argument to verify the existing rate. The ``max_sample_rate``
property gives the upper limit.

.. code-block:: python
    
   # Import the proper class.
   from Morelia.Devices import Pod8206HR

   # Connect to an 8206HR devices on on /dev/ttyUSB0-2 and set the preamplifer gain to 10.
   pod_1 = Pod8206HR('/dev/ttyUSB0', 10)
   pod_2 = Pod8206HR('/dev/ttyUSB1', 10)
   pod_3 = Pod8206HR('/dev/ttyUSB2', 10)

   actual_rate = pod_2.prepare_sample_rate(1000)
   print(f"Recording pod_2 at {actual_rate} sps")

However, if we tried to set the sample rate of ``pod_2`` to be 5000 Hz
(2000 Hz is the maximum allowable sample rate for an 8206HR),
this would raise a ``ValueError``.

The next step is to initialize our data sinks, which can be imported from the
``Morelia.Stream.sink`` subpackage. Currently, Morelia supports the following as
destinations to send data to:

=========== ======
Destination Class
=========== ======
CSV File    ``CSVSink`` 
EDF File    ``EDFSink``
InfluxDB    ``InfluxSink``
QuestDB     ``QuestSink``
PVFS File   ``PvfsSink``
Live plot   ``PlotSink``
=========== ======

For CSV recordings, choose a new file path for each session. The built-in
``CSVSink`` opens a :ref:`numbered segment <watchdog-csv-recovery>` when
Watchdog rebuilds the stream.

Depending on the sink, different parameters
are passed in the constructors of those objects. For specific and extensive documentation, 
on the specific parameters of each sink, please see the documentation of :doc:`Morelia.Stream.sink </Morelia.Stream.sink>`
, we will not cover it here for the sake of brevity.

Continuing along with our example, let us build our sinks.

.. code-block:: python
    
   # Import the proper class.
   from Morelia.Devices import Pod8206HR
   from Morelia.Stream.sink import EDFSink, InfluxSink

   # Connect to an 8206HR devices on on /dev/ttyUSB0-2 and set the preamplifer gain to 10.
   pod_1 = Pod8206HR('/dev/ttyUSB0', 10)
   pod_2 = Pod8206HR('/dev/ttyUSB1', 10)
   pod_3 = Pod8206HR('/dev/ttyUSB2', 10)
    
   pod_2.prepare_sample_rate(1000)

   # Create EDF sinks.
   edf_dump_1 = EDFSink('dump_1.edf', pod_1)
   edf_dump_2 = EDFSink('dump_2.edf', pod_2)

   # Create InfluxDB Sinks.
   influx_sink_1 = InfluxSink(pod=pod_2, url='http://localhost:8086', api_token='admin-token', org='default-org', bucket='influx_dump', measurement='default-measurement')
   influx_sink_2 = InfluxSink(pod=pod_3, url='http://localhost:8086', api_token='admin-token', org='default-org', bucket='influx_dump', measurement='default-measurement')

Finally, it's time to link them together with the mapping. We can do this using the 
``DataFlow`` object from ``Morelia.Stream.data_flow``. In its constructor, the ``DataFlow``
object takes a single parameter, a list of tuples where each tuple contains an
acquisition device as the first element, and a list of sinks that said device maps
to as its second element. Instead of the headache of trying to parse that awful
sentence, let's see what it looks like in our example.

.. code-block:: python
    
   # Import the proper class.
   from Morelia.Devices import Pod8206HR
   from Morelia.Stream.sink import EDFSink, InfluxSink
   from Morelia.Stream.data_flow import DataFlow

   # Connect to an 8206HR devices on on /dev/ttyUSB0-2 and set the preamplifer gain to 10.
   pod_1 = Pod8206HR('/dev/ttyUSB0', 10)
   pod_2 = Pod8206HR('/dev/ttyUSB1', 10)
   pod_3 = Pod8206HR('/dev/ttyUSB2', 10)
    
   pod_2.prepare_sample_rate(1000)

   # Create EDF sinks.
   edf_dump_1 = EDFSink('dump_1.edf', pod_1)
   edf_dump_2 = EDFSink('dump_2.edf', pod_2)

   # Create InfluxDB Sinks.
   influx_sink_1 = InfluxSink(pod=pod_2, url='http://localhost:8086', api_token='admin-token', org='default-org', bucket='influx_dump', measurement='default-measurement')
   influx_sink_2 = InfluxSink(pod=pod_3, url='http://localhost:8086', api_token='admin-token', org='default-org', bucket='influx_dump', measurement='default-measurement')

   # List that defines how sources map to sinks. 
   mapping = [ (pod_1, [edf_dump_1]),
               (pod_2, [edf_dump_2, influx_sink_1]),
               (pod_3, [influx_sink_2])]

   flowgraph = DataFlow(mapping)

And presto, you are all ready to stream! In the next section, we will carry our example
over and loop at how to start collecting data now that everything is in place.

.. important:: Streaming to InfluxDB takes a lot of storage! By default we have set the time limit of data points to 2 days, so that collection does not crash your computer. These storage limits can be changed, which is further explained in the :ref:`influx-label` section.

=====================
Let the Data Flow! 🌊
=====================

This section will use the example from last section, so if you are just jumping in
here, be sure to reference that first.

Once we've created our flow graph, we can start streaming! We can either stream data
for a specific time interval, or whenever we tell it to stop.

---------------------
Temporal Streaming ⏳
---------------------
The first way to stream is for a particular duration of time, using ``DataFlow``'s ``collect_for_seconds`` method. This method takes one parameter, how many seconds to collect for,
and **blocks until collection has finished**. When run, this will execute the data-flow graph defined by ``DataFlow``, streaming data from sources to sinks. As a short example,
to collect for 5 minutes using our example from earlier.

.. code-block:: python

   flowgraph.collect_for_seconds(5*60)


---------------------
Infinite Streaming 🌌
---------------------
The other way to stream is for an undefined amount of time. To begin streaming, use ``DataFlow``'s ``collect`` method. This method takes no parameters and is **non-blocking**.
When you are ready to stop streaming, use the ``stop_collecting`` method. This behavior is also supported through context managers, where you can use a ``with`` statement to automatically start
and stop streaming. For example,

.. code-block:: python

   with flowgraph:

        while True:

          if flag:

            break

          # do other things if flag is not set...

can be used to stream until the ``flag`` variable is set to true at some other point in the code, and will automatically stop streaming once the ``with`` statement is left.


=========================
Making Your Own Sinks 📦
=========================
If you are an advanced power user, you may want to try your hand at making your own sink.
to create a custom sink, your class must be a subclass of ``SinkInterface`` and implement the interface.

.. TODO: sections for making your own sinks.
.. TODO: Seperate page for "workflow examples", like influx has.
.. TODO: note on influx that sits not good for long-term storage.
