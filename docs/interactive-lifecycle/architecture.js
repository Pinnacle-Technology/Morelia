(() => {
  const app = 'vue-dashboard/backend/app/';
  const src = (path, line) => [app + path, line];
  const core = (path, line) => ['src/Morelia/' + path, line];
  const n = (id, kind, name, description, sources, children = [], extra = {}) => ({id, kind, name, description, sources, children, ...extra});
  const cls = (id, name, description, sources, children = [], extra = {}) => n(id, 'class', name, description, sources, children, extra);
  const fn = (id, name, description, sources, extra = {}) => n(id, 'function', name, description, sources, [], extra);
  const thread = (id, name, description, sources, children, subtitle = '') => n(id, 'thread', name, description, sources, children, {subtitle});
  const process = (id, name, color, description, sources, children, subtitle) => n(id, 'process', name, description, sources, children, {color, subtitle});
  function nodes(phase) {
    const start = phase === 'startup';
    const stop = phase === 'shutdown';
    const source = cls('pod', 'Pod8206HR / Pod8401HR', 'The dashboard uses managed POD subclasses. The acquisition worker reconstructs its own device object from configuration and opens the device connection.', [src('discovery/managed_pods.py', 21), src('runtime_child/acknowledged_dataflow.py', 257)], [], {methods: ['open_port()', 'read_pod_packet_streaming()', 'check_write_queue()', 'close_port()'], note: 'The parent also constructs device objects during preflight. These are separate instances from the worker device object. The class name alone does not identify an instance.'});
    const csv = cls('csv', 'ManagedCsvSink', stop ? 'Checkpoints remaining CSV data, closes the managed file, and releases its database context during worker cleanup.' : 'Formats samples and writes the CSV recording inside this acquisition worker. After a checkpoint succeeds, it reports the confirmed sample time bounds.', [src('output/managed_csv_sink.py', 35), src('output/managed_csv_sink.py', 229)], [
      cls('csv-file', 'ManagedOutputFile', 'Owns the CSV file operations and tracks saved byte and row positions in the database.', [src('output/managed_file.py', 1)], [], {methods: ['write_buffered()', 'checkpoint()', 'close()']}),
      fn('csv-ack', 'acknowledge_recording()', 'Sends the first and last recorded sample times through the callback bound by the acquisition wrapper. These are recording-progress reports, not an acknowledgement for every individual packet.', [src('output/recording_bounds.py', 40)])
    ], {methods: ['open()', 'flush(timestamp, packet)', 'close()'], note: 'This illustrated CSV path writes on the acquisition thread. A sink configured with observe_on_scheduler may execute its flush calls on scheduler threads.'});
    const pvfs = cls('pvfs', 'ManagedPvfsSink', stop ? 'Sends a close barrier to its writer process, checks its receipts, and verifies writer ownership was released.' : 'Queues normalized frames to a dedicated PVFS writer process. The sink adapter lives here; the native writer lives in the separate pink process box.', [src('output/managed_pvfs_sink.py', 163), src('output/managed_pvfs_sink.py', 870), src('runtime_child/sink_factory.py', 478)], [], {methods: ['flush()', '_start_writer_process()', '_send_barrier()', 'close()'], note: 'Dashboard sink construction sets use_writer_process=True. This writer process is present only when a PVFS sink is configured.'});
    const reporter = cls('reporter', 'ShutdownReporter', 'Sends structured cleanup progress from the worker to the watchdog process through a shutdown queue. The parent also checks process exit and descendant release.', [src('runtime_child/acknowledged_dataflow.py', 45)], [
      cls('source-proxy', '_SourceLifecycleProxy', 'Observes the stop event and reports when the source port has closed.', [src('runtime_child/acknowledged_dataflow.py', 104)]),
      cls('sentinel', '_LifecycleSentinel', 'Reports that sink finalization has started and that all sink contexts closed successfully.', [src('runtime_child/acknowledged_dataflow.py', 137)])
    ], {methods: ['emit()', 'failed()'], note: 'A worker announcing that it is exiting is not proof that it has exited. The parent verifies exit separately.'});
    const workerWrapper = fn('worker-entry', 'acknowledged_get_data_wrapper()', 'Runs in the acquisition worker main thread. Reconstructs the source and sinks, binds recording and shutdown callbacks, and calls the acquisition loop.', [src('runtime_child/acknowledged_dataflow.py', 214)], {note: 'This function is the multiprocessing.Process entry target. AcknowledgedDataFlow itself remains in the watchdog process.'});
    workerWrapper.children = [source,
      fn('acquire-loop', 'get_data()', 'Reads device samples and delivers them to configured sinks. Uses Morelia.Stream.source.get_data for generic streams and runtime_child.pvfs_acquisition.get_data when a managed PVFS sink is present.', [core('Stream/source.py', 578), src('runtime_child/acknowledged_dataflow.py', 300), src('runtime_child/pvfs_acquisition.py', 1)], {note: 'On the PVFS path, device reads and queued device commands share the worker main thread. On the generic path, a separate background_writer thread handles device commands.'}), csv, pvfs, reporter];
    const worker = process('worker', 'Acquisition worker [stream i]', 'worker', 'One multiprocessing.Process per configured device stream. A single AcknowledgedDataFlow can manage several of these workers. Each worker reconstructs its own source and sinks.', [src('runtime_child/acknowledged_dataflow.py', 571)], [
      thread('worker-main', 'Main thread', stop ? 'Observes cancellation, stops acquisition, exits the sink contexts, and emits cleanup reports before exiting.' : 'Constructs the device and sinks, then runs the synchronous acquisition loop.', [src('runtime_child/acknowledged_dataflow.py', 214)], [workerWrapper]),
      thread('worker-command', 'Device command thread · role', 'Calls pod.check_write_queue() on the generic, non-PVFS acquisition path. This thread sends device commands; it does not write recording files.', [core('Stream/source.py', 618)], [fn('command-loop', 'background_writer()', 'Drains queued commands for the POD while the main acquisition loop reads samples.', [core('Stream/source.py', 618)])], 'Generic path only · runtime-assigned name'),
      thread('worker-relay', 'PVFS receipt relay · role', 'Reads writer receipts, validates their order and identity, and relays recording progress. This thread remains in the acquisition worker process.', [src('output/managed_pvfs_sink.py', 882)], [fn('relay-fn', 'ManagedPvfsSink._relay_recording()', 'Receives writer-ready, written, barrier, and terminal receipts from the PVFS writer process.', [src('output/managed_pvfs_sink.py', 890)])], 'PVFS path only · runtime-assigned name'),
      thread('worker-scheduler', 'Sink scheduler threads · role', 'Optional execution contexts for sinks that request observe_on scheduling. This also applies to non-PVFS sinks in the custom PVFS acquisition path.', [core('Stream/source.py', 282)], [fn('scheduler-fn', '_SinkDispatch.send_batch()', 'Invokes sink.flush on the selected scheduler context. Subscription setup runs on the worker main thread.', [core('Stream/source.py', 227)])], 'Conditional · configured scheduled sinks')
    ], start ? 'Recreates source + sinks; begins sampling' : stop ? 'Stops source; closes sinks; exits with evidence' : 'Reads samples and dispatches them to sinks');
    const flow = cls('flow', 'AcknowledgedDataFlow', 'A DataFlow subclass in the watchdog process. It creates and tracks one acquisition worker for each device stream, along with stop events, reporting queues, and shutdown history.', [src('runtime_child/acknowledged_dataflow.py', 433)], [
      cls('base-flow', 'DataFlow', 'The base class inherited by AcknowledgedDataFlow. This node represents inheritance, not a second flow object or another process.', [core('Stream/data_flow.py', 26)]),
      fn('make-worker', 'make_worker()', 'Builds multiprocessing.Process arguments from source and sink configuration. Passes recording and shutdown queues into the worker.', [src('runtime_child/acknowledged_dataflow.py', 531)]),
      fn('collect', '_start_collecting()', 'Creates all stream workers and starts them. Each configured source and sink group becomes one worker.', [src('runtime_child/acknowledged_dataflow.py', 571)]),
      fn('stop-events', 'publish_shutdown_deadline()', 'Shares an absolute shutdown deadline with workers and sink writers. Stop events let acquisition loops observe cancellation.', [src('runtime_child/acknowledged_dataflow.py', 615)])
    ], {note: 'Inherits from Morelia.Stream.data_flow.DataFlow. This is a class relationship, not a child process. One flow object manages multiple workers.'});
    const monitor = cls('monitor', 'AcknowledgedDataFlowMonitor', 'Extends DataFlowMonitor with acknowledged worker shutdown. It coordinates stop and restart using the workers and queues tracked by AcknowledgedDataFlow.', [src('runtime_child/acknowledged_monitor.py', 19)], [
      cls('base-monitor', 'DataFlowMonitor', 'The base monitor class. The dashboard inherits its stream status and lifecycle operations and overrides worker cleanup handling.', [core('Watchdog/dataflowMonitor.py', 14)], [], {note:'This is an inheritance reference, not a separate monitor instance.'}),
      fn('coordinate', '_coordinate_worker_shutdown()', 'Combines worker reports with join and exit checks. Missing reports, incomplete cleanup, and forced termination remain visible in the result.', [src('runtime_child/acknowledged_dataflow.py', 371), core('shutdown.py', 383)])
    ], {methods: ['stop_dataflow()', '_stop_worker()', '_restart_one_stream_reserved()'], note: 'The same monitor instance is used by Watchdog and during runtime teardown. Its placement here shows execution during this phase, not exclusive object ownership by a thread.'});
    const watchdogClass = cls('watchdog-class', 'Watchdog', 'Runs preflight and monitors stream health through its dataflow monitor. Starts per-stream watcher threads and exposes reports to MoreliaRuntime.', [core('Watchdog/watchdog.py', 80)], stop ? [] : [monitor], {methods: ['preflight()', 'run()', 'stop()'], note: 'This is the reusable Morelia Watchdog class, configured with AcknowledgedDataFlowMonitor by the dashboard.'});
    const runtime = cls('runtime', 'MoreliaRuntime', start ? 'Builds managed PODs, sinks, AcknowledgedDataFlow, and Watchdog. Calls collect(), starts reporting, and waits for evidence that every stream has begun producing packets.' : stop ? 'Cancels acquisition, joins health-monitoring threads, coordinates worker shutdown, closes runtime resources, and retains teardown evidence.' : 'Owns the acquisition stack and receives health and recording events from its other threads.', [src('runtime_child/morelia.py', 273), src('runtime_child/morelia.py', start ? 447 : stop ? 539 : 835)], [flow, ...(stop ? [monitor, watchdogClass] : start ? [watchdogClass] : [])], {methods: start ? ['preflight()', '_build_stack()', 'start()'] : stop ? ['request_cancel()', 'stop()', 'close()'] : ['_run_watchdog()', '_recording_loop()'], note: 'This object is shared across several threads in the watchdog process. It does not itself run inside an acquisition worker.'});
    const watchdogMain = cls('watchdog-process-class', 'WatchdogProcess', stop ? 'Serializes shutdown, calls runtime.stop() and close(), then persists runtime.stop_finished with separate cleanup and output-integrity evidence.' : 'Owns MoreliaRuntime, durable lifecycle reporting, and recording-duration state.', [src('watchdog_process/process.py', 149), src('watchdog_process/process.py', 483)], [runtime], {methods: ['request_stop()', 'shutdown()'], note: 'The class WatchdogProcess lives inside the OS watchdog process. The object and the process are different things.'});
    const watchdogThreads = [thread('watchdog-main', 'Main thread', start ? 'Calls MoreliaRuntime.preflight() and start() before printing READY to the parent.' : stop ? 'Leaves the polling loop and calls WatchdogProcess.shutdown().' : 'Waits for shutdown while other threads handle health, control, and recording events.', [src('watchdog_process/__main__.py', 254)], [watchdogMain])];
    if (!start && !stop) watchdogThreads.push(thread('health-thread', 'morelia-runtime-{dataflow_id}', 'Runs the Watchdog report loop and checks stream startup and health evidence.', [src('runtime_child/morelia.py', 459), src('runtime_child/morelia.py', 1283)], [watchdogClass]));
    else watchdogThreads.push(thread('health-thread', 'morelia-runtime-{dataflow_id}', stop ? 'The runtime stops and joins this report thread before completing teardown.' : 'Starts after collect() and checks first-packet evidence while main-thread startup waits.', [src('runtime_child/morelia.py', 459)], [fn('watchdog-loop', 'MoreliaRuntime._run_watchdog()', 'Calls Watchdog.run() and converts its reports into runtime health evidence.', [src('runtime_child/morelia.py', 1258)])]));
    watchdogThreads.push(
      thread('watcher-thread', 'stream-watcher-{index}', 'One StreamWatcher thread per stream handles stream health checks and recovery orchestration. These threads share the Watchdog dataflow monitor.', [core('Watchdog/watchdog.py', 688)], [cls('watcher-class', 'StreamWatcher', 'A threading.Thread subclass that works with the shared monitor for one stream.', [core('Watchdog/watchdog.py', 688)])]),
      thread('recording-thread', 'sink-recording', 'Consumes the recording queue. Handles first-data arrival separately from sink-confirmed sample bounds.', [src('runtime_child/morelia.py', 386), src('runtime_child/morelia.py', 920)], [fn('recording-loop', 'MoreliaRuntime._recording_loop()', 'Reads worker recording events and forwards them into session timing and recording evidence.', [src('runtime_child/morelia.py', 386)])]),
      thread('deadline-thread', 'recording-deadline', 'Started only when duration_seconds is configured; tracks the receipt-time deadline.', [src('watchdog_process/process.py', 193)], [fn('deadline-loop', 'WatchdogProcess._deadline_loop()', 'Requests duration_ended stop when the configured deadline expires.', [src('watchdog_process/process.py', 289)])]),
      thread('watchdog-listener', 'watchdog-control', 'Serves the watchdog control HTTP endpoint. ThreadingHTTPServer dispatches requests to handler threads.', [src('watchdog_process/control.py', 321)], [cls('control-server', 'WatchdogControlServer', 'Owns the local authenticated watchdog control endpoint.', [src('watchdog_process/control.py', 289)])]),
      thread('watchdog-request', 'HTTP request thread · role', 'Handles control requests. A stop request calls request_stop(), which immediately cancels acquisition, then signals the main loop to perform shutdown.', [src('watchdog_process/control.py', 276)], [fn('request-stop', 'WatchdogProcess.request_stop()', 'Sets runtime cancellation before serializing the stop intent. The main thread performs the full shutdown.', [src('watchdog_process/process.py', 300)])], 'Per request · server-assigned name')
    );
    const watchdog = process('watchdog', 'Watchdog process', 'watchdog', 'A separate child process containing WatchdogProcess, MoreliaRuntime, AcknowledgedDataFlow, and health monitoring. It owns the acquisition workers.', [src('watchdog_process/__main__.py', 164)], watchdogThreads, start ? 'Builds acquisition; verifies first packets' : stop ? 'Cancels, joins, and confirms cleanup' : 'Supervises streams and collects recording evidence');
    const driver = cls('driver', 'WatchdogProcessDriver', start ? 'Launches the watchdog child during the readiness barrier. The child starts acquisition before the runtime host announces readiness.' : stop ? 'Requests graceful watchdog shutdown, waits for exit, and uses forced termination only when the bounded wait fails.' : 'Maintains watchdog identity and supervises the child process.', [src('runtime_host/watchdog_process_driver.py', 83), src('runtime_host/watchdog_process_driver.py', stop ? 799 : 193)], [], {methods: start ? ['preflight()', 'ensure_preflight_ready()', 'start()'] : stop ? ['stop()', '_terminate_watchdog_process()'] : ['_ensure_supervision_started()'], note: 'On normal fresh startup, the later start command does not create a second set of workers. The readiness barrier has already launched the child.'});
    const hostThreads = [thread('host-main', 'Main thread', 'Constructs the runtime host, driver, and lifecycle gate. On fresh startup it completes watchdog readiness before starting the HTTP server.', [src('runtime_host/__main__.py', 47), src('runtime_host/__main__.py', 243)], start ? [driver] : [fn('host-entry', 'runtime_host.__main__.main()', 'Owns host initialization and shutdown of the control server.', [src('runtime_host/__main__.py', 243)])]),
      thread('host-listener', 'HTTP listener · role', 'Runs serve_forever(). The server starts separate threads to handle individual requests.', [src('runtime_host/server.py', 491)], [cls('host-server', 'DataflowRuntimeHost', 'Provides a local HTTP command endpoint and stores runtime reports.', [src('runtime_host/server.py', 263)])], 'Runtime-assigned name'),
      thread('host-request', 'HTTP request thread · role', 'Accepts a command through LifecycleSafetyGate, responds with an acknowledgement, and schedules driver work on a command thread.', [src('runtime_host/server.py', 145)], [cls('gate', 'LifecycleSafetyGate', 'Validates command identity and lifecycle rules. Stop can bypass an in-flight startup or recovery scope lock.', [src('runtime_host/lifecycle.py', 95)], [], {methods: ['accept()'], note: 'HTTP acceptance is not proof that recording started or shutdown completed.'})], 'Per request · server-assigned name'),
      thread('host-command', stop ? 'runtime-command-stop' : start ? 'runtime-command-start' : 'runtime-command-{command}', 'Executes accepted driver work asynchronously. The driver instance is shared with host initialization and supervision.', [src('runtime_host/server.py', 364)], start ? [fn('driver-start', 'WatchdogProcessDriver.start()', 'Ensures supervision is active and updates the driver phase after child readiness.', [src('runtime_host/watchdog_process_driver.py', 201)])] : [driver], start || stop ? '' : 'On demand'),
      thread('host-supervision', 'watchdog-supervisor-{runtime_id}', 'Supervises the child watchdog process and its status. It operates on the same WatchdogProcessDriver instance.', [src('runtime_host/watchdog_process_driver.py', 387)], [fn('supervise', 'WatchdogProcessDriver._supervise_watchdog_process()', 'Waits for child exits and performs bounded local recovery.', [src('runtime_host/watchdog_process_driver.py', 395)])])];
    const host = process('host', 'Runtime host process', 'host', 'A per-dataflow process that exposes control commands and supervises the watchdog child. Device sample writing happens downstream.', [src('runtime_host/server.py', 263)], hostThreads, start ? 'Launches watchdog; exposes the command endpoint' : stop ? 'Requests watchdog stop; waits for exit' : 'Maintains control and watchdog supervision');
    const supervisor = cls('supervisor', 'HostSupervisor', start ? 'Spawns the per-dataflow runtime host, waits for readiness, and dispatches the start envelope.' : stop ? 'Dispatches stop, collects terminal evidence, and reaps the runtime host. It cannot treat the HTTP acknowledgement as final shutdown proof.' : 'Tracks runtime hosts and routes lifecycle commands from the API.', [src('control/supervisor.py', 148), src('control/supervisor.py', stop ? 645 : 279)], [cls('sender', 'ControlPlaneCommandSender', 'Sends an authenticated CommandEnvelope to the runtime host endpoint.', [src('watchdog/adapters.py', 177)])], {methods: ['spawn()', 'dispatch()', 'stop()']});
    const service = fn('session-service', stop ? 'sessions.stop_managed()' : start ? 'sessions.create_run() → start_managed()' : 'event_ingest service functions', stop ? 'Persists STOPPING and the stop operation, invokes the supervisor, and applies verified shutdown results.' : start ? 'Creates the Session, resolves the Manifest, claims devices, and calls the supervisor.' : 'Persists runtime health, recording, and lifecycle evidence received through the backend API.', [src(stop || start ? 'services/sessions.py' : 'services/event_ingest.py', stop ? 1334 : start ? 370 : 1)]);
    service.children = start || stop ? [supervisor] : [];
    if(start)service.children.push(
      cls('session-model','Session','Stores the run configuration, lifecycle status, and runtime identities.',[src('models/session.py',7)],[
        cls('experiment-model','Experiment','Groups sessions. It does not own a runtime or launch acquisition.',[src('models/experiment.py',7)])
      ]),
      cls('manifest-model','Manifest','Resolved runtime configuration passed to the host and watchdog processes.',[src('runtime_host/manifest.py',340)],[
        cls('device-flow-model','DeviceFlow','Defines one device stream and its configured sinks.',[src('runtime_host/manifest.py',168)],[
          cls('sink-config-model','SinkConfig','Defines the selected sink type and its settings.',[src('runtime_host/manifest.py',77)])
        ])
      ])
    );
    const api = process('api', 'Backend API process', 'api', 'The Flask serving process also holds HostSupervisor. The diagram begins at the backend API; the browser UI is the external trigger.', [src('cli/lifecycle.py', 154)], [
      thread('api-main', 'Main thread', 'Starts the Flask app and owns the daemon lifecycle. Production server arrangements can change the serving thread model.', [src('cli/lifecycle.py', 154)], [fn('daemon', 'run_daemon()', 'Builds the app and calls app.run() with the reloader disabled.', [src('cli/lifecycle.py', 154)])]),
      thread('api-request', 'Flask request thread · role', start ? 'Handles POST /api/v1/session-runs for an immediate run.' : stop ? 'Handles POST /api/v1/sessions/<id>/commands/stop.' : 'Receives runtime event reports and serves session status to the UI.', [src(start ? 'api/session_runs.py' : 'api/sessions.py', start ? 20 : stop ? 205 : 112)], [service], 'Server-managed name; deployment dependent')
    ], start ? 'Creates the session and launches its runtime host' : stop ? 'Requests stop and records the final outcome' : 'Stores reports and serves session status');
    const writer = process('writer', 'PVFS writer process [sink j]', 'writer', 'A separate process launched by ManagedPvfsSink inside an acquisition worker. It owns native PVFS writing and returns ordered persistence receipts.', [src('output/managed_pvfs_sink.py', 870)], [
      thread('writer-main', 'Main thread', stop ? 'Consumes the close barrier, flushes and closes the native writer, and sends terminal receipts.' : 'Consumes frame commands and writes them through the native PVFS stack.', [src('output/managed_pvfs_sink.py', 78)], [fn('writer-entry', '_pvfs_writer_target()', 'Validates ordered frame and barrier commands, calls the native writer helpers, and returns ready, written, flushed, and closed receipts.', [src('output/managed_pvfs_sink.py', 78)], {note: 'The acquisition worker waits for these receipts and verifies this process has released its resources.'}), cls('native-pvfs', 'PvfsSink', 'The Morelia PVFS sink used by the native writer helper. Its native writer belongs to this child process.', [core('Stream/sink/pvfs_sink.py', 144), src('output/managed_pvfs_sink.py', 78)])])
    ], 'Conditional · one per configured PVFS sink');
    return [api, host, watchdog, worker, writer];
  }
  window.lifecyclePhases = {
    startup: {
      title: 'Startup · turn configuration into running workers',
      summary: 'The API launches a runtime host. Its watchdog child builds the acquisition stack and verifies first packets before host readiness.',
      note: 'Scope: an immediate dashboard run with a fresh runtime host. Scheduled dispatch and adoption of an existing watchdog are separate paths.',
      processes: nodes('startup'),
      connections: []
    },
    acquisition: {
      title: 'Acquisition · samples out, acknowledgements back',
      summary: 'Worker threads read device samples and call sinks. CSV writes locally; PVFS sends frames to a separate writer. Reports return to the watchdog.',
      note: 'CSV and PVFS are shown as supported paths, not as a requirement to configure both. Generic device-command and PVFS receipt-relay threads are conditional.',
      processes: nodes('acquisition'),
      connections: []
    },
    shutdown: {
      title: 'Shutdown · request, release, verify',
      summary: 'Cancellation reaches all workers. Sinks finalize, processes exit, and the parent verifies the evidence before treating cleanup as complete.',
      note: 'Scope: graceful user-requested stop. A timeout can trigger forced termination. Resource release and clean output integrity remain separate results.',
      processes: nodes('shutdown'),
      connections: []
    }
  };
})();

(() => {
  const app = (path, line) => ['vue-dashboard/backend/app/' + path, line];
  const core = (path, line) => ['src/Morelia/' + path, line];
  const std = line => ['docs/interactive-lifecycle/evidence/python314/managers.py', line];
  const generic = 'Generic acquisition path, without a managed PVFS sink.';
  const pvfs = 'A managed PVFS sink is configured.';
  const scheduled = 'This sink requests observe_on scheduling. The PVFS path also schedules other configured sinks through _subscribe_sink; the managed PVFS adapter stays inline.';
  const shared = 'Execution context of the same shared object; not another instance or ownership by this thread.';
  for (const [key, phase] of Object.entries(window.lifecyclePhases)) {
    const start = key === 'startup', stop = key === 'shutdown', nodes = new Map(), threads = new Map(), edges = [];
    const index = n => { nodes.set(n.id, n); (n.children || []).forEach(index); };
    phase.processes.forEach(index);
    phase.processes.forEach(p => p.children.forEach(t => {
      threads.set(t.id, t);
      const flat = [];
      const visit = n => { const children = n.children || []; n.children = []; flat.push(n); children.forEach(visit); };
      t.children.forEach(visit); t.children = flat;
    }));
    const edge = (from, to, label, kind, source, description = '', condition = '') => {
      if (!nodes.has(from) || !nodes.has(to)) throw new Error(`${key}: absent endpoint ${from} → ${to}`);
      edges.push({id: `${key}-e${edges.length + 1}`, from, to, label, kind, sources: Array.isArray(source[0]) ? source : [source], description, condition});
    };
    const add = (threadId, id, kind, name, description, source, extra = {}) => {
      if (nodes.has(id)) throw new Error(`Duplicate lifecycle node ${id}`);
      const n = {id, kind, name, description, sources: [source], children: [], ...extra};
      nodes.set(id, n); threads.get(threadId).children.push(n); return n;
    };
    const fn = (threadId, id, name, description, source, extra) => add(threadId, id, 'function', name, description, source, extra);
    const cls = (threadId, id, name, description, source, extra) => add(threadId, id, 'class', name, description, source, extra);
    const resource = (threadId, id, name, description, source, extra) => add(threadId, id, 'resource', name, description, source, extra);
    const remove = id => { nodes.delete(id); threads.forEach(t => { t.children = t.children.filter(n => n.id !== id); }); };
    const method = (threadId, parentId, id, name, description, source) => {
      const n = fn(threadId, id, name, description, source);
      const t = threads.get(threadId); t.children = t.children.filter(c => c.id !== id); nodes.get(parentId).children.push(n);
      edge(parentId, id, 'defines operation', 'ownership', source, 'Class/member relationship; not execution order or a separate instance.'); return n;
    };
    const alias = (threadId, original, id, name, source) => cls(threadId, id, name, shared, source, {instance: original});
    for (const id of ['runtime', 'watchdog-process-class', 'flow', 'monitor', 'watchdog-class', 'driver', 'pvfs']) nodes.get(id).instance = id;
    if (!stop) ['reporter', 'source-proxy', 'sentinel', 'coordinate', 'stop-events'].forEach(remove);
    if (!start) ['make-worker', 'collect'].forEach(remove);
    nodes.get('deadline-thread').condition = 'duration_seconds is configured.';
    nodes.get('deadline-thread').description = 'The Thread object is allocated, but it is started only for a configured duration.';
    nodes.get('deadline-loop').description = 'Requests duration_ended stop when the receipt-time deadline expires. It runs only when duration_seconds is configured.';
    nodes.get('worker-command').condition = generic;
    nodes.get('worker-relay').condition = pvfs;
    nodes.get('worker-scheduler').condition = scheduled;
    nodes.get('worker-scheduler').description = 'Optional sink callback threads on either acquisition path. The custom PVFS path can schedule non-PVFS sinks; its managed PVFS adapter remains inline.';
    nodes.get('worker-command').description = 'Generic-path daemon sends device commands in an unbounded loop. It has no cooperative stop check and ends with its worker process; it is not explicitly joined.';
    nodes.get('writer').condition = pvfs;
    nodes.get('scheduler-fn').name = '_SinkDispatch.send_batch()';
    nodes.get('scheduler-fn').description = 'The scheduled subscriber invokes sink.flush here. _subscribe_sink and _scheduler_for execute during worker-main setup, not on this thread.';
    nodes.get('scheduler-fn').sources = [core('Stream/source.py', 227)];
    nodes.get('supervise').name = 'WatchdogProcessDriver._supervise_watchdog_process()';
    nodes.get('supervise').description = 'Actual supervision-thread target; waits for child exits and performs bounded local recovery.';
    nodes.get('supervise').sources = [app('runtime_host/watchdog_process_driver.py', 395)];
    nodes.get('worker-entry').sources = [app('runtime_child/acknowledged_dataflow.py', 211)];
    nodes.get('acquire-loop').name = 'source.get_data() / pvfs_acquisition.get_data()';
    nodes.get('session-service').name = start ? 'sessions.start_managed()' : stop ? 'sessions.stop_managed()' : 'event_ingest.ingest_watchdog_report()';
    nodes.get('session-service').sources = [app(start || stop ? 'services/sessions.py' : 'services/event_ingest.py', start ? 679 : stop ? 1334 : 222)];

    const ingestThread = {id: 'api-events', kind: 'thread', name: 'Telemetry HTTP request · role', description: 'Separate HTTP request from the request that initiated Start or Stop.', sources: [app('api/events_ingest.py', 38)], children: []};
    nodes.get('api').children.push(ingestThread); threads.set(ingestThread.id, ingestThread); nodes.set(ingestThread.id, ingestThread);
    fn('api-events', 'ingest-route', 'events_ingest._ingest_direct()', 'Receives direct watchdog envelopes at POST /api/v1/internal/events.', app('api/events_ingest.py', 58));
    fn('api-events', 'ingest-service', 'event_ingest.ingest_watchdog_report()', 'Validates producer identity, persists reports and projects lifecycle evidence.', app('services/event_ingest.py', 222));
    fn('api-events', 'reconcile', 'sessions.reconcile_terminal_run()', 'Reconciles persisted terminal evidence; accepting HTTP alone is not proof of clean shutdown.', app('services/sessions.py', 1220));
    if (!start && !stop) {
      nodes.get('api').children = nodes.get('api').children.filter(t => t.id !== 'api-request');
      remove('session-service'); threads.delete('api-request'); nodes.delete('api-request');
    }
    if (start || stop) {
      fn('api-request', 'api-handler', start ? 'create_session_run()' : 'stop command route', 'Lifecycle HTTP entrypoint.', app(start ? 'api/session_runs.py' : 'api/sessions.py', start ? 20 : 205));
      phase.externals = [{id: 'trigger', kind: 'function', name: start ? 'StartRunDialog · user clicks Start' : 'Session UI · user clicks Stop', description: 'Browser action outside backend process boundaries.', sources: [start ? ['vue-dashboard/frontend/src/components/StartRunDialog.vue', 775] : ['vue-dashboard/frontend/src/session-api.js', 1]], children: []}];
      nodes.set('trigger', phase.externals[0]);
      edge('trigger', 'api-handler', start ? 'POST /api/v1/session-runs' : 'POST session commands/stop', 'lifecycle', nodes.get('api-handler').sources[0]);
    }
    if (start) {
      fn('api-request', 'create-run', 'sessions.create_run()', 'Creates a Session, then starts an immediate run.', app('services/sessions.py', 370));
      method('api-request', 'supervisor', 'host-spawn', 'HostSupervisor.spawn()', 'Writes manifest, launches host and reads readiness handshake.', app('control/supervisor.py', 279));
      method('api-request', 'supervisor', 'host-dispatch', 'HostSupervisor.dispatch()', 'Dispatches start after host spawn/readiness returns.', app('control/supervisor.py', 629));
    } else if (stop) {
      method('api-request', 'supervisor', 'host-stop', 'HostSupervisor.stop()', 'Dispatches stop, collects evidence and reaps runtime host.', app('control/supervisor.py', 645));
      fn('api-request', 'apply-stop', 'sessions.apply_shutdown_result()', 'Validates and ingests the supervisor shutdown result independently of direct telemetry.', app('services/sessions.py', 956));
      fn('api-request', 'apply-stop-ingest', 'event_ingest.ingest_watchdog_report() · stop-request context', 'Synchronous service call from apply_shutdown_result on this lifecycle request thread; no HTTP hop to telemetry request thread.', app('services/sessions.py', 1002));
      fn('api-request', 'apply-stop-reconcile', 'sessions.reconcile_terminal_run() · stop-request context', 'Terminal reconciliation executes within the same initiating request when invoked by direct service ingestion.', app('services/event_ingest.py', 304));
    }
    if (!nodes.has('host-entry')) fn('host-main', 'host-entry', 'runtime_host.__main__.main()', 'Loads Manifest and constructs driver, gate and server before readiness.', app('runtime_host/__main__.py', 206));
    fn('host-listener', 'host-listen', 'HTTPServer.serve_forever()', 'Actual HTTP listener-thread target; requests execute on separate handler threads.', app('runtime_host/server.py', 493));
    fn('host-request', 'host-handler', 'command HTTP handler', 'Calls gate.accept, then executor, then sends HTTP 202.', app('runtime_host/server.py', 147));
    method('host-request', 'gate', 'gate-accept', 'LifecycleSafetyGate.accept()', 'Returns validated envelope and deferred work; does not start command threads.', app('runtime_host/lifecycle.py', 116));
    fn('host-request', 'host-execute', 'DataflowRuntimeHost._execute_command()', 'Creates runtime-command-{command} to run accepted work.', app('runtime_host/server.py', 333));
    fn('host-request', 'host-ack', 'HTTP 202 acknowledgement', 'Acceptance only. Driver failure afterward is reflected in status and logs.', app('runtime_host/server.py', 169));
    if (start) {
      fn('host-main', 'host-prepare', '_prepare_driver_for_host_start()', 'Completes watchdog readiness before starting host HTTP.', app('runtime_host/__main__.py', 47));
      method('host-main', 'driver', 'driver-ready', 'ensure_preflight_ready()', 'Launches child during readiness and ensures supervision.', app('runtime_host/watchdog_process_driver.py', 193));
      method('host-main', 'driver', 'driver-spawn', '_spawn_watchdog_process()', 'Starts watchdog and reads its READY handshake.', app('runtime_host/watchdog_process_driver.py', 626));
      method('host-main', 'driver', 'supervision-start', '_ensure_supervision_started()', 'Creates the supervision thread in this caller context.', app('runtime_host/watchdog_process_driver.py', 380));
      fn('host-command', 'command-supervision-start', 'WatchdogProcessDriver._ensure_supervision_started() · command context', 'Same driver method called synchronously by start; returns if supervision is already alive.', app('runtime_host/watchdog_process_driver.py', 380), {instance: 'driver'});
      fn('host-main', 'host-ready', 'print(PORT); print(READY)', 'Advertises endpoint only after child readiness and listener startup.', app('runtime_host/__main__.py', 293));
    } else if (stop) {
      method('host-command', 'driver', 'driver-stop', 'WatchdogProcessDriver.stop()', 'Calls bounded watchdog shutdown.', app('runtime_host/watchdog_process_driver.py', 216));
      method('host-command', 'driver', 'terminate-child', '_terminate_watchdog_process()', 'Authenticates stop, waits for exit and reads terminal evidence; may force terminate on timeout.', app('runtime_host/watchdog_process_driver.py', 799));
    }

    fn('watchdog-main', 'watchdog-entry', 'watchdog_process.__main__.main()', 'Preflights, starts acquisition, emits READY, then polls for stop and runs shutdown.', app('watchdog_process/__main__.py', 164));
    resource('watchdog-main', 'recording-queue', 'recording_queue', 'Shared multiprocessing queue created here; consumed by sink-recording. Resources are not executable thread-owned operations.', app('runtime_child/morelia.py', 915));
    resource('watchdog-main', 'cancel-state', 'per-worker stop events + deadlines', 'Shared cancellation/deadline resources. One event for each stream.', app('runtime_child/acknowledged_dataflow.py', 587));
    cls('watchdog-main', 'manager-client', 'SyncManager · parent handle', 'Manager controller and dictionary proxy stay here; server process owns real dictionary.', core('Watchdog/dataflowMonitor.py', 134));
    cls('watchdog-main', 'outbox', 'WatchdogOutbox', 'Shared SQLite outbox, not a dedicated writer thread.', app('watchdog_process/outbox.py', 80), {instance: 'watchdog.outbox'});
    if (start) {
      method('watchdog-main', 'runtime', 'build-stack', 'MoreliaRuntime._build_stack()', 'Constructs parent PODs/sinks, flow, recording queue and Watchdog.', app('runtime_child/morelia.py', 835));
      method('watchdog-main', 'runtime', 'runtime-preflight', 'MoreliaRuntime.preflight()', 'Builds stack and preflights hardware before worker acquisition.', app('runtime_child/morelia.py', 436));
      method('watchdog-main', 'runtime', 'runtime-start', 'MoreliaRuntime.start()', 'Collects streams, starts report thread, then waits for startup proof.', app('runtime_child/morelia.py', 447));
      fn('watchdog-main', 'startup-wait', '_startup_event.wait()', 'Requires every worker alive with fresh heartbeat and packets. Timed runs also require first arrival.', app('runtime_child/morelia.py', 472));
      cls('watchdog-main', 'parent-pod', 'Managed POD · parent instance', 'Preflight/configuration instance, distinct from the worker POD. Parent port closes before worker starts.', app('runtime_child/morelia.py', 875));
      fn('watchdog-main', 'sink-factory', 'build_sinks()', 'Builds configured parent sinks; worker receives their reconstruction configs.', app('runtime_child/morelia.py', 890));
      method('watchdog-main', 'monitor', 'monitor-attach', 'DataFlowMonitor.attach()', 'Attaches flow and injects health sinks before collect.', core('Watchdog/dataflowMonitor.py', 78));
      method('watchdog-main', 'monitor', 'inject-health', '_inject_health_sinks()', 'Starts Manager, creates dict proxy, adds HealthSink to each stream.', core('Watchdog/dataflowMonitor.py', 126));
      cls('watchdog-main', 'parent-health', 'HealthSink · parent template', 'Injected into network; worker reconstructs it as ArrivalHealthSink.', core('Watchdog/dataflowMonitor.py', 139));
      fn('watchdog-main', 'collect-public', 'DataFlow.collect()', 'Inherited public method dispatches to acknowledged _start_collecting.', core('Stream/data_flow.py', 95));
      fn('watchdog-main', 'watchdog-ready', 'print(READY:control_port)', 'Emitted after verified startup returns.', app('watchdog_process/__main__.py', 276));
    }
    if (!nodes.has('watchdog-loop')) fn('health-thread', 'watchdog-loop', 'MoreliaRuntime._run_watchdog()', 'Health-report thread entrypoint.', app('runtime_child/morelia.py', 1258));
    alias('health-thread', 'runtime', 'health-runtime', 'MoreliaRuntime · report context', app('runtime_child/morelia.py', 1258));
    method('health-thread', 'health-runtime', 'health-report', '_emit_from_watchdog_report()', 'Converts reports and drains source/sink error events before emitting runtime telemetry.', app('runtime_child/morelia.py', 1291));
    if (start) method('health-thread', 'health-runtime', 'observe-startup', '_observe_startup()', 'Requires all stream workers alive, heartbeats fresh and packet_count > 0 before releasing startup.', app('runtime_child/morelia.py', 1327));
    fn('health-thread', 'watchdog-run', 'Watchdog.run()', 'Starts stream watchers and aggregates their reports on this thread.', core('Watchdog/watchdog.py', 453), {instance: 'watchdog-class'});
    fn('health-thread', 'on-report', 'WatchdogProcess._on_report()', 'Synchronous callback on report thread: enqueue then flush.', app('watchdog_process/process.py', 381), {instance: 'watchdog-process-class'});
    fn('health-thread', 'health-flush', 'WatchdogProcess.flush()', 'Delivers pending outbox rows in order.', app('watchdog_process/process.py', 424), {instance: 'watchdog-process-class'});
    cls('health-thread', 'telemetry', 'TelemetryClient', 'Posts directly to internal-events API.', app('watchdog_process/telemetry_client.py', 65), {instance: 'watchdog.telemetry'});
    alias('watcher-thread', 'monitor', 'watcher-monitor', 'AcknowledgedDataFlowMonitor · watcher context', app('runtime_child/acknowledged_monitor.py', 19));
    method('watcher-thread', 'watcher-monitor', 'read-health', 'get_stream_heartbeat()', 'Reads server-owned heartbeat through dict proxy.', core('Watchdog/dataflowMonitor.py', 218));
    fn('watcher-thread', 'publish-health', 'Watchdog._publish_stream()', 'Shared callback stores watcher result for report thread.', core('Watchdog/watchdog.py', 634), {instance: 'watchdog-class'});
    fn('recording-thread', 'handle-recording', 'MoreliaRuntime._handle_recording_event()', 'Separates first_data from saved bounds and PVFS progress/gaps.', app('runtime_child/morelia.py', 402), {instance: 'runtime'});
    fn('recording-thread', 'first-data', 'WatchdogProcess.first_data_received()', 'Establishes start/deadline once using receipt time, independently of persistence.', app('watchdog_process/process.py', 255), {instance: 'watchdog-process-class'});
    fn('recording-thread', 'recorded-bounds', 'WatchdogProcess.recording_acknowledged()', 'Merges saved first/last sample times per source and sink.', app('watchdog_process/process.py', 274), {instance: 'watchdog-process-class'});
    fn('recording-thread', 'recording-persist', 'WatchdogProcess._persist_event()', 'Enqueues lifecycle evidence only; does not flush HTTP in this callback.', app('watchdog_process/process.py', 324), {instance: 'watchdog-process-class'});
    resource('recording-thread', 'timing-state', 'shared timing / deadline state', 'Shared controller state written by first arrival and read by optional timer.', app('watchdog_process/process.py', 255));
    fn('deadline-thread', 'deadline-stop', 'WatchdogProcess.request_stop() · timer context', 'Same shared method called when optional duration expires.', app('watchdog_process/process.py', 294), {instance: 'watchdog-process-class'});
    fn('watchdog-request', 'control-handler', 'control stop handler', 'Authenticates stop, calls request_stop and returns acceptance.', app('watchdog_process/control.py', 276));
    fn('watchdog-request', 'request-cancel', 'MoreliaRuntime.request_cancel()', 'Publishes deadline and sets all worker events before contending with lifecycle locks.', app('runtime_child/morelia.py', 369), {instance: 'runtime'});

    cls('worker-main', 'arrival', 'ArrivalHealthSink', 'Worker-local replacement of injected HealthSink; observes arrival before potentially slow recording sinks.', app('runtime_child/acknowledged_dataflow.py', 29));
    method('worker-main', 'arrival', 'arrival-flush', 'ArrivalHealthSink.flush()', 'Updates health then sends one first_data event for first nonempty packet.', app('runtime_child/acknowledged_dataflow.py', 35));
    cls('worker-main', 'health-base', 'HealthSink', 'Inheritance reference; not a second worker sink.', core('Watchdog/healthSink.py', 12));
    method('worker-main', 'health-base', 'health-write', 'HealthSink.flush()', 'Writes packet count, freshness, sample rate and port through dict proxy.', core('Watchdog/healthSink.py', 51));
    method('worker-main', 'csv', 'csv-flush', 'ManagedCsvSink.flush()', 'Inline CSV example; serializes samples and checkpoints when due.', app('output/managed_csv_sink.py', 200));
    method('worker-main', 'csv', 'csv-checkpoint', '_checkpoint()', 'Checkpoint succeeds before recording bounds are acknowledged.', app('output/managed_csv_sink.py', 229));
    method('worker-main', 'pvfs', 'pvfs-start', '_start_writer_process()', 'Starts the native writer child, then starts a recording relay when a callback is configured.', app('output/managed_pvfs_sink.py', 612));
    method('worker-main', 'pvfs', 'pvfs-flush', 'ManagedPvfsSink.flush()', 'Normalizes samples and queues them for the writer process.', app('output/managed_pvfs_sink.py', 481));
    resource('worker-main', 'pvfs-commands', 'PVFS sample queue', 'Adapter produces sample values and timestamps; writer consumes them.', app('output/managed_pvfs_sink.py', 613));
    fn('worker-main', 'subscribe-sink', '_subscribe_sink() / _scheduler_for()', 'Worker-main setup selects inline versus scheduled callbacks. The custom PVFS path also uses this helper for other sinks.', core('Stream/source.py', 270));
    cls('worker-scheduler', 'scheduled-sink', 'Configured sink · scheduler context', 'Same sink object whose observe_on callback executes here; default inline sink path stays in main.', core('Stream/source.py', 270), {condition: scheduled});
    nodes.get('pod').instance = 'worker.pod';
    alias('worker-command', 'worker.pod', 'command-pod', 'Managed POD · command context', core('Stream/source.py', 618));
    resource('writer-main', 'pvfs-receipts', 'PVFS recording queue', 'Sample bounds emitted after synchronous native flush; consumed by the recording relay.', app('output/managed_pvfs_sink.py', 163));
    nodes.get('worker-relay').name = 'PVFS recording relay · role';
    nodes.get('worker-relay').description = 'Delivers writer recording events to the bound callback on an acquisition-worker thread.';
    nodes.get('worker-relay').condition = 'PVFS writer process with a recording callback configured.';
    nodes.get('worker-relay').sources = [app('output/managed_pvfs_sink.py', 638)];
    nodes.get('relay-fn').description = 'Reads sample-bound events and invokes the recording callback; a None sentinel ends the loop.';
    nodes.get('relay-fn').sources = [app('output/managed_pvfs_sink.py', 642)];
    nodes.get('writer-main').description = 'Consumes queued samples. On stop, drains samples, flushes native data, then closes the container.';
    nodes.get('writer-main').sources = [app('output/managed_pvfs_sink.py', 78)];
    nodes.get('writer-entry').description = 'Owns native I/O, batches sample writes and sends recording bounds after synchronous flush. On stop, drains, flushes and closes.';
    nodes.get('writer-entry').note = 'The parent joins this process and checks separate shutdown evidence. Recording bounds are distinct from cleanup evidence.';
    nodes.get('writer').description = 'A separate process launched by ManagedPvfsSink inside an acquisition worker. Owns native PVFS I/O; emits recording bounds and separate shutdown evidence.';
    nodes.get('writer').sources = [app('output/managed_pvfs_sink.py', 612)];
    nodes.get('pvfs').description = stop ? 'Signals writer stop, joins the child, checks cleanup evidence, then joins recording delivery and finalizes segment metadata.' : 'Worker adapter that queues samples to a native writer child and relays confirmed recording bounds.';
    nodes.get('pvfs').methods = ['flush()', '_start_writer_process()', '_relay_recording()', 'close()'];
    nodes.get('pvfs').sources = [app('output/managed_pvfs_sink.py', 226), app('output/managed_pvfs_sink.py', 612)];
    phase.note = phase.note.replace('PVFS receipt-relay', 'PVFS recording-relay');
    nodes.get('native-pvfs').name = 'PvfsDataFile / indexed data files';
    nodes.get('native-pvfs').description = 'Native pvfs_tools container and channel files created in the writer child.';
    nodes.get('native-pvfs').sources = [app('output/managed_pvfs_sink.py', 108)];

    const manager = {id: 'manager', kind: 'process', name: 'Status Manager process', color: 'manager', subtitle: 'Heartbeat dictionary server', description: 'SyncManager server owns actual heartbeat dictionary. Client proxy handles remain in watchdog/worker.', sources: [core('Watchdog/dataflowMonitor.py', 134)], children: [], note: 'Server thread roles verified against the copied local Python 3.14.7 stdlib; names/counts vary by active client connections.'};
    phase.processes.push(manager); nodes.set('manager', manager);
    for (const [id, name, line, description] of [
      ['manager-main', 'Main thread', 583, 'Runs Server.serve_forever after BaseManager._run_server creates Server.'],
      ['manager-accept', 'Manager accepter · role', 190, 'Accepts connections and starts handler threads.'],
      ['manager-handler', 'Manager client handlers · role', 230, 'Dynamic connection handlers. accept_connection renames the same handler then calls serve_client; no extra thread is created.']
    ]) {
      const t = {id, kind: 'thread', name, description, sources: [std(line)], children: []}; manager.children.push(t); nodes.set(id,t); threads.set(id,t);
    }
    cls('manager-main', 'manager-server', 'multiprocessing.managers.Server', 'Owns shared object registry. Main thread waits on server stop event.', std(139));
    method('manager-main', 'manager-server', 'manager-serve', 'Server.serve_forever()', 'Starts accepter then waits for server stop.', std(168));
    fn('manager-accept', 'manager-accepter', 'Server.accepter()', 'Starts handle_request thread per accepted connection.', std(190));
    fn('manager-handler', 'manager-request', 'Server.handle_request()', 'Authenticates and dispatches manager operation, including proxy connection and shutdown.', std(230));
    fn('manager-handler', 'manager-client-loop', 'Server.serve_client()', 'Executes proxy methods on actual server-owned objects.', std(242));
    resource('manager-handler', 'shared-status', 'shared heartbeat dictionary', 'Actual dict in Server.id_to_obj; proxies use RPC.', std(1279));

    edge('daemon','ingest-route','serves telemetry endpoint','ownership',app('cli/lifecycle.py',177),'Server availability, not a main-thread call into the request handler.');
    edge('ingest-route','ingest-service','validate and ingest','call',app('api/events_ingest.py',65));
    edge('ingest-service','reconcile','reconcile terminal event','call',app('services/event_ingest.py',304),'','Terminal lifecycle event received.');
    edge('flow','base-flow','extends','inheritance',app('runtime_child/acknowledged_dataflow.py',433));
    edge('monitor','base-monitor','extends','inheritance',app('runtime_child/acknowledged_monitor.py',19));
    edge('arrival','health-base','extends','inheritance',app('runtime_child/acknowledged_dataflow.py',29));
    edge('watchdog-process-class','runtime','owns runtime','ownership',app('watchdog_process/process.py',184));
    edge('runtime','flow','owns flow','ownership',app('runtime_child/morelia.py',917));
    edge('runtime','watchdog-class','owns health controller','ownership',app('runtime_child/morelia.py',922));
    edge('watchdog-class','monitor','uses shared monitor','ownership',core('Watchdog/watchdog.py',135));
    edge('monitor','flow','tracks streams/workers','ownership',core('Watchdog/dataflowMonitor.py',82));
    edge('watchdog-process-class','outbox','owns durable outbox','ownership',app('watchdog_process/process.py',164));
    edge('manager-serve','manager-accepter',start ? 'starts accepter' : 'owns accepter lifecycle',start ? 'lifecycle':'ownership',std(175));
    edge('manager-accepter','manager-request','starts connection handler','lifecycle',std(190));
    edge('manager-request','manager-client-loop','accept_connection → serve_client','call',std(419),'Same handler thread, renamed to client identity.');
    edge('manager-client-loop','shared-status','executes dictionary operation','data',std(242));
    edge('monitor','manager-client','owns manager handle/dict proxy','ownership',core('Watchdog/dataflowMonitor.py',134));
    edge('watchdog-entry','control-server',start ? 'starts control listener':'owns listener lifecycle',start ? 'lifecycle':'ownership',app('watchdog_process/control.py',321));
    edge('control-server','control-handler','dispatches HTTP request','lifecycle',app('watchdog_process/control.py',321),'','Control request arrives.');
    edge('control-handler','request-stop','calls request_stop','call',app('watchdog_process/control.py',276),'','Stop control request.');
    edge('request-stop','request-cancel','immediate cancellation before lock','call',app('watchdog_process/process.py',310),'','Stop requested.');
    edge('request-cancel','cancel-state','sets all worker stop events','lifecycle',app('runtime_child/morelia.py',369),'','Stop requested.');
    edge('watchdog-process-class','deadline-loop',start ? 'starts optional duration timer':'owns optional timer',start ? 'lifecycle':'ownership',app('watchdog_process/process.py',193),'','duration_seconds configured.');
    edge('timing-state','deadline-loop','reads established deadline','data',app('watchdog_process/process.py',291),'','duration_seconds configured.');
    edge('deadline-loop','deadline-stop','duration_ended stop','call',app('watchdog_process/process.py',294),'','Deadline reached.');
    edge('deadline-stop','cancel-state','same immediate cancel path','lifecycle',[app('watchdog_process/process.py',310),app('runtime_child/morelia.py',369)],'Timer-context invocation of shared request_cancel method.','Deadline reached.');
    edge('host-server','host-listen','runs HTTP listener','ownership',app('runtime_host/server.py',491));
    edge('host-listen','host-handler','dispatches request thread','lifecycle',app('runtime_host/server.py',491),'','A command arrives.');
    edge('host-handler','gate-accept','validate + reserve command','call',app('runtime_host/server.py',147));
    edge('gate-accept','host-handler','envelope + deferred run callable','report',app('runtime_host/lifecycle.py',170));
    edge('host-handler','host-execute','schedule accepted work','call',app('runtime_host/server.py',168));
    edge('host-execute',start ? 'driver-start':stop ? 'driver-stop':'driver','starts command thread → run()','lifecycle',[app('runtime_host/server.py',364),app('runtime_host/lifecycle.py',220)]);
    edge('host-handler','host-ack','return acceptance','call',app('runtime_host/server.py',169));
    edge('host-entry','host-listen',start ? 'start after readiness':'owns listener lifecycle',start ? 'lifecycle':'ownership',app('runtime_host/__main__.py',270));
    edge('supervise','watchdog-entry',stop ? 'observes child exit':'observes child lifetime / bounded recovery','lifecycle',app('runtime_host/watchdog_process_driver.py',395),'Process observation, not a Python call into child main.');
    if (start || stop) {
      edge('daemon','api-handler','serves lifecycle endpoint','ownership',app('cli/lifecycle.py',177));
      edge('sender','host-handler',start ? 'POST start':'POST stop','lifecycle',app('watchdog/adapters.py',177));
      edge('host-ack','sender','HTTP 202 · accepted only','report',app('runtime_host/server.py',169),'Does not prove startup/shutdown completed.');
    }
    if (start) {
      edge('api-handler','create-run','creates run','call',app('api/session_runs.py',20));
      edge('create-run','session-service','starts immediate run','call',app('services/sessions.py',441));
      edge('create-run','session-model','creates Session','data',app('services/sessions.py',370));
      edge('experiment-model','session-model','groups runs','ownership',app('models/experiment.py',7));
      edge('session-service','manifest-model','resolves runtime configuration','data',app('services/sessions.py',703));
      edge('manifest-model','device-flow-model','contains streams','ownership',app('runtime_host/manifest.py',340));
      edge('device-flow-model','sink-config-model','contains sink settings','ownership',app('runtime_host/manifest.py',168));
      edge('session-service','host-spawn','spawn(session, manifest)','call',app('services/sessions.py',751));
      edge('manifest-model','host-spawn','serialize immutable manifest','data',app('control/supervisor.py',343));
      edge('host-spawn','host-entry','launch with --manifest','lifecycle',app('control/supervisor.py',395));
      edge('host-entry','host-prepare','prepare readiness barrier','call',app('runtime_host/__main__.py',270));
      edge('host-prepare','driver-ready','preflight → child readiness','call',app('runtime_host/__main__.py',55));
      edge('driver-ready','driver-spawn','launch watchdog child','call',app('runtime_host/watchdog_process_driver.py',198));
      edge('driver-spawn','watchdog-entry','launch with manifest','lifecycle',app('runtime_host/watchdog_process_driver.py',626));
      edge('watchdog-entry','runtime-preflight','preflight first','call',app('watchdog_process/__main__.py',261));
      edge('runtime-preflight','build-stack','build acquisition stack','call',app('runtime_child/morelia.py',436));
      edge('manifest-model','build-stack','configuration via child manifest','data',app('runtime_child/morelia.py',861),'Serialized data across processes, not shared Python object.');
      edge('build-stack','parent-pod','construct preflight POD','call',app('runtime_child/morelia.py',875));
      edge('build-stack','sink-factory','construct configured sinks','call',app('runtime_child/morelia.py',890));
      edge('parent-pod','flow','source in flow network','data',app('runtime_child/morelia.py',892));
      edge('sink-factory','flow','sinks in flow network','data',app('runtime_child/morelia.py',892));
      edge('build-stack','watchdog-class','construct health controller','call',app('runtime_child/morelia.py',922));
      edge('watchdog-class','monitor-attach','construct monitor with flow','call',[core('Watchdog/watchdog.py',135),core('Watchdog/dataflowMonitor.py',75)]);
      edge('monitor-attach','inject-health','inject before collect','call',core('Watchdog/dataflowMonitor.py',88));
      edge('inject-health','manager-serve','mp.Manager() launches server','lifecycle',[core('Watchdog/dataflowMonitor.py',134),std(560)]);
      edge('inject-health','parent-health','adds per-stream HealthSink','call',core('Watchdog/dataflowMonitor.py',139));
      edge('parent-health','flow','health sink in network','data',core('Watchdog/dataflowMonitor.py',145));
      edge('watchdog-entry','runtime-start','start after preflight','call',app('watchdog_process/__main__.py',267));
      edge('runtime-start','collect-public','collect()','call',app('runtime_child/morelia.py',454));
      edge('collect-public','collect','dispatch _start_collecting','call',core('Stream/data_flow.py',95));
      edge('collect','make-worker','construct one worker per stream','call',app('runtime_child/acknowledged_dataflow.py',595));
      edge('make-worker','worker-entry','Process target + reconstruction config','data',[app('runtime_child/acknowledged_dataflow.py',548),app('runtime_child/acknowledged_dataflow.py',332)]);
      edge('collect','worker-entry','worker.start()','lifecycle',app('runtime_child/acknowledged_dataflow.py',609));
      edge('runtime-start','watchdog-loop','start health report thread','lifecycle',app('runtime_child/morelia.py',459));
      edge('build-stack','recording-loop','start sink-recording thread','lifecycle',app('runtime_child/morelia.py',920));
      edge('runtime-start','startup-wait','wait for startup proof','call',app('runtime_child/morelia.py',472));
      edge('health-report','observe-startup','check worker/heartbeat evidence','call',app('runtime_child/morelia.py',1325));
      edge('handle-recording','observe-startup','first-arrival flag','data',[app('runtime_child/morelia.py',427),app('runtime_child/morelia.py',1365)],'','Timed runs also require first-data arrival.');
      edge('observe-startup','startup-wait','all streams verified → event.set','report',app('runtime_child/morelia.py',1357));
      edge('startup-wait','watchdog-ready','verified start returns → READY','report',app('watchdog_process/__main__.py',276));
      edge('watchdog-ready','driver-spawn','child READY handshake','report',app('runtime_host/watchdog_process_driver.py',699));
      edge('driver-ready','supervision-start','ensure supervision after ready','call',app('runtime_host/watchdog_process_driver.py',199));
      edge('supervision-start','supervise','start supervision thread','lifecycle',app('runtime_host/watchdog_process_driver.py',387));
      edge('host-prepare','host-ready','barrier + listener passed','report',app('runtime_host/__main__.py',270));
      edge('host-ready','host-spawn','PORT / READY handshake','report',app('control/supervisor.py',453));
      edge('session-service','host-dispatch','dispatch after readiness','call',app('services/sessions.py',793));
      edge('host-dispatch','sender','send command through adapter','call',app('control/supervisor.py',643));
      edge('driver-start','command-supervision-start','ensure supervision; mark RUNNING','call',app('runtime_host/watchdog_process_driver.py',205));
      edge('command-supervision-start','supervise','start only if not already alive','lifecycle',app('runtime_host/watchdog_process_driver.py',387),'Fresh normal startup already started supervision in main.','Supervision is not already running.');
    }

    edge('watchdog-loop','watchdog-run',stop ? 'report loop unwinds':'runs report loop','call',app('runtime_child/morelia.py',1283));
    edge('watchdog-run','watcher-class',start ? 'starts one watcher per stream':'coordinates shared watchers',start ? 'lifecycle':'ownership',core('Watchdog/watchdog.py',238));
    edge('watcher-class','read-health','query monitor heartbeat','call',core('Watchdog/watchdog.py',2010));
    edge('watcher-class','publish-health','publish stream assessment','report',core('Watchdog/watchdog.py',245));
    edge('publish-health','watchdog-run','shared stream results','report',core('Watchdog/watchdog.py',453));
    edge('watchdog-run','health-report','on_result callback','report',app('runtime_child/morelia.py',1287));
    edge('health-report','on-report','runtime report callback','report',[app('runtime_child/morelia.py',1318),app('watchdog_process/process.py',186)]);
    edge('on-report','outbox','enqueue durable report','data',app('watchdog_process/process.py',389),'Shared outbox; no thread handoff implied by resource placement.');
    edge('on-report','health-flush','flush after enqueue','call',app('watchdog_process/process.py',390));
    edge('outbox','health-flush','pending ordered rows','data',app('watchdog_process/process.py',434));
    edge('health-flush','telemetry','send envelope','call',app('watchdog_process/process.py',435));
    edge('telemetry','ingest-route','POST /api/v1/internal/events','report',app('watchdog_process/telemetry_client.py',82));
    edge('arrival-flush','health-write','super().flush()','call',app('runtime_child/acknowledged_dataflow.py',35));
    edge('health-write','manager-client-loop','DictProxy heartbeat write','data',[core('Watchdog/healthSink.py',51),std(819)]);
    edge('read-health','manager-client-loop','DictProxy heartbeat read','call',[core('Watchdog/dataflowMonitor.py',218),std(819)]);
    edge('shared-status','read-health','heartbeat snapshot via RPC','report',core('Watchdog/dataflowMonitor.py',224));
    edge('recording-queue','recording-loop','queue.get()','data',app('runtime_child/morelia.py',390));
    edge('recording-loop','handle-recording','dispatch event','call',app('runtime_child/morelia.py',394));
    edge('handle-recording','first-data','first_data callback','call',app('runtime_child/morelia.py',424));
    edge('handle-recording','recorded-bounds','saved sample bounds callback','call',app('runtime_child/morelia.py',428));
    edge('first-data','timing-state','set receipt-time start/deadline','data',app('watchdog_process/process.py',255));
    edge('first-data','recording-persist','acquisition_started','call',app('watchdog_process/process.py',271));
    edge('recorded-bounds','recording-persist','recording_started / progress','call',app('watchdog_process/process.py',286));
    edge('recording-persist','outbox','enqueue only','data',app('watchdog_process/process.py',327));
    edge('csv-checkpoint','csv-file','checkpoint before ack','call',app('output/managed_csv_sink.py',229));
    edge('csv-checkpoint','csv-ack','ack successful checkpoint','call',app('output/managed_csv_sink.py',229));
    edge('csv-ack','recording-queue','confirmed CSV sample bounds','report',app('runtime_child/acknowledged_dataflow.py',164),'','CSV configured.');
    edge('pvfs-commands','writer-entry',stop ? 'drain remaining samples':'consume samples','data',app('output/managed_pvfs_sink.py',181),'',pvfs);
    edge('writer-entry','native-pvfs',stop ? 'drain, flush, then close':'append blocks + synchronous flush','call',app('output/managed_pvfs_sink.py',stop ? 202:145),'',pvfs);
    edge('writer-entry','pvfs-receipts','sample bounds after native flush','report',app('output/managed_pvfs_sink.py',163),'','Recording callback configured and sample times available.');
    edge('pvfs-receipts','relay-fn','read recording events','data',app('output/managed_pvfs_sink.py',645),'',pvfs);
    edge('relay-fn','recording-queue','callback forwards saved sample bounds','report',[app('output/managed_pvfs_sink.py',649),app('runtime_child/acknowledged_dataflow.py',164)],'',pvfs);
    edge('scheduler-fn','scheduled-sink','sink.flush in scheduler context','call',core('Stream/source.py',227),'',scheduled);
    if (!stop) {
      edge('worker-entry','pod',start ? 'reconstruct source':'owns reconstructed source',start ? 'call':'ownership',app('runtime_child/acknowledged_dataflow.py',257));
      edge('worker-entry','arrival',start ? 'replace HealthSink with ArrivalHealthSink':'uses reconstructed ArrivalHealthSink',start ? 'call':'ownership',app('runtime_child/acknowledged_dataflow.py',259));
      edge('worker-entry','csv',start ? 'reconstruct configured CSV':'owns configured CSV',start ? 'call':'ownership',app('runtime_child/acknowledged_dataflow.py',258),'','CSV configured.');
      edge('worker-entry','pvfs',start ? 'reconstruct PVFS adapter':'owns configured PVFS adapter',start ? 'call':'ownership',app('runtime_child/acknowledged_dataflow.py',258),'',pvfs);
      edge('worker-entry','acquire-loop',start ? 'select acquisition implementation':'runs selected acquisition implementation',start ? 'call':'ownership',app('runtime_child/acknowledged_dataflow.py',300));
      edge('pod','acquire-loop','device packets','data',[core('Stream/source.py',398),app('runtime_child/pvfs_acquisition.py',85)]);
      edge('acquire-loop','arrival-flush','first sink: arrival + health','data',app('runtime_child/acknowledged_dataflow.py',265));
      edge('acquire-loop','csv-flush','timestamp + samples','data',app('output/managed_csv_sink.py',200),'','CSV configured, inline callback.');
      edge('acquire-loop','pvfs-flush','samples to adapter','data',app('runtime_child/pvfs_acquisition.py',85),'',pvfs);
      edge('arrival-flush','recording-queue','one first_data event','report',[app('runtime_child/acknowledged_dataflow.py',40),app('runtime_child/acknowledged_dataflow.py',162)]);
      edge('acquire-loop','command-loop',start ? 'starts device-command thread':'coordinates device-command thread',start ? 'lifecycle':'ownership',core('Stream/source.py',633),'',generic);
      edge('command-loop','command-pod','check_write_queue() on shared POD','call',core('Stream/source.py',618),'',generic);
      edge('acquire-loop','pod','check_write_queue on main','call',app('runtime_child/pvfs_acquisition.py',85),'',pvfs);
      edge('csv-flush','csv-file','writes serialized rows','data',app('output/managed_csv_sink.py',200),'','CSV configured.');
      edge('csv-flush','csv-checkpoint','checkpoint when due','call',app('output/managed_csv_sink.py',235),'','CSV configured.');
      edge('pvfs','pvfs-start',start ? 'opens writer':'owns writer startup operation',start ? 'call':'ownership',app('output/managed_pvfs_sink.py',582),'',pvfs);
      edge('pvfs-start','writer-entry','spawn writer process','lifecycle',app('output/managed_pvfs_sink.py',637),'',pvfs);
      edge('pvfs-start','relay-fn','start recording relay','lifecycle',app('output/managed_pvfs_sink.py',640),'','Recording callback configured.');
      edge('pvfs-flush','pvfs-commands','queue normalized samples','data',app('output/managed_pvfs_sink.py',460),'',pvfs);
      edge('acquire-loop','subscribe-sink',start ? 'sets up subscriptions':'uses configured subscription',start ? 'call':'ownership',[core('Stream/source.py',658),app('runtime_child/pvfs_acquisition.py',205)]);
      edge('subscribe-sink','scheduler-fn','observe_on schedules callback','lifecycle',core('Stream/source.py',282),'',scheduled);
      if (!start) edge('flow','worker-entry','tracks worker Process handle','ownership',app('runtime_child/acknowledged_dataflow.py',585));
    }
    if (!start && !stop) {
      const recovery = 'Recovery policy chooses restart; old worker/descendant release must be confirmed first.';
      method('watcher-thread','watcher-monitor','recovery-restart','restart_one_stream() → _restart_one_stream_reserved()','Reserves lifecycle, stops old worker with acknowledged cleanup, resets device and heartbeat, then starts replacement.',app('runtime_child/acknowledged_monitor.py',28));
      method('watcher-thread','watcher-monitor','recovery-start','AcknowledgedDataFlowMonitor._start_worker()','Constructs and starts replacement worker in this watcher execution context.',app('runtime_child/acknowledged_monitor.py',106));
      fn('watcher-thread','recovery-make','AcknowledgedDataFlow.make_worker() · recovery context','Shared flow method called through monitor._make_worker on watcher thread, not watchdog main.',app('runtime_child/acknowledged_monitor.py',203),{instance:'flow'});
      edge('watcher-class','recovery-restart','restart_one_stream after health decision','call',core('Watchdog/watchdog.py',1881),'',recovery);
      edge('recovery-restart','worker-entry','stop old worker + verify teardown','lifecycle',app('runtime_child/acknowledged_monitor.py',33),'Old generation represented by this worker role; no new worker starts without release proof.',recovery);
      edge('recovery-restart','recovery-start','after confirmed release/reset','call',app('runtime_child/acknowledged_monitor.py',40),'',recovery);
      edge('recovery-start','recovery-make','construct replacement via flow','call',[app('runtime_child/acknowledged_monitor.py',111),app('runtime_child/acknowledged_monitor.py',203)],'',recovery);
      edge('recovery-make','worker-entry','replacement target + config','data',app('runtime_child/acknowledged_dataflow.py',548),'New generation of representative worker role.',recovery);
      edge('recovery-start','worker-entry','replacement worker.start()','lifecycle',app('runtime_child/acknowledged_monitor.py',123),'',recovery);
    }

    if (stop) {
      method('watchdog-main','watchdog-process-class','controller-shutdown','WatchdogProcess.shutdown()','Aggregates cleanup/output evidence, persists terminal event, then flushes.',app('watchdog_process/process.py',483));
      method('watchdog-main','runtime','runtime-stop','MoreliaRuntime.stop()','Cancel, stop/join health threads, coordinate workers and strictly close Manager.',app('runtime_child/morelia.py',539));
      fn('watchdog-main','main-cancel','MoreliaRuntime.request_cancel() · main context','Same immediate cancellation operation called again by runtime.stop on main.',app('runtime_child/morelia.py',540),{instance:'runtime'});
      fn('watchdog-request','request-deadline','AcknowledgedDataFlow.publish_shutdown_deadline() · request context','Synchronous call in request thread before setting cancellation events; same shared flow object.',app('runtime_child/morelia.py',369),{instance:'flow'});
      method('watchdog-main','runtime','runtime-close','MoreliaRuntime.close()','Requires teardown proof then closes remaining runtime resources.',app('runtime_child/morelia.py',650));
      method('watchdog-main','runtime','close-resources','_close_runtime_resources()','Joins recording thread, drains remaining messages here, then closes queues and parent PODs.',app('runtime_child/morelia.py',671));
      method('watchdog-main','watchdog-class','watchdog-stop','Watchdog.stop()','Signals and joins each watcher.',core('Watchdog/watchdog.py',261));
      method('watchdog-main','monitor','stop-dataflow','DataFlowMonitor.stop_dataflow()','Stops tracked streams through acknowledged override and aggregates results.',core('Watchdog/dataflowMonitor.py',1104));
      method('watchdog-main','monitor','stop-worker','AcknowledgedDataFlowMonitor._stop_worker()','Calls acknowledged shutdown coordinator.',app('runtime_child/acknowledged_monitor.py',52));
      method('watchdog-main','monitor','monitor-close','DataFlowMonitor.close(strict=True)','Manager.shutdown and independent process exit verification.',core('Watchdog/dataflowMonitor.py',1088));
      resource('watchdog-main','shutdown-queue','per-worker shutdown queue','Structured worker and descendant actions, not independent proof of OS exit.',app('runtime_child/acknowledged_dataflow.py',589));
      fn('watchdog-main','drain-recording','_handle_recording_event() · drain context','After sink-recording joins, leftover callbacks run on this main thread.',app('runtime_child/morelia.py',685),{instance:'runtime'});
      fn('watchdog-main','drain-bounds','recording_acknowledged() / first_data_received()','Shared controller callbacks invoked on main during final queue drain.',app('runtime_child/morelia.py',424),{instance:'watchdog-process-class'});
      fn('watchdog-main','terminal-persist','WatchdogProcess._persist_event()','Persists stop_finished with final timing, output and cleanup evidence.',app('watchdog_process/process.py',535),{instance:'watchdog-process-class'});
      fn('watchdog-main','terminal-flush','WatchdogProcess.flush()','Sends queued terminal event only after cancellation and teardown.',app('watchdog_process/process.py',542),{instance:'watchdog-process-class'});
      cls('watchdog-main','terminal-client','TelemetryClient · shutdown context',shared,app('watchdog_process/telemetry_client.py',65),{instance:'watchdog.telemetry'});
      method('worker-main','csv','csv-close','ManagedCsvSink.close()','Final checkpoint then close file and DB context.',app('output/managed_csv_sink.py',165));
      method('worker-main','pvfs','pvfs-close','ManagedPvfsSink.close()','Finalizes the current segment and releases adapter resources.',app('output/managed_pvfs_sink.py',407));
      method('worker-main','pvfs','pvfs-finalize','_finalize_segment()','Stops the writer, verifies the finalized container when cleanup succeeds, then records closed/interrupted output state.',app('output/managed_pvfs_sink.py',653));
      method('worker-main','pvfs','pvfs-stop-writer','_stop_writer_process()','Sets stop, joins or terminates the writer, reads cleanup evidence, then stops and joins the recording relay.',app('output/managed_pvfs_sink.py',825));
      resource('worker-main','pvfs-stop-event','PVFS writer stop event','Shared event tells the writer to drain queued samples and close.',app('output/managed_pvfs_sink.py',616));
      resource('worker-main','pvfs-cleanup-evidence','PVFS cleanup evidence queue','Separate from recording bounds; stores writer shutdown actions for parent verification.',app('output/managed_pvfs_sink.py',614));
      fn('worker-main','sink-exit','ExitStack sink cleanup','Reverse context exit brackets finalization with lifecycle sentinels.',core('Stream/source.py',658));
      resource('worker-main','descendants-released','descendants_released flag','Set after sink-owned process ownership is confirmed released.',app('runtime_child/acknowledged_dataflow.py',321));
      fn('writer-main','writer-report','shutdown_reporter.emit()','Reports native flush/close actions directly to parent shutdown queue.',app('output/managed_pvfs_sink.py',98));
      fn('manager-handler','manager-shutdown','Server.shutdown()','Sets stop event; parent finalizer joins process.',std(364));
      cls('api-events','session-final','Session','Persistent run state projected alongside Operation and RuntimeOwnership evidence. Terminal receipt may leave STOPPING/UNCERTAIN when ownership or teardown proof is missing. Output integrity is checked separately before finalization.',app('services/sessions.py',1235),{instance:'backend.session'});
      cls('api-request','session-final-request','Session · stop-request context',shared,app('services/sessions.py',1235),{instance:'backend.session'});
      edge('api-handler','session-service','request managed stop','call',app('api/sessions.py',205));
      edge('session-service','host-stop','supervisor.stop()','call',app('services/sessions.py',1334));
      edge('host-stop','sender','dispatch stop','call',app('control/supervisor.py',709));
      edge('driver-stop','terminate-child','bounded child shutdown','call',app('runtime_host/watchdog_process_driver.py',216));
      edge('terminate-child','control-handler','authenticated stop HTTP','lifecycle',app('runtime_host/watchdog_process_driver.py',799));
      edge('request-cancel','request-deadline','publish absolute deadline here','call',app('runtime_child/morelia.py',369));
      edge('request-deadline','cancel-state','shared deadline values','data',app('runtime_child/acknowledged_dataflow.py',615));
      edge('stop-events','cancel-state','shared deadline values','data',app('runtime_child/acknowledged_dataflow.py',615));
      edge('request-stop','watchdog-entry','stop intent wakes main loop','lifecycle',app('watchdog_process/__main__.py',280));
      edge('watchdog-entry','controller-shutdown','shutdown from main','call',app('watchdog_process/__main__.py',286));
      edge('controller-shutdown','runtime-stop','stop()','call',app('watchdog_process/process.py',494));
      edge('runtime-stop','main-cancel','repeat cancellation on main','call',app('runtime_child/morelia.py',540));
      edge('main-cancel','stop-events','publish deadline on main','call',app('runtime_child/morelia.py',369));
      edge('main-cancel','cancel-state','set all stop events','lifecycle',app('runtime_child/morelia.py',369));
      edge('runtime-stop','watchdog-stop','stop health watchers','call',app('runtime_child/morelia.py',555));
      edge('watchdog-stop','watcher-class','signal stop + join','lifecycle',core('Watchdog/watchdog.py',261));
      edge('runtime-stop','watchdog-loop','join report thread','lifecycle',app('runtime_child/morelia.py',562));
      edge('runtime-stop','stop-dataflow','stop streams after watchers join','call',app('runtime_child/morelia.py',575));
      edge('stop-dataflow','stop-worker','stop each stream','call',core('Watchdog/dataflowMonitor.py',1104));
      edge('stop-worker','coordinate','coordinate worker shutdown','call',app('runtime_child/acknowledged_monitor.py',82));
      edge('coordinate','cancel-state','set stop under shared deadline','lifecycle',core('shutdown.py',383));
      edge('cancel-state','acquire-loop','observe stop → unwind','lifecycle',[core('Stream/source.py',578),app('runtime_child/pvfs_acquisition.py',40)]);
      edge('acquire-loop','source-proxy','close source','call',app('runtime_child/acknowledged_dataflow.py',284));
      edge('source-proxy','pod','close_port()','call',app('runtime_child/acknowledged_dataflow.py',129));
      edge('source-proxy','reporter','source closed evidence','report',app('runtime_child/acknowledged_dataflow.py',129));
      edge('acquire-loop','sink-exit','exit sink contexts','call',core('Stream/source.py',658));
      edge('sink-exit','sentinel','marks cleanup boundaries','call',app('runtime_child/acknowledged_dataflow.py',287));
      edge('sentinel','reporter','finalization evidence','report',app('runtime_child/acknowledged_dataflow.py',149));
      edge('sink-exit','csv-close','close CSV','call',app('output/managed_csv_sink.py',271),'','CSV configured.');
      edge('csv-close','csv-checkpoint','final checkpoint','call',app('output/managed_csv_sink.py',165));
      edge('sink-exit','pvfs-close','close PVFS','call',app('output/managed_pvfs_sink.py',407),'',pvfs);
      edge('pvfs-close','pvfs-finalize','finalize current segment','call',app('output/managed_pvfs_sink.py',420),'',pvfs);
      edge('pvfs-finalize','pvfs-stop-writer','stop native writer process','call',app('output/managed_pvfs_sink.py',666),'',pvfs);
      edge('pvfs-stop-writer','pvfs-stop-event','set writer stop event','lifecycle',app('output/managed_pvfs_sink.py',827),'',pvfs);
      edge('pvfs-stop-event','writer-entry','stop observed → drain and close','lifecycle',app('output/managed_pvfs_sink.py',192),'',pvfs);
      edge('pvfs-stop-writer','writer-entry','join; terminate if timeout','lifecycle',app('output/managed_pvfs_sink.py',830),'Parent waits for exit; it does not call child main. Forced termination marks the output interrupted.',pvfs);
      edge('pvfs-stop-writer','pvfs-cleanup-evidence','read required cleanup actions','data',app('output/managed_pvfs_sink.py',842),'','Shutdown reporter configured.');
      edge('pvfs-stop-writer','relay-fn','send sentinel + join relay','lifecycle',app('output/managed_pvfs_sink.py',853),'','Recording callback configured.');
      edge('writer-entry','writer-report','report cleanup stages as they occur','call',app('output/managed_pvfs_sink.py',202),'Interleaved with drain, flush and close; this is not an action performed only after every cleanup step.',pvfs);
      edge('writer-report','pvfs-cleanup-evidence','copy shutdown action for parent','report',app('output/managed_pvfs_sink.py',120),'','Shutdown reporter configured.');
      edge('writer-report','shutdown-queue','descendant shutdown evidence','report',app('output/managed_pvfs_sink.py',98),'',pvfs);
      edge('worker-entry','reporter','worker exiting / errors','report',app('runtime_child/acknowledged_dataflow.py',315));
      edge('reporter','shutdown-queue','structured cleanup transcript','report',app('runtime_child/acknowledged_dataflow.py',61));
      edge('shutdown-queue','coordinate','read phase/action evidence','report',core('shutdown.py',383));
      edge('worker-entry','descendants-released','verify sink-owned process release','data',app('runtime_child/acknowledged_dataflow.py',321));
      edge('descendants-released','coordinate','descendant release proof','report',app('runtime_child/acknowledged_dataflow.py',371));
      edge('coordinate','worker-entry','join + confirm actual process exit','lifecycle',core('shutdown.py',383),'EXITING report alone does not prove exit.');
      edge('coordinate','stop-dataflow','worker shutdown result','report',app('runtime_child/acknowledged_monitor.py',82));
      edge('stop-dataflow','runtime-stop','aggregate evidence','report',app('runtime_child/morelia.py',575));
      edge('runtime-stop','monitor-close','strict Manager cleanup after workers','call',app('runtime_child/morelia.py',629));
      edge('monitor-close','manager-shutdown','shutdown RPC + parent join','lifecycle',[core('Watchdog/dataflowMonitor.py',1092),std(663)]);
      edge('manager-request','manager-shutdown','dispatch shutdown RPC','call',std(230));
      edge('manager-shutdown','manager-serve','sets server stop event','lifecycle',std(364));
      edge('manager-serve','monitor-close','actual process exit checked','report',core('Watchdog/dataflowMonitor.py',1093),'Parent checks not alive and exitcode present, independently of RPC success.');
      edge('controller-shutdown','runtime-close','close() after stop','call',app('watchdog_process/process.py',498));
      edge('runtime-close','close-resources','close remaining resources','call',app('runtime_child/morelia.py',664));
      edge('close-resources','recording-loop','signal stop + join','lifecycle',app('runtime_child/morelia.py',672));
      edge('recording-queue','drain-recording','main-thread drain after recording join','data',app('runtime_child/morelia.py',679));
      edge('close-resources','drain-recording','handle remaining events here','call',app('runtime_child/morelia.py',685));
      edge('drain-recording','drain-bounds','final callbacks on main','call',app('runtime_child/morelia.py',424));
      edge('drain-bounds','outbox','persist final timing/bounds','data',app('watchdog_process/process.py',327));
      edge('controller-shutdown','terminal-persist','stop_finished + final evidence','call',app('watchdog_process/process.py',535));
      edge('terminal-persist','outbox','durable terminal event','data',app('watchdog_process/process.py',327));
      edge('controller-shutdown','deadline-loop','sets timer_closed','lifecycle',app('watchdog_process/process.py',539),'','Optional timer was running.');
      edge('controller-shutdown','terminal-flush','deliver after teardown','call',app('watchdog_process/process.py',542));
      edge('outbox','terminal-flush','pending terminal rows','data',app('watchdog_process/process.py',434));
      edge('terminal-flush','terminal-client','send envelope','call',app('watchdog_process/process.py',435));
      edge('terminal-client','ingest-route','POST terminal evidence','report',app('watchdog_process/telemetry_client.py',82));
      edge('controller-shutdown','terminate-child','terminal result + observed child exit','report',app('runtime_host/watchdog_process_driver.py',799),'Host reads evidence and independently waits for process exit.');
      edge('host-stop','host-entry','reap runtime host','lifecycle',app('control/supervisor.py',645));
      edge('host-entry','supervise','driver.close joins supervision','lifecycle',app('runtime_host/watchdog_process_driver.py',449));
      edge('host-stop','apply-stop','return result to service','report',app('services/sessions.py',1414));
      edge('apply-stop','apply-stop-ingest','ingest synchronously on this request','call',app('services/sessions.py',1002));
      edge('apply-stop-ingest','apply-stop-reconcile','reconcile terminal evidence here','call',app('services/event_ingest.py',304));
      edge('reconcile','session-final','project evidence; complete only with proof','data',app('services/sessions.py',1320),'Current/releasable ownership + finished + teardown_confirmed are required. Clean output separately gates finalization.');
      edge('apply-stop-reconcile','session-final-request','project evidence in initiating request','data',app('services/sessions.py',1320),'The same proof conditions apply to synchronous service ingestion.');
      edge('worker-entry','command-loop','daemon ends with worker process','lifecycle',core('Stream/source.py',618),'No cooperative stop check or explicit join exists for background_writer.',generic);
      edge('command-loop','command-pod','last shared POD command context','ownership',core('Stream/source.py',618),'Daemon termination is by worker process exit; no cooperative command-loop join.',generic);
      edge('worker-entry','subscribe-sink','retains configured subscription context','ownership',[core('Stream/source.py',658),app('runtime_child/pvfs_acquisition.py',205)],'Sink contexts close, but this does not establish disposal or exit of every third-party scheduler thread.');
      edge('subscribe-sink','scheduler-fn','scheduled callback context','ownership',core('Stream/source.py',282),'',scheduled);
    }
    const relationship = (from, to) => {
      const matches = edges.filter(e => e.from === from && e.to === to && !['ownership', 'inheritance'].includes(e.kind));
      if (matches.length !== 1) throw new Error(`${key}: ambiguous ordered action ${from} → ${to}`);
      return matches[0];
    };
    const revise = (from, to, changes) => Object.assign(relationship(from, to), changes);
    const sequence = (owner, description, steps) => {
      const ordered = steps.map(([to, label, source, condition], i) => {
        const e = relationship(owner, to);
        e.label = label; e.order = {step: i + 1};
        if (source) e.sources = [source];
        if (condition) e.condition = condition;
        return e.id;
      });
      nodes.get(owner).sequence = {description, edges: ordered};
    };
    for (const id of ['session-model', 'experiment-model', 'manifest-model', 'device-flow-model', 'sink-config-model', 'session-final', 'session-final-request']) {
      if (!nodes.has(id)) continue;
      nodes.get(id).dataRole = true;
      nodes.get(id).note = 'Data model / record. Incoming arrows describe creation or updates; this object does not initiate the next service call.';
    }
    sequence('host-handler', 'Shown actions within one accepted HTTP request. Scheduling starts concurrent work; HTTP 202 does not wait for that work to finish.', [
      ['gate-accept', 'validate + reserve command'], ['host-execute', 'schedule background command'], ['host-ack', 'send HTTP 202 acceptance']
    ]);
    sequence('on-report', 'Persist the report before attempting HTTP delivery. The outbox is storage, not the caller of flush().', [
      ['outbox', 'enqueue durable report'], ['health-flush', 'attempt delivery']
    ]);
    revise('outbox', 'health-flush', {label: 'input: pending outbox rows'});
    sequence('csv-checkpoint', 'Acknowledge saved bounds only after the file checkpoint succeeds.', [
      ['csv-file', 'checkpoint file', app('output/managed_csv_sink.py', 231)],
      ['csv-ack', 'acknowledge saved bounds', app('output/managed_csv_sink.py', 233), 'Checkpoint succeeded.']
    ]);
    sequence('first-data', 'For the first arrival only: establish receipt time and any deadline, then persist acquisition_started.', [
      ['timing-state', 'set start time / deadline'], ['recording-persist', 'persist acquisition_started']
    ]);
    revise('handle-recording', 'first-data', {label: 'if first_data: record arrival', condition: 'event type is first_data.', sources: [app('runtime_child/morelia.py', 429)]});
    revise('handle-recording', 'recorded-bounds', {label: 'else if bounds: record saved bounds', condition: 'Recording-bounds event, after the progress/gap and first_data branches.', sources: [app('runtime_child/morelia.py', 433)]});
    nodes.get('handle-recording').note = 'Event alternatives use if/elif. First arrival and saved-bounds callbacks are not consecutive steps for the same event.';
    if (!stop) {
      sequence('arrival-flush', 'Update health before publishing first-arrival evidence. Later packets do not emit another first_data event.', [
        ['health-write', 'update heartbeat'], ['recording-queue', 'emit first_data', null, 'First nonempty packet only.']
      ]);
      sequence('csv-flush', 'Shown actions for an inline CSV callback. Checkpointing is conditional on the checkpoint policy.', [
        ['csv-file', 'write serialized rows', app('output/managed_csv_sink.py', 219)],
        ['csv-checkpoint', 'checkpoint when due', app('output/managed_csv_sink.py', 239), 'Checkpoint policy is due.']
      ]);
      sequence('pvfs-start', 'Writer startup order, including startup of a replacement segment during acquisition. Child and relay execute concurrently after launch.', [
        ['writer-entry', 'start writer process'], ['relay-fn', 'start recording relay']
      ]);
    }
    if (start) {
      nodes.get('create-run').description = 'Service function: creates a fresh immediate Session row, then calls start_managed(session.id). Existing idempotent requests and scheduled runs return without this immediate-start sequence.';
      nodes.get('session-service').description = 'Loads an existing Session, resolves its Manifest, claims devices, waits for host readiness, then dispatches start if still eligible.';
      fn('api-request', 'create-session', 'sessions._create_idempotent_run_session()', 'Persists a Session record and returns (session, created). An existing idempotent record skips immediate startup.', app('services/sessions.py', 426));
      fn('api-request', 'resolve-manifest', 'manifests.resolve()', 'Resolves the configuration used for the runtime launch.', app('services/manifests.py', 208));
      revise('api-handler', 'create-run', {label: 'calls sessions.create_run()', sources: [app('api/session_runs.py', 29)]});
      revise('create-run', 'session-model', {from: 'create-session', label: 'output: persisted Session row', sources: [app('services/sessions.py', 426)]});
      revise('session-service', 'manifest-model', {from: 'resolve-manifest', label: 'output: resolved Manifest', sources: [app('services/sessions.py', 703)]});
      edge('create-run', 'create-session', 'create Session record', 'call', app('services/sessions.py', 426));
      edge('session-service', 'resolve-manifest', 'resolve configuration', 'call', app('services/sessions.py', 703));
      revise('manifest-model', 'host-spawn', {label: 'input: manifest argument'});
      sequence('create-run', 'Fresh immediate run only. The Session row is created by a helper; create_run remains the caller of start_managed. An existing idempotent row or scheduled mode returns without action 2.', [
        ['create-session', 'create Session record'], ['session-service', 'call start_managed(session.id)', null, 'New immediate run; supervisor available.']
      ]);
      sequence('session-service', 'Shown calls on successful startup. Device claims and status updates occur between configuration and spawn. spawn waits for readiness; cancellation after spawn skips dispatch.', [
        ['resolve-manifest', 'resolve Manifest'], ['host-spawn', 'spawn + wait for READY'], ['host-dispatch', 'dispatch start', null, 'Readiness succeeded and run was not cancelled.']
      ]);
      revise('host-prepare', 'host-ready', {from: 'host-entry', kind: 'call', label: 'announce host READY', sources: [app('runtime_host/__main__.py', 320)]});
      sequence('host-entry', 'Prepare the driver, start the HTTP listener, then print PORT and READY. The listener keeps running in its own thread.', [
        ['host-prepare', 'complete readiness barrier', app('runtime_host/__main__.py', 296)],
        ['host-listen', 'start HTTP listener', app('runtime_host/__main__.py', 297)], ['host-ready', 'announce PORT / READY']
      ]);
      nodes.get('host-ready').sources = [app('runtime_host/__main__.py', 320)];
      fn('host-main', 'driver-preflight', 'WatchdogProcessDriver.preflight()', 'Runs the IDLE-to-PREFLIGHT transition before ensuring child readiness. Adopted running watchdogs use a separate branch.', app('runtime_host/watchdog_process_driver.py', 188));
      edge('host-prepare', 'driver-preflight', 'preflight transition', 'call', app('runtime_host/__main__.py', 56));
      sequence('host-prepare', 'Fresh IDLE driver path. An adopted RUNNING watchdog takes a different readiness branch.', [
        ['driver-preflight', 'preflight transition'], ['driver-ready', 'ensure watchdog ready', app('runtime_host/__main__.py', 59)]
      ]);
      sequence('driver-ready', 'For a child that must be launched, wait for its READY handshake before ensuring supervision. Existing child identity skips spawning.', [
        ['driver-spawn', 'spawn + wait for child READY', null, 'No existing watchdog identity.'], ['supervision-start', 'ensure supervision thread']
      ]);
      revise('startup-wait', 'watchdog-ready', {from: 'watchdog-entry', kind: 'call', label: 'announce watchdog READY'});
      sequence('watchdog-entry', 'Shown startup calls. start() returns only after startup proof; main then prints READY. Control-listener setup is a separate operation.', [
        ['runtime-preflight', 'preflight'], ['runtime-start', 'start + wait for startup proof'], ['watchdog-ready', 'announce watchdog READY']
      ]);
      edge('build-stack', 'flow', 'construct acknowledged flow', 'call', app('runtime_child/morelia.py', 920));
      sequence('build-stack', 'For each stream, construct its POD then configured sinks. After all stream entries are built, construct the flow, start recording delivery, and construct Watchdog. The recording thread runs concurrently.', [
        ['parent-pod', 'per stream: construct POD', app('runtime_child/morelia.py', 878)],
        ['sink-factory', 'per stream: build sinks', app('runtime_child/morelia.py', 893)],
        ['flow', 'construct flow from network'],
        ['recording-loop', 'start recording thread', app('runtime_child/morelia.py', 924)],
        ['watchdog-class', 'construct Watchdog', app('runtime_child/morelia.py', 925)]
      ]);
      sequence('inject-health', 'Create Manager and its dictionary proxy before injecting per-stream health sinks. The server runs concurrently after launch.', [
        ['manager-serve', 'create Manager + dict proxy', null, 'Manager not already allocated.'], ['parent-health', 'inject per-stream HealthSink']
      ]);
      sequence('collect', 'Two loops: construct every worker first, then call start() on each. Child execution is concurrent; these numbers order parent actions only.', [
        ['make-worker', 'construct all workers', app('runtime_child/acknowledged_dataflow.py', 643)],
        ['worker-entry', 'start each worker process', app('runtime_child/acknowledged_dataflow.py', 657)]
      ]);
      sequence('runtime-start', 'Collect launches workers; the report thread then runs concurrently while main waits for verified startup.', [
        ['collect-public', 'collect streams', app('runtime_child/morelia.py', 457)],
        ['watchdog-loop', 'start health report thread', app('runtime_child/morelia.py', 468)],
        ['startup-wait', 'wait for startup proof', app('runtime_child/morelia.py', 475)]
      ]);
    } else if (!stop) {
      sequence('recovery-restart', 'Stop and prove release of the old generation, reset the device and heartbeat, then start a replacement. Failed release blocks replacement.', [
        ['worker-entry', 'stop old worker + prove release'], ['recovery-start', 'after reset: start replacement']
      ]);
      sequence('recovery-start', 'Construct a replacement, check the acquisition guard, then start it. No new process starts if the guard rejects acquisition.', [
        ['recovery-make', 'construct replacement'], ['worker-entry', 'start replacement', null, 'Acquisition guard permits startup.']
      ]);
    } else {
      revise('host-stop', 'apply-stop', {to: 'session-service', label: 'return shutdown result', sources: [app('services/sessions.py', 1404)]});
      edge('session-service', 'apply-stop', 'apply shutdown result', 'call', app('services/sessions.py', 1414));
      sequence('session-service', 'On the dispatched-stop path, wait for supervisor.stop to return, then apply its result in the same request thread.', [
        ['host-stop', 'stop via supervisor', app('services/sessions.py', 1404)], ['apply-stop', 'apply returned result']
      ]);
      sequence('host-stop', 'Tracked-host path: attempt stop dispatch, drain terminal reports, then terminate/reap the host. Failed dispatch does not skip the drain/termination attempt. The returned result is evaluated separately for teardown proof.', [
        ['sender', 'attempt stop dispatch', app('control/supervisor.py', 727)],
        ['host-entry', 'after report drain: reap host', app('control/supervisor.py', 770)]
      ]);
      sequence('controller-shutdown', 'Stop and close are separate attempts: a caught stop error does not skip close. Terminal evidence records the outcome, then delivery is attempted.', [
        ['runtime-stop', 'attempt runtime.stop()'], ['runtime-close', 'attempt runtime.close()'],
        ['terminal-persist', 'persist terminal evidence'], ['deadline-loop', 'close duration timer'], ['terminal-flush', 'attempt final delivery']
      ]);
      sequence('runtime-stop', 'Join watchers and report delivery before coordinating worker shutdown. Failure to join aborts later coordination. Manager cleanup requires worker teardown proof.', [
        ['main-cancel', 'publish cancellation', app('runtime_child/morelia.py', 543)],
        ['watchdog-stop', 'stop + join watchers', app('runtime_child/morelia.py', 558)],
        ['watchdog-loop', 'join health report thread', app('runtime_child/morelia.py', 565)],
        ['stop-dataflow', 'stop + verify workers', app('runtime_child/morelia.py', 578)],
        ['monitor-close', 'close Manager', app('runtime_child/morelia.py', 632), 'Worker teardown confirmed.']
      ]);
      sequence('main-cancel', 'Shown shared-resource updates after local cancellation flags are set.', [
        ['stop-events', 'publish shutdown deadline', app('runtime_child/morelia.py', 380)],
        ['cancel-state', 'set worker stop events', app('runtime_child/morelia.py', 383)]
      ]);
      sequence('request-cancel', 'The control-request thread publishes deadlines before setting worker stop events, just as main-thread cancellation does.', [
        ['request-deadline', 'publish shutdown deadline', app('runtime_child/morelia.py', 380)],
        ['cancel-state', 'set worker stop events', app('runtime_child/morelia.py', 383)]
      ]);
      sequence('close-resources', 'Stop and join the recording thread before draining leftover events on main. A failed join prevents the drain.', [
        ['recording-loop', 'signal + join recording thread', app('runtime_child/morelia.py', 675)],
        ['drain-recording', 'drain remaining events on main', app('runtime_child/morelia.py', 688)]
      ]);
      sequence('pvfs-stop-writer', 'The parent signals stop, waits for the child, checks separate cleanup evidence, then stops recording delivery. A forced child termination is a failure, not proof of a clean output.', [
        ['pvfs-stop-event', 'signal writer stop'], ['writer-entry', 'join / bounded termination'],
        ['pvfs-cleanup-evidence', 'read cleanup evidence'], ['relay-fn', 'stop + join recording relay']
      ]);
      nodes.get('sink-exit').note = 'Sink exits run in reverse configured context order; CSV and PVFS are not a fixed sequence. On the custom PVFS acquisition path, source close follows the sink exits.';
      revise('acquire-loop', 'source-proxy', {label: 'context cleanup: close source', description: 'On the custom PVFS path, ExitStack closes the source after the sink contexts. This fan-out is not parallel cleanup.', sources: [app('runtime_child/pvfs_acquisition.py', 197)]});
      revise('acquire-loop', 'sink-exit', {label: 'context cleanup: exit sinks', description: 'Reverse configured context order; completes before source close on the custom PVFS path.', sources: [app('runtime_child/pvfs_acquisition.py', 196)]});
    }
    phase.connections = edges;
    phase.note += ' Edges are explicit and source-linked. Ownership/inheritance are structural, not chronological. Each stream and sink repeats the representative roles shown. Manager thread roles are verified against the included Python 3.14.7 source. Framework queue feeder threads and optional recording-diagnostics instrumentation are outside this view.';
  }
})();
