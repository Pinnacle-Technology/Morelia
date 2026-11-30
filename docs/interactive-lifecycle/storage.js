(() => {
  const app = (path, line) => ['vue-dashboard/backend/app/' + path, line];
  const fileLocation = extension => `Default: vue-dashboard/backend/instance/output/<dataflow_id>/<session-device-stem>.${extension}. OUTPUT_DIR changes the root. Relative sink_location is under that root; absolute sink_location is used directly. The resolved path is SinkConfig.parameters.file_path and is indexed in output_files.path. Recovery can create linked .recovery-0001 segments.`;
  for (const [key, phase] of Object.entries(window.lifecyclePhases)) {
    const start = key === 'startup', stop = key === 'shutdown', nodes = new Map();
    const visit = node => { nodes.set(node.id, node); (node.children || []).forEach(visit); };
    phase.processes.forEach(visit);
    phase.stores = [];
    const store = (id, name, description, storage, sources, condition) => {
      const node = {id, kind: 'storage', name, description, storage, sources, condition};
      phase.stores.push(node); nodes.set(id, node); return node;
    };
    const edge = (from, to, label, sources, description = '', condition = '', kind = 'data') => {
      if (!nodes.has(from) || !nodes.has(to)) throw Error(`Unknown storage endpoint ${from} → ${to}`);
      const e = {id: `${key}-storage-${phase.connections.length + 1}`, from, to, label, kind, sources, description, condition};
      phase.connections.push(e); return e;
    };
    const component = (parent, id, kind, name, description, sources, condition = '') => {
      const node = {id, kind, name, description, sources, condition, children: []};
      (nodes.get(parent).children ||= []).push(node); nodes.set(id, node); return node;
    };
    store('backend-db', 'Dashboard application database', 'Shared application storage used by the API, runtime identity callbacks and managed sink metadata transactions. Recording sample payloads are stored in the selected sink destination.', {
      type: 'Database', format: 'SQL tables + JSON columns · SQLite by default', shortLocation: 'Development default: instance/guarded-experiment.sqlite3',
      location: 'Development default: vue-dashboard/backend/instance/guarded-experiment.sqlite3. DATABASE_URL overrides the database URI. Production requires DATABASE_URL; tests use an in-memory database. This diagram does not inspect the active deployment configuration.',
      contents: 'Experiment and Session configuration, device claims, resolved manifest snapshots, operation state, runtime ownership and stop proof, backend event envelopes, recording timing, and output metadata. output_files stores paths and offsets, not the sample bytes.',
      summary: 'Run/configuration state, event history, output index', lifetimeLabel: 'Persistent · shared across processes', lifetime: 'Committed application state survives process restart. The development default is embedded SQLite, so it does not add a database-server process. A configured server database has its own deployment topology.',
      tables: ['experiments / sessions: run settings, status and JSON snapshots', 'device_configs: connection/settings JSON and device claims', 'runtime_manifests: resolved content JSON + hash', 'operations / runtime_ownerships: identities, lifecycle state and proof', 'backend_events: event payload JSON and receipt timestamps', 'output_files: paths, segments, byte/row offsets and output state']
    }, [app('config.py', 339), app('database.py', 63), app('models/session.py', 9), app('models/runtime_manifest.py', 12), app('models/backend_event.py', 15), app('models/output_file.py', 52)]);
    store('telemetry-db', 'Watchdog telemetry outbox', 'A separate SQLite file for durable telemetry and lifecycle envelopes. Delivery to the API happens after local persistence.', {
      type: 'Database', format: 'SQLite · outbox_reports.payload is JSON text', shortLocation: 'WATCHDOG_OUTBOX_DIR/<watchdog_id>.sqlite3',
      location: 'WATCHDOG_OUTBOX_DIR/<watchdog_id>.sqlite3. Default root: vue-dashboard/backend/instance/watchdog-outbox. Each watchdog incarnation gets a distinct file.',
      contents: 'Report identity, event type, serialized telemetry envelope, enqueued_at and delivered_at. These are health, recording-bound and lifecycle reports, not raw device samples.',
      summary: 'Reports + delivery timestamps; no raw samples', lifetimeLabel: 'Persistent · replay after restart', lifetime: 'Enqueue commits before HTTP delivery. Acknowledged delivery marks delivered_at. Closing the outbox does not delete its file; the supervisor can replay pending reports.', tables: ['outbox_reports']
    }, [app('watchdog_process/outbox.py', 38), app('watchdog_process/outbox.py', 70), app('watchdog_process/outbox.py', 120), app('watchdog_process/outbox.py', 171), app('config.py', 211)]);
    store('manifest-file', 'Runtime launch manifest', 'A temporary transport file for the resolved Manifest. The persistent manifest snapshot is stored separately in runtime_manifests in the application database.', {
      type: 'Temporary file', format: 'UTF-8 JSON · serialized Manifest', shortLocation: 'OS temporary directory / ged-manifest-*.json',
      location: 'The OS temporary directory chosen by tempfile.NamedTemporaryFile, with prefix ged-manifest- and suffix .json. Both runtime host and watchdog receive this path.', contents: 'Resolved stream/device settings and sink configuration, including output paths.',
      summary: 'Configuration passed to host and watchdog', lifetimeLabel: 'Temporary · removed after host cleanup', lifetime: 'HostSupervisor writes the file before launch and removes it after host cleanup, including handled launch failures. It is not a recording file.'
    }, [app('control/supervisor.py', 347), app('runtime_host/__main__.py', 233), app('watchdog_process/__main__.py', 136), app('control/supervisor.py', 782)]);
    for (const [id, name, ext, format, contents, sources] of [
      ['csv-recording', 'CSV sample recording', 'csv', 'UTF-8 CSV text', 'Header and serialized sample rows. CSV checkpoints flush the file buffer then commit byte/row positions in the application database. This is not fsync durability against power loss.', [app('output/managed_csv_sink.py', 487), app('output/managed_file.py', 69)]],
      ['edf-recording', 'EDF sample recording', 'edf', 'Binary EDF+ · installed pyedflib writer default', 'Channel metadata and fixed-duration sample blocks written through pyedflib. Recording components and recovery segments are indexed in output_files. The adapter uses the EdfWriter default file type, verified as EDF+ in the installed dependency.', [app('output/managed_edf_sink.py', 400), ['vue-dashboard/backend/.venv/Lib/site-packages/pyedflib/edfwriter.py', 288]]],
      ['pvfs-recording', 'PVFS sample recording', 'pvfs', 'Native binary container + embedded SQLite catalog', 'Indexed channel sample blocks and an embedded experiment.db3 metadata catalog. That embedded catalog is distinct from the dashboard application database. The writer child owns native I/O.', [app('output/managed_pvfs_sink.py', 145), app('output/managed_pvfs_sink.py', 750)]]
    ]) store(id, name, 'Sample payload destination for the configured file sink.', {
      type: 'Recording file', format, shortLocation: `OUTPUT_DIR/<dataflow_id>/<stem>.${ext}`, location: fileLocation(ext), contents,
      summary: `${ext.toUpperCase()} configured · samples saved here`, lifetimeLabel: 'Persistent · file path indexed in output_files', lifetime: 'File allocation avoids overwriting existing recordings. Error recovery may add linked components. EDF/PVFS finalization can publish a merged artifact when required; a clean single component does not imply a merge.'
    }, [...sources, app('services/sink_paths.py', 22), app('services/manifests.py', 86), app('output/managed_file.py', 215)], `${ext.toUpperCase()} sink configured.`);
    store('influx-db', 'InfluxDB destination', 'Configured service sink destination. The adapter sends persisted raw write payloads and acknowledges recording only after destination acceptance.', {
      type: 'External database', format: 'Measurement points · UTF-8 line protocol over HTTP', shortLocation: 'Configured URL / organization / bucket', location: 'Sink parameters select the InfluxDB URL, organization, bucket and measurement. The database server controls its physical files; this repository does not specify a local storage path.',
      contents: 'Timestamped sample points, tags and fields. Line protocol is the transport format, not a claim about InfluxDB internal disk format.', summary: 'Influx configured · sample points', lifetimeLabel: 'Server-managed persistence / retention', lifetime: 'Retention is configured at the destination. Local delivery spool rows are removed after accepted delivery.'
    }, [app('output/influx_sink.py', 151), app('output/influx_sink.py', 629)], 'Influx sink configured.');
    store('quest-db', 'QuestDB destination', 'Configured service sink destination using acknowledged ILP over HTTP.', {
      type: 'External database', format: 'Time-series table · ILP over HTTP', shortLocation: 'Configured HTTP endpoint / measurement table', location: 'Sink parameters select the QuestDB HTTP endpoint and measurement/table. Server deployment determines its physical data path.',
      contents: 'Rows with timestamp, acquisition_id, sink_id, channel, name and value. The local spool encodes UTF-8 JSON rows; the client converts them to ILP for transport.', summary: 'Quest configured · timestamped sample rows', lifetimeLabel: 'Server-managed persistence / retention', lifetime: 'Retention is controlled by the destination. Acknowledged delivery allows removal of the local spool record.'
    }, [app('output/quest_sink.py', 113), app('output/quest_sink.py', 166), app('output/quest_sink.py', 628)], 'Quest sink configured.');
    store('delivery-db', 'Raw sample delivery outbox', 'A separate SQLite spool for service-sink samples. The current implementation enqueues every write before attempting delivery, including healthy destinations.', {
      type: 'Database', format: 'SQLite · raw payload BLOB + loss counters', shortLocation: 'SINK_DELIVERY_OUTBOX_DIR/<dataflow_id>-sink-delivery.sqlite3',
      location: 'Default: sink-delivery-outbox/<dataflow_id>-sink-delivery.sqlite3 relative to the runtime working directory. SINK_DELIVERY_OUTBOX_DIR can be an absolute path. Current code does not rebase this relative default under the Flask instance directory.',
      contents: 'Influx payloads are UTF-8 line protocol bytes; Quest payloads are UTF-8 JSON rows. Identity, sample count and time accompany each payload. Durable loss counters remain if pending records are evicted.',
      summary: 'Influx / Quest raw samples awaiting delivery', lifetimeLabel: 'Bounded durable buffer · delete after acceptance', lifetime: 'Enqueue before replay; delete accepted records after acknowledgement. Age and byte limits can permanently evict records. Defaults include a 300-second age bound. This store is separate from the watchdog telemetry outbox.', tables: ['sink_delivery_records: payload BLOB, identity, count, timestamps', 'sink_delivery_loss: permanent eviction counters and time range']
    }, [app('watchdog_process/sink_delivery_outbox.py', 54), app('watchdog_process/sink_delivery_outbox.py', 136), app('watchdog_process/__main__.py', 158), app('config.py', 221), app('output/influx_sink.py', 397), app('output/quest_sink.py', 399)], 'Influx or Quest sink configured.');
    store('diagnostic-files', 'Session diagnostic logs', 'Session-scoped structured log files for configured process logging.', {
      type: 'Log files', format: 'UTF-8 JSONL · one redacted JSON object per line', shortLocation: 'DIAGNOSTIC_LOG_DIR/session-<id>/<layer>.jsonl',
      location: 'Default root: vue-dashboard/backend/instance/diagnostics. Layers shown here are control-plane.jsonl, runtime-host.jsonl and watchdog-driver.jsonl. DIAGNOSTIC_LOG_DIR overrides the root.',
      contents: 'Redacted diagnostic events associated with a positive session ID. These are diagnostic records rather than raw sample storage.', summary: 'Conditional · session diagnostic events', lifetimeLabel: 'Files on disk · enabled by log configuration', lifetime: 'Handler appends and flushes a JSON line. A false/empty directory disables this handler; events without a positive session ID are skipped.'
    }, [app('config.py', 30), app('logging_config.py', 135), app('logging_config.py', 224)], 'Diagnostic file logging enabled and event has a session ID.');

    for (const id of ['recording-queue', 'cancel-state', 'shared-status', 'timing-state', 'pvfs-commands', 'pvfs-receipts', 'shutdown-queue', 'pvfs-stop-event', 'pvfs-cleanup-evidence']) {
      const node = nodes.get(id); if (!node) continue;
      node.memoryOnly = true;
      node.note = (node.note ? node.note + ' ' : '') + 'Transient memory / interprocess communication. This resource does not save a file or database row. Persistence occurs only at a storage destination shown separately.';
    }
    nodes.get('manager').note += ' The heartbeat dictionary is transient server memory, not a database.';
    edge('outbox', 'telemetry-db', 'WRITE: commit report JSON', [app('watchdog_process/outbox.py', 120)]);
    edge('telemetry-db', 'health-flush', 'READ: pending report envelopes', [app('watchdog_process/process.py', 434), app('watchdog_process/outbox.py', 153)]);
    edge('health-flush', 'telemetry-db', 'UPDATE: delivered_at after HTTP acceptance', [app('watchdog_process/process.py', 440)], 'Delivery acknowledgement updates the local outbox; it is distinct from raw sample storage.');
    edge('ingest-service', 'backend-db', 'INSERT events; UPDATE lifecycle projections', [app('services/event_ingest.py', 222)], 'Persists event envelopes idempotently and updates timing, status and lifecycle evidence.');
    edge('reconcile', 'backend-db', 'UPDATE sessions, operations, ownership and claims', [app('services/sessions.py', 1198), app('services/sessions.py', 1220)], 'Terminal state and device release require sufficient current teardown evidence.', 'Terminal evidence received.');
    edge('csv-file', 'csv-recording', 'WRITE: UTF-8 CSV sample bytes', [app('output/managed_file.py', 63), app('output/managed_csv_sink.py', 487)], '', 'CSV configured.');
    edge('csv-file', 'backend-db', 'UPDATE output_files offsets / status', [app('output/managed_file.py', 69), app('output/managed_file.py', 98)], 'Metadata commit follows file-buffer flush. No sample payload is inserted into this table.', 'CSV configured.');
    const checkpoint = component('csv-file', 'storage-csv-checkpoint', 'function', 'ManagedOutputFile.checkpoint()', 'Flushes CSV bytes, then commits the byte and row positions together. The calling CSV sink acknowledges recording only after this returns.', [app('output/managed_file.py', 69)]);
    edge('csv-file', checkpoint.id, 'defines checkpoint operation', checkpoint.sources, '', '', 'ownership');
    const checkpointCall = phase.connections.find(e => e.from === 'csv-checkpoint' && e.to === 'csv-file' && e.kind === 'call');
    checkpointCall.to = checkpoint.id;
    const flushBytes = edge(checkpoint.id, 'csv-recording', 'flush file buffer', [app('output/managed_file.py', 74)], 'The implementation calls flush, not fsync.');
    const saveOffsets = edge(checkpoint.id, 'backend-db', 'commit output_files byte / row offsets', [app('output/managed_file.py', 76)]);
    flushBytes.order = {step: 1}; saveOffsets.order = {step: 2};
    checkpoint.sequence = {description: 'File flush precedes the SQL checkpoint commit. Returning to ManagedCsvSink._checkpoint then permits recording acknowledgement.', edges: [flushBytes.id, saveOffsets.id]};
    edge('native-pvfs', 'pvfs-recording', stop ? 'DRAIN, FLUSH + CLOSE native recording' : 'WRITE indexed samples + embedded catalog', [app('output/managed_pvfs_sink.py', stop ? 202 : 145)], '', 'PVFS configured.');
    edge(stop ? 'pvfs-finalize' : 'pvfs', 'backend-db', stop ? 'UPDATE output_files after writer teardown' : 'INSERT output_files segment index', [app('output/managed_pvfs_sink.py', stop ? 693 : 348)], '', 'PVFS configured.');
    if (start) {
      edge('create-session', 'backend-db', 'INSERT sessions + template snapshot', [app('services/sessions.py', 240), app('repositories/sessions.py', 56)]);
      edge('backend-db', 'resolve-manifest', 'READ session + device configuration', [app('services/manifests.py', 208)]);
      edge('resolve-manifest', 'backend-db', 'SAVE runtime_manifests content JSON + hash', [app('services/manifests.py', 260)]);
      edge('session-service', 'backend-db', 'SAVE start operation, claims and STARTING', [app('services/sessions.py', 711)]);
      edge('host-spawn', 'backend-db', 'REGISTER runtime/watchdog ownership', [app('control/supervisor.py', 332)]);
      edge('host-spawn', 'manifest-file', 'WRITE launch JSON before spawn', [app('control/supervisor.py', 347)]);
      edge('manifest-file', 'host-entry', 'READ resolved Manifest', [app('runtime_host/__main__.py', 233)]);
      edge('manifest-file', 'watchdog-entry', 'READ resolved Manifest', [app('watchdog_process/__main__.py', 136)]);
      component('host-main', 'persist-identity', 'function', 'persist_watchdog_identity()', 'The driver invokes this callback to save child identity using a minimal database app context before launch.', [app('runtime_host/__main__.py', 103)]);
      edge('driver-spawn', 'persist-identity', 'invoke identity persistence callback', [app('runtime_host/watchdog_process_driver.py', 639), app('runtime_host/__main__.py', 103)], '', '', 'call');
      edge('persist-identity', 'backend-db', 'UPDATE runtime_ownerships identity', [app('runtime_host/__main__.py', 103)]);
    } else if (stop) {
      edge('session-service', 'backend-db', 'SAVE STOPPING + stop operation', [app('services/sessions.py', 1334)]);
      edge('apply-stop-ingest', 'backend-db', 'INSERT synchronous stop evidence', [app('services/sessions.py', 1002), app('services/event_ingest.py', 222)]);
      edge('apply-stop-reconcile', 'backend-db', 'UPDATE terminal state with proof', [app('services/sessions.py', 1198)]);
      edge('telemetry-db', 'terminal-flush', 'READ final pending envelopes', [app('watchdog_process/process.py', 434)]);
      edge('terminal-flush', 'telemetry-db', 'MARK final delivered reports', [app('watchdog_process/process.py', 440)]);
      edge('host-stop', 'manifest-file', 'DELETE temporary launch JSON', [app('control/supervisor.py', 782)]);
    } else {
      edge('host-entry', 'manifest-file', 'launch configuration artifact', [app('runtime_host/__main__.py', 233), app('control/supervisor.py', 782)], 'Structural link to the file read during startup and retained until host cleanup. This is not a repeated read during acquisition.', '', 'ownership');
    }
    for (const [from, layer, source] of [['api', 'control-plane', app('__init__.py', 58)], ['host', 'runtime-host', app('runtime_host/__main__.py', 239)], ['watchdog', 'watchdog-driver', app('watchdog_process/__main__.py', 207)]]) {
      edge(from, 'diagnostic-files', `APPEND ${layer}.jsonl`, [source, app('logging_config.py', 135)], 'Process-level logging summary. SessionDiagnosticJsonlHandler.emit executes on the logging caller thread; this arrow does not create a log-writing thread.', 'File handler enabled and event carries a session ID.');
    }
    const edf = component('worker-main', 'storage-edf', 'class', 'ManagedEdfSink', 'Optional configured sink. Writes EDF sample blocks and updates output metadata in the application database.', [app('output/managed_edf_sink.py', 400)], 'EDF configured.');
    edf.note = 'This is the default inline callback context. Configured observe_on scheduling uses the existing sink scheduler thread roles.';
    edge(stop ? 'sink-exit' : 'acquire-loop', edf.id, stop ? 'close configured EDF sink' : 'deliver samples to EDF sink', [app('runtime_child/sink_factory.py', 427)], '', 'EDF configured.', stop ? 'call' : 'data');
    edge(edf.id, 'edf-recording', stop ? 'FLUSH + CLOSE EDF recording' : 'WRITE EDF sample blocks', [app('output/managed_edf_sink.py', stop ? 340 : 393)], '', 'EDF configured.');
    edge(edf.id, 'backend-db', 'SAVE output_files segment metadata', [app('output/managed_edf_sink.py', stop ? 371 : 396), app('output/managed_file.py', 148)], '', 'EDF configured.');
    edge(edf.id, 'recording-queue', 'report confirmed EDF sample bounds', [app('output/managed_edf_sink.py', 398)], 'The bound recording callback forwards confirmed bounds to the shared recording queue.', 'EDF configured and samples checkpointed.', 'report');
    for (const [type, name, target, line] of [['influx', 'ManagedInfluxSink', 'influx-db', 397], ['quest', 'ManagedQuestSink', 'quest-db', 399]]) {
      const parent = component('worker-main', `storage-${type}`, 'class', name, 'Optional configured service sink. Persists each raw write to the delivery outbox before ordered replay to the destination.', [app(`output/${type}_sink.py`, line)], `${type} sink configured.`);
      parent.note = 'Default inline execution in acquisition worker main. Configured observe_on scheduling moves flush, delivery and replay to the existing sink scheduler threads in the same process. There is no separate replay daemon.';
      const deliver = component(parent.id, `storage-${type}-deliver`, 'function', `${name}._deliver()`, 'Enqueues a raw payload before attempting replay. A failed enqueue does not proceed to replay.', [app(`output/${type}_sink.py`, line)]);
      const replay = component(parent.id, `storage-${type}-replay`, 'function', `${name}._replay_pending()`, 'Reads pending records in insertion order. Destination acceptance precedes recording acknowledgement and outbox removal.', [app(`output/${type}_sink.py`, line + 26)]);
      edge(parent.id, deliver.id, 'defines delivery operation', deliver.sources, '', '', 'ownership');
      edge(parent.id, replay.id, 'defines replay operation', replay.sources, '', '', 'ownership');
      edge(stop ? 'sink-exit' : 'acquire-loop', parent.id, stop ? 'close configured service sink' : 'deliver configured service samples', [app('runtime_child/sink_factory.py', type === 'influx' ? 523 : 576)], '', `${type} sink configured.`, stop ? 'call' : 'data');
      if (!stop) {
        edge(parent.id, deliver.id, 'write / flush calls delivery', deliver.sources, '', `${type} sink configured.`, 'call');
        const write = edge(deliver.id, 'delivery-db', 'persist raw payload BLOB', deliver.sources);
        const attempt = edge(deliver.id, replay.id, 'attempt ordered replay', [app(`output/${type}_sink.py`, line + 24)], '', 'Enqueue accepted.', 'call');
        write.order = {step: 1}; attempt.order = {step: 2};
        deliver.sequence = {description: 'Persist first, then attempt delivery. This applies even when the destination is healthy.', edges: [write.id, attempt.id]};
      } else {
        edge(parent.id, replay.id, 'final replay attempt on close', [app(`output/${type}_sink.py`, type === 'influx' ? 343 : 345)], 'Close attempts delivery; remaining buffered rows stay subject to spool retention.', `${type} sink open and connected.`, 'call');
      }
      edge('delivery-db', replay.id, 'READ pending payloads in order', replay.sources);
      const send = edge(replay.id, target, 'send samples; await acceptance', [app(`output/${type}_sink.py`, line + 26)], 'Transport format is shown on the destination card. This does not describe the database server internal file format.');
      const remove = edge(replay.id, 'delivery-db', 'delete accepted rows from spool', [app(`output/${type}_sink.py`, line + 26)], 'Recording acknowledgement precedes batch removal. Eviction is a separate loss path.', 'Destination accepted the records.');
      edge(replay.id, 'recording-queue', 'report accepted sample bounds', [app(`output/${type}_sink.py`, type === 'influx' ? 447 : 449)], 'The worker-bound callback forwards recording evidence after the destination accepts the payload.', 'Destination accepted the records.', 'report');
      send.order = {step: 1}; remove.order = {step: 2};
      replay.sequence = {description: 'Read pending rows, send them in order and acknowledge recording after destination acceptance. Then remove accepted records from the spool. A failed send stops the drain.', edges: [send.id, remove.id]};
    }
    phase.note += ' Storage cards show source-defined paths and defaults, not the active deployment configuration. Configured file and service sinks are alternatives. Plot is a live display and is not a persistent sample store. Diagnostics arrows summarize logging across each process, without inventing a log-writing thread.';
    const modelsByCaller = {
      'create-session':['sessions'], 'resolve-manifest':['sessions','device_configs','runtime_manifests'],
      'session-service':['sessions','operations','device_configs'], 'host-spawn':['runtime_ownerships'],
      'persist-identity':['runtime_ownerships'], 'csv-file':['output_files'], 'storage-csv-checkpoint':['output_files'],
      'pvfs':['output_files'], 'pvfs-finalize':['output_files'], 'storage-edf':['output_files'],
      'ingest-service':['backend_events','sessions','runtime_ownerships'], 'apply-stop-ingest':['backend_events','sessions','runtime_ownerships'],
      'reconcile':['sessions','operations','runtime_ownerships','device_configs'], 'apply-stop-reconcile':['sessions','operations','runtime_ownerships','device_configs']
    };
    for (const e of phase.connections) {
      if (e.from === 'backend-db' || e.to === 'backend-db') e.models = modelsByCaller[e.from === 'backend-db' ? e.to : e.from] || [];
      if (e.from === 'backend-db' && e.to === 'resolve-manifest') e.models = ['sessions','device_configs'];
      if (e.from === 'resolve-manifest' && e.to === 'backend-db') e.models = ['runtime_manifests'];
      if (e.from === 'telemetry-db' || e.to === 'telemetry-db') e.models = ['outbox_reports'];
      if (e.from === 'delivery-db' || e.to === 'delivery-db') e.models = ['sink_delivery_records','sink_delivery_loss'];
    }
  }
})();
