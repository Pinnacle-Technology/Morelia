(() => {
  const startup = ['trigger','api-handler','create-run','create-session','session-service','resolve-manifest','host-spawn','host-entry','host-prepare','driver-preflight','driver-ready','driver-spawn','watchdog-entry','runtime-preflight','build-stack','parent-pod','sink-factory','flow','recording-loop','watchdog-class','monitor-attach','inject-health','manager-serve','parent-health','runtime-start','collect-public','collect','make-worker','worker-entry','pod','acquire-loop','subscribe-sink','csv','pvfs','pvfs-start','writer-entry','native-pvfs','storage-edf','storage-influx','storage-quest','arrival-flush','first-data','watchdog-loop','watchdog-run','watcher-class','observe-startup','startup-wait','watchdog-ready','persist-identity','supervision-start','host-listen','host-ready','host-dispatch','host-handler','gate-accept','host-execute','driver-start'];
  const acquisition = ['acquire-loop','pod','arrival-flush','health-write','shared-status','csv-flush','csv-checkpoint','storage-csv-checkpoint','csv-ack','pvfs-flush','pvfs-commands','native-pvfs','storage-edf','storage-influx-deliver','storage-influx-replay','storage-quest-deliver','storage-quest-replay','relay-fn','recording-loop','handle-recording','recorded-bounds','recording-persist','read-health','publish-health','health-report','on-report','health-flush','ingest-route','ingest-service'];
  const shutdown = ['trigger','api-handler','session-service','host-stop','host-handler','gate-accept','host-execute','driver-stop','control-handler','request-stop','request-cancel','request-deadline','cancel-state','controller-shutdown','runtime-stop','main-cancel','stop-events','watchdog-stop','watchdog-loop','stop-dataflow','stop-worker','coordinate','sink-exit','csv-close','pvfs-close','pvfs-stop-writer','pvfs-stop-event','writer-entry','writer-report','pvfs-cleanup-evidence','relay-fn','storage-edf','storage-influx-replay','storage-quest-replay','source-proxy','monitor-close','manager-shutdown','runtime-close','close-resources','recording-loop','drain-recording','drain-bounds','terminal-persist','terminal-flush','apply-stop','apply-stop-ingest','apply-stop-reconcile'];
  const incident = [
  [
    "Acquisition",
    "kernel-ftdi",
    "Windows kernel before interruption",
    "Kernel resources are shared across processes. This card will show individual allocations from the October 21 third VCP run. It does not plot resident pool usage, and no older run’s baseline is substituted."
  ],
  [
    "Sample path · normal",
    "sample-device",
    "Start where the samples come from",
    "ACA represents a device whose recording path fails downstream. Its packets enter through VCP. The physically interrupted device and this representative affected stream must not be treated as the same device without evidence."
  ],
  [
    "Sample path · normal",
    "read-sample",
    "Read and timestamp device samples",
    "_stream() reads packets. get_data() filters control responses and timestamps the sample packets. The packet is already inside the acquisition worker before it reaches the failed IPC boundary."
  ],
  [
    "Sample path · normal",
    "sample-dispatch",
    "Dispatch the sample to the PVFS sink",
    "_SinkDispatch.send() calls sink.flush(timestamp, packet). ManagedPvfsSink converts channel values and calls write_frame(). This is the normal path before the sink is disabled."
  ],
  [
    "Sample path · normal",
    "enqueue-frame",
    "Queue a sample locally",
    "ManagedPvfsSink.write_frame() assigns a sequence and calls put_nowait. The acquisition thread can return before the background pipe write finishes."
  ],
  [
    "Sample path · normal",
    "local-queue",
    "Accept the frame into local worker memory",
    "put_nowait accepts the command into the worker’s local queue buffer. Acceptance says nothing yet about pipe delivery or file persistence."
  ],
  [
    "Sample path · normal",
    "pipe-send",
    "A separate thread sends the sample",
    "QueueFeederThread serializes and sends the command. VCP and D2XX both use this downstream PVFS pipe. Keeping the USB connection alive does not guarantee this delivery succeeds."
  ],
  [
    "Sample path · normal",
    "sample-pipe",
    "Cross the process boundary through a Windows pipe",
    "The feeder sends serialized frame commands to the writer process. This is the boundary where Windows later rejects sequence 338844. Device reads and PVFS disk writes occur on either side of it."
  ],
  [
    "Sample path · normal",
    "receive-frame",
    "Check the next expected sequence",
    "The writer is a separate process. In normal operation, _pvfs_writer_target() receives exactly the next sequence, validates the command, and proceeds to append."
  ],
  [
    "Sample path · normal",
    "continue-write",
    "Append valid frames and acknowledge progress",
    "Contiguous frames reach _append_legacy_writer_frame(). Confirmed persistence is different from local queue acceptance. This healthy branch will not run for the frame that reveals a gap."
  ],
  [
    "Sample path · normal",
    "flush-file",
    "Flush a complete sample block",
    "Valid frames accumulate in the writer. _flush_legacy_writer() writes the block, flushes the channels and container, then advances the confirmed sample count."
  ],
  [
    "Sample path · normal",
    "incident-file",
    "Samples finally reach the PVFS file",
    "This file is the persistent destination. A locally queued frame has not necessarily reached it. In the failed ACA segment, the stop summary confirms 338,000 saved samples."
  ],
  [
    "Unplug and presence",
    "usb-change",
    "A device is interrupted",
    "One device interruption can initiate device handling and recovery checks. This does not establish that all other devices disconnected or restarted. ACA represents an affected downstream recording path."
  ],
  [
    "Unplug and presence",
    "presence-check",
    "Check the affected connection",
    "The watcher checks stream health and connection presence. An acquisition worker can fail even when its device is still physically present."
  ],
  [
    "Unplug and presence",
    "presence-cache",
    "Reuse the presence snapshot",
    "EndpointInventoryCache reduces repeated enumeration. COM and D2XX snapshots are separate. This cache cannot guarantee that Windows has enough resources for all pipe writes."
  ],
  [
    "Unplug and presence",
    "native-inventory",
    "Alternative branch: D2XX inventory",
    "A D2XX cache miss refreshes native endpoints. This explains the supported alternative transport, not an extra call required by this VCP run."
  ],
  [
    "Unplug and presence",
    "com-inventory",
    "VCP branch: enumerate COM ports",
    "VCP uses comports(). Its device stack still includes ftdibus.sys. A VCP run therefore does not exclude driver allocation behavior seen with D2XX."
  ],
  [
    "Kernel evidence",
    "kernel-ftdi",
    "14:36:56.301 · 51.69 MB allocation",
    "The device-specific IgnoreHWSerNum query reports NAME NOT FOUND and length 51,687,504 bytes. ETL records 51,691,520 bytes after page rounding on the same thread and helper branch. That is about 51.7 MB, not 51 GB. A matched free follows 0.380 ms later."
  ],
  [
    "Kernel evidence",
    "kernel-ftdi",
    "The fallback registry-query interval",
    "The fallback query starts at 14:36:56.310; a later query is logged at 14:36:57.924. The 1.614-second gap includes driver and system work. It does not isolate allocator duration or prove an uninitialized length. The next application errors fall within this interval."
  ],
  [
    "Pipe delivery fails",
    "pipe-send",
    "Acquisition · Windows rejects the pipe send",
    "Startup has succeeded and recording is underway. The device sample has reached the acquisition worker and its local queue. At 14:36:57.095, Windows rejects the feeder thread’s 156-byte send for frame 338844 with error 1450. The frame never reaches the writer. These errors precede the 3.490 GB ETL event; the exact resource cause remains unresolved."
  ],
  [
    "Pipe delivery fails",
    "sample-pipe",
    "Break here: frame 338844 never crosses",
    "The producer’s pipe_write fails. The missing frame never reaches the writer’s sequence check, append buffer, or PVFS file. Frame 338845 subsequently crosses the same pipe; this is not proof that all pipe traffic has stopped."
  ],
  [
    "Pipe delivery fails",
    "feeder-failure",
    "Log the error; do not retry the frame",
    "The diagnostic is written to stderr. It does not place an unexpected error message into the sample queue. The next frame still arrives, so the failed send does not prove the feeder thread immediately died."
  ],
  [
    "Writer fails",
    "receive-frame",
    "Acquisition · writer rejects the sequence gap",
    "At 14:36:57.545, the separate writer receives valid frame 338845 but expects 338844. Windows already lost the earlier frame during delivery; now the application treats that gap as fatal. ManagedPvfsSinkError is raised before appending 338845 to PVFS. Failure reporting, worker cleanup, and watchdog recovery follow this point."
  ],
  [
    "Writer fails",
    "writer-failure",
    "Handle failure and leave the writer process",
    "The writer catches the sequence error, closes its native writer, emits a failed receipt, and returns. Later stop summaries confirm all four writer processes exited with code 0, without forced termination. The recording failed even though process exit was orderly."
  ],
  [
    "Failure returns to worker",
    "receipt-relay",
    "Read failure on the separate receipt channel",
    "_relay_recording() runs inside the acquisition worker. It receives and validates the writer’s failed receipt, then finishes. This failure message is expected on this channel."
  ],
  [
    "Failure returns to worker",
    "mark-failed",
    "Mark the sink as failed",
    "The receipt validator calls _fail(), storing the terminal error and notifying waiters. The acquisition process now knows persistence failed. Neither the receipt nor a live heartbeat can restore the missing frame."
  ],
  [
    "Sink disabled",
    "sample-dispatch",
    "The next sink write can disable this output",
    "Source-code path: flush() checks the stored terminal error. _SinkDispatch.send() catches the exception and disables this sink, then skips later samples for it. Acquisition may still be alive. Disabling the sink and exiting the worker are different events."
  ],
  [
    "Later kernel event",
    "kernel-ftdi",
    "14:36:57.925 · 3.490 GB allocation",
    "ETL records 3,489,890,304 nonpaged bytes on the fallback helper branch, matching the PML query length after 4 KiB rounding. The matched free is 4.913 ms later. This event timestamp follows the logged sends and sequence gaps; do not draw a proven chronological cause from its size alone."
  ],
  [
    "Acquisition worker fails",
    "worker-cleanup",
    "Cleanup raises the stored recording error",
    "When acquisition leaves its context, ExitStack runs close_pvfs(), sink.__exit__(), close(), and _finalize_segment(). Cleanup releases resources and records failure; it is not a reset. The stored error escapes this cleanup path in the worker traceback."
  ],
  [
    "Acquisition worker fails",
    "worker-exit",
    "The acquisition process fails",
    "The cleanup exception escapes the worker entry point. The original stream no longer has a healthy acquisition worker. This is a Python exception path, not evidence of Windows killing the process for using too much RAM."
  ],
  [
    "Watchdog survives",
    "watchdog-alive",
    "The watchdog is still running",
    "The watchdog continues reporting and later observes a missing ACA worker and waiting_for_heartbeat after a failed PING. It can survive while recording fails. A briefly healthy status can race with the failure."
  ],
  [
    "Watchdog survives",
    "fresh-recovery",
    "Recovery is possible, not guaranteed",
    "The watchdog resolves a fresh address and follows cleanup and restart policy. Replacement workers and segments can resume future recording. They cannot recreate missing samples. Later 14:45 failures are outside the captured ETL and are a separate incident."
  ],
  [
    "What still needs proof",
    "kernel-ftdi",
    "Identify the resource behind error 1450",
    "Collect synchronized resident-pool, available-memory and commit counters, allocation-call timing, and device-instance events. The current capture ties suspicious registry lengths to allocations, but does not isolate the exact resource that rejected the pipe writes."
  ],
  [
    "What still needs proof",
    "worker-exit",
    "Verify recovery and saved data separately",
    "Check worker identity, fresh heartbeats, confirmed recording receipts, segment boundaries, and final close evidence. ACA’s stop summary has 338,000 confirmed samples and 340,762 attempted commands. An alive watchdog or writer exit code 0 is not proof that every sample was saved."
  ]
];
  window.usbWalkthroughConfig = {streams:[{device:'Pod8401HR',sinks:['pvfs']}],persistence:false};
  window.buildLifecycleWalkthrough = (tour, config) => {
    const projections=new Map(),catalogs=new Map(),parentsByPhase=new Map();
    for(const [key,value] of Object.entries(window.lifecyclePhases)){
      const phase=window.projectScenario(value,tour==='surge'?window.usbWalkthroughConfig:config);
      projections.set(key,phase);
      const catalog=new Map(),parents=new Map(),visit=(n,ancestors=[])=>{catalog.set(n.id,n);parents.set(n.id,ancestors);(n.children||[]).forEach(child=>visit(child,[...ancestors,n.id]));};
      [...phase.processes,...(phase.externals||[]),...(phase.stores||[])].forEach(n=>visit(n));catalogs.set(key,catalog);
      parentsByPhase.set(key,parents);
    }
    const steps=[];
    const seenByPhase=new Map();
    const lessons={
      'startup:trigger':'You choose a device and output, then click Start. This dialog sends the run request to the backend API.',
      'startup:api-handler':'This API function receives the Start request. It calls sessions.create_run() to create and start the run.',
      'startup:create-run':'This service function first asks a helper to create the Session record. After the helper returns, it calls start_managed() for an immediate run.',
      'startup:create-session':'This helper saves the Session and returns it to create_run(). The Session holds settings and status; it does not launch acquisition itself.',
      'startup:session-model':'Session is the saved record for this run. It holds configuration, status and runtime identifiers. Service functions use the record to coordinate the run.',
      'startup:runtime':'MoreliaRuntime builds and coordinates acquisition inside the watchdog process. It creates device sources, sinks, the dataflow and the watchdog. It is not an acquisition worker.',
      'startup:worker-entry':'This is the entry point inside one acquisition worker. It reconstructs that worker’s device and sinks, then enters the acquisition loop.',
      'startup:flow':'One AcknowledgedDataFlow manages the acquisition workers. It extends DataFlow and adds queues and acknowledgement handling for recording and shutdown.',
      'startup:monitor':'AcknowledgedDataFlowMonitor coordinates worker stop and restart. It checks acknowledgement evidence during cleanup before recovery proceeds.'
    };
    const addExact=(phase,id,stage,title,description)=>{
      const catalog=catalogs.get(phase),n=catalog.get(id),parents=parentsByPhase.get(phase).get(id);
      if(!seenByPhase.has(phase))seenByPhase.set(phase,new Set());
      const seen=seenByPhase.get(phase);
      for(const parent of parents){
        if(!seen.has(parent)&&!['process','thread'].includes(catalog.get(parent).kind))addExact(phase,parent,stage);
      }
      const prior=steps.at(-1)?.phase===phase?steps.at(-1).nodes[0]:null;
      const candidates=projections.get(phase).connections.filter(e=>(e.to===id&&seen.has(e.from))||(e.from===id&&seen.has(e.to)));
      const score=e=>(e.from===prior||e.to===prior?8:0)+(e.to===id?4:0)+(!['ownership','inheritance','hypothesis'].includes(e.kind)?2:0);
      candidates.sort((a,b)=>score(b)-score(a));
      const edge=candidates[0],context=parents.filter(p=>['process','thread'].includes(catalog.get(p).kind)).map(p=>catalog.get(p).name).join(' / ');
      steps.push({phase,stage,title:title||n.name,description:description||lessons[`${phase}:${id.split('--stream-')[0]}`]||n.description,
        context:`${n.dataRole?'DATA MODEL':n.kind.toUpperCase()}${context?' · '+context:''}`,nodes:[id],edges:edge?[edge.id]:[],allocationEvent:n.allocations?.find(event=>title?.startsWith(event.time))?.id,
        connection:edge?`${catalog.get(edge.from).name} → ${catalog.get(edge.to).name}: ${edge.label}`:'',complete:false});
      seen.add(id);
    };
    const add=(phase,base,stage,title,description)=>{
      for(const id of catalogs.get(phase).keys())if(id.split('--stream-')[0]===base)addExact(phase,id,stage,title,description);
    };
    const startupDetails={'create-session':['session-model','backend-db'],'resolve-manifest':['manifest-model','device-flow-model','sink-config-model'],'host-spawn':['manifest-file'],'manager-serve':['shared-status']};
    startup.forEach(id=>{add('startup',id,'Startup');(startupDetails[id]||[]).forEach(detail=>add('startup',detail,'Startup'));});
    if(tour==='surge')incident.forEach(([stage,id,title,description])=>add('surge',id,stage,title,description));
    else{
      const destinations={'csv-flush':['csv-file','csv-recording'],'csv-checkpoint':['backend-db'],'native-pvfs':['pvfs-recording'],'storage-edf':['edf-recording'],'storage-influx-replay':['influx-db'],'storage-quest-replay':['quest-db'],'on-report':['telemetry-db']};
      acquisition.forEach(id=>{add('acquisition',id,'Acquisition');(destinations[id]||[]).forEach(detail=>add('acquisition',detail,'Acquisition'));});
      shutdown.forEach(id=>add('shutdown',id,'Shutdown'));
    }
    steps.push({phase:tour==='surge'?'surge':'shutdown',stage:'Complete',title:tour==='surge'?'USB incident walkthrough complete':'Lifecycle walkthrough complete',description:tour==='surge'?'Confirmed: failed sample send → exact sequence gap → writer reports failure and exits → acquisition cleanup fails. The watchdog survives and attempts recovery. The exact kernel resource behind error 1450 remains unproven.':'Explore the complete shutdown graph. The tour shows individual components in a reading order; asynchronous work and conditional branches are not a single global call sequence.',nodes:[],edges:[],complete:true});
    return steps;
  };
})();
