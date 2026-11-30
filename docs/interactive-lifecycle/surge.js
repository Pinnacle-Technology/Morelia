(() => {
  const source = (path, line) => ['vue-dashboard/backend/app/' + path, line];
  const evidence = ['docs/interactive-lifecycle/evidence/usb-surge.md', 1];
  const node = (id, kind, name, description, sources, children = [], extra = {}) => ({id, kind, name, description, sources, children, ...extra});
  const fn = (id, name, description, sources) => node(id, 'function', name, description, sources);
  const thread = (id, name, description, children, sources) => node(id, 'thread', name, description, sources, children);
  const process = (id, name, color, subtitle, children, sources, description) => node(id, 'process', name, description, sources, children, {color, subtitle});
  const edge = (id, from, to, kind, label, description, sources) => ({id, from, to, kind, label, description, sources});
  const cache = source('services/connections.py', 23), presence = source('runtime_child/morelia.py', 1000), resolve = source('runtime_child/morelia.py', 993);
  const queue = source('runtime_child/queue_diagnostics.py', 49), sink = source('output/managed_pvfs_sink.py', 431), writer = source('output/managed_pvfs_sink.py', 79);
  const failed = source('output/managed_pvfs_sink.py', 161), relay = source('output/managed_pvfs_sink.py', 904), validate = source('output/managed_pvfs_sink.py', 930), fail = source('output/managed_pvfs_sink.py', 833);
  const cleanup = source('runtime_child/pvfs_acquisition.py', 170), finalize = source('output/managed_pvfs_sink.py', 992), watch = ['src/Morelia/Watchdog/watchdog.py', 706];
  window.lifecyclePhases.surge = {
    fixedIncident: true,
    title: 'How a lost frame stops another stream.',
    summary: 'Lifecycle position: active acquisition and recording, after startup and before failure cleanup. Follow the sample from the ACA device into worker RAM, across the Windows pipe, and toward PVFS. Windows rejects one send; the writer then rejects the resulting sequence gap. October 21, third VCP run. Dashed amber arrows mark unproven causes.',
    note: 'Saved evidence, not live status. ACA represents four separate worker/writer pairs: ACA, ANA, AVA, and BJLA. Startup illustrates one PVFS stream. This view replaces the older continue-after-gap story with current fail-on-gap behavior. Reading order is not a global execution timeline. Later 14:45 failures fall outside this ETL.',
    externals: [
      node('sample-device','resource','ACA device · sample source','The representative device supplies packets through VCP in this experiment. D2XX is the other supported transport. The demonstrated loss occurs downstream, after samples have entered the acquisition worker; it does not require this device to have been unplugged.',[source('runtime_child/pvfs_acquisition.py',86),evidence]),
      node('usb-change', 'trigger', 'USB interruption', 'An interruption can affect device reads and Windows device handling. Other streams have separate processes but share kernel resources. This does not prove that all devices restarted or that ACA was physically unplugged.', [evidence]),
      node('kernel-ftdi', 'resource', 'Windows kernel · Ftdi pool', 'System PID 4, thread 20344 records two nonpaged Ftdi allocations. PML registry lengths match ETL sizes after rounding to 4 KiB, on the same driver helper branches. VCP still uses ftdibus.sys beneath the serial driver.', [evidence], [], {
        captureLabel: 'Oct 21 · third VCP run · CDT',
        baseline: {rate:'Allocation events', description:'Resident memory use is not plotted'},
        allocations: [{id:'alloc-51mb',time:'14:36:56.301',bytes:51691520,label:'51.69 MB'}, {id:'alloc-349gb',time:'14:36:57.925',bytes:3489890304,label:'3.490 GB'}],
        allocationNotes: ['Individual events, not total RAM.', 'Matched frees: 0.380 ms / 4.913 ms.', 'ETL reports zero lost events.', 'Resident pool / exact limit: unknown.'],
        methods:['ftdibus.sys+0x13dd4','IgnoreHWSerNum registry helper'],
        note:'The first registry length was 51,687,504 bytes, not 51 GB. The fallback length was 3,489,887,232 bytes. NAME NOT FOUND alone is not proof of a bug. An unchecked or stale length is a candidate explanation. Send errors at 14:36:57.095–.515 precede the large ETL event at .925. Allocation/free event intervals do not measure the entire allocation call.'
      })
    ],
    processes: [
      process('watchdog','Watchdog process','watchdog','Survives · monitors and attempts recovery',[
        thread('surge-watcher','Per-stream watcher · role','Observes worker and heartbeat state independently of the writer. A live watchdog cannot restore samples that never reached disk.',[
          fn('presence-check','MoreliaRuntime._stream_port_present()','Checks this stream’s connection presence. A worker failure and a missing port are different observations.',[presence,watch]),
          node('presence-cache','class','EndpointInventoryCache','Shares snapshots for one second. COM and D2XX have separate snapshots and locks. Cache hits reduce scans; they do not control Windows PnP or reserve pipe resources.',[cache],[],{methods:['get("d2xx")','get("vcp")']}),
          fn('native-inventory','list_native_endpoints()','Alternative D2XX cache-miss branch. Rebuilds D2XX inventory and annotates endpoint identities. This is not the VCP scan path.',[source('services/connections.py',74),source('discovery/ftdi_transport.py',131)]),
          fn('com-inventory','list_vcp_endpoints()','VCP cache-miss branch. Uses pyserial comports() and identity annotation. Avoiding D2XX calls does not remove the shared FTDI bus driver.',[source('services/connections.py',56),evidence]),
          fn('watchdog-alive','Stream watcher · observe failure','The watchdog keeps reporting. ACA later reports a missing worker and waiting_for_heartbeat after a failed PING. A brief healthy report can race with failure; heartbeat health does not certify recording completeness.',[watch,evidence]),
          fn('fresh-recovery','MoreliaRuntime._resolve_stream_port()','Resolves a fresh address, bypassing the presence cache. Recovery also depends on cleanup and restart policy. Watchdog survival does not prove restart succeeded or restore lost samples.',[resolve,watch,evidence])
        ],[watch])
      ],[presence,watch],'This process survives the observed recording failures. Recovery has separate failure modes.'),
      process('worker','Acquisition worker · ACA','worker','Producer 10912 · sink error reaches cleanup',[
        thread('surge-main','Acquisition main thread','Reads the device, submits frames, and closes the sink when acquisition exits.',[
          fn('read-sample','_stream() → read_pod_packet()','Reads packets through the device transport. get_data filters control packets, timestamps samples, and sends them to the sink dispatch. Read failures on an unplugged device are a different failure point from the Windows pipe rejection shown here.',[source('runtime_child/pvfs_acquisition.py',86),source('runtime_child/pvfs_acquisition.py',175)]),
          fn('sample-dispatch','_SinkDispatch.send() → sink.flush()','Delivers each timestamped packet to ManagedPvfsSink.flush(), which converts channel values and calls write_frame(). If flush raises, dispatch disables this sink and reports failure. It can keep consuming source samples while skipping this failed sink.',[['src/Morelia/Stream/source.py',214],source('output/managed_pvfs_sink.py',528)]),
          fn('enqueue-frame','ManagedPvfsSink.write_frame()','Builds an ordered command and calls put_nowait. Local acceptance does not prove delivery or persistence.',[sink]),
          node('local-queue','resource','Local sample queue · worker RAM','put_nowait accepts the frame into a local multiprocessing queue buffer. QueueFeederThread drains that buffer asynchronously. This memory is owned by the acquisition process; it is not the writer’s input buffer or the PVFS file.',[sink,queue],[],{memoryOnly:true}),
          fn('worker-cleanup','close_pvfs() → sink.__exit__()','ExitStack performs cleanup. close() reaches _finalize_segment(), which preserves the terminal writer error and raises ManagedPvfsSinkError. The captured worker traceback ends on this path.',[cleanup,finalize,evidence]),
          node('worker-exit','resource','Acquisition process · failed','The cleanup exception escapes the acquisition entry point. The original worker is no longer healthy. This is a Python failure path; no evidence shows Windows forcibly killing it for memory use. Final session codes also include later recovery attempts.',[cleanup,finalize,evidence])
        ],[sink,cleanup]),
        thread('surge-feeder','QueueFeederThread','Serializes local commands and sends them over a Windows pipe asynchronously.',[
          fn('pipe-send','send_bytes() · delivery fails (1450)','During active acquisition, after the device sample reaches worker RAM: Windows rejects ACA sequence 338844, a 156-byte frame command, with error 1450 at 14:36:57.095. The failure is at interprocess delivery, before writer validation or a PVFS append. ANA, AVA, and BJLA each lose one frame too.',[queue,evidence]),
          node('sample-pipe','resource','Windows pipe · delivery boundary','The interprocess sample channel. Frame 338844 fails at the producer’s pipe_write stage and never reaches the writer. Frame 338845 subsequently arrives. This is the first confirmed break in the sample path, before any PVFS file write for that missing frame.',[queue,evidence],[],{memoryOnly:true}),
          fn('feeder-failure','_FeederDiagnostics.failed()','Logs to stderr without injecting an error into the sample queue. No retry restores the failed frame. The next frame arrives, so this does not show the feeder immediately died.',[queue,evidence])
        ],[queue]),
        thread('surge-receipt','PVFS receipt relay · thread','Receives writer results on a separate receipt channel inside the acquisition process.',[
          fn('receipt-relay','ManagedPvfsSink._relay_recording()','Reads and validates the failed receipt, then returns. This is expected protocol on a separate receipt queue, not an error mixed with sample commands.',[relay,validate]),
          fn('mark-failed','ManagedPvfsSink._fail()','The receipt validator calls _fail. It stores _terminal_error, wakes waiting operations, and reports sink failure. Future operations and cleanup see that error.',[validate,fail,evidence])
        ],[relay])
      ],[sink,queue,relay],'ACA represents four affected producers. A downstream delivery failure can stop recording even if the device remains connected.'),
      process('writer','PVFS writer · ACA','writer','Writer 33376 · recording failed, exit code 0',[
        thread('surge-writer-main','Writer main thread','Runs in a separate process from acquisition.',[
          fn('receive-frame','Sequence check · gap is fatal','_pvfs_writer_target() receives valid frame 338845 while expecting 338844. This is the second failure point: application sequence validation, after the earlier Windows send failure. It raises ManagedPvfsSinkError before appending 338845. Frame 338844 never reached this process.',[writer,source('output/managed_pvfs_sink.py',119),evidence]),
          fn('continue-write','_append_legacy_writer_frame()','Healthy branch only: append a contiguous frame and publish confirmed progress. The gap branch raises before this call. ACA reports 338,000 confirmed samples versus 340,762 attempted commands at stop.',[source('output/managed_pvfs_sink.py',132),evidence]),
          fn('flush-file','_flush_legacy_writer()','Writes buffered channel blocks through the native PVFS writer, flushes the channels and container, then advances the confirmed sample count. The missing frame never reaches this operation. The gap error also prevents appending the arriving N+1 frame.',[source('output/managed_pvfs_sink.py',699),source('output/managed_pvfs_sink.py',718)]),
          fn('writer-failure','_pvfs_writer_target() · failure handler','Catches the exception, closes the native writer, emits a failed receipt, and returns. All four stop summaries show writer exit code 0 and no forced termination. This is handled recording failure, not recording success or a native crash.',[failed,evidence])
        ],[writer])
      ],[writer,evidence],'Stops accepting frames after the gap. A normal process return does not certify successful recording.')
    ],
    stores: [node('incident-file','storage','ACA · PVFS recording segment','Persistent destination for sample blocks. This segment stops advancing after the writer fails. The stop summary confirms 338,000 saved samples; no claim is made that all locally accepted frames were saved.',[source('output/managed_pvfs_sink.py',718),evidence],[],{storage:{type:'Recording file',format:'PVFS · channel sample blocks',shortLocation:'ACA segment · 338,000 confirmed',location:'The current output segment for ACA; the raw recording is not embedded in this diagram.',contents:'Native PVFS sample blocks and embedded recording metadata.',summary:'Confirmed samples before failure',lifetimeLabel:'Persistent file · recording interrupted',lifetime:'The saved segment survives process exit. A later recovery may open a new segment; it cannot recreate the missing samples.'}})],
    connections: [
      edge('surge-device-read','sample-device','read-sample','data','Device → decoded sample packets','VCP in this run; D2XX is an alternative transport. This is the source-side data path.',[source('runtime_child/pvfs_acquisition.py',86)]),
      edge('surge-dispatch','read-sample','sample-dispatch','data','Filter control packets · timestamp samples','get_data subscribes the sink dispatch to the timestamped stream.',[source('runtime_child/pvfs_acquisition.py',175)]),
      edge('surge-dispatch-frame','sample-dispatch','enqueue-frame','call','flush(packet) → write_frame(values)','The managed sink translates the packet to channel values.',[source('output/managed_pvfs_sink.py',528)]),
      edge('surge-usb-watch','usb-change','presence-check','lifecycle','Interruption → presence check','Event relationship, not a device calling Python.',[presence,evidence]),
      edge('surge-usb-pnp','usb-change','kernel-ftdi','hypothesis','UNRESOLVED · initiating action','Driver activity occurs during the experiment. Exact device-instance attribution remains incomplete.',[evidence]),
      edge('surge-check-cache','presence-check','presence-cache','call','Check cached presence','Runtime supplies the shared cache.',[presence,cache]),
      edge('surge-cache-native','presence-cache','native-inventory','call','Alternative D2XX cache miss','Only this snapshot is refreshed.',[cache]),
      edge('surge-cache-com','presence-cache','com-inventory','call','VCP cache miss','Separate transport snapshot and lock.',[cache]),
      edge('surge-refresh-pnp','com-inventory','kernel-ftdi','hypothesis','UNPROVEN · scan causes driver work?','The kernel stack does not establish this user-mode caller. Caching cannot suppress all PnP work.',[evidence]),
      edge('surge-pressure-pipe','kernel-ftdi','pipe-send','hypothesis','UNPROVEN · resource pressure','Same-run correlation. Send errors precede the 3.490 GB event timestamp. Exact failed resource and allocator call timing remain unresolved.',[evidence]),
      edge('surge-enqueue','enqueue-frame','local-queue','data','put_nowait · locally accepted','Local acceptance precedes knowledge of delivery.',[sink,queue]),
      edge('surge-buffer-send','local-queue','pipe-send','data','Feeder drains and serializes','A different thread performs the actual send.',[sink,queue]),
      edge('surge-pipe-write','pipe-send','sample-pipe','data','Delivery fails · 338844 lost','Windows error 1450 at pipe_write during acquisition. The device sample already reached the worker; the serialized frame never reaches the writer. No retry restores it.',[queue,evidence]),
      edge('surge-error','pipe-send','feeder-failure','report','1450 · frame not delivered','Diagnostic reports the failure; it is not a sample payload.',[queue,evidence]),
      edge('surge-next','sample-pipe','receive-frame','data','338845 arrives · 338844 expected','All four failed producer sequences match receiver gaps. The arriving frame is well-formed but out of sequence. The writer rejects the gap before PVFS append.',[evidence,writer]),
      edge('surge-write','receive-frame','continue-write','call','Only if sequence is contiguous','Healthy branch. A gap raises before append.',[writer]),
      edge('surge-block-flush','continue-write','flush-file','call','When a block is ready · flush','Buffered frames are written as a block, not necessarily one disk write per input frame.',[source('output/managed_pvfs_sink.py',699)]),
      edge('surge-save-file','flush-file','incident-file','data','Persist channel blocks · confirm count','This path stops advancing after recording failure. Earlier confirmed samples remain the evidence of successful writes.',[source('output/managed_pvfs_sink.py',718),evidence]),
      edge('surge-writer-fail','receive-frame','writer-failure','lifecycle','Gap → caught exception','Control transfers to the same function’s exception handler.',[writer,failed]),
      edge('surge-receipt','writer-failure','receipt-relay','report','Separate receipt queue · failed','Expected writer-to-parent protocol. Samples travel the opposite way on their own queue.',[failed,relay]),
      edge('surge-mark-failed','receipt-relay','mark-failed','call','Validate receipt → store failure','The relay calls the validator; its failed branch calls _fail.',[relay,validate,fail]),
      edge('surge-disable-dispatch','mark-failed','sample-dispatch','lifecycle','Next sink write fails · disable sink','Stored error is checked on the next flush. Dispatch catches that exception and skips later deliveries to this sink. This is error propagation, not a direct call by _fail.',[fail,source('output/managed_pvfs_sink.py',505),['src/Morelia/Stream/source.py',214]]),
      edge('surge-cleanup','mark-failed','worker-cleanup','lifecycle','Stored error surfaces at cleanup','Error propagation, not a direct call. ExitStack runs cleanup on the acquisition thread.',[fail,cleanup,finalize]),
      edge('surge-worker-exit','worker-cleanup','worker-exit','lifecycle','Unhandled ManagedPvfsSinkError','Worker traceback shows this exception escaping.',[finalize,evidence]),
      edge('surge-observe','worker-exit','watchdog-alive','report','Observe worker / heartbeat','Independent watchdog observation, not a call by the exited process.',[watch,evidence]),
      edge('surge-recovery','watchdog-alive','fresh-recovery','lifecycle','Conditional recovery','Monitoring / policy transition, not a direct call by this descriptive observation node.',[watch,resolve,evidence]),
      edge('surge-reopen','fresh-recovery','enqueue-frame','lifecycle','If recovery succeeds · new worker','A replacement can resume with a new segment. This is not evidence that this run recovered cleanly or restored lost samples.',[resolve,watch,sink])
    ]
  };
  const states = {
    watchdog: [
      {label:'Running · watching stream health'},
      {after:'watchdog-alive',label:'Alive · observes worker failure'},
      {after:'fresh-recovery',label:'Alive · recovery attempted, success unproven'}
    ],
    worker: [
      {label:'Running · acquisition and pipe delivery'},
      {after:'feeder-failure',label:'Frame lost · producer error logged'},
      {after:'mark-failed',label:'Sink failed · terminal error stored'},
      {after:'worker-exit',label:'Worker failed · cleanup exception escaped'}
    ],
    writer: [
      {label:'Running · requires contiguous frames'},
      {after:'writer-failure',label:'Recording failed · handled writer exit (code 0)'}
    ]
  };
  window.lifecyclePhases.surge.processes.forEach(p=>{p.statusTimeline=states[p.id];});
})();
