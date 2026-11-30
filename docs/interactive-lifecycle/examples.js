(() => {
  const common = {
    session_id:42, claimed_session_id:42, device_config_id:7, experiment_id:'experiment-sleep',
    name:'Morning recording', description:'Record one device for 60 seconds', notes:'Baseline recording',
    duration_seconds:60, dataflow_id:'flow-042', runtime_id:'runtime-042', watchdog_id:'watchdog-042',
    device_id:'device-7', target_device_id:'device-7', sink_id:'csv-1', logical_sink_id:'logical-output-1',
    output_id:'output-1', acquisition_id:'flow-042', operation_id:'operation-1', command_id:'command-1',
    report_id:'report-1', request_id:'request-1', activity_id:'activity-1', incident_id:'incident-1',
    recovery_id:'recovery-1', gap_id:'gap-1', scan_id:'scan-1', template_id:'template-baseline',
    hardware_id:'POD-DEMO-001', physical_device_id:'pod8206hr:POD-DEMO-001', nickname:'EEG device',
    color:'#2675a8', display_label:'EEG device on COM3', availability:'available',
    sink_type:'csv', path:'output/flow-042/recording.csv', relative_path:'sessions/baseline.toml',
    source_template_name:'Baseline', source_template_ref:'sessions/baseline.toml',
    source_template:'devices/pod8206hr.toml', schema_version:'1', boundary_version:1,
    command:'start', scope:'dataflow', state:'running', status:'open', phase:'running', comms:'current',
    sequence:3, segment_index:0, byte_offset:4096, row_offset:128, byte_loss:0, sample_loss:0,
    byte_size:80, sample_count:1, lost_records:2, lost_bytes:160, lost_samples:2,
    pid:12480, watchdog_pid:12492, runtime_port:5201, watchdog_control_port:5202,
    event_type:'recording_acknowledged', sink_key:'flow-042:influx-1', idempotency_key:'sample-batch-1',
    request_key:'start-session-42', creation_request_key:'create-session-42',
    acquisition_state:'open', artifact_state:'not_required', delivery_state:'pending',
    lifecycle_state:'ACTIVE', integrity_state:'MATCHED', confidence:'uncertain',
    boundary_kind:'csv', reason:'Device stopped responding', policy:'automate',
    kind:'operation', category:'lifecycle', severity:'info', title:'Run started',
    summary:'Acquisition started for session 42', source_type:'operation', source_id:'operation-1',
    body:'Check the electrode connection before the next run.',
    measurement:'samples', channel:'EEG1', value:12.5,
    connection:{preference:'vcp',baudrate:9600}, parameters:{}, warnings_json:[],
    device_flows:[{device_config_id:7,sinks:[{sink_type:'csv',sink_parameters:{}}]}],
    watchdog_outbox_path:'watchdog-outbox/watchdog-042.sqlite3'
  };
  const enums={DeviceType:'pod8206hr',DeviceClaimState:'claimed',OperationScope:'dataflow',OperationState:'running',RuntimeOwnershipState:'running',WatchdogProcessState:'running',SessionStatus:'ACTIVE',PolicyMode:'AUTOMATE'};
  window.schemaExample = (table,field) => {
    const name=field.name,type=field.type;
    const result=(value,note='')=>({value,note});
    if(table.table==='experiments'&&name==='name')return result('Sleep study');
    if(name==='id')return result(type.includes('Integer')||type==='INTEGER'?(table.table==='device_configs'?7:42):table.table==='experiments'?'experiment-sleep':`${table.table.replace(/s$/,'').replaceAll('_','-')}-1`);
    if(type.startsWith('Enum('))return result(enums[type.match(/^Enum\((\w+)/)[1]]);
    if(name==='port')return result(table.table==='runtime_ownerships'?5201:'COM3');
    if(name==='timestamp')return result(table.store==='influx-db'?1792141200000000000:'2026-10-16T09:00:00Z');
    if(name==='record_time')return result(1792141200,'Unix seconds');
    if(name==='payload'&&table.store==='delivery-db')return result('samples,channel=EEG1,name=POD-DEMO-001 value=12.5 1792141200000000000','Decoded Influx payload bytes');
    if(name==='payload')return result({dataflow_id:'flow-042'},'JSON excerpt; remaining envelope/event fields omitted');
    if(name==='content')return result({dataflow_id:'flow-042',session_id:42,duration_seconds:60},'Manifest excerpt');
    if(name==='device_flows')return result(common.device_flows,'One illustrative device and CSV sink');
    if(/token/.test(name)&&!name.includes('fence'))return result('demo-token','Illustrative placeholder');
    if(/hash|fingerprint/.test(name))return result('a3f9…d72c','Abbreviated hash');
    if(name==='name'&&table.store!=='backend-db')return result('POD-DEMO-001');
    if(Object.hasOwn(common,name))return result(common[name]);
    if(type.includes('Boolean'))return result(name==='show_timestamp');
    if(type.includes('DateTime')||name==='enqueued_at'||name==='delivered_at'){
      if(/ended|cancelled|archived|resolved|acknowledged|finalized|adopted|stopped|delivered|scheduled|expires|finished/.test(name))return result(null,'Not set in this example');
      return result('2026-10-16T09:00:00Z');
    }
    if(field.nullable)return result(null,'Not set in this example');
    if(type==='JSON')return result({},'No additional values in this example');
    if(/Integer|BigInteger|INTEGER|REAL|Float|DOUBLE/.test(type))return result(1);
    if(field.default&&/^['"].*['"]$/.test(field.default))return result(field.default.slice(1,-1));
    return result('example-'+name.replaceAll('_','-'));
  };
})();
