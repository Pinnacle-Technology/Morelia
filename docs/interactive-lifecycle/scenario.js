(() => {
  const walk = (node, fn) => { fn(node); (node.children || []).forEach(child => walk(child, fn)); };
  const roots = {
    csv: ['csv', 'csv-file', 'csv-ack', 'csv-recording'],
    pvfs: ['pvfs', 'pvfs-commands', 'worker-relay', 'writer', 'pvfs-recording', 'pvfs-stop-event', 'pvfs-cleanup-evidence'],
    edf: ['storage-edf', 'edf-recording'], influx: ['storage-influx'], quest: ['storage-quest']
  };
  window.projectScenario = (source, config) => {
    if (source.fixedIncident) return structuredClone(source);
    const base = structuredClone(source), catalog = new Map();
    [...base.processes, ...(base.stores || []), ...(base.externals || [])].forEach(n => walk(n, x => catalog.set(x.id, x)));
    const local = new Set();
    ['worker', 'writer', 'watcher-thread', 'csv-recording', 'edf-recording', 'pvfs-recording'].forEach(id => walk(catalog.get(id), n => local.add(n.id)));
    const used = new Set(config.streams.flatMap(s => s.sinks));
    const hiddenShared = new Set();
    if (!config.persistence) ['telemetry-db', 'manifest-file', 'diagnostic-files', 'delivery-db'].forEach(id => hiddenShared.add(id));
    if (!used.has('influx')) hiddenShared.add('influx-db');
    if (!used.has('quest')) hiddenShared.add('quest-db');
    if (!used.has('influx') && !used.has('quest')) hiddenShared.add('delivery-db');
    const result = {...base, processes: [], stores: [], connections: [], externals: base.externals || []};
    const instances = [], edgeCopies = new Map();
    for (const node of base.processes) if (!local.has(node.id)) {
      const shared = structuredClone(node);
      shared.children = shared.children.filter(n => !local.has(n.id));
      result.processes.push(shared);
    }
    for (const node of base.stores) if (!local.has(node.id) && !hiddenShared.has(node.id)) result.stores.push(node);
    for (const [i, stream] of config.streams.entries()) {
      const suffix = i ? `--stream-${i + 1}` : '', ids = new Map(), hidden = new Set(['worker-scheduler']);
      for (const [sink, ids] of Object.entries(roots)) if (!stream.sinks.includes(sink)) ids.forEach(id => hidden.add(id));
      if (stream.sinks.includes('pvfs')) hidden.add('worker-command');
      const copy = original => {
        if (hidden.has(original.id)) return null;
        const node = structuredClone(original), originalId = node.id;
        node.id += suffix; ids.set(originalId, node.id);
        node.children = (original.children || []).map(copy).filter(Boolean);
        if (node.sequence) node.sequence.originalEdges = node.sequence.edges.slice();
        if (originalId === 'worker') { node.name = `Acquisition worker · stream ${i + 1}`; node.subtitle = `${stream.device} · ${stream.sinks.map(s => s.toUpperCase()).join(' + ')}`; }
        if (originalId === 'writer') { node.name = `PVFS writer · stream ${i + 1}`; node.subtitle = 'One writer for this stream’s PVFS sink'; }
        if (i && ['worker','writer'].includes(originalId)) { node.color = `${originalId}-${i}`; node.hue = (originalId === 'worker' ? 28 + i * 54 : 320 - i * 38) % 360; }
        if (originalId === 'watcher-thread') node.name = `stream-watcher-${i}`;
        if (originalId === 'pod') node.name = stream.device;
        if (originalId === 'acquire-loop') node.name = stream.sinks.includes('pvfs') ? 'pvfs_acquisition.get_data()' : 'source.get_data()';
        if (node.storage) { node.name += ` · stream ${i + 1}`; node.storage.contents += ` This card represents the recording for stream ${i + 1}.`; }
        return node;
      };
      for (const id of ['worker', 'writer']) { const node = copy(catalog.get(id)); if (node) result.processes.push(node); }
      result.processes.find(p => p.id === 'watchdog').children.push(copy(catalog.get('watcher-thread')));
      for (const id of ['csv-recording', 'edf-recording', 'pvfs-recording']) { const node = copy(catalog.get(id)); if (node) result.stores.push(node); }
      const currentIds = new Set(ids.values());
      for (const node of [...result.processes, ...result.stores]) walk(node, n => { if (currentIds.has(n.id) && ids.has(n.instance)) n.instance = ids.get(n.instance); });
      instances.push({ids, suffix, stream});
    }
    const present = new Set();
    [...result.processes, ...result.stores, ...result.externals].forEach(n => walk(n, x => present.add(x.id)));
    for (const edge of base.connections) {
      const copies = local.has(edge.from) || local.has(edge.to) ? instances : [{ids: new Map(), suffix: ''}];
      for (const instance of copies) {
        if (instance.stream && edge.from === 'acquire-loop' && edge.to === 'pod' && edge.condition?.includes('managed PVFS sink') && !instance.stream.sinks.includes('pvfs')) continue;
        const from = local.has(edge.from) ? instance.ids.get(edge.from) : edge.from;
        const to = local.has(edge.to) ? instance.ids.get(edge.to) : edge.to;
        if (!present.has(from) || !present.has(to)) continue;
        const copy = {...structuredClone(edge), id: edge.id + instance.suffix, from, to};
        result.connections.push(copy);
        if (!edgeCopies.has(edge.id)) edgeCopies.set(edge.id, []);
        edgeCopies.get(edge.id).push(copy);
      }
    }
    [...result.processes, ...result.stores, ...result.externals].forEach(n => walk(n, node => {
      if (!node.sequence) return;
      const edges = (node.sequence.originalEdges || node.sequence.edges).flatMap(id => edgeCopies.get(id) || []).filter(e => e.from === node.id);
      if (!edges.length) { delete node.sequence; return; }
      node.sequence.edges = edges.map((e, i) => { e.order = {...e.order, step: i + 1}; return e.id; });
      if (!config.persistence) node.sequence.description += ' Numbers cover visible actions. Enable internal persistence to include hidden storage operations.';
      delete node.sequence.originalEdges;
    }));
    result.note = 'Illustrative configuration: one stream per selected device, one sink of each selected type per stream, and inline sink callbacks. Shared runtime, Manager and application database remain shared. Selecting outputs changes the documented topology; it does not run hardware. Internal persistence can be revealed with the menu.';
    result.summary = `${config.streams.length} acquisition worker${config.streams.length === 1 ? '' : 's'} with ${[...used].map(s => s.toUpperCase()).join(', ')} outputs. ${used.has('pvfs') ? 'Each PVFS output adds a writer process. ' : ''}Select a process to inspect this phase; select storage for formats and model fields.`;
    return result;
  };
})();
