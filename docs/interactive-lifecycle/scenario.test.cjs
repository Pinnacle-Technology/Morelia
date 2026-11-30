const assert = require('node:assert/strict');
global.window = {};
require('./architecture.js');
require('./storage.js');
require('./scenario.js');
require('./schemas.js');
const sinks = ['csv', 'pvfs', 'edf', 'influx', 'quest'];
let checked = 0;
for (const source of Object.values(window.lifecyclePhases)) {
  const original = JSON.stringify(source);
  for (let mask = 1; mask < 32; mask++) for (const persistence of [false, true]) {
    const selected = sinks.filter((_, i) => mask & (1 << i));
    const config = {persistence, streams: [{device: 'Pod8206HR', sinks: selected}, {device: 'Pod8401HR', sinks: ['csv']}]};
    const phase = window.projectScenario(source, config), nodes = new Map(), edges = new Map();
    function visit(node) { assert(!nodes.has(node.id), node.id); nodes.set(node.id, node); (node.children || []).forEach(visit); }
    [...phase.processes, ...phase.stores, ...phase.externals].forEach(visit);
    for (const edge of phase.connections) {
      assert(nodes.has(edge.from) && nodes.has(edge.to), edge.id);
      assert(!edges.has(edge.id), edge.id); edges.set(edge.id, edge);
    }
    for (const node of nodes.values()) for (const [i, id] of (node.sequence?.edges || []).entries()) {
      const edge = edges.get(id); assert(edge, id); assert.equal(edge.from, node.id); assert.equal(edge.order.step, i + 1);
    }
    assert.equal(phase.processes.filter(n => n.id.startsWith('worker')).length, 2);
    assert.equal(phase.processes.filter(n => n.id.startsWith('writer')).length, Number(selected.includes('pvfs')));
    assert.equal(phase.processes.find(n => n.id === 'watchdog').children.filter(n => n.id.startsWith('watcher-thread')).length, 2);
    assert(!nodes.has('worker-scheduler'));
    assert.equal(nodes.has('worker-command'), !selected.includes('pvfs'));
    assert(nodes.has('worker-command--stream-2'));
    assert.equal(nodes.has('telemetry-db'), persistence);
    assert.equal(nodes.has('delivery-db'), persistence && selected.some(s => ['influx','quest'].includes(s)));
    assert.equal(nodes.has('influx-db'), selected.includes('influx'));
    assert.equal(nodes.has('quest-db'), selected.includes('quest'));
    for (const id of ['backend-db', 'manager', 'host', 'watchdog']) assert.equal([...nodes.keys()].filter(n => n === id || n.startsWith(id + '--')).length, 1);
    for (const edge of phase.connections) if (edge.from.startsWith('recovery-start') && edge.to.startsWith('worker-entry')) assert.equal(edge.from.includes('--stream-2'), edge.to.includes('--stream-2'));
    checked++;
  }
  assert.equal(JSON.stringify(source), original);
  const four = window.projectScenario(source, {persistence: true, streams: sinks.slice(0,4).map(sink => ({device:'Pod8401HR',sinks:[sink]}))});
  assert.equal(four.processes.filter(n => n.id.startsWith('worker')).length,4);
  const reset = window.projectScenario(source, {persistence:false,streams:[{device:'Pod8206HR',sinks:['csv']}]});
  assert.deepEqual(reset.stores.map(s=>s.id),['backend-db','csv-recording']);
}
const session = window.lifecycleSchemas.find(t=>t.table==='sessions');
assert(session.fields.some(f=>f.name==='device_flows'&&f.type==='JSON'));
assert(!session.fields.some(f=>f.name==='recording_bounds'));
assert.equal(window.lifecycleSchemas.find(t=>t.table==='outbox_reports').fields.find(f=>f.name==='payload').type,'TEXT');
assert.equal(window.lifecycleSchemas.find(t=>t.table==='sink_delivery_records').fields.find(f=>f.name==='payload').type,'BLOB');
console.log(`${checked} scenario/phase combinations passed; four-stream topology, reset and schema distinctions passed.`);
