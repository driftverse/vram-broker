import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';
import { createAppServer } from '../src/server.mjs';
import { request } from './helpers/net.mjs';
import http from 'node:http';

async function drive(h, p) {
  let done = false, result, error;
  p.then(x => { done = true; result = x; }, e => { done = true; error = e; });
  for (let i = 0; i < 200 && !done; i++) { await new Promise(r => setTimeout(r, 8)); await h.clock.advance(500); }
  assert.ok(done, 'operation settled');
  if (error) throw error;
  return result;
}

test('real HTTP disconnect of queued request does not seize next lease', async () => {
  const h = await harness();
  let server, req;
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({ holder: 'owner' }));
    assert.equal(owner.ok, true);
    const config = { localPort: 0 };
    server = createAppServer({ manager: h.manager, config, publicDir: '.', logger: { error() {} } });
    const port = await server.listen(0); config.localPort = port;
    const body = JSON.stringify({ holder: 'abandoned', wait: true, timeoutSec: 600 });
    req = http.request({ hostname: '127.0.0.1', port, method: 'POST', path: '/api/leases/sd15/acquire', headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) } });
    req.on('error', () => {}); req.end(body);
    await new Promise(r => setTimeout(r, 50));
    req.destroy();
    await new Promise(r => setTimeout(r, 30));
    await h.manager.releaseLease({ leaseId: owner.leaseId });
    const survivor = request(port, { method: 'POST', path: '/api/leases/ltxvideo/acquire', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ holder:'survivor', wait:true, timeoutSec:600 }) });
    const response = await drive(h, survivor);
    assert.equal(response.status, 200, response.text);
    assert.equal((await h.manager.status()).lease.holder, 'survivor');
    await h.manager.releaseLease({ leaseId: response.json.leaseId });
  } finally { req?.destroy(); if (server) await server.close(); await h.stop(); }
});

test('refresh finishing after acquisition deadline cannot grant lease', async () => {
  const h = await harness({ world: { totalMiB: 16000 } });
  let unblock;
  try {
    await h.manager.start(); await h.settle();
    const original = h.probe.snapshot;
    let entered;
    const started = new Promise(r => { entered = r; });
    const barrier = new Promise(r => { unblock = r; });
    h.probe.snapshot = async () => { entered(); await barrier; return original(); };
    const pending = h.manager.acquireLease({ holder: 'slow', timeoutSec: 1 });
    await started;
    await h.clock.advance(2000);
    unblock();
    const result = await drive(h, pending);
    assert.equal(result.ok, false, 'deadline must be enforced after refresh');
    assert.match(result.reason, /timed out/);
    assert.equal((await h.manager.status()).lease, null);
  } finally { unblock?.(); await h.stop(); }
});

test('priority edit cannot give GPU to another workload during active lease', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    const lease = await drive(h, h.manager.acquireLease({holder:'active'}));
    assert.equal(lease.ok, true);
    const before = await h.manager.status();
    const ids = before.workloads.map(w => w.id);
    const newOrder = ['lfm3', ...ids.filter(id => id !== 'lfm3')];
    await h.manager.setOrder(newOrder);
    await h.settle();
    const status = await h.manager.status();
    assert.equal(status.lease.id, lease.leaseId);
    const model = status.workloads.find(w => w.id === 'lfm3');
    assert.notEqual(model.planned.mode, 'gpu', 'active lease must keep resident off GPU');
  } finally { await h.stop(); }
});
