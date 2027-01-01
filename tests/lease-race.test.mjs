import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness, drainTimeout } from './helpers/harness.mjs';

async function drive(h, promise) {
  let done = false, value, error;
  promise.then(v => { done = true; value = v; }, e => { done = true; error = e; });
  for (let i = 0; i < 400 && !done; i++) { await new Promise(r => setTimeout(r, 8)); await h.clock.advance(20); }
  assert.ok(done, 'promise settled');
  if (error) throw error;
  return value;
}

test('simultaneous non-waiting requests admit only one lease', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    const results = await drive(h, Promise.all([
      h.manager.acquireLease({holder:'first',jobId:'musetalk'}),
      h.manager.acquireLease({holder:'second',jobId:'musetalk'})
    ]));
    assert.equal(results.filter(r => r.ok).length, 1);
    assert.match(results.find(r => !r.ok).reason, /busy/);
    assert.equal((await h.manager.status()).lease.id, results.find(r => r.ok).leaseId);
  } finally { await h.stop(); }
});

test('priority handoff is nonpreemptive and FIFO within a priority', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({holder:'owner'}));
    const low = h.manager.acquireLease({holder:'low', jobId:'ltxvideo', wait:true, timeoutSec:600});
    const high1 = h.manager.acquireLease({holder:'high1', jobId:'sd15', wait:true, timeoutSec:600});
    const high2 = h.manager.acquireLease({holder:'high2', jobId:'sd15', wait:true, timeoutSec:600});
    assert.equal((await h.manager.status()).lease.id, owner.leaseId);
    await h.manager.releaseLease({leaseId:owner.leaseId});
    const a = await drive(h, high1); assert.equal(a.ok, true);
    assert.equal((await h.manager.status()).lease.holder, 'high1');
    await h.manager.releaseLease({leaseId:a.leaseId});
    const b = await drive(h, high2); assert.equal(b.ok, true);
    assert.equal((await h.manager.status()).lease.holder, 'high2');
    await h.manager.releaseLease({leaseId:b.leaseId});
    const c = await drive(h, low); assert.equal(c.ok, true);
    await h.manager.releaseLease({leaseId:c.leaseId});
  } finally { await h.stop(); }
});

test('a lower-priority waiter never jumps ahead of a higher-priority model, regardless of wait time', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({holder:'owner'}));
    const low = h.manager.acquireLease({holder:'aged', jobId:'ltxvideo', wait:true, timeoutSec:600});
    await h.clock.advance(11000);
    const high = h.manager.acquireLease({holder:'new', jobId:'sd15', wait:true, timeoutSec:600});
    await h.manager.releaseLease({leaseId:owner.leaseId});
    const a = await drive(h, high);
    assert.equal(a.ok, true);
    assert.equal((await h.manager.status()).lease.holder, 'new');
    await h.manager.releaseLease({leaseId:a.leaseId});
    const b = await drive(h, low);
    assert.equal(b.ok, true);
    await h.manager.releaseLease({leaseId:b.leaseId});
  } finally { await h.stop(); }
});

test('cancelled and timed out waiters do not receive or block leases', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({holder:'owner'}));
    const controller = new AbortController();
    const cancelled = h.manager.acquireLease({holder:'cancelled', jobId:'sd15', wait:true, timeoutSec:600, signal:controller.signal});
    const timed = h.manager.acquireLease({holder:'timed', jobId:'sd15', wait:true, timeoutSec:1});
    const survivor = h.manager.acquireLease({holder:'survivor', jobId:'ltxvideo', wait:true, timeoutSec:600});
    controller.abort();
    assert.match((await drive(h, cancelled)).reason, /cancel/);
    assert.match((await drive(h, timed)).reason, /timed out/);
    assert.equal((await h.manager.status()).lease.id, owner.leaseId);
    await h.manager.releaseLease({leaseId:owner.leaseId});
    const result = await drive(h, survivor); assert.equal(result.ok, true);
    assert.equal((await h.manager.status()).lease.holder, 'survivor');
    await h.manager.releaseLease({leaseId:result.leaseId});
    assert.equal((await h.manager.status()).lease, null);
  } finally { await h.stop(); }
});

test('cancellation during GPU drain rolls back the acquiring lease', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    h.router.drainImpl = async () => { throw drainTimeout(1); };
    const controller = new AbortController();
    const pending = h.manager.acquireLease({holder:'cancel-drain', timeoutSec:600, signal:controller.signal});
    for (let i = 0; i < 100 && !(await h.manager.status()).pending.length; i++) {
      await new Promise(r => setTimeout(r, 8)); await h.clock.advance(500);
    }
    assert.equal((await h.manager.status()).lease.state, 'acquiring');
    controller.abort();
    assert.match((await drive(h, pending)).reason, /cancel/);
    assert.equal((await h.manager.status()).lease, null);
  } finally { await h.stop(); }
});
