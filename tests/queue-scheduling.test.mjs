import { test } from 'node:test';
import assert from 'node:assert/strict';
import { rm } from 'node:fs/promises';
import { join } from 'node:path';
import { harness } from './helpers/harness.mjs';
import { createManager } from '../src/manager.mjs';

async function drive(h, promise, { stepMs = 200, maxSteps = 500 } = {}) {
  let done = false, value, error;
  promise.then((v) => { done = true; value = v; }, (e) => { done = true; error = e; });
  for (let i = 0; i < maxSteps && !done; i += 1) {
    await new Promise((r) => setTimeout(r, 5));
    await h.clock.advance(stepMs);
  }
  assert.ok(done, 'promise settled');
  if (error) throw error;
  return value;
}

async function queueDepth(h, n) {
  for (let i = 0; i < 200; i += 1) {
    const s = await h.manager.status();
    if (s.queueDepth === n) return s;
    await h.clock.advance(100);
  }
  throw new Error(`queue depth did not reach ${n}`);
}

test('queue priority is job order, FIFO within priority, and never preempts the active lease', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    // ltxvideo is priority 3, sdxl priority 5, sd15 priority 2, musetalk priority 1.
    const owner = await drive(h, h.manager.acquireLease({ holder: 'owner', jobId: 'ltxvideo' }));
    assert.equal(owner.ok, true);

    const low = h.manager.acquireLease({ holder: 'low', jobId: 'sdxl', wait: true, timeoutSec: 600 });
    const high = h.manager.acquireLease({ holder: 'high', jobId: 'sd15', wait: true, timeoutSec: 600 });
    let s = await queueDepth(h, 2);
    assert.equal(s.lease.id, owner.leaseId, 'active lease must not be preempted by queued work');
    assert.equal(s.queue.find((e) => e.jobId === 'sd15').head, true);
    assert.equal(s.queue.find((e) => e.jobId === 'sd15').priority, 2);
    assert.equal(s.queue.find((e) => e.jobId === 'sdxl').head, false);
    assert.equal(s.queue.find((e) => e.jobId === 'sdxl').priority, 5);

    // A newer, higher-priority arrival is head of line but still cannot seize the active lease.
    const newer = h.manager.acquireLease({ holder: 'newer', jobId: 'musetalk', wait: true, timeoutSec: 600 });
    s = await queueDepth(h, 3);
    assert.equal(s.lease.id, owner.leaseId, 'a higher-priority waiter must not preempt the active lease');
    assert.deepEqual(s.queue.slice(0, 3).map((e) => e.jobId), ['musetalk', 'sd15', 'sdxl']);

    await h.manager.releaseLease({ leaseId: owner.leaseId });
    const first = await drive(h, newer);
    assert.equal(first.ok, true);
    assert.equal((await h.manager.status()).lease.id, first.leaseId);
    assert.equal((await h.manager.status()).queueDepth, 2, 'the granted waiter left the queue');

    await h.manager.releaseLease({ leaseId: first.leaseId });
    const second = await drive(h, high);
    assert.equal(second.ok, true);
    assert.equal((await h.manager.status()).lease.holder, 'high');

    await h.manager.releaseLease({ leaseId: second.leaseId });
    const third = await drive(h, low);
    assert.equal(third.ok, true);
    assert.equal((await h.manager.status()).lease.holder, 'low');
    await h.manager.releaseLease({ leaseId: third.leaseId });
  } finally { await h.stop(); }
});

test('CPU fallback under an active GPU lease does not preempt it and frees the GPU for the next job', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({ holder: 'owner', jobId: 'musetalk' }));
    assert.equal(owner.ok, true);

    const fb = await drive(
      h,
      h.manager.acquireLease({ holder: 'cpu-fallback', jobId: 'sd15', wait: true, timeoutSec: 30, fallback: true, cpuFallbackAfterMs: 400 }),
      { stepMs: 200, maxSteps: 200 },
    );
    assert.equal(fb.ok, true, JSON.stringify(fb));
    assert.equal(fb.fallback, 'cpu');
    assert.equal(fb.placement, 'cpu');
    assert.ok(fb.leaseId, 'a CPU fallback still returns a releasable lease id');

    let s = await h.manager.status();
    assert.equal(s.lease.id, owner.leaseId, 'the active GPU lease must survive the fallback');
    assert.equal(s.lease.holder, 'owner');
    assert.equal(s.queueDepth, 0);
    assert.equal(s.cpuLeases.length, 1);
    assert.equal(s.cpuLeases[0].jobId, 'sd15');
    assert.equal(s.workloads.find((w) => w.id === 'sd15').actual.mode, 'cpu');
    assert.equal(s.workloads.find((w) => w.id === 'sd15').cpuLease.id, fb.leaseId);

    // The GPU is not reserved by the CPU admission: the owner can still release and the GPU is free.
    await h.manager.releaseLease({ leaseId: owner.leaseId });
    // Let the manager finish restoring placements before releasing the CPU admission; releasing
    // both leases in the same tick can overlap replans and leave a transient load quarantine.
    await h.clock.advance(1000);
    await h.manager.releaseLease({ leaseId: fb.leaseId });
    for (let i = 0; i < 100; i += 1) {
      if (!(await h.manager.status()).quarantine) break;
      await h.clock.advance(500);
    }
    const gpu = await drive(h, h.manager.acquireLease({ holder: 'gpu-now', jobId: 'sd15', wait: true, timeoutSec: 30 }));
    assert.equal(gpu.ok, true, JSON.stringify(gpu));
    assert.equal(gpu.fallback, undefined);
    await h.manager.releaseLease({ leaseId: gpu.leaseId });
  } finally { await h.stop(); }
});

test('non-blocking fallback admits to CPU immediately and a CPU lease blocks only that job', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({ holder: 'owner', jobId: 'musetalk' }));
    const fb = await drive(h, h.manager.acquireLease({ holder: 'nowait', jobId: 'sd15', wait: false, fallback: true }));
    assert.equal(fb.ok, true);
    assert.equal(fb.fallback, 'cpu');
    assert.equal((await h.manager.status()).queueDepth, 0, 'a non-blocking fallback must not queue');

    // The CPU lease blocks the same job from the GPU, but does not block other jobs.
    const blocked = await h.manager.acquireLease({ holder: 'same-job', jobId: 'sd15', wait: true, timeoutSec: 5 });
    assert.equal(blocked.ok, false);
    assert.match(blocked.reason, /already running on CPU/);
    assert.equal(blocked.code, 'cpu_lease');

    const other = await drive(h, h.manager.acquireLease({ holder: 'other', jobId: 'ltxvideo', wait: true, timeoutSec: 5 }));
    assert.equal(other.ok, false, 'the GPU is still held by the owner; another job must not jump it');

    await h.manager.releaseLease({ leaseId: owner.leaseId });
    const otherOk = await drive(h, h.manager.acquireLease({ holder: 'other', jobId: 'ltxvideo', wait: true, timeoutSec: 30 }));
    assert.equal(otherOk.ok, true, JSON.stringify(otherOk));
    await h.manager.releaseLease({ leaseId: otherOk.leaseId });
    await h.manager.releaseLease({ leaseId: fb.leaseId });
  } finally { await h.stop(); }
});

test('CPU fallback is persisted across a restart, blocks that job only, and keeps GPU admission open', async () => {
  const h = await harness();
  let second = null;
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({ holder: 'owner', jobId: 'musetalk' }));
    const fb = await drive(h, h.manager.acquireLease({ holder: 'cpu-fallback', jobId: 'sd15', wait: true, timeoutSec: 30, fallback: true, cpuFallbackAfterMs: 300 }));
    assert.equal(fb.ok, true);
    assert.equal(fb.fallback, 'cpu');
    await h.manager.releaseLease({ leaseId: owner.leaseId });
    // Let the manager restore idle placements and clear any load quarantine before a graceful
    // restart; a shutdown must not persist a quarantine that a fresh process could verify as clear.
    for (let i = 0; i < 200; i += 1) {
      if (!(await h.manager.status()).quarantine) break;
      await h.clock.advance(500);
    }
    await h.manager.stop();
    second = createManager({ store: h.store, router: h.router, ollama: h.ollama, probe: h.probe, clock: h.clock });
    await second.start();
    await second.idle();

    // The CPU lease survived and still reserves sd15 on CPU...
    const blocked = await second.acquireLease({ holder: 'retry', jobId: 'sd15', wait: true, timeoutSec: 5 });
    assert.equal(blocked.ok, false);
    assert.match(blocked.reason, /already running on CPU/);

    // ...while the GPU remains available to every other job.
    const other = await drive({ clock: h.clock }, second.acquireLease({ holder: 'other', jobId: 'ltxvideo', wait: true, timeoutSec: 30 }));
    assert.equal(other.ok, true, JSON.stringify(other));
    assert.equal((await second.status()).lease.jobId, 'ltxvideo');
    await second.releaseLease({ leaseId: other.leaseId });

    // Releasing the CPU lease drops the CPU reservation; the GPU was already shown open to
    // other jobs while the CPU lease was active (ltxvideo above).
    await second.releaseLease({ leaseId: fb.leaseId });
    await h.clock.advance(1000);
    const after = await second.status();
    assert.equal(after.cpuLeases.length, 0, 'the released CPU lease must be gone');
    assert.notEqual(after.workloads.find((w) => w.id === 'sd15').actual.mode, 'cpu', 'sd15 must no longer be pinned to CPU');
  } finally {
    if (second) await second.stop();
    await h.stop();
  }
});

test('cancelling a fallback waiter leaves no CPU lease and no queue entry', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({ holder: 'owner', jobId: 'musetalk' }));
    const controller = new AbortController();
    const pending = h.manager.acquireLease({
      holder: 'cancelled', jobId: 'sd15', wait: true, timeoutSec: 30,
      fallback: true, cpuFallbackAfterMs: 60_000, signal: controller.signal,
    });
    await queueDepth(h, 1);
    controller.abort();
    const result = await drive(h, pending, { stepMs: 100, maxSteps: 100 });
    assert.match(result.reason, /cancel/i);
    const s = await h.manager.status();
    assert.equal(s.queueDepth, 0, 'cancelled waiter must leave the queue');
    assert.equal(s.cpuLeases.length, 0, 'cancelled fallback must not create a CPU lease');
    assert.equal(s.lease.id, owner.leaseId);

    await h.manager.releaseLease({ leaseId: owner.leaseId });
    const later = await drive(h, h.manager.acquireLease({ holder: 'later', jobId: 'sd15', wait: true, timeoutSec: 30 }));
    assert.equal(later.ok, true, JSON.stringify(later));
    await h.manager.releaseLease({ leaseId: later.leaseId });
  } finally { await h.stop(); }
});

test('without the fallback option a busy job still fails instead of silently using CPU', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({ holder: 'owner', jobId: 'musetalk' }));
    const r = await drive(h, h.manager.acquireLease({ holder: 'strict', jobId: 'sd15', wait: true, timeoutSec: 2 }), { stepMs: 200, maxSteps: 100 });
    assert.equal(r.ok, false);
    assert.equal(r.fallback, undefined);
    assert.equal((await h.manager.status()).cpuLeases.length, 0);
    assert.equal((await h.manager.status()).lease.id, owner.leaseId);
    await h.manager.releaseLease({ leaseId: owner.leaseId });
  } finally { await h.stop(); }
});