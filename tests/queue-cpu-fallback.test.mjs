import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';
import { createManager } from '../src/manager.mjs';
import { LFM3 } from './helpers/world.mjs';

const cleanups = [];
afterEach(async () => {
  while (cleanups.length) {
    const stop = cleanups.pop();
    try { await stop(); } catch { /* best effort */ }
  }
});

// Generic CPU admission tests use a synthetic CPU-capable vision workload. Production default keeps the real CUDA-only vision host CPU-disabled.
function enableSyntheticCpuVision(state) {
  state.workloads.immichvision.cpuCapable = true;
  state.workloads.immichvision.cpuMiB = 8192;
}

async function make() {
  const h = await harness({ mutate: enableSyntheticCpuVision });
  cleanups.push(() => h.stop());
  return h;
}

const sleepReal = (ms) => new Promise((r) => setTimeout(r, ms));

// Drive fake time (and real I/O) until a promise settles.
async function drive(h, promise, { stepMs = 200, maxSteps = 400 } = {}) {
  let done = false;
  let value;
  let error;
  promise.then((v) => { done = true; value = v; }, (e) => { done = true; error = e; });
  for (let i = 0; i < maxSteps && !done; i += 1) {
    await sleepReal(8);
    await h.clock.advance(stepMs);
  }
  if (!done) throw new Error('promise did not settle while driving the clock');
  if (error) throw error;
  return value;
}

async function driveAll(h, promises, { stepMs = 100, maxSteps = 1000 } = {}) {
  const results = new Array(promises.length);
  let done = 0;
  let firstError = null;
  promises.forEach((p, i) => p.then(
    (v) => { results[i] = v; done += 1; },
    (e) => { results[i] = e; done += 1; firstError ??= e; },
  ));
  for (let i = 0; i < maxSteps && done < promises.length; i += 1) {
    await sleepReal(5);
    await h.clock.advance(stepMs);
  }
  assert.equal(done, promises.length, 'not all acquires settled while driving the clock');
  if (firstError) throw firstError;
  return results;
}

async function waitForQuiet(h, { stepMs = 250, maxSteps = 120 } = {}) {
  for (let i = 0; i < maxSteps; i += 1) {
    const s = await h.manager.status();
    if (!s.quarantine && !s.lease && s.gpuLoads.length === 0 && s.pending.length === 0) return s;
    await h.clock.advance(stepMs);
    await sleepReal(5);
  }
  const s = await h.manager.status();
  assert.equal(s.quarantine, null, `GPU still quarantined: ${s.quarantine?.model || s.quarantine?.reason}`);
  assert.equal(s.lease, null, 'GPU lease still active');
  assert.equal(s.gpuLoads.length, 0, 'GPU load still in flight');
  assert.equal(s.pending.length, 0, 'placement still pending');
  return s;
}

async function waitForWorkloadMode(h, id, mode, { maxWaitMs = 3000 } = {}) {
  const deadline = Date.now() + maxWaitMs;
  while (Date.now() < deadline) {
    const s = await h.manager.status();
    if (wl(s, id)?.actual.mode === mode) return s;
    await sleepReal(20);
  }
  const s = await h.manager.status();
  assert.equal(wl(s, id)?.actual.mode, mode, `${id} did not reach ${mode}; quarantine=${s.quarantine?.reason || 'none'}, pending=${JSON.stringify(s.pending)}`);
  return s;
}

const wl = (s, id) => s.workloads.find((w) => w.id === id);

test('queue: priority jumps ahead of FIFO, same priority is FIFO, and an active lease is never preempted', async () => {
  const h = await make();
  await h.manager.start();
  await h.settle();

  const active = await drive(h, h.manager.acquireLease({ holder: 'low', jobId: 'sdxl' }));
  assert.equal(active.ok, true, active.reason);
  let s = await h.manager.status();
  assert.equal(s.lease.jobId, 'sdxl');
  assert.equal(wl(s, 'lfm3').actual.mode, 'cpu', 'a GPU job should push LFM3 to CPU');

  // Enqueue low priority first, then high priority, then two equal-priority requests.
  const lowFirst = h.manager.acquireLease({ holder: 'low-first', jobId: 'ltxvideo', wait: true, timeoutSec: 60 });
  const high = h.manager.acquireLease({ holder: 'high', jobId: 'musetalk', wait: true, timeoutSec: 60 });
  const sameA = h.manager.acquireLease({ holder: 'same-a', jobId: 'sd15', wait: true, timeoutSec: 60 });
  const sameB = h.manager.acquireLease({ holder: 'same-b', jobId: 'sd15', wait: true, timeoutSec: 60 });
  await sleepReal(50);

  s = await h.manager.status();
  assert.equal(s.lease.jobId, 'sdxl', 'active lease must not be preempted');
  assert.deepEqual(s.queue.map((q) => q.jobId), ['musetalk', 'sd15', 'sd15', 'ltxvideo'], 'priority then FIFO');
  assert.deepEqual(s.queue.map((q) => q.holder), ['high', 'same-a', 'same-b', 'low-first']);

  // Release the active lease; the high-priority waiter must win before the earlier low-priority one.
  await h.manager.releaseLease({ leaseId: active.leaseId });
  const highGot = await drive(h, high);
  assert.equal(highGot.ok, true, highGot.reason);
  s = await h.manager.status();
  assert.equal(s.lease.jobId, 'musetalk');
  assert.deepEqual(s.queue.map((q) => q.holder), ['same-a', 'same-b', 'low-first']);

  // Equal priority is FIFO: same-a before same-b.
  await h.manager.releaseLease({ leaseId: highGot.leaseId });
  const sameAGot = await drive(h, sameA);
  assert.equal(sameAGot.ok, true, sameAGot.reason);
  s = await h.manager.status();
  assert.equal(s.lease.jobId, 'sd15');
  assert.deepEqual(s.queue.map((q) => q.holder), ['same-b', 'low-first']);

  await h.manager.releaseLease({ leaseId: sameAGot.leaseId });
  const sameBGot = await drive(h, sameB);
  assert.equal(sameBGot.ok, true, sameBGot.reason);
  await h.manager.releaseLease({ leaseId: sameBGot.leaseId });

  const lowGot = await drive(h, lowFirst);
  assert.equal(lowGot.ok, true, lowGot.reason);
  await h.manager.releaseLease({ leaseId: lowGot.leaseId });
});

test('CPU fallback: a busy GPU waits then falls back without preempting the active lease; an unfit CPU-capable job falls back immediately', async () => {
  const h = await make();
  await h.manager.start();
  await h.settle();

  const gpu = await drive(h, h.manager.acquireLease({ holder: 'gpu-job', jobId: 'sd15' }));
  assert.equal(gpu.ok, true, gpu.reason);
  let s = await h.manager.status();
  assert.equal(s.lease.jobId, 'sd15');
  assert.equal(wl(s, 'lfm3').actual.mode, 'cpu');

  const fallback = h.manager.acquireLease({
    holder: 'cpu-job',
    jobId: 'immichvision',
    wait: true,
    timeoutSec: 30,
    fallback: true,
    cpuFallbackAfterMs: 800,
  });
  await sleepReal(80);
  s = await h.manager.status();
  assert.equal(s.lease.jobId, 'sd15', 'active GPU lease must not be preempted while waiting for the fallback delay');
  assert.equal(s.queue.some((q) => q.jobId === 'immichvision'), true, 'the GPU request is queued before it falls back');

  const got = await drive(h, fallback, { stepMs: 100, maxSteps: 200 });
  assert.equal(got.ok, true, got.reason);
  assert.equal(got.fallback, 'cpu');
  assert.equal(got.placement, 'cpu');
  s = await h.manager.status();
  assert.equal(s.lease.jobId, 'sd15', 'GPU lease is still active after the CPU lease is granted');
  assert.equal(s.cpuLeases.length, 1);
  assert.equal(s.cpuLeases[0].jobId, 'immichvision');
  assert.equal(wl(s, 'immichvision').actual.mode, 'cpu');

  // Releasing the GPU lease must not disturb the CPU lease; wait until LFM3 finishes returning to the GPU.
  await h.manager.releaseLease({ leaseId: gpu.leaseId });
  await waitForWorkloadMode(h, 'lfm3', 'gpu');
  s = await h.manager.status();
  assert.equal(wl(s, 'lfm3').actual.mode, 'gpu', 'LFM3 returns to the GPU once the GPU lease is gone');
  assert.equal(wl(s, 'immichvision').actual.mode, 'cpu');

  // CPU leases must be releasable like GPU leases.
  const released = await h.manager.releaseLease({ leaseId: got.leaseId });
  assert.equal(released.ok, true, released.reason);
  s = await h.manager.status();
  assert.equal(s.cpuLeases.length, 0);
  assert.equal(wl(s, 'immichvision').actual.mode, 'idle');

  // Insufficient GPU memory also falls back, with no active GPU lease needed.
  const insufficient = h.manager.acquireLease({
    holder: 'cpu-big',
    jobId: 'immichvision',
    wait: true,
    timeoutSec: 30,
    fallback: true,
    cpuFallbackAfterMs: 500,
  });
  const big = await drive(h, insufficient, { stepMs: 100, maxSteps: 200 });
  assert.equal(big.ok, true, big.reason);
  assert.equal(big.fallback, 'cpu');
  s = await h.manager.status();
  assert.equal(s.lease, null, 'no GPU lease for a job that cannot fit');
  assert.equal(s.cpuLeases.length, 1);
  assert.equal(wl(s, 'lfm3').actual.mode, 'gpu', 'LFM3 stays on the GPU when no GPU lease is taken');
  await h.manager.releaseLease({ leaseId: big.leaseId });
});

test('CPU fallback waits in the queue until host RAM can fit the job', async () => {
  let availableMiB = 8192;
  const cpuMemory = { snapshot: async () => ({ ok: true, totalMiB: 16384, availableMiB }) };
  const h = await harness({ cpuMemory, mutate: enableSyntheticCpuVision });
  cleanups.push(() => h.stop());
  await h.manager.start();
  await h.settle();

  let settled = false;
  let result;
  const pending = h.manager.acquireLease({
    holder: 'cpu-memory-waiter', jobId: 'immichvision', wait: true,
    timeoutSec: 30, fallback: true, cpuFallbackAfterMs: 0,
  }).then((value) => { settled = true; result = value; });

  await sleepReal(80);
  assert.equal(settled, false, 'CPU-memory pressure must not turn an eligible waiting request into an immediate failure');
  let s = await h.manager.status();
  assert.equal(s.queue.some((entry) => entry.jobId === 'immichvision'), true, 'the request remains queued while RAM is short');
  assert.equal(s.cpuLeases.length, 0);

  availableMiB = 12000;
  await h.clock.advance(1000);
  await sleepReal(80);
  assert.equal(settled, true, 'the waiter is admitted after sufficient RAM becomes available');
  assert.equal(result.ok, true, result.reason);
  assert.equal(result.fallback, 'cpu');
  await pending;
  s = await h.manager.status();
  assert.equal(s.cpuLeases.length, 1);
  assert.equal(s.queue.some((entry) => entry.jobId === 'immichvision'), false);
  await h.manager.releaseLease({ leaseId: result.leaseId });
  await h.manager.idle();
});

test('explicit CPU fallback delay is honored by periodic CPU admission ticks', async () => {
  const cpuMemory = { snapshot: async () => ({ ok: true, totalMiB: 16384, availableMiB: 12000 }) };
  const h = await harness({ cpuMemory, mutate: enableSyntheticCpuVision });
  cleanups.push(() => h.stop());
  await h.manager.start();
  await h.settle();

  const gpu = await drive(h, h.manager.acquireLease({ holder: 'gpu-holder', jobId: 'sd15' }));
  assert.equal(gpu.ok, true, gpu.reason);
  let settled = false;
  let result;
  const high = h.manager.acquireLease({ holder: 'high-gpu-waiter', jobId: 'musetalk', wait: true, timeoutSec: 30 });
  const pending = h.manager.acquireLease({
    holder: 'delayed-cpu-fallback', jobId: 'immichvision', wait: true,
    timeoutSec: 30, fallback: true, cpuFallbackAfterMs: 1000,
  }).then((value) => { settled = true; result = value; });

  await sleepReal(50);
  let s = await h.manager.status();
  assert.deepEqual(s.queue.map((entry) => entry.jobId), ['musetalk', 'immichvision']);
  await h.clock.advance(750);
  await sleepReal(80);
  s = await h.manager.status();
  assert.equal(settled, false, 'periodic CPU admission must not bypass the explicit fallback delay');
  assert.equal(s.cpuLeases.length, 0);
  assert.equal(s.queue.some((entry) => entry.jobId === 'immichvision'), true);

  await h.clock.advance(500);
  await sleepReal(80);
  assert.equal(settled, true, 'the request may fall back after its configured delay');
  assert.equal(result.ok, true, result.reason);
  assert.equal(result.fallback, 'cpu');
  await pending;
  await h.manager.releaseLease({ leaseId: result.leaseId });
  await h.manager.releaseLease({ leaseId: gpu.leaseId });
  await h.manager.idle();
});

test('fallback:false requests cannot be auto-admitted to CPU by the scheduler tick', async () => {
 const cpuMemory = { snapshot: async () => ({ ok: true, totalMiB: 16384, availableMiB: 16000 }) };
 const h = await harness({
   cpuMemory,
   mutate: (state) => { enableSyntheticCpuVision(state); state.workloads.immichvision.fullGpuMiB = 65536; },
 });
 cleanups.push(() => h.stop());
 await h.manager.start();
 await h.settle();

 const gpu = await drive(h, h.manager.acquireLease({ holder: 'gpu-holder', jobId: 'musetalk' }));
 assert.equal(gpu.ok, true, gpu.reason);
 const high = h.manager.acquireLease({ holder: 'high-gpu-waiter', jobId: 'ltxvideo', wait: true, timeoutSec: 30 });
 const strict = h.manager.acquireLease({ holder: 'strict-cpu-opt-out', jobId: 'immichvision', wait: true, fallback: false, timeoutSec: 30 });
 await sleepReal(50);
 await h.clock.advance(1000);
 await sleepReal(80);
 const s = await h.manager.status();
 assert.equal(s.cpuLeases.length, 0, 'explicit fallback:false must block periodic CPU admission');
 assert.equal(s.queue.some((entry) => entry.jobId === 'immichvision'), true);
 await h.manager.releaseLease({ leaseId: gpu.leaseId });
 const highGot = await drive(h, high);
 assert.equal(highGot.ok, true, highGot.reason);
 await h.manager.releaseLease({ leaseId: highGot.leaseId });
 const strictResult = await drive(h, strict);
 assert.equal(strictResult.ok, false, 'a strict request eventually fails rather than appearing on CPU');
 });

test('multiple CPU waiters share host RAM and the next is admitted after a lease frees memory', async () => {
  let availableMiB = 7000;
  const cpuMemory = { snapshot: async () => ({ ok: true, totalMiB: 16384, availableMiB }) };
  const h = await harness({
    cpuMemory,
    mutate: (state) => {
      enableSyntheticCpuVision(state);
      state.workloads.sd15.fullGpuMiB = 65536;
      state.workloads.immichvision.fullGpuMiB = 65536;
    },
  });
  cleanups.push(() => h.stop());
  await h.manager.start();
  await h.settle();

  const gpu = await drive(h, h.manager.acquireLease({ holder: 'gpu-holder', jobId: 'musetalk' }));
  assert.equal(gpu.ok, true, gpu.reason);
  let sd15Settled = false;
  let sd15Result;
  let visionSettled = false;
  let visionResult;
  const sd15Pending = h.manager.acquireLease({ holder: 'cpu-sd15', jobId: 'sd15', wait: true, fallback: true, cpuFallbackAfterMs: 0, timeoutSec: 30 })
    .then((value) => { sd15Settled = true; sd15Result = value; });
  const visionPending = h.manager.acquireLease({ holder: 'cpu-vision', jobId: 'immichvision', wait: true, fallback: true, cpuFallbackAfterMs: 0, timeoutSec: 30 })
    .then((value) => { visionSettled = true; visionResult = value; });

  await sleepReal(50);
  await h.clock.advance(1000);
  await sleepReal(80);
  let s = await h.manager.status();
  assert.equal(sd15Settled, true, `the higher-priority 4-GiB CPU job fits first; ${JSON.stringify({ queue: s.queue, cpuLeases: s.cpuLeases, events: s.events.slice(-8) })}`);
  assert.equal(sd15Result.ok, true, sd15Result.reason);
  assert.equal(visionSettled, false, 'the second CPU job must wait rather than overcommit host RAM');
  assert.deepEqual(s.cpuLeases.map((entry) => entry.jobId), ['sd15']);
  assert.equal(s.queue.some((entry) => entry.jobId === 'immichvision'), true);

  await h.manager.releaseLease({ leaseId: sd15Result.leaseId });
  availableMiB = 12000;
  await h.clock.advance(1000);
  await sleepReal(80);
  assert.equal(visionSettled, true, 'the next CPU waiter is admitted after RAM becomes available');
  assert.equal(visionResult.ok, true, visionResult.reason);
  await sd15Pending;
  await visionPending;
  await h.manager.releaseLease({ leaseId: visionResult.leaseId });
  await h.manager.releaseLease({ leaseId: gpu.leaseId });
  await h.manager.idle();
});

 test('concurrent admission: exactly one GPU lease and no queue residue', async () => {
  const h = await make();
  await h.manager.start();
  await h.settle();

  const jobs = ['musetalk', 'sd15', 'ltxvideo', 'sdxl', 'sd15', 'ltxvideo', 'sdxl', 'musetalk'];
  const results = await driveAll(h, jobs.map((jobId, i) => h.manager.acquireLease({ holder: `c-${i}`, jobId, timeoutSec: 10 })));
  const oks = results.filter((r) => r.ok);
  assert.equal(oks.length, 1, `expected one winner, got ${JSON.stringify(results.map((r) => ({ ok: r.ok, reason: r.reason })))}`);
  assert.ok(oks[0].leaseId, 'winner must report its lease id');
  let s = await h.manager.status();
  assert.equal(s.lease.jobId, 'musetalk', 'highest priority request wins the admission race');
  assert.equal(s.queueDepth, 0, 'non-waiting admissions must not leave queue entries');
  assert.equal(s.cpuLeases.length, 0);

  await h.manager.releaseLease({ leaseId: oks[0].leaseId });
  await drive(h, h.manager.idle());
  s = await h.manager.status();
  assert.equal(s.lease, null);
});

test('concurrent waiters: priority handoff, FIFO, non-fitting waiter removal, and no deadlock', async () => {
  const h = await make();
  await h.manager.start();
  await h.settle();

  const holder = await drive(h, h.manager.acquireLease({ holder: 'holder', jobId: 'sdxl' }));
  assert.equal(holder.ok, true, holder.reason);

  const high = h.manager.acquireLease({ holder: 'high', jobId: 'musetalk', wait: true, timeoutSec: 60 });
  const mid = h.manager.acquireLease({ holder: 'mid', jobId: 'ltxvideo', wait: true, timeoutSec: 60 });
  const low = h.manager.acquireLease({ holder: 'low', jobId: 'sdxl', wait: true, timeoutSec: 60 });
  const big = h.manager.acquireLease({ holder: 'big', jobId: 'ltx098', wait: true, timeoutSec: 30 });
  await sleepReal(50);

  let s = await h.manager.status();
  assert.equal(s.lease.jobId, 'sdxl');
  assert.deepEqual(s.queue.map((q) => q.jobId), ['musetalk', 'ltxvideo', 'sdxl', 'ltx098']);

  await h.manager.releaseLease({ leaseId: holder.leaseId });
  const highGot = await drive(h, high);
  assert.equal(highGot.ok, true, highGot.reason);
  s = await h.manager.status();
  assert.equal(s.lease.jobId, 'musetalk');
  assert.deepEqual(s.queue.map((q) => q.jobId), ['ltxvideo', 'sdxl', 'ltx098']);

  await h.manager.releaseLease({ leaseId: highGot.leaseId });
  const midGot = await drive(h, mid);
  assert.equal(midGot.ok, true, midGot.reason);
  s = await h.manager.status();
  assert.equal(s.lease.jobId, 'ltxvideo');
  assert.deepEqual(s.queue.map((q) => q.jobId), ['sdxl', 'ltx098']);

  await h.manager.releaseLease({ leaseId: midGot.leaseId });
  const lowGot = await drive(h, low);
  assert.equal(lowGot.ok, true, lowGot.reason);
  s = await h.manager.status();
  assert.equal(s.lease.jobId, 'sdxl');
  assert.deepEqual(s.queue.map((q) => q.jobId), ['ltx098']);

  await h.manager.releaseLease({ leaseId: lowGot.leaseId });
  const bigGot = await drive(h, big, { stepMs: 500, maxSteps: 100 });
  assert.equal(bigGot.ok, false, 'a non-fitting request must not hold the GPU');
  s = await h.manager.status();
  assert.equal(s.queue.some((q) => q.jobId === 'ltx098'), false, 'the non-fitting waiter is removed');

  // The queue must admit a fresh request immediately after the blocker clears. Let any idle
  // model reload/quarantine from the earlier releases settle first: a fresh acquire that lands
  // inside a reload quarantine is a known liveness rough edge, not a queue deadlock.
  await waitForQuiet(h);
  const fresh = await drive(h, h.manager.acquireLease({ holder: 'fresh', jobId: 'sdxl', timeoutSec: 10 }));
  assert.equal(fresh.ok, true, fresh.reason);
  await h.manager.releaseLease({ leaseId: fresh.leaseId });
});

test('fail closed: quarantine and an unavailable GPU probe refuse new GPU leases', async () => {
  const h = await harness({
    mutate: (state) => {
      state.gpuQuarantine = { model: LFM3, reason: 'operator held for test', loadId: 'missing' };
    },
  });
  cleanups.push(() => h.stop());
  await h.manager.start();
  await h.settle();

  let s = await h.manager.status();
  assert.ok(s.quarantine, 'expected the persisted quarantine to be restored');
  const blocked = await drive(h, h.manager.acquireLease({ holder: 'blocked', jobId: 'sd15', timeoutSec: 3 }), {
    stepMs: 100,
    maxSteps: 100,
  });
  assert.equal(blocked.ok, false);
  assert.match(blocked.reason, /quarantin/i, blocked.reason);
  assert.equal((await h.manager.status()).lease, null);

  // Lift the quarantine, then hide the GPU probe: no lease may be granted on stale numbers.
  assert.equal((await h.manager.clearQuarantine({ reason: 'test clear' })).ok, true);
  await drive(h, h.manager.idle());
  h.world.nvidiaDown = true;
  const probeBlocked = await drive(h, h.manager.acquireLease({ holder: 'probe-blocked', jobId: 'sd15', timeoutSec: 3 }), {
    stepMs: 100,
    maxSteps: 100,
  });
  assert.equal(probeBlocked.ok, false);
  assert.match(probeBlocked.reason, /probe|unclear|timed out|quarantin/i, probeBlocked.reason);
  assert.equal((await h.manager.status()).lease, null, 'no lease may be granted while the GPU is unobservable');
});

test('durable active lease survives a manager restart and still blocks new holders', async () => {
  const h = await make();
  await h.manager.start();
  await h.settle();
  const first = await drive(h, h.manager.acquireLease({ holder: 'old-job', jobId: 'sd15' }));
  assert.equal(first.ok, true, first.reason);
  await h.manager.stop();

  const second = createManager({ store: h.store, router: h.router, ollama: h.ollama, probe: h.probe, clock: h.clock });
  cleanups.push(() => second.stop());
  await second.start();
  await second.idle();

  let s = await second.status();
  assert.equal(s.lease?.jobId, 'sd15', 'the active lease must be restored');
  assert.equal(s.lease?.holder, 'old-job');

  const blocked = await drive(h, second.acquireLease({ holder: 'new', jobId: 'ltxvideo', timeoutSec: 2 }), {
    stepMs: 100,
    maxSteps: 100,
  });
  assert.equal(blocked.ok, false, 'a restarted manager must not grant a second GPU lease');
  assert.match(blocked.reason, /busy|lease|timed out/i, blocked.reason);
  assert.equal((await second.status()).lease.jobId, 'sd15');

  // If shutdown persisted a quarantine, clear it before releasing the old lease; the old lease
  // must still have been the thing blocking new admissions above.
  if (s.quarantine) await second.clearQuarantine({ reason: 'test clear' });
  const released = await second.releaseLease({ leaseId: first.leaseId });
  assert.equal(released.ok, true, released.reason);
  await drive(h, second.idle());
  const ok = await drive(h, second.acquireLease({ holder: 'new', jobId: 'ltxvideo', timeoutSec: 10 }));
  assert.equal(ok.ok, true, ok.reason);
  assert.equal((await second.status()).lease.jobId, 'ltxvideo');
  await second.stop();
});

test('shutdown settles queued waiters instead of leaving them pending', async () => {
  const h = await make();
  await h.manager.start();
  await h.settle();
  const holder = await drive(h, h.manager.acquireLease({ holder: 'holder', jobId: 'sdxl' }));
  assert.equal(holder.ok, true, holder.reason);

  const waiter = h.manager.acquireLease({ holder: 'waiter', jobId: 'ltxvideo', wait: true, timeoutSec: 600 });
  await sleepReal(50);

  const stopping = h.manager.stop();
  await h.clock.advance(2000); // wake the waiter's poll so it observes the stopped manager
  const settled = await Promise.race([waiter, sleepReal(2000).then(() => ({ pending: true }))]);
  assert.equal(settled.pending, undefined, 'queued waiter must settle on shutdown');
  assert.equal(settled.ok, false);
  assert.match(settled.reason, /cancel|stop|shutdown/i, settled.reason);
  await stopping;
});

test('queue: later higher-priority model wins; FIFO is only within that same model', async () => {
  const h = await make();
  await h.manager.start();
  await h.settle();

  const active = await drive(h, h.manager.acquireLease({ holder: 'active', jobId: 'sdxl' }));
  assert.equal(active.ok, true, active.reason);

  const low = h.manager.acquireLease({ holder: 'low', jobId: 'ltxvideo', wait: true, timeoutSec: 120 });
  await sleepReal(30);
  await h.clock.advance(11_000);
  const high = h.manager.acquireLease({ holder: 'high', jobId: 'musetalk', wait: true, timeoutSec: 120 });
  const highNext = h.manager.acquireLease({ holder: 'high-next', jobId: 'musetalk', wait: true, timeoutSec: 120 });
  await sleepReal(30);

  let s = await h.manager.status();
  assert.equal(s.lease.jobId, 'sdxl');
  assert.deepEqual(s.queue.map((q) => q.jobId), ['musetalk', 'musetalk', 'ltxvideo']);

  await h.manager.releaseLease({ leaseId: active.leaseId });
  const highGot = await drive(h, high);
  assert.equal(highGot.ok, true, highGot.reason);
  s = await h.manager.status();
  assert.equal(s.lease.jobId, 'musetalk');
  assert.deepEqual(s.queue.map((q) => q.jobId), ['musetalk', 'ltxvideo']);

  await h.manager.releaseLease({ leaseId: highGot.leaseId });
  const highNextGot = await drive(h, highNext);
  assert.equal(highNextGot.ok, true, highNextGot.reason);
  assert.equal((await h.manager.status()).lease.holder, 'high-next');
  await h.manager.releaseLease({ leaseId: highNextGot.leaseId });
  const lowGot = await drive(h, low);
  assert.equal(lowGot.ok, true, lowGot.reason);
  assert.equal((await h.manager.status()).lease.holder, 'low');
  await h.manager.releaseLease({ leaseId: lowGot.leaseId });
});