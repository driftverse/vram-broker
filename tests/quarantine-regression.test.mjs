import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { harness, until } from './helpers/harness.mjs';
import { createManager } from '../src/manager.mjs';
import { LFM3 } from './helpers/world.mjs';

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

async function waitJournalLoad(h, model, { timeoutMs = 5000, stepMs = 200 } = {}) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (h.journal.some((j) => j.op === 'load' && j.instance === 'gpu' && j.model === model)) return true;
    await h.clock.advance(stepMs);
    await sleepReal(5);
  }
  throw new Error(`GPU load of ${model} did not start in time`);
}

async function waitFor(h, predicate, { timeoutMs = 5000, stepMs = 100 } = {}) {
  const start = Date.now();
  let last;
  while (Date.now() - start < timeoutMs) {
    last = await h.manager.status();
    if (predicate(last)) return last;
    await h.clock.advance(stepMs);
    await sleepReal(5);
  }
  throw new Error(`condition not met; last status: ${JSON.stringify(last?.quarantine)}`);
}

async function waitWorkload(h, id, mode) {
  return waitFor(h, (s) => s.workloads.find((w) => w.id === id)?.actual.mode === mode);
}

// A restart that reuses the same store/router/adapter/probe/clock (the process-level identity of
// the manager is what persists; this mirrors app.mjs starting a new manager over the same state dir).
function restart(h) {
  const manager = createManager({ store: h.store, router: h.router, ollama: h.ollama, probe: h.probe, clock: h.clock });
  return manager;
}

test('quarantine: a hung GPU load at shutdown is persisted; a restart blocks leases until /api/ps proves the late load landed', async () => {
  const h = await harness();
  const newOrder = ['musetalk', 'lfm3', 'sd15', 'ltxvideo', 'flux2', 'sdxl', 'ltx098', 'immichvision'];
  let current = h.manager;
  let unblock;
  try {
    await h.manager.start();
    await h.settle();
    assert.ok(h.world.servers.gpu.loaded.has(LFM3), 'lfm3 should be warm on the GPU');

    // Move lfm3 off the GPU, then make the reload it triggers a hung, cancellation-ignoring load.
    const leaseA = await drive(h, h.manager.acquireLease({ holder: 'shutdown-test' }));
    assert.equal(leaseA.ok, true);
    await waitWorkload(h, 'lfm3', 'cpu');

    const gate = new Promise((r) => { unblock = r; });
    h.world.servers.gpu.gate = gate;
    h.world.servers.gpu.ignoreAbort = true;
    h.journal.length = 0;
    const releasing = h.manager.releaseLease({ leaseId: leaseA.leaseId });
    await waitJournalLoad(h, LFM3);

    let s = await h.manager.status();
    assert.ok(s.quarantine, 'quarantine is opened when a GPU load is issued');
    assert.equal(s.gpuLoads.length, 1, 'the hung load is still active');

    // A config change made while the load is hung must not be clobbered by the load's quarantine save
    // or by shutdown; the ordering bug this guards against wrote the pre-change order back.
    await h.manager.setOrder(newOrder);
    const afterSet = JSON.parse(await readFile(join(h.dir, 'state.json'), 'utf8'));
    assert.deepEqual(afterSet.order, newOrder, 'order persisted while the load was in flight');

    // Shutdown must not wait for the hung load, and must persist the quarantine with the current config.
    const stopped = await Promise.race([
      h.manager.stop().then(() => true),
      sleepReal(3000).then(() => false),
    ]);
    assert.equal(stopped, true, 'stop() resolved within the shutdown grace despite the hung load');
    const afterStop = JSON.parse(await readFile(join(h.dir, 'state.json'), 'utf8'));
    assert.deepEqual(afterStop.order, newOrder, 'order survived shutdown');
    assert.equal(afterStop.gpuQuarantine?.model, LFM3, 'quarantine survived shutdown');

    // Restart over the same state: the persisted quarantine blocks GPU leases, and the restored order holds.
    const second = restart(h);
    current = second;
    await second.start();
    s = await second.status();
    assert.equal(s.quarantine?.model, LFM3, 'quarantine restored on restart');
    assert.deepEqual(s.workloads.map((w) => w.id), newOrder, 'order restored on restart');

    const blocked = await drive(h, second.acquireLease({ holder: 'late-job', timeoutSec: 5 }), { stepMs: 200, maxSteps: 100 });
    assert.equal(blocked.ok, false, 'lease must not be granted while the GPU is quarantined');
    assert.match(blocked.reason, /quarantin/i, `expected a quarantine blocker, got: ${blocked.reason}`);

    // The hung load finally lands late; /api/ps now proves the model is resident, so the quarantine lifts
    // and the same waiters can proceed without anyone guessing that memory was freed.
    unblock();
    await until(() => h.world.servers.gpu.loaded.has(LFM3), { timeoutMs: 5000 });
    await drive(h, second.reconcile(), { stepMs: 100, maxSteps: 50 });
    s = await second.status();
    assert.ok(s.quarantine, 'model presence does not prove a restarted load has completed');
    assert.equal((await second.clearQuarantine({ reason: 'operator verified load stopped' })).ok, true);

    const granted = await drive(h, second.acquireLease({ holder: 'late-job', timeoutSec: 30 }), { stepMs: 200, maxSteps: 200 });
    assert.equal(granted.ok, true, `lease after recovery: ${JSON.stringify(granted)}`);
  } finally {
    unblock?.();
    await current?.stop().catch(() => {});
    await h.world.stop();
    await rm(h.dir, { recursive: true, force: true });
  }
});

test('quarantine: clearQuarantine is refused while a GPU load is in flight and accepted once it has settled', async () => {
  const h = await harness();
  let unblock;
  try {
    await h.manager.start();
    await h.settle();

    const leaseA = await drive(h, h.manager.acquireLease({ holder: 'clear-test' }));
    assert.equal(leaseA.ok, true);
    await waitWorkload(h, 'lfm3', 'cpu');

    // Trigger a reload that is in flight (quarantine opened) and will fail once it lands.
    const gate = new Promise((r) => { unblock = r; });
    h.world.servers.gpu.gate = gate;
    h.world.servers.gpu.failLoad.add(LFM3);
    h.journal.length = 0;
    const releasing = h.manager.releaseLease({ leaseId: leaseA.leaseId });
    await waitJournalLoad(h, LFM3);

    let s = await h.manager.status();
    assert.ok(s.quarantine, 'quarantine is active while the reload is in flight');
    assert.equal(s.gpuLoads.length, 1);

    const refused = await h.manager.clearQuarantine({ reason: 'too early' });
    assert.equal(refused.ok, false, 'must not clear while a load is allocating');
    assert.match(refused.reason, /still in flight/, `unexpected reason: ${refused.reason}`);

    // Let the reload finish: it crashes but leaves memory behind, so the quarantine stays until an explicit clear.
    h.world.startJob(600);
    unblock();
    await drive(h, releasing, { stepMs: 100, maxSteps: 100 });
    s = await waitFor(h, (st) => st.quarantine && st.gpuLoads.length === 0 && /failed/.test(st.quarantine.outcome || ''));
    assert.ok(s.quarantine, 'a failed reload keeps the quarantine (fail closed)');

    const cleared = await h.manager.clearQuarantine({ reason: 'operator confirmed the failed load freed the GPU' });
    assert.equal(cleared.ok, true, `clear should succeed once no load is in flight: ${JSON.stringify(cleared)}`);
    assert.equal((await h.manager.status()).quarantine, null);

    h.world.stopJob();
    // Leases work again, and the model can reload successfully once the injected failure is gone.
    h.world.servers.gpu.failLoad.delete(LFM3);
    const leaseB = await drive(h, h.manager.acquireLease({ holder: 'clear-test-2', timeoutSec: 60 }), { stepMs: 200, maxSteps: 300 });
    assert.equal(leaseB.ok, true, `lease after clearing: ${JSON.stringify(leaseB)}`);
  } finally {
    unblock?.();
    await h.stop();
  }
});

test('quarantine: a load that crashed and gave its memory back does not block GPU jobs', async () => {
  const h = await harness();
  try {
    h.world.servers.gpu.failLoad.add(LFM3);
    await h.manager.start();
    await h.settle();
    await waitFor(h, (st) => !st.quarantine && st.events.some((e) => /the load crashed and its memory is free again/.test(e.message)));
    const got = await drive(h, h.manager.acquireLease({ holder: 'after-crash', timeoutSec: 60 }));
    assert.equal(got.ok, true, JSON.stringify(got));
  } finally { await h.stop(); }
});

test('quarantine: a load called off before it was sent to Ollama does not block GPU jobs', async () => {
  const h = await harness();
  const save = h.store.save.bind(h.store);
  try {
    // A plan change lands while the load is still being recorded, before any request went out.
    let hit = false;
    h.store.save = async (s) => {
      if (!hit && s.gpuQuarantine) { hit = true; h.manager.apply({ force: true }).catch(() => {}); await new Promise((r) => setTimeout(r, 50)); }
      return save(s);
    };
    await h.manager.start();
    await h.settle();
    assert.equal(hit, true);
    await waitFor(h, (st) => !st.quarantine && st.events.some((e) => /called off before it was sent/.test(e.message)));
  } finally { h.store.save = save; await h.stop(); }
});
