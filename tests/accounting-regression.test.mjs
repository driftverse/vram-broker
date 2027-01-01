import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';
import { LFM3_SIZE } from './helpers/world.mjs';

const pause = () => new Promise(r => setTimeout(r, 8));
async function drive(h, promise) {
  let done = false, result;
  promise.then(v => { done = true; result = v; });
  for (let i = 0; i < 160 && !done; i++) { await pause(); await h.clock.advance(500); }
  assert.ok(done, 'acquire must settle');
  return result;
}

test('planning credits only the configured instance resident model, then grants after real free memory', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    const status = await h.manager.status();
    assert.ok(status.vram.managedMiB > 1100);
    assert.equal(status.vram.externalMiB, 230); // actual external usage after full-process attribution
    assert.equal(status.vram.schedulingExternalMiB, 230); // planner excludes the managed full-process footprint
    assert.equal(status.vram.budgetMiB, 2596);
    const result = await drive(h, h.manager.acquireLease({ holder: 'test' }));
    assert.equal(result.ok, true, result.reason);
    assert.ok(h.world.freeMiB() >= 2570);
  } finally { await h.stop(); }
});

test('planner demand stays separate from the full-process accounting footprint', async () => {
  const h = await harness({ world: { desktopMiB: 272 }, mutate: (state) => {
    state.settings.reservedMiB = 256;
    state.workloads.lfm3.fullGpuMiB = 1200;
    state.workloads.lfm3.accountingGpuMiB = 2450;
  } });
  try {
    const reportedMiB = Math.ceil(LFM3_SIZE / (1024 * 1024));
    h.world.startJob(2442 - reportedMiB);
    h.world.jobName = '/home/example/.local/ollama/lib/ollama/llama-server';
    await h.manager.start(); await h.settle();
    const status = await h.manager.status();
    const lfm3 = status.workloads.find((w) => w.id === 'lfm3');
    assert.equal(lfm3.planned.gpuMiB, 1200);
    assert.equal(lfm3.actual.accountedGpuMiB, 2450);
    assert.equal(status.vram.managedMiB, 2450);
    assert.ok(Math.abs(status.vram.externalMiB - 272) <= 10, `external was ${status.vram.externalMiB} MiB`);
    assert.equal(status.vram.schedulingExternalMiB, 264);
    assert.equal(status.vram.budgetMiB, 3832);
    assert.equal(status.vram.plannedFreeMiB, 2632);
  } finally { await h.stop(); }
});

test('unrelated Ollama process is external and cannot authorize a lease', async () => {
  const h = await harness({ world: { desktopMiB: 268 } });
  try {
    h.world.startJob(3490); h.world.jobName = '/usr/local/lib/ollama/runner/ollama';
    await h.manager.start(); await h.settle();
    const status = await h.manager.status();
    assert.equal(status.vram.managedMiB, 0);
    assert.equal(status.vram.externalMiB, 3758);
    const result = await drive(h, h.manager.acquireLease({ holder: 'test', timeoutSec: 5 }));
    assert.equal(result.ok, false);
    assert.equal((await h.manager.status()).lease, null);
  } finally { await h.stop(); }
});
