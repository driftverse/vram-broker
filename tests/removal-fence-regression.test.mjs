import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness, until } from './helpers/harness.mjs';
import { createManager } from '../src/manager.mjs';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';

test('removed workload cannot restore its GPU route when an old load completes', async () => {
  const h = await harness({ world: { totalMiB: 16000 } });
  let release;
  try {
    await h.manager.start(); await h.settle();
    h.world.catalog.set('custom', { name: 'custom', size: 100 * 1024 * 1024, layers: 24, numCtx: 2048 });
    h.world.servers.gpu.gate = new Promise(r => { release = r; });
    await h.manager.addWorkload({ id: 'custom', name: 'custom', kind: 'ollama', tag: 'custom', fullGpuMiB: 100, minUsefulGpuMiB: 100, allowPartial: false });
    await until(() => h.journal.some(x => x.op === 'load' && x.instance === 'gpu' && x.model === 'custom'));
    await h.manager.removeWorkload('custom');
    const atRemoval = h.journal.length;
    release();
    for (let i = 0; i < 50; i++) { await new Promise(r => setTimeout(r, 10)); await h.clock.advance(100); }
    assert.equal(h.journal.slice(atRemoval).some(x => x.op === 'route' && x.model === 'custom' && x.route === 'gpu'), false);
  } finally { release?.(); await h.stop(); }
});

test('retirement does not unload the CPU copy while CPU requests are active', async () => {
  const h = await harness({ world: { totalMiB: 16000 } });
  try {
    await h.manager.start(); await h.settle();
    h.world.catalog.set('custom', { name: 'custom', size: 100 * 1024 * 1024, layers: 24, numCtx: 2048 });
    await h.manager.addWorkload({ id: 'custom', name: 'custom', kind: 'ollama', tag: 'custom', fullGpuMiB: 100, minUsefulGpuMiB: 100, allowPartial: false });
    await h.settle();
    assert.equal(h.world.servers.cpu.loaded.has('custom'), true);
    h.router.inflight.cpu = 1;
    await h.manager.removeWorkload('custom'); await h.settle();
    assert.equal(h.world.servers.cpu.loaded.has('custom'), true);
  } finally { await h.stop(); }
});

test('interrupted retirement survives restart until GPU model is unloaded', async () => {
  const h = await harness({ world: { totalMiB: 16000 } });
  let next, unblock;
  try {
    await h.manager.start(); await h.settle();
    h.world.catalog.set('custom', { name: 'custom', size: 100 * 1024 * 1024, layers: 24, numCtx: 2048 });
    await h.manager.addWorkload({ id: 'custom', name: 'custom', kind: 'ollama', tag: 'custom', fullGpuMiB: 100, minUsefulGpuMiB: 100, allowPartial: false });
    await h.settle();
    assert.equal(h.world.servers.gpu.loaded.has('custom'), true);
    h.router.drainImpl = () => new Promise(r => { unblock = r; });
    await h.manager.removeWorkload('custom');
    await until(() => Boolean(unblock));
    const saved = JSON.parse(await readFile(join(h.dir, 'state.json'), 'utf8'));
    assert.equal(saved.retirements?.custom?.tag, 'custom');
    await h.manager.stop();
    h.router.drainImpl = async () => {};
    next = createManager({ store: h.store, router: h.router, ollama: h.ollama, probe: h.probe, clock: h.clock });
    await next.start(); await next.idle();
    assert.equal(h.world.servers.gpu.loaded.has('custom'), false);
    const after = JSON.parse(await readFile(join(h.dir, 'state.json'), 'utf8'));
    assert.equal(after.retirements?.custom, undefined);
  } finally { unblock?.(); await next?.stop(); await h.stop(); }
});
