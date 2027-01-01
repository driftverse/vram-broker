import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { harness, until } from './helpers/harness.mjs';
import { LFM3 } from './helpers/world.mjs';

test('shutdown does not wait for an already-issued hung GPU load and persists the quarantine', async () => {
  const h = await harness({ world: { totalMiB: 16000 } });
  let unblock;
  const gate = new Promise(r => { unblock = r; });
  try {
    h.world.servers.gpu.gate = gate;
    await h.manager.start();
    await until(() => h.world.log.some(x => x.role === 'gpu' && x.path === '/api/generate' && x.body.keep_alive !== 0));
    const stopping = h.manager.stop();
    const done = await Promise.race([stopping.then(() => true), new Promise(r => setTimeout(() => r(false), 2000))]);
    assert.equal(done, true, 'stop() must not wait for the hung load');
    // The aborted load may still hold memory, so the quarantine is persisted and blocks the next run.
    const saved = JSON.parse(await readFile(join(h.dir, 'state.json'), 'utf8'));
    assert.equal(saved.gpuQuarantine?.model, LFM3, 'quarantine must be persisted on shutdown');
    unblock();
    await stopping;
  } finally { unblock(); await h.stop(); }
});

test('stop interrupts a hung worker observation and prevents late route changes', async () => {
  const h = await harness();
  let unblock;
  try {
    await h.manager.start(); await h.settle();
    const original = h.probe.snapshot;
    let entered;
    const started = new Promise(r => { entered = r; });
    const gate = new Promise(r => { unblock = r; });
    h.probe.snapshot = async () => { entered(); await gate; return original(); };
    await h.manager.setSettings({ reserveWhenIdle: { musetalk: true } });
    await started;
    const stopped = await Promise.race([h.manager.stop().then(() => true), new Promise(r => setTimeout(() => r(false), 250))]);
    assert.equal(stopped, true);
    const count = h.journal.length;
    unblock();
    await new Promise(r => setTimeout(r, 50));
    assert.equal(h.journal.length, count);
  } finally { unblock?.(); await h.stop(); }
});
