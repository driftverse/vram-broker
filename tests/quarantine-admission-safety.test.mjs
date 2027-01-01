import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';

test('restored quarantine closes GPU admission until explicitly cleared', async () => {
  const h = await harness({ mutate: s => { s.gpuQuarantine = { model: 'lfm3:1.7b-100000', reason: 'unknown load', since: 1 }; } });
  try {
    await h.manager.start();
    assert.equal(h.router.gpuAdmission, false);
    assert.equal((await h.manager.clearQuarantine({ reason: 'operator verified stopped' })).ok, true);
    assert.equal(h.router.gpuAdmission, true);
  } finally { await h.stop(); }
});

test('failed quarantine-clear persistence keeps admission closed', async () => {
  const h = await harness({ mutate: s => { s.gpuQuarantine = { model: 'lfm3:1.7b-100000', reason: 'unknown load', since: 1 }; } });
  const save = h.store.save;
  try {
    await h.manager.start();
    h.store.save = () => Promise.reject(new Error('disk unavailable'));
    assert.equal((await h.manager.clearQuarantine({ reason: 'verified' })).ok, false);
    assert.equal(h.router.gpuAdmission, false);
    assert.ok((await h.manager.status()).quarantine);
  } finally { h.store.save = save; await h.stop(); }
});
