import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createManager } from '../src/manager.mjs';
import { harness } from './helpers/harness.mjs';

async function drive(h, promise) {
  let done = false, value, error;
  promise.then(v => { done = true; value = v; }, e => { done = true; error = e; });
  for (let i = 0; i < 200 && !done; i++) { await new Promise(r => setTimeout(r, 8)); await h.clock.advance(200); }
  assert.ok(done, 'operation settled');
  if (error) throw error;
  return value;
}

test('active lease survives restart and continues to exclude new holders', async () => {
  const h = await harness();
  let next;
  try {
    await h.manager.start(); await h.settle();
    const lease = await drive(h, h.manager.acquireLease({ holder: 'still-running' }));
    assert.equal(lease.ok, true);
    await h.manager.stop();
    next = createManager({ store: h.store, router: h.router, ollama: h.ollama, probe: h.probe, clock: h.clock });
    await next.start();
    assert.equal((await next.status()).lease?.id, lease.leaseId);
    assert.equal((await next.acquireLease({ holder: 'intruder' })).ok, false);
    assert.equal((await next.releaseLease({ leaseId: lease.leaseId })).ok, true);
  } finally { await next?.stop(); await h.stop(); }
});

test('deadline during durable lease save never grants a late lease', async () => {
  const h = await harness();
  const save = h.store.save;
  let releaseSave;
  try {
    await h.manager.start(); await h.settle();
    const gate = new Promise(resolve => { releaseSave = resolve; });
    let entered = false;
    h.store.save = async state => { if (state.activeLease) { entered = true; await gate; } return save(state); };
    const acquiring = h.manager.acquireLease({ holder: 'slow-save', timeoutSec: 5 });
    for (let i = 0; i < 100 && !entered; i++) { await new Promise(r => setTimeout(r, 8)); await h.clock.advance(20); }
    assert.equal(entered, true);
    await h.clock.advance(6000);
    releaseSave();
    const result = await acquiring;
    assert.equal(result.ok, false);
    assert.ok((await h.manager.status()).lease);
  } finally { releaseSave?.(); h.store.save = save; await h.stop(); }
});

test('failed lease release cannot be erased by a concurrent config save', async () => {
  const h = await harness();
  const save = h.store.save;
  let unblock;
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({ holder: 'owner' }));
    const gate = new Promise(resolve => { unblock = resolve; });
    let entered = false;
    h.store.save = async state => { if (!state.activeLease && !entered) { entered = true; await gate; throw new Error('disk failure'); } return save(state); };
    const releasing = h.manager.releaseLease({ leaseId: owner.leaseId });
    assert.equal(entered, true);
    await h.manager.setSettings({ reservedMiB: 1400 });
    unblock();
    assert.equal((await releasing).ok, false);
    assert.equal((await h.store.load()).state.activeLease?.id, owner.leaseId);
  } finally { unblock?.(); h.store.save = save; await h.stop(); }
});

test('overlapping releases cannot reopen admission after a new lease', async () => {
  const h = await harness();
  let releaseSave;
  const save = h.store.save;
  try {
    await h.manager.start(); await h.settle();
    const owner = await drive(h, h.manager.acquireLease({ holder: 'owner' }));
    const gate = new Promise(resolve => { releaseSave = resolve; });
    h.store.save = async state => { if (!state.activeLease) await gate; return save(state); };
    const first = h.manager.releaseLease({ leaseId: owner.leaseId });
    first.catch(() => {});
    const second = h.manager.releaseLease({ leaseId: owner.leaseId });
    second.catch(() => {});
    const result = await Promise.race([second, new Promise(resolve => setTimeout(() => resolve(null), 100))]);
    assert.equal(result?.ok, false);
    releaseSave();
    assert.equal((await first).ok, true);
  } finally { releaseSave?.(); h.store.save = save; await h.stop(); }
});
