// Calls that land while the broker is shutting down must neither fail nor hang it. A re-plan at that moment used
// to leave a finished worker listed as running, and idle() then spun without ever yielding.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';

test('a job that is being handed the GPU when shutdown starts cannot hang it', async () => {
  for (let ticks = 0; ticks < 12; ticks += 1) {
    const h = await harness();
    try {
      await h.manager.start();
      await h.settle();
      const asked = h.manager.acquireLease({ holder: 'x', timeoutSec: 60 }).catch(() => {});
      for (let i = 0; i < ticks; i += 1) await new Promise((r) => setImmediate(r));
      const stopping = h.manager.stop();
      for (let i = 0; i < 5; i += 1) await h.clock.advance(1000);
      await stopping;
      await h.manager.idle();
      await h.clock.advance(120_000);
      await asked;
    } finally { await h.stop(); }
  }
});

test('a lease released during shutdown is released', async () => {
  const h = await harness();
  try {
    await h.manager.start();
    await h.settle();
    let got = null;
    h.manager.acquireLease({ holder: 'x', timeoutSec: 60 }).then((r) => { got = r; });
    for (let i = 0; i < 400 && !got; i += 1) { await new Promise((r) => setTimeout(r, 5)); await h.clock.advance(200); }
    assert.equal(got?.ok, true, got?.reason);
    const stopping = h.manager.stop();
    assert.deepEqual(await h.manager.releaseLease({ leaseId: got.leaseId }), { ok: true });
    await stopping;
    assert.equal((await h.store.load()).state.activeLease, null);
  } finally { await h.stop(); }
});
