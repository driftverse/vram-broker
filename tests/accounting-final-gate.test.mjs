import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';

test('external VRAM growing during drain blocks lease despite favorable pre-drain plan', async () => {
  const h = await harness();
  try {
    await h.manager.start(); await h.settle();
    h.router.drainImpl = async () => { h.world.desktopMiB = 3000; };
    let done = false, result;
    h.manager.acquireLease({ holder: 'test', timeoutSec: 5 }).then(v => { done = true; result = v; });
    for (let i = 0; i < 100 && !done; i++) {
      await new Promise(r => setTimeout(r, 8));
      await h.clock.advance(500);
    }
    assert.ok(done);
    assert.equal(result.ok, false);
    assert.ok(h.world.freeMiB() < 2570);
    assert.equal((await h.manager.status()).lease, null);
  } finally { await h.stop(); }
});
