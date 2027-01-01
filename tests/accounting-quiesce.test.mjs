import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness, drainTimeout } from './helpers/harness.mjs';

test('lease does not grant while the planned GPU demotion is blocked even when current free VRAM fits', async () => {
  const h = await harness({ world: { desktopMiB: 0 } });
  try {
    await h.manager.start(); await h.settle();
    assert.ok(h.world.freeMiB() >= 2570);
    h.router.drainImpl = async () => { throw drainTimeout(1); };
    let done = false, result;
    h.manager.acquireLease({ holder: 'test', timeoutSec: 5 }).then(v => { done = true; result = v; });
    for (let i = 0; i < 100 && !done; i++) { await new Promise(r => setTimeout(r, 8)); await h.clock.advance(500); }
    assert.ok(done);
    assert.equal(result.ok, false);
    assert.equal((await h.manager.status()).lease, null);
  } finally { await h.stop(); }
});
