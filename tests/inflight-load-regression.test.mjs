import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness, until } from './helpers/harness.mjs';

test('a pending GPU model load prevents lease grant until it finishes', async () => {
  const h = await harness({ world: { totalMiB: 16000 } });
  let unblock;
  const gate = new Promise(r => { unblock = r; });
  try {
    h.world.servers.gpu.gate = gate;
    await h.manager.start();
    await until(() => h.world.log.some(x => x.role === 'gpu' && x.path === '/api/generate' && x.body.keep_alive !== 0));
    let result;
    const pending = h.manager.acquireLease({ jobId: 'ltx098', timeoutSec: 20 }).then(x => { result = x; });
    for (let i = 0; i < 6; i++) { await new Promise(r => setTimeout(r, 10)); await h.clock.advance(500); }
    assert.notEqual(result?.ok, true, 'lease granted while GPU load remains in flight');
    unblock();
    for (let i = 0; i < 40 && !result; i++) { await new Promise(r => setTimeout(r, 10)); await h.clock.advance(500); }
    await pending;
    assert.equal(result.ok, true);
  } finally { unblock(); await h.stop(); }
});
