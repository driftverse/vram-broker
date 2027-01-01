import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';

test('lease closes router GPU admission and waits for existing GPU requests', async () => {
  const h = await harness({ world: { totalMiB: 16000 } });
  let admitted = true;
  h.router.setGpuAdmission = value => { admitted = value; };
  try {
    await h.manager.start(); await h.settle();
    h.router.inflight.gpu = 1;
    let result;
    const pending = h.manager.acquireLease({ jobId:'ltx098', timeoutSec:30 }).then(r => { result = r; return r; });
    for (let i=0;i<8;i++) { await new Promise(r=>setTimeout(r,10)); await h.clock.advance(500); }
    assert.equal(admitted, false);
    assert.equal(result, undefined);
    h.router.inflight.gpu = 0;
    for (let i=0;i<30 && !result;i++) { await new Promise(r=>setTimeout(r,10)); await h.clock.advance(500); }
    assert.equal((await pending).ok, true);
    assert.equal(admitted, false);
    await h.manager.releaseLease({ leaseId:result.leaseId });
    assert.equal(admitted, true);
  } finally { await h.stop(); }
});
