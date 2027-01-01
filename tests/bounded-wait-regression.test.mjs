import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';

test('lease acquisition times out even if a probe never returns', async () => {
  const h = await harness({ world: { totalMiB: 16000 } });
  let unblock;
  const gate = new Promise(r => { unblock = r; });
  try {
    await h.manager.start(); await h.settle();
    const original = h.probe.snapshot;
    let entered;
    const started = new Promise(r => { entered = r; });
    h.probe.snapshot = async () => { entered(); await gate; return original(); };
    let result;
    const pending = h.manager.acquireLease({ timeoutSec: 1 }).then(r => { result = r; });
    await started;
    await h.clock.advance(2000);
    assert.equal(result?.ok, false, 'acquisition remains blocked past deadline');
    await pending;
  } finally { unblock(); await h.stop(); }
});
