import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';

test('abort interrupts a hung acquisition without a late lease', async () => {
  const h = await harness({ world: { totalMiB: 16000 } });
  let unblock;
  try {
    await h.manager.start(); await h.settle();
    const original = h.probe.snapshot;
    let entered;
    const started = new Promise(r => { entered = r; });
    const gate = new Promise(r => { unblock = r; });
    h.probe.snapshot = async () => { entered(); await gate; return original(); };
    const controller = new AbortController();
    const pending = h.manager.acquireLease({ signal: controller.signal, timeoutSec: 100 });
    await started;
    controller.abort();
    const result = await pending;
    assert.equal(result.ok, false);
    assert.match(result.reason, /cancel/);
    unblock();
    assert.equal((await h.manager.status()).lease, null);
  } finally { unblock?.(); await h.stop(); }
});
