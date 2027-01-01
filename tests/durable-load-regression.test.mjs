import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';

test('GPU allocation is not issued when quarantine cannot be persisted', async () => {
  const h = await harness({ world: { totalMiB: 16000 } });
  const save = h.store.save;
  h.store.save = (state) => state.gpuQuarantine ? Promise.reject(new Error('disk failure')) : save(state);
  try {
    await h.manager.start();
    for (let i = 0; i < 30; i++) {
      await new Promise(r => setTimeout(r, 10));
      await h.clock.advance(100);
    }
    assert.equal(h.journal.filter(x => x.op === 'load' && x.instance === 'gpu').length, 0);
  } finally { h.store.save = save; await h.stop(); }
});
