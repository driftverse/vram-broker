import { test } from 'node:test';
import assert from 'node:assert/strict';
import { unlink } from 'node:fs/promises';
import { join } from 'node:path';
import { harness } from './helpers/harness.mjs';
import { createManager } from '../src/manager.mjs';

test('first run works, but losing initialized state prevents restart', async () => {
  const h = await harness();
  let next;
  try {
    await h.manager.start(); await h.settle();
    await h.manager.stop();
    await unlink(join(h.dir, 'state.json'));
    next = createManager({ store: h.store, router: h.router, ollama: h.ollama, probe: h.probe, clock: h.clock });
    await assert.rejects(next.start(), /missing.*state|state.*missing/i);
  } finally { await next?.stop(); await h.stop(); }
});
