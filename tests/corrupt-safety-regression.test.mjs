import { test } from 'node:test';
import assert from 'node:assert/strict';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { harness } from './helpers/harness.mjs';

test('corrupt state cannot start GPU manager with default placements', async () => {
  const h = await harness();
  try {
    await writeFile(join(h.dir, 'state.json'), '{broken');
    await assert.rejects(h.manager.start(), /state/i);
    assert.equal(h.journal.filter(x => x.op === 'load' && x.instance === 'gpu').length, 0);
  } finally { await h.stop(); }
});
