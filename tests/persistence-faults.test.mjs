import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createStateStore, defaultState } from '../src/state.mjs';

test('write-boundary failures leave valid old or new state and later saves proceed', async () => {
  for (const stage of ['before-write', 'before-file-sync', 'before-rename', 'after-rename', 'after-dir-sync']) {
    const dir = await mkdtemp(join(tmpdir(), 'gpu-fault-'));
    let inject = false;
    try {
      const store = createStateStore({ dir, fault: where => { if (inject && where === stage) throw new Error(`fault:${stage}`); } });
      const old = defaultState(); await store.save(old);
      const next = structuredClone(old); next.settings.reservedMiB = 1777;
      inject = true;
      await assert.rejects(store.save(next), /fault:/);
      const disk = JSON.parse(await readFile(join(dir, 'state.json'), 'utf8'));
      assert.ok([old.settings.reservedMiB, 1777].includes(disk.settings.reservedMiB), stage);
      inject = false;
      const last = structuredClone(old); last.settings.reservedMiB = 1888;
      await store.save(last);
      assert.equal((await store.load()).state.settings.reservedMiB, 1888);
    } finally { await rm(dir, { recursive: true, force: true }); }
  }
});

test('a failed write cannot reorder a concurrent later save', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'gpu-fault-'));
  let fail = true;
  try {
    const store = createStateStore({ dir, fault: where => { if (fail && where === 'before-rename') { fail = false; throw new Error('fault'); } } });
    const a = defaultState(), b = defaultState();
    a.settings.reservedMiB = 1111; b.settings.reservedMiB = 2222;
    const results = await Promise.allSettled([store.save(a), store.save(b)]);
    assert.deepEqual(results.map(x => x.status), ['rejected', 'fulfilled']);
    assert.equal((await store.load()).state.settings.reservedMiB, 2222);
  } finally { await rm(dir, { recursive: true, force: true }); }
});
