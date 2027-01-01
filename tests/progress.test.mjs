import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseProgress, createProgressTracker } from '../src/progress.mjs';
import { progressView, queueView } from '../public/lib.js';
import { harness } from './helpers/harness.mjs';

const MIN = 60_000;
const mk = (at = 0) => ({ id: 'L', jobId: 'ltx098', holder: 'h', state: 'active', requestedAt: at, activeAt: at, lastHeartbeat: at });

test('reports are checked and cleaned; nonsense counts are dropped, not guessed', () => {
  for (const bad of [null, 'x', [], {}, { stage: '' }, { stage: 5 }]) assert.equal(parseProgress(bad), null);
  assert.deepEqual(parseProgress({ stage: 'Drawing', done: 3, total: 8, batch: { at: 4, of: 5 } }), { stage: 'Drawing', done: 3, total: 8, whole: false, batch: { at: 4, of: 5 }, similar: '' });
  for (const c of [{ done: 9, total: 8 }, { done: -1, total: 8 }, { done: 1.5, total: 8 }, { done: 0, total: 0 }, { done: '1', total: 8 }]) assert.equal(parseProgress({ stage: 'x', ...c }).total, null);
  assert.equal(parseProgress({ stage: 'x', batch: { at: 6, of: 5 } }).batch, null);
  assert.equal(parseProgress({ stage: `<b>${'y'.repeat(99)}` }).stage, `b${'y'.repeat(39)}`);
});

test('no time estimate until three similar runs finished, and none once it runs over', () => {
  const t = createProgressTracker();
  const run = (ms, similar = '97 frames') => { const l = mk(); t.update(l, { stage: 'Drawing', done: 1, total: 8, similar }, ms / 2); t.finish(l, ms); };
  const now = mk(); t.update(now, { stage: 'Drawing', done: 4, total: 8, similar: '97 frames' }, 2 * MIN); now.lastHeartbeat = 2 * MIN;
  run(5 * MIN); run(6 * MIN);
  run(1 * MIN, '9 frames');
  assert.equal(t.view(now, 2 * MIN).remainingMs, null);
  run(7 * MIN);
  assert.equal(t.view(now, 2 * MIN).remainingMs, 4 * MIN);
  now.lastHeartbeat = 6 * MIN;
  assert.equal(t.view(now, 6 * MIN).remainingMs, null);
});

test('a count that covers the whole job can be projected after three items; a stage count cannot', () => {
  for (const [whole, want] of [[true, 6 * MIN], [false, null]]) {
    const t = createProgressTracker(); const l = mk();
    for (let i = 0; i <= 4; i += 1) t.update(l, { stage: 'Checking', done: i, total: 10, whole }, i * MIN);
    l.lastHeartbeat = 4 * MIN;
    assert.equal(t.view(l, 4 * MIN).remainingMs, want);
  }
});

test('stuck is judged against normal quiet spells; repeated identical reports are not progress', () => {
  const t = createProgressTracker();
  for (let i = 0; i < 3; i += 1) { const l = mk(); t.update(l, { stage: 'Loading' }, 0); t.update(l, { stage: 'Drawing', done: 0, total: 8 }, 2 * MIN); t.finish(l, 4 * MIN); }
  const l = mk();
  for (let m = 0; m <= 7; m += 1) { t.update(l, { stage: 'Loading' }, m * MIN); l.lastHeartbeat = m * MIN; if (m <= 6) assert.equal(t.view(l, m * MIN).trouble, null); }
  assert.deepEqual(t.view(l, 7 * MIN).trouble, { kind: 'stuck', ms: 7 * MIN });
  assert.equal(t.view(l, 7 * MIN, 6 * MIN).trouble, null, 'time before a manager restart does not count');
});

test('a silent job is flagged; a job that never reports progress is not called stuck', () => {
  const t = createProgressTracker(); const l = mk(); l.lastHeartbeat = 60 * MIN;
  assert.equal(t.view(l, 60 * MIN).trouble, null);
  assert.deepEqual(t.view(l, 64 * MIN).trouble, { kind: 'silent', ms: 4 * MIN });
});

test('timings survive a restart and a damaged file is harmless', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'vram-broker-prog-'));
  try {
    const a = createProgressTracker({ dir });
    for (let i = 0; i < 3; i += 1) { const l = mk(); a.update(l, { stage: 'x' }, 0); a.finish(l, 5 * MIN); }
    await a.idle();
    const b = createProgressTracker({ dir }); await b.load();
    const l = mk(); b.update(l, { stage: 'x' }, MIN); l.lastHeartbeat = MIN;
    assert.equal(b.view(l, MIN).remainingMs, 4 * MIN);
    await writeFile(join(dir, 'timings.json'), '{broken');
    const logs = []; const c = createProgressTracker({ dir, log: (m) => logs.push(m) }); await c.load();
    assert.equal(logs.length, 1);
  } finally { await rm(dir, { recursive: true, force: true }); }
});

test('manager: heartbeats carry progress; stopped runs are not learned from', async () => {
  const h = await harness({ start: true });
  try {
    const go = async () => {
      let done = null; h.manager.acquireLease({ jobId: 'sd15', holder: 'me', canYield: true }).then((r) => { done = r; });
      for (let i = 0; i < 400 && !done; i += 1) { await new Promise((r) => setTimeout(r, 5)); await h.clock.advance(200); }
      assert.ok(done?.ok); return done.leaseId;
    };
    const beat = (leaseId, n) => h.manager.heartbeatLease({ leaseId, progress: { stage: 'Drawing', done: n, total: 20 } });
    for (let i = 0; i < 3; i += 1) {
      const leaseId = await go(); await beat(leaseId, 5); await h.clock.advance(10_000);
      if (i === 2) await h.manager.stopLease({ leaseId });
      await h.manager.releaseLease({ leaseId, completed: true });
    }
    const leaseId = await go(); await beat(leaseId, 5);
    let p = (await h.manager.status()).lease.progress;
    assert.deepEqual([p.stage, p.done, p.total, p.remainingMs, p.trouble], ['Drawing', 5, 20, null, null]);
    await h.manager.heartbeatLease({ leaseId });
    p = (await h.manager.status()).lease.progress;
    assert.equal(p.done, 5, 'a plain heartbeat keeps the last report');
    await h.manager.releaseLease({ leaseId, completed: true });
    const again = await go(); await beat(again, 1);
    assert.ok((await h.manager.status()).lease.progress.remainingMs > 0);
    await h.manager.releaseLease({ leaseId: again });
  } finally { await h.stop(); }
});

test('page: real counts give a percentage, anything else only says it is working', () => {
  const L = (progress) => ({ state: 'active', progress });
  assert.deepEqual(progressView(L({ stage: 'Drawing', done: 3, total: 8, batch: { at: 4, of: 5 }, remainingMs: 200_000 })), { pct: 38, text: 'Drawing: 3 of 8 done · item 4 of 5 · about 3 min left', warning: '' });
  assert.deepEqual(progressView(L({ stage: 'Loading' })), { pct: null, text: 'Loading', warning: '' });
  assert.deepEqual(progressView(L(undefined)), { pct: null, text: 'Working', warning: '' });
  assert.match(progressView(L({ stage: 'x', trouble: { kind: 'stuck', ms: 600_000 } })).warning, /No progress for 10 min/);
  assert.equal(progressView({ state: 'acquiring' }), null);
  const v = queueView({ now: 5, workloads: [], lease: { ...L({ stage: 'x', remainingMs: 20_000 }), jobId: 'a', requestedAt: 1 }, queue: [{ id: 'q1', jobId: 'b', waitedMs: 1 }, { id: 'q2', jobId: 'c', waitedMs: 1 }] });
  assert.match(v.waiting[0].detail, /Starts in less than a minute/);
  assert.doesNotMatch(v.waiting[1].detail, /Starts/);
});
