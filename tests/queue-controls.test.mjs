// Operator controls: run next, cancel, stop, stop-and-switch.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { harness } from './helpers/harness.mjs';
import { queueView, durationText } from '../public/lib.js';

async function drive(h, promise) {
  let done = false, value, error;
  promise.then((v) => { done = true; value = v; }, (e) => { done = true; error = e; });
  for (let i = 0; i < 500 && !done; i += 1) { await new Promise((r) => setTimeout(r, 5)); await h.clock.advance(200); }
  assert.ok(done, 'promise settled');
  if (error) throw error;
  return value;
}
async function depth(h, n) {
  for (let i = 0; i < 200; i += 1) {
    const s = await h.manager.status();
    if (s.queueDepth === n) return s;
    await h.clock.advance(100);
  }
  throw new Error(`queue depth did not reach ${n}`);
}
const ref = (s, holder) => { const e = s.queue.find((x) => x.holder === holder); return { id: e.id, queuedAt: e.queuedAt }; };
async function setup(ownerOpts = {}) {
  const h = await harness();
  await h.manager.start(); await h.settle();
  const owner = await drive(h, h.manager.acquireLease({ holder: 'owner', jobId: 'ltxvideo', ...ownerOpts }));
  assert.equal(owner.ok, true);
  const wait = (holder, jobId, timeoutSec = 600) => h.manager.acquireLease({ holder, jobId, wait: true, timeoutSec });
  return { h, owner, wait };
}

test('run next beats a higher-priority waiter without touching the running job', async () => {
  const { h, owner, wait } = await setup();
  try {
    const high = wait('high', 'musetalk');
    const low = wait('low', 'sdxl');
    let s = await depth(h, 2);
    assert.equal(s.queue[0].holder, 'high');
    await h.manager.runNext(ref(s, 'low'));
    s = await h.manager.status();
    assert.equal(s.lease.id, owner.leaseId);
    assert.equal(s.lease.yieldRequestedAt, null);
    assert.deepEqual(s.queue.map((e) => [e.holder, e.pinned]), [['low', true], ['high', false]]);
    await h.manager.releaseLease({ leaseId: owner.leaseId });
    const got = await drive(h, low);
    assert.equal(got.ok, true);
    await h.manager.releaseLease({ leaseId: got.leaseId });
    await h.manager.releaseLease({ leaseId: (await drive(h, high)).leaseId });
  } finally { await h.stop(); }
});

test('the latest run-next choice wins', async () => {
  const { h, wait } = await setup();
  try {
    const all = [wait('a', 'sd15'), wait('b', 'sdxl')];
    const s = await depth(h, 2);
    await h.manager.runNext(ref(s, 'a'));
    await h.manager.runNext(ref(s, 'b'));
    const after = await h.manager.status();
    assert.deepEqual(after.queue.map((e) => e.holder), ['b', 'a']);
    for (const holder of ['a', 'b']) await h.manager.cancelQueued(ref(after, holder));
    await Promise.all(all.map((p) => drive(h, p)));
  } finally { await h.stop(); }
});

test('run next survives a job timing out and asking again, and ends once it has run', async () => {
  const { h, owner, wait } = await setup();
  try {
    const high = wait('high', 'musetalk');
    const first = wait('low', 'sdxl', 5);
    await h.manager.runNext(ref(await depth(h, 2), 'low'));
    assert.equal((await drive(h, first)).ok, false);
    const again = wait('low', 'sdxl');
    assert.equal((await depth(h, 2)).queue[0].holder, 'low');
    await h.manager.releaseLease({ leaseId: owner.leaseId });
    const got = await drive(h, again);
    assert.equal(got.ok, true);
    const third = wait('low', 'sdxl');
    const s = await depth(h, 2);
    assert.equal(s.queue[0].holder, 'high', 'the choice applies to one run only');
    await h.manager.cancelQueued(ref(s, 'low'));
    await drive(h, third);
    await h.manager.releaseLease({ leaseId: got.leaseId });
    await h.manager.releaseLease({ leaseId: (await drive(h, high)).leaseId });
  } finally { await h.stop(); }
});

test('cancel removes only that waiter and tells its caller why', async () => {
  const { h, owner, wait } = await setup();
  try {
    const a = wait('a', 'sd15');
    const b = wait('b', 'sdxl');
    await h.manager.cancelQueued(ref(await depth(h, 2), 'a'));
    const out = await drive(h, a);
    assert.equal(out.ok, false);
    assert.equal(out.code, 'cancelled');
    const s = await h.manager.status();
    assert.deepEqual(s.queue.map((e) => e.holder), ['b']);
    assert.equal(s.lease.id, owner.leaseId);
    await h.manager.cancelQueued(ref(s, 'b'));
    await drive(h, b);
  } finally { await h.stop(); }
});

test('stop and switch asks the holder and never takes the GPU before it is released', async () => {
  const { h, owner, wait } = await setup({ canYield: true });
  try {
    const high = wait('high', 'musetalk');
    const low = wait('low', 'sdxl');
    const s = await depth(h, 2);
    assert.equal((await h.manager.heartbeatLease({ leaseId: owner.leaseId })).yield, undefined);
    await h.manager.switchTo({ ...ref(s, 'low'), leaseId: owner.leaseId });
    assert.equal((await h.manager.heartbeatLease({ leaseId: owner.leaseId })).yield, true);
    await h.clock.advance(30_000);
    const waiting = await h.manager.status();
    assert.equal(waiting.lease.id, owner.leaseId, 'the lease stays until the job lets go');
    assert.equal(waiting.queueDepth, 2);
    await h.manager.releaseLease({ leaseId: owner.leaseId });
    const got = await drive(h, low);
    assert.equal(got.ok, true);
    assert.equal((await h.manager.status()).lease.yieldRequestedAt, null, 'the request does not carry over');
    await h.manager.releaseLease({ leaseId: got.leaseId });
    await h.manager.releaseLease({ leaseId: (await drive(h, high)).leaseId });
  } finally { await h.stop(); }
});

test('a job that cannot stop cleanly is refused and nothing changes', async () => {
  const { h, owner, wait } = await setup();
  try {
    const high = wait('high', 'musetalk');
    const low = wait('low', 'sdxl');
    const s = await depth(h, 2);
    await assert.rejects(h.manager.switchTo({ ...ref(s, 'low'), leaseId: owner.leaseId }), { status: 409 });
    await assert.rejects(h.manager.stopLease({ leaseId: owner.leaseId }), { status: 409 });
    const after = await h.manager.status();
    assert.equal(after.queue[0].holder, 'high');
    assert.equal(after.lease.yieldRequestedAt, null);
    for (const holder of ['high', 'low']) await h.manager.cancelQueued(ref(after, holder));
    await Promise.all([drive(h, high), drive(h, low)]);
  } finally { await h.stop(); }
});

test('a stale page cannot act on a different job', async () => {
  const { h, owner, wait } = await setup({ canYield: true });
  try {
    const a = wait('a', 'sd15');
    const s = await depth(h, 1);
    const good = ref(s, 'a');
    for (const fn of ['runNext', 'cancelQueued']) {
      await assert.rejects(h.manager[fn]({ ...good, queuedAt: good.queuedAt - 1 }), { status: 404 });
      await assert.rejects(h.manager[fn]({ id: 'q999', queuedAt: 1 }), { status: 404 });
    }
    await assert.rejects(h.manager.switchTo({ ...good, leaseId: 'old' }), { status: 409 });
    await assert.rejects(h.manager.stopLease({}), { status: 409 });
    assert.equal((await h.manager.status()).lease.id, owner.leaseId);
    assert.equal((await h.manager.status()).queue[0].pinned, false);
    await h.manager.cancelQueued(good);
    await drive(h, a);
  } finally { await h.stop(); }
});

test('a background job stays visible between tries, with its full wait, and can be chosen to go first', async () => {
  const { h, owner, wait } = await setup();
  try {
    const review = () => h.manager.acquireLease({ holder: 'review', jobId: 'sdxl', wait: true, timeoutSec: 5, returns: true });
    assert.equal((await drive(h, review())).ok, false);
    await h.clock.advance(60_000);
    let s = await h.manager.status();
    assert.equal(s.queueDepth, 0);
    assert.deepEqual(s.resting.map((e) => [e.jobId, e.holder, e.pinned]), [['sdxl', 'review', false]]);
    assert.ok(s.resting[0].waitedMs >= 60_000);
    await assert.rejects(h.manager.runNextReturning({ jobId: 'sdxl', holder: 'nobody' }), { status: 404 });
    await h.manager.runNextReturning({ jobId: 'sdxl', holder: 'review' });
    await h.clock.advance(300_000); // longer than an ordinary choice is kept
    const high = wait('high', 'musetalk');
    const again = h.manager.acquireLease({ holder: 'review', jobId: 'sdxl', wait: true, timeoutSec: 600, returns: true });
    s = await depth(h, 2);
    assert.deepEqual(s.resting, [], 'never listed twice');
    assert.equal(s.queue[0].holder, 'review');
    assert.ok(s.queue[0].totalWaitedMs >= 360_000, 'the wait does not restart with each try');
    await h.manager.releaseLease({ leaseId: owner.leaseId });
    const got = await drive(h, again);
    assert.equal(got.ok, true);
    assert.deepEqual((await h.manager.status()).resting, []);
    await h.manager.releaseLease({ leaseId: got.leaseId });
    const g2 = await drive(h, high);
    s = await h.manager.status();
    assert.equal(s.resting[0].holder, 'review');
    assert.equal(s.resting[0].pinned, false, 'the choice was used up');
    await h.clock.advance(31 * 60_000);
    assert.deepEqual((await h.manager.status()).resting, [], 'a job that never comes back is dropped');
    await h.manager.releaseLease({ leaseId: g2.leaseId });
  } finally { await h.stop(); }
});

test('a one-off job that gives up is not kept on the page', async () => {
  const { h, wait } = await setup();
  try {
    await drive(h, wait('once', 'sdxl', 5));
    assert.deepEqual((await h.manager.status()).resting, []);
  } finally { await h.stop(); }
});

test('page: a resting job is listed after the line without buttons that cannot work', () => {
  const v = queueView({ now: 1, workloads: [{ id: 'x', name: 'Xmodel' }], lease: null, queue: [], resting: [{ jobId: 'x', holder: 'r', waitedMs: 120_000, pinned: false }] });
  assert.deepEqual([v.waiting[0].name, v.waiting[0].canRunNext, v.waiting[0].canSwitch, v.waiting[0].canCancel], ['Xmodel', true, false, false]);
  assert.match(v.waiting[0].detail, /Waiting 2 min 0 s\. Doing other work/);
});

test('page: offers only the controls that will work', () => {
  const base = { now: 100_000, workloads: [{ id: 'x', name: 'Xmodel' }, { id: 'y', name: 'Ymodel' }] };
  const q = [{ id: 'q1', jobId: 'x', holder: 'h1', queuedAt: 1, waitedMs: 65_000 }, { id: 'q2', jobId: 'y', holder: 'h2', queuedAt: 2, waitedMs: 1000, pinned: true }, { id: 'q3', jobId: 'y', expired: true }];
  const lease = { id: 'L', jobId: 'y', holder: 'me', state: 'active', requestedAt: 0, activeAt: 40_000, canYield: true, yieldRequestedAt: null };
  let v = queueView({ ...base, lease, queue: q });
  assert.equal(v.running.name, 'Ymodel');
  assert.equal(v.running.detail, 'Running for 1 min 0 s.');
  assert.equal(v.running.canStop, true);
  assert.deepEqual(v.waiting.map((e) => [e.name, e.canRunNext, e.canSwitch]), [['Xmodel', true, true], ['Ymodel', true, true]]);
  assert.match(v.waiting[1].detail, /You chose this/);
  v = queueView({ ...base, lease: { ...lease, canYield: false }, queue: q });
  assert.equal(v.running.canStop, false);
  assert.equal(v.waiting[0].canSwitch, false);
  assert.match(v.running.detail, /finish on its own/);
  v = queueView({ ...base, lease: { ...lease, yieldRequestedAt: 90_000 }, queue: q });
  assert.equal(v.running.canStop, false);
  assert.match(v.running.detail, /asked 10 s ago/);
  assert.deepEqual(queueView({ ...base, lease: null, queue: [] }), { running: null, waiting: [], hold: null });
  assert.match(queueView({ ...base, lease: null, queue: [], quarantine: { model: 'm' } }).hold, /m failed to load/);
  assert.equal(queueView({ ...base, lease: null, queue: [], quarantine: { model: 'm' }, gpuLoads: [{}] }).hold, null);
  assert.equal(durationText(3_720_000), '1 h 2 min');
});
